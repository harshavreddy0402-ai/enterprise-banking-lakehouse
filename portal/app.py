"""Read-only local web application over the real SQLite lakehouse.

Run from the repository root: python3 -m portal.app
No third-party Python packages required. Never binds to a public interface.
"""
import argparse
import csv
import io
import json
from pathlib import Path
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs

ROOT = Path(__file__).resolve().parents[1]
ASSETS = Path(__file__).resolve().parent


def query(conn, sql, values=()):
    return [dict(row) for row in conn.execute(sql, values)]


def one(conn, sql, values=()):
    return dict(conn.execute(sql, values).fetchone())


def option(params, name, default=""):
    return params.get(name, [default])[0]


def page(params):
    try:
        return max(1, min(100000, int(option(params, "page", "1"))))
    except ValueError:
        raise ValueError("Invalid page")


def filters(params, alias="f"):
    conditions, values = [], []
    for key, col, op in (("currency", "currency", "="), ("channel", "channel", "="),
                         ("start", "txn_day", ">="), ("end", "txn_day", "<=")):
        value = option(params, key)
        if value and value != "ALL":
            conditions.append(f"{alias}.{col} {op} ?")
            values.append(value)
    for key, col in (("segment", "c.segment"), ("region", "c.region")):
        value = option(params, key)
        if value and value != "ALL":
            conditions.append(f"{col} = ?")
            values.append(value)
    return conditions, values


FACT = "gold_fact_transaction f JOIN customer_history c USING(customer_sk)"
TOTALS = """count(*) AS txn_count, coalesce(sum(CASE WHEN f.amount_cents<0 THEN -f.amount_cents ELSE 0 END),0) AS debit_cents,
coalesce(sum(CASE WHEN f.amount_cents>0 THEN f.amount_cents ELSE 0 END),0) AS credit_cents,
coalesce(sum(f.amount_cents),0) AS net_cents"""


def cashflow(conn, params):
    conditions, values = filters(params)
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    # Filter first so a selected period starts at zero. This is movement, not balance.
    # Aggregate before windowing: a busy day must count as one observation.
    return query(conn, f"""
        WITH daily AS (
            SELECT f.currency, f.txn_day AS day, {TOTALS}
            FROM {FACT}{where}
            GROUP BY f.currency, f.txn_day
        ), movements AS (
        SELECT *,
            sum(net_cents) OVER (
                PARTITION BY currency ORDER BY day
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS cumulative_cents,
            sum(net_cents) OVER (
                PARTITION BY currency ORDER BY julianday(day)
                RANGE BETWEEN 6 PRECEDING AND CURRENT ROW
            ) AS week_cents
        FROM daily
        )
        -- Include the zero starting point: a debit on day one is already a decline.
        SELECT *, max(0, max(cumulative_cents) OVER (
            PARTITION BY currency ORDER BY day
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) - cumulative_cents AS drawdown_cents
        FROM movements ORDER BY currency, day DESC
    """, values)


class Portal:
    def __init__(self, database):
        self.database = Path(database).resolve()

    def connect(self):
        if not self.database.is_file():
            raise FileNotFoundError("Lakehouse database missing. Run python3 run.py --generate --transactions 25000 first.")
        conn = sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def dispatch(self, conn, route, p):
        latest = query(conn, "SELECT * FROM pipeline_run ORDER BY finished_at DESC LIMIT 1")
        metrics = json.loads(latest[0]["metrics_json"]) if latest else {}
        if route == "cashflow":
            return {"rows": cashflow(conn, p)}
        if route == "meta":
            return {"metrics": metrics, "latest": latest[0] if latest else None,
                    "date_range": one(conn, "SELECT min(txn_day) start,max(txn_day) end FROM gold_fact_transaction"),
                    **{k: [x["value"] for x in query(conn, sql)] for k,sql in {
                        "currencies":"SELECT DISTINCT currency value FROM account ORDER BY 1",
                        "channels":"SELECT DISTINCT channel value FROM gold_fact_transaction ORDER BY 1",
                        "segments":"SELECT DISTINCT segment value FROM customer_history ORDER BY 1",
                        "regions":"SELECT DISTINCT region value FROM customer_history ORDER BY 1"}.items()}}
        if route == "overview":
            cond, args = filters(p)
            where = " WHERE " + " AND ".join(cond) if cond else ""
            return {"metrics":metrics,"totals":query(conn, f"SELECT f.currency,{TOTALS} FROM {FACT}{where} GROUP BY f.currency ORDER BY f.currency", args),
                    "count":one(conn,f"SELECT count(*) txn_count,count(DISTINCT f.account_id) accounts,count(DISTINCT c.customer_id) customers FROM {FACT}{where}",args),
                    "daily":query(conn,f"SELECT f.txn_day day,f.currency,{TOTALS} FROM {FACT}{where} GROUP BY f.txn_day,f.currency ORDER BY day,currency",args),
                    "channels":query(conn,f"SELECT f.channel name,count(*) n FROM {FACT}{where} GROUP BY f.channel ORDER BY n DESC",args),
                    "segments":query(conn,f"SELECT c.segment name,count(*) n FROM {FACT}{where} GROUP BY c.segment ORDER BY n DESC",args),
                    "regions":query(conn,f"SELECT c.region name,count(*) n FROM {FACT}{where} GROUP BY c.region ORDER BY n DESC",args)}
        if route in {"transactions","transactions.csv"}:
            cond, args = filters(p)
            q=option(p,"q").strip()
            if q:
                cond.append("(f.transaction_id LIKE ? OR f.account_id LIKE ? OR c.customer_id LIKE ?)")
                args.extend(["%"+q+"%"]*3)
            kind=option(p,"direction")
            if kind=="debit": cond.append("f.amount_cents<0")
            if kind=="credit": cond.append("f.amount_cents>0")
            where=" WHERE "+" AND ".join(cond) if cond else ""
            sort={"oldest":"f.txn_day ASC","largest":"abs(f.amount_cents) DESC","newest":"f.txn_day DESC"}.get(option(p,"sort"),"f.txn_day DESC")
            sql=f"""SELECT f.transaction_id,f.txn_day,f.account_id,c.customer_id,c.segment,c.region,
                       f.currency,f.channel,f.amount_cents FROM {FACT}{where} ORDER BY {sort},f.transaction_id"""
            if route.endswith(".csv"):
                return query(conn,sql,args)
            pg=page(p); size=30
            return {"rows":query(conn,sql+" LIMIT ? OFFSET ?",[*args,size,(pg-1)*size]),
                    "total":one(conn,f"SELECT count(*) n FROM {FACT}{where}",args)["n"],"page":pg,"size":size}
        if route=="transaction":
            key=option(p,"id")
            return {"gold":query(conn,f"SELECT f.*,c.customer_id,c.segment,c.region FROM {FACT} WHERE f.transaction_id=?",(key,)),
                    "silver":query(conn,"SELECT * FROM silver_transaction WHERE transaction_id=?",(key,))}
        if route=="customers":
            cond=[]; args=[]
            term=option(p,"q").strip()
            if term:
                cond.append("c.customer_id LIKE ?");args.append("%"+term+"%")
            for key in ("segment","region"):
                value=option(p,key)
                if value and value!="ALL":
                    cond.append("c."+key+"=?");args.append(value)
            where=" WHERE c.effective_to IS NULL" + (" AND "+" AND ".join(cond) if cond else "")
            pg=page(p);size=30
            return {"rows":query(conn,"""SELECT c.customer_id,c.segment,c.region,c.effective_from,
                (SELECT count(*) FROM account a WHERE a.customer_id=c.customer_id) accounts,
                (SELECT count(*) FROM gold_fact_transaction f JOIN account a USING(account_id) WHERE a.customer_id=c.customer_id) transactions
                FROM customer_history c"""+where+" ORDER BY c.customer_id LIMIT ? OFFSET ?",[*args,size,(pg-1)*size]),
                    "total":one(conn,"SELECT count(*) n FROM customer_history c"+where,args)["n"],"page":pg,"size":size}
        if route=="customer":
            key=option(p,"id")
            return {"history":query(conn,"SELECT customer_id,effective_from,effective_to,segment,region FROM customer_history WHERE customer_id=? ORDER BY effective_from",(key,)),
                    "accounts":query(conn,"SELECT a.*,count(f.transaction_id) transactions FROM account a LEFT JOIN gold_fact_transaction f USING(account_id) WHERE a.customer_id=? GROUP BY a.account_id ORDER BY a.account_id",(key,))}
        if route=="accounts":
            cond=[];args=[]
            term=option(p,"q").strip()
            if term:
                cond.append("(a.account_id LIKE ? OR a.customer_id LIKE ?)");args.extend(["%"+term+"%"]*2)
            value=option(p,"currency")
            if value and value!="ALL":
                cond.append("a.currency=?");args.append(value)
            where=" WHERE "+" AND ".join(cond) if cond else ""
            pg=page(p);size=30
            return {"rows":query(conn,"""SELECT a.*, (SELECT count(*) FROM gold_fact_transaction f WHERE f.account_id=a.account_id) transactions
                FROM account a"""+where+" ORDER BY a.account_id LIMIT ? OFFSET ?",[*args,size,(pg-1)*size]),
                    "total":one(conn,"SELECT count(*) n FROM account a"+where,args)["n"],"page":pg,"size":size}
        if route=="reconciliation":
            rid=option(p,"run",metrics.get("report_id",""))
            cond=["report_id=?"];args=[rid]
            for param,col in (("currency","currency"),("result","result")):
                val=option(p,param)
                if val and val!="ALL":
                    cond.append(col+"=?");args.append(val)
            where=" WHERE "+" AND ".join(cond)
            return {"report_id":rid,"rows":query(conn,"SELECT * FROM reconciliation"+where+" ORDER BY day,currency",args),
                    "summary":query(conn,"SELECT result,count(*) n FROM reconciliation WHERE report_id=? GROUP BY result",(rid,)),
                    "runs":query(conn,"SELECT report_id,finished_at,result FROM pipeline_run ORDER BY finished_at DESC")}
        if route=="quality":
            return {"metrics":metrics,"reasons":query(conn,"SELECT reason name,count(*) n FROM quarantine GROUP BY reason ORDER BY n DESC"),
                    "quarantine":query(conn,"SELECT batch_id,row_no,event_id,reason,raw_json FROM quarantine ORDER BY batch_id,row_no LIMIT 500"),
                    "quarantine_total":one(conn,"SELECT count(*) n FROM quarantine")["n"]}
        if route=="pipeline":
            return {"metrics":metrics,"batches":query(conn,"SELECT b.*,m.sha256 FROM batch_audit b JOIN source_manifest m USING(batch_id) ORDER BY batch_id"),
                    "runs":query(conn,"SELECT report_id,started_at,finished_at,result,metrics_json FROM pipeline_run ORDER BY finished_at DESC LIMIT 100"),
                    "layers":[{"name":n,"rows":one(conn,"SELECT count(*) n FROM "+t)["n"]} for n,t in
                              [("Bronze events","bronze_raw"),("Silver state","silver_transaction"),("Gold facts","gold_fact_transaction"),("Gold daily aggregates","gold_daily_currency")]]}
        raise KeyError(route)

    def handler(self):
        portal=self
        class Handler(BaseHTTPRequestHandler):
            def send_bytes(self, content, content_type, status=200, attachment=None):
                self.send_response(status)
                self.send_header("Content-Type",content_type)
                self.send_header("Content-Length",str(len(content)))
                self.send_header("Cache-Control","no-store")
                self.send_header("X-Content-Type-Options","nosniff")
                self.send_header("Content-Security-Policy","default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self'; object-src 'none'; frame-ancestors 'none'")
                if attachment:self.send_header("Content-Disposition",f'attachment; filename="{attachment}"')
                self.end_headers()
                self.wfile.write(content)

            def reply(self, result, status=200):
                self.send_bytes(json.dumps(result,ensure_ascii=False).encode(),"application/json; charset=utf-8",status)

            def do_GET(self):
                path=urlsplit(self.path)
                assets={"/":("index.html","text/html"),"/styles.css":("styles.css","text/css"),"/app.js":("app.js","text/javascript")}
                if path.path in assets:
                    name,mime=assets[path.path]
                    self.send_bytes((ASSETS/name).read_bytes(),mime+"; charset=utf-8")
                    return
                if not path.path.startswith("/api/"):
                    self.reply({"error":"Not found"},404);return
                route=path.path[5:]
                try:
                    with portal.connect() as conn:
                        result=portal.dispatch(conn,route,parse_qs(path.query))
                    conn.close()
                    if route=="transactions.csv":
                        cols=["transaction_id","txn_day","account_id","customer_id","segment","region","currency","channel","amount_cents"]
                        out=io.StringIO();w=csv.DictWriter(out,fieldnames=cols);w.writeheader();w.writerows(result)
                        self.send_bytes(out.getvalue().encode(),"text/csv; charset=utf-8",attachment="transactions.csv")
                    else:self.reply(result)
                except FileNotFoundError as exc:self.reply({"error":str(exc)},503)
                except ValueError as exc:self.reply({"error":str(exc)},400)
                except KeyError:self.reply({"error":"Unknown endpoint"},404)
                except sqlite3.Error:self.reply({"error":"Lakehouse could not be queried; verify the completed pipeline and database path."},503)

            def log_message(self,fmt,*args):
                pass
        return Handler


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--port",type=int,default=8765)
    p.add_argument("--database",default=str(ROOT/"work/lakehouse.sqlite"))
    args=p.parse_args()
    portal=Portal(args.database)
    with ThreadingHTTPServer(("127.0.0.1",args.port),portal.handler()) as server:
        print(f"Banking Lakehouse portal: http://127.0.0.1:{server.server_port}",flush=True)
        print("Press Ctrl+C to stop. Local read-only server; synthetic dataset.",flush=True)
        try:server.serve_forever()
        except KeyboardInterrupt:pass


if __name__=="__main__":
    main()
