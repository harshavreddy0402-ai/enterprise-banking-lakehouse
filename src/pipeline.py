"""Local transactional reference implementation with replayable Bronze/Silver/Gold."""
import csv
from datetime import datetime, timezone, date
import hashlib
import json
from pathlib import Path
import sqlite3
import uuid
from .contracts import digest, canonical_json, validate_event, CURRENCIES

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql"


def now():
    return datetime.now(timezone.utc).isoformat()


def rows(path):
    with Path(path).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def open_db(path):
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    conn.executescript((SQL/"schema.sql").read_text())
    return conn


def dimensions(conn, source):
    """Deterministic SCD2 keys, append-only source history; protect published facts."""
    history = rows(source/"customers.csv")
    accounts = rows(source/"accounts.csv")
    by_key = {}
    for r in history:
        date.fromisoformat(r["effective_from"])
        if not r["customer_id"] or r["segment"] not in {"RETAIL","SMALL_BUSINESS","PREMIUM"} or not r["region"]:
            raise ValueError("invalid customer snapshot")
        key=(r["customer_id"],r["effective_from"])
        if key in by_key:
            raise ValueError("duplicate customer effective date")
        by_key[key]=r
    sorted_history = sorted(by_key)
    known_customers = {k[0] for k in sorted_history}
    accounts_by_id = {}
    for a in accounts:
        if not a["account_id"] or a["account_id"] in accounts_by_id or a["customer_id"] not in known_customers or a["currency"] not in CURRENCIES:
            raise ValueError("invalid account dimension")
        accounts_by_id[a["account_id"]]=a
    hist_rows=[]
    for i,key in enumerate(sorted_history):
        r=by_key[key]
        end=sorted_history[i+1][1] if i+1<len(sorted_history) and sorted_history[i+1][0]==key[0] else None
        # Stable deterministic surrogate key independent of insertion ordering.
        sk=int(hashlib.sha256(("|".join(key)).encode()).hexdigest()[:15],16)
        hist_rows.append((sk,*key,end,r["segment"],r["region"]))
    with conn:
        existing={tuple(x) for x in conn.execute("SELECT * FROM customer_history")}
        proposed=set(hist_rows)
        current_accounts={tuple(x) for x in conn.execute("SELECT * FROM account")}
        new_accounts={(a["account_id"],a["customer_id"],a["currency"],a["account_type"]) for a in accounts}
        # This reference runner accepts unchanged source dimensions on reruns.
        # Changing already-published dimension snapshots requires versioned rebuild.
        if existing and existing != proposed:
            raise ValueError("dimension source changed; rebuild in a new database")
        if current_accounts and current_accounts != new_accounts:
            raise ValueError("account source changed; rebuild in a new database")
        conn.executemany("INSERT OR IGNORE INTO customer_history VALUES(?,?,?,?,?,?)",hist_rows)
        conn.executemany("INSERT OR IGNORE INTO account VALUES(?,?,?,?)",sorted(new_accounts))
    return {a["account_id"]:a["currency"] for a in accounts}


def ingest_batch(conn,path,account_currency):
    """Exactly-once effect on a single local writer. Manifest is committed with all changes."""
    path=Path(path)
    payload=path.read_bytes()
    filehash=hashlib.sha256(payload).hexdigest()
    batch_id=path.name
    prior=conn.execute("SELECT sha256 FROM source_manifest WHERE batch_id=?",(batch_id,)).fetchone()
    if prior:
        if prior[0]!=filehash:
            raise ValueError("immutable batch changed: "+batch_id)
        return {"batch_id":batch_id,"skipped":True}
    counters={"applied":0,"duplicate":0,"stale":0,"quarantined":0}
    lines=payload.decode("utf-8").splitlines()
    with conn:
        for n,line in enumerate(lines,1):
            raw_hash=hashlib.sha256(line.encode()).hexdigest()
            conn.execute("INSERT INTO bronze_raw VALUES(?,?,?,?)",(batch_id,n,line,raw_hash))
            event_id=None
            try:
                raw=json.loads(line)
                event_id=raw.get("event_id") if isinstance(raw,dict) else None
                e=validate_event(raw,account_currency)
                e_hash=digest(e)
                prior_event=conn.execute("SELECT payload_sha256 FROM event_registry WHERE event_id=?",(e["event_id"],)).fetchone()
                if prior_event:
                    if prior_event[0]!=e_hash:
                        raise ValueError("event_id collision")
                    counters["duplicate"]+=1
                    continue
                current=conn.execute("SELECT source_version,state_hash,event_id FROM silver_transaction WHERE transaction_id=?",
                                     (e["transaction_id"],)).fetchone()
                state_hash=digest({k:v for k,v in e.items() if k not in {"event_id","event_ts"}})
                # A replay with new transport ID can have the same version/state.
                if current and current[0]==e["version"] and current[1]!=state_hash:
                    raise ValueError("conflicting payload at same source version")
                conn.execute("INSERT INTO event_registry VALUES(?,?,?)",(e["event_id"],e_hash,batch_id))
                if current and current[0]>=e["version"]:
                    counters["stale"]+=1
                    continue
                values=(e["transaction_id"],e["version"],e["event_id"],e["event_ts"],int(e["op"]=="D"),
                        e.get("txn_ts"),e.get("account_id"),e.get("amount_cents"),e.get("currency"),
                        e.get("channel"),e.get("status"),state_hash)
                conn.execute("""INSERT INTO silver_transaction VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                 ON CONFLICT(transaction_id) DO UPDATE SET source_version=excluded.source_version,event_id=excluded.event_id,
                 event_ts=excluded.event_ts,deleted=excluded.deleted,txn_ts=excluded.txn_ts,account_id=excluded.account_id,
                 amount_cents=excluded.amount_cents,currency=excluded.currency,channel=excluded.channel,status=excluded.status,state_hash=excluded.state_hash
                 WHERE excluded.source_version>silver_transaction.source_version""",values)
                counters["applied"]+=1
            except (ValueError,TypeError,KeyError,OverflowError) as exc:
                # Avoid binding arbitrary JSON containers as SQL identifiers.
                event_id=event_id if isinstance(event_id,str) else None
                conn.execute("INSERT INTO quarantine VALUES(?,?,?,?,?)",(batch_id,n,event_id,str(exc),line))
                counters["quarantined"]+=1
        conn.execute("INSERT INTO source_manifest VALUES(?,?,?,?)",(batch_id,filehash,len(lines),now()))
        conn.execute("INSERT INTO batch_audit VALUES(?,?,?,?,?,?,?)",
                     (batch_id,len(lines),counters["applied"],counters["duplicate"],counters["stale"],counters["quarantined"],now()))
    assert sum(counters.values())==len(lines)
    return {"batch_id":batch_id,"raw_records":len(lines),**counters}


def source_controls(path):
    result={}
    for r in rows(path):
        key=(r["day"],r["currency"])
        date.fromisoformat(key[0])
        values=tuple(int(r[k]) for k in ("txn_count","debit_cents","credit_cents"))
        if key in result or key[1] not in CURRENCIES or any(x<0 for x in values):
            raise ValueError("invalid or duplicate legacy control group")
        result[key]=values
    return result


def reconcile(conn,control_path,report_id):
    expected=source_controls(control_path)
    actual={(r["day"],r["currency"]):tuple(r[k] for k in ("txn_count","debit_cents","credit_cents"))
            for r in conn.execute((SQL/"reconcile.sql").read_text())}
    out=[]
    for k in sorted(expected.keys()|actual.keys()):
        s=expected.get(k); t=actual.get(k)
        state="MATCH" if s==t else ("MISSING_TARGET" if t is None else "UNEXPECTED_TARGET" if s is None else "MISMATCH")
        sv=s or (None,None,None); tv=t or (None,None,None)
        out.append((report_id,*k,sv[0],tv[0],sv[1],tv[1],sv[2],tv[2],state))
    if not out:
        raise ValueError("reconciliation has no source or target controls")
    with conn:
        conn.executemany("INSERT INTO reconciliation VALUES(?,?,?,?,?,?,?,?,?,?)",out)
    return out


def quality_checks(conn):
    out={}
    out["missing_or_ambiguous_dimension"]=conn.execute("""SELECT count(*) FROM (
      SELECT s.transaction_id,count(c.customer_sk) n
      FROM silver_transaction s LEFT JOIN account a ON s.account_id=a.account_id
      LEFT JOIN customer_history c ON c.customer_id=a.customer_id
       AND substr(s.txn_ts,1,10)>=c.effective_from AND (c.effective_to IS NULL OR substr(s.txn_ts,1,10)<c.effective_to)
      WHERE s.deleted=0 AND s.status='POSTED' GROUP BY s.transaction_id HAVING n<>1)""").fetchone()[0]
    out["batch_accounting_breaks"]=conn.execute("SELECT count(*) FROM batch_audit WHERE raw_records<>applied+duplicate+stale+quarantined").fetchone()[0]
    out["orphan_bronze_batches"]=conn.execute("SELECT count(*) FROM bronze_raw b LEFT JOIN source_manifest m USING(batch_id) WHERE m.batch_id IS NULL").fetchone()[0]
    out["invalid_active_amounts"]=conn.execute("SELECT count(*) FROM silver_transaction WHERE deleted=0 AND (amount_cents IS NULL OR amount_cents=0)").fetchone()[0]
    return out


def publish(conn):
    # executescript implicitly commits; execute statements individually inside the transaction.
    with conn:
        for statement in (SQL/"publish_gold.sql").read_text().split(";"):
            if statement.strip():
                conn.execute(statement)
        facts=conn.execute("SELECT count(*) FROM gold_fact_transaction").fetchone()[0]
        expected=conn.execute("SELECT count(*) FROM silver_transaction WHERE deleted=0 AND status='POSTED'").fetchone()[0]
        if facts!=expected:
            raise ValueError("gold row conservation failed")
        daily=conn.execute("SELECT coalesce(sum(txn_count),0) FROM gold_daily_currency").fetchone()[0]
        if daily!=facts:
            raise ValueError("gold aggregates do not reconcile")


def pipeline(source,db, max_quarantine_rate=0.01):
    if not 0<=max_quarantine_rate<=1:
        raise ValueError("quarantine threshold must be between 0 and 1")
    source=Path(source); db=Path(db); db.parent.mkdir(parents=True,exist_ok=True)
    started=now(); report_id=uuid.uuid4().hex
    conn=open_db(db)
    try:
        acct=dimensions(conn,source)
        batches=sorted((source/"inbox").glob("batch_*.jsonl"))
        if not batches:
            raise ValueError("no source batches")
        batch_results=[ingest_batch(conn,p,acct) for p in batches]
        report=reconcile(conn,source/"legacy_controls.csv",report_id)
        quality=quality_checks(conn)
        audit=dict(conn.execute("""SELECT coalesce(sum(raw_records),0) raw_records,
          coalesce(sum(applied),0) applied,coalesce(sum(duplicate),0) duplicates,
          coalesce(sum(stale),0) stale,coalesce(sum(quarantined),0) quarantined FROM batch_audit""").fetchone())
        rate=audit["quarantined"]/max(1,audit["raw_records"])
        mismatches=sum(r[-1]!="MATCH" for r in report)
        passed=mismatches==0 and not any(quality.values()) and rate<=max_quarantine_rate
        if passed:
            publish(conn)
        metrics={"report_id":report_id,"result":"PUBLISHED" if passed else "BLOCKED",
                 "batches":len(batches),"batches_new":sum(not r.get("skipped") for r in batch_results),
                 "audit":audit,"quarantine_rate":rate,"reconciliation_groups":len(report),
                 "reconciliation_mismatches":mismatches,"quality_checks":quality,
                 "active_transactions":conn.execute("SELECT count(*) FROM silver_transaction WHERE deleted=0").fetchone()[0],
                 "tombstones":conn.execute("SELECT count(*) FROM silver_transaction WHERE deleted=1").fetchone()[0],
                 "published_posted_transactions":conn.execute("SELECT count(*) FROM gold_fact_transaction").fetchone()[0],
                 "quality_threshold":max_quarantine_rate}
        with conn:
            conn.execute("INSERT INTO pipeline_run VALUES(?,?,?,?,?)",(report_id,started,now(),metrics["result"],canonical_json(metrics)))
        return metrics
    finally:
        conn.close()
