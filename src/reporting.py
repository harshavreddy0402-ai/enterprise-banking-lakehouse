"""CSV exports + standalone interactive-free dashboard for recruiter review."""
import csv
from html import escape
import json
from pathlib import Path
from .pipeline import open_db


def export(db,metrics,out):
    out=Path(out);out.mkdir(parents=True,exist_ok=True)
    conn=open_db(db)
    try:
        for name,query,args in [
            ("daily_currency.csv","SELECT * FROM gold_daily_currency ORDER BY txn_day,currency",()),
            ("channel_segment.csv","SELECT * FROM gold_channel_segment ORDER BY currency,channel,segment",()),
            ("batch_audit.csv","SELECT * FROM batch_audit ORDER BY batch_id",()),
            ("reconciliation.csv","SELECT * FROM reconciliation WHERE report_id=? ORDER BY day,currency",(metrics["report_id"],)),
            ("quarantine_reasons.csv","SELECT reason,count(*) AS records FROM quarantine GROUP BY reason ORDER BY records DESC",())]:
            cursor=conn.execute(query,args)
            with (out/name).open("w",newline="",encoding="utf-8") as f:
                w=csv.writer(f);w.writerow([x[0] for x in cursor.description]);w.writerows(cursor)
        summary=[dict(r) for r in conn.execute("SELECT currency,sum(txn_count) txn_count,sum(debit_cents) debit_cents,sum(credit_cents) credit_cents,sum(net_cents) net_cents FROM gold_daily_currency GROUP BY currency ORDER BY currency")]
        daily=[dict(r) for r in conn.execute("SELECT * FROM gold_daily_currency WHERE currency='USD' ORDER BY txn_day")]
        segments=[dict(r) for r in conn.execute("SELECT c.segment,count(*) n FROM gold_fact_transaction f JOIN customer_history c USING(customer_sk) GROUP BY c.segment ORDER BY n DESC")]
        reasons=[dict(r) for r in conn.execute("SELECT reason,count(*) n FROM quarantine GROUP BY reason ORDER BY n DESC")]
    finally:
        conn.close()
    (out/"run_summary.json").write_text(json.dumps({**metrics,"currency_summary":summary},indent=2)+"\n")
    status=metrics["result"]
    # Standalone HTML, all derived from SQLite; currency values remain distinct.
    def fmt(x): return f"{x:,}"
    def money(c): return f"{c/100:,.2f}"
    peak=max([r["txn_count"] for r in daily] or [1])
    bars="".join(f'<div class="bar-col" title="{escape(r["txn_day"])}: {r["txn_count"]:,} transactions"><div class="bar" style="height:{max(1,r["txn_count"]/peak*100):.2f}%"></div><small>{r["txn_day"][-2:]}</small></div>' for r in daily)
    table="".join(f'<tr><td>{escape(r["currency"])}</td><td>{fmt(r["txn_count"])}</td><td>{money(r["debit_cents"])}</td><td>{money(r["credit_cents"])}</td><td>{money(r["net_cents"])}</td></tr>' for r in summary)
    segs="".join(f'<li>{escape(r["segment"].replace("_"," ").title())}<strong>{fmt(r["n"])}</strong></li>' for r in segments)
    qs="".join(f'<li>{escape(r["reason"])}<strong>{fmt(r["n"])}</strong></li>' for r in reasons)
    stale_note="Last successfully published Gold snapshot is shown; this run was blocked." if status!="PUBLISHED" else "All currency-day control groups reconciled before publication."
    html=f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Banking lakehouse | Operations dashboard</title>
<style>*{{box-sizing:border-box}}body{{margin:0;background:#f3f6fa;color:#142536;font:15px system-ui,sans-serif}}main{{max-width:1120px;margin:auto;padding:32px}}header{{display:flex;justify-content:space-between;gap:16px;align-items:center;margin-bottom:24px}}h1{{font-size:30px;margin:0 0 5px}}h2{{font-size:17px;margin:0 0 16px}}p{{color:#51687a;margin:5px 0}}.status{{background:{"#ddf5e9" if status=="PUBLISHED" else "#ffeadf"};color:{"#176341" if status=="PUBLISHED" else "#8c381c"};padding:10px 15px;border-radius:8px;font-weight:700}}.grid{{display:grid;grid-template-columns:repeat(4,1fr);gap:14px}}article,section{{background:white;border:1px solid #dce5ed;border-radius:13px;padding:20px;box-shadow:0 2px 9px #0b334308}}.big{{font-size:30px;font-weight:750;margin-top:6px}}section{{margin-top:18px}}.chart{{height:170px;display:flex;gap:4px;align-items:end;border-bottom:1px solid #c5d3df;padding:8px 0}}.bar-col{{height:100%;flex:1;min-width:0;display:flex;flex-direction:column;justify-content:flex-end;align-items:center}}.bar{{width:85%;background:#288c91;border-radius:3px 3px 0 0}}small{{font-size:9px;color:#5b7384}}table{{width:100%;border-collapse:collapse;text-align:right}}td,th{{padding:12px 6px;border-bottom:1px solid #e1e9ee}}td:first-child,th:first-child{{text-align:left}}.bottom{{display:grid;grid-template-columns:1fr 1fr;gap:18px}}ul{{list-style:none;padding:0;margin:0}}li{{display:flex;justify-content:space-between;gap:12px;padding:9px 0;border-bottom:1px solid #e8eef2}}footer{{font-size:13px;color:#62788b;margin-top:22px}}@media(max-width:680px){{main{{padding:16px}}.grid{{grid-template-columns:1fr 1fr}}.bottom{{grid-template-columns:1fr}}header{{align-items:start;flex-direction:column}}table{{font-size:12px}}}}</style>
<main><header><div><h1>Banking data operations</h1><p>January 2026 · Synthetic portfolio dataset</p></div><div class="status">{escape(status)}</div></header>
<div class="grid"><article>Bronze events<div class="big">{fmt(metrics["audit"]["raw_records"])}</div></article><article>Posted facts<div class="big">{fmt(metrics["published_posted_transactions"])}</div></article><article>Quarantined<div class="big">{fmt(metrics["audit"]["quarantined"])}</div></article><article>Control mismatches<div class="big">{fmt(metrics["reconciliation_mismatches"])}</div></article></div>
<section><h2>Daily USD transaction volume</h2><p>Posted transaction count per observed day</p><div class="chart">{bars}</div></section>
<section><h2>Reconciled currency totals</h2><p>{escape(stale_note)} Amounts in each row's currency.</p><table><thead><tr><th>Currency</th><th>Transactions</th><th>Debits</th><th>Credits</th><th>Net</th></tr></thead><tbody>{table}</tbody></table></section>
<div class="bottom"><section><h2>Customer segment volume</h2><ul>{segs}</ul></section><section><h2>Quarantine reasons</h2><ul>{qs}</ul></section></div>
<footer>Generated from the published Gold tables and current run audit. Not real financial data. No cross-currency totals or real credit decisions.</footer></main></html>"""
    (out/"dashboard.html").write_text(html,encoding="utf-8")
