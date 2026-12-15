"""Export contract-approved CDC from the local reference ledger for optional Spark migration.

Only accepted/stale event IDs whose normalized payload matches the registry are
eligible; duplicates and conflicting variants are excluded.
"""
import argparse
import json
from pathlib import Path
import shutil
from src.contracts import validate_event,digest
from src.pipeline import open_db


def prepare(db,source,destination):
    target=Path(destination);target.mkdir(parents=True,exist_ok=True)
    inbox=target/"inbox";inbox.mkdir(exist_ok=True)
    if any(inbox.iterdir()):
        raise ValueError("destination inbox must be empty")
    conn=open_db(db)
    count=0;seen=set()
    try:
        currencies=dict(conn.execute("SELECT account_id,currency FROM account"))
        registry=dict(conn.execute("SELECT event_id,payload_sha256 FROM event_registry"))
        cursor=conn.execute("SELECT raw_json FROM bronze_raw ORDER BY batch_id,row_no")
        with (inbox/"batch_approved.jsonl").open("w") as out:
            for (raw,) in cursor:
                try:
                    event=validate_event(json.loads(raw),currencies)
                except (ValueError,TypeError,KeyError):
                    continue
                key=event["event_id"]
                if key not in seen and registry.get(key)==digest(event):
                    out.write(json.dumps(event,sort_keys=True)+"\n")
                    seen.add(key);count+=1
    finally:
        conn.close()
    shutil.copyfile(Path(source)/"accounts.csv",target/"accounts.csv")
    shutil.copyfile(Path(source)/"customers.csv",target/"customers.csv")
    shutil.copyfile(Path(source)/"legacy_controls.csv",target/"legacy_controls.csv")
    return count

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--db",default="work/lakehouse.sqlite");p.add_argument("--source",default="work/source");p.add_argument("--destination",default="work/spark_input")
    a=p.parse_args();print("Approved events:",prepare(a.db,a.source,a.destination))
