"""Deterministic CDC fixture. No personal or production data is used."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random


def csv_write(path, rows, fields):
    with Path(path).open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def iso(dt):
    return dt.isoformat().replace("+00:00", "Z")


def generate(output, transactions=25000, seed=42, batches=7, mismatch=False):
    if transactions < 20 or batches < 2:
        raise ValueError("minimum 20 transactions and 2 batches")
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    inbox = output / "inbox"
    inbox.mkdir(exist_ok=True)
    for old in inbox.glob("batch_*.jsonl"):
        old.unlink()
    rng = random.Random(seed)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    customers = []
    for i in range(1, 501):
        cid = f"C{i:04}"
        segment = rng.choice(["RETAIL", "SMALL_BUSINESS", "PREMIUM"])
        region = rng.choice(["SOUTH", "WEST", "NORTHEAST", "MIDWEST"])
        customers.append(dict(customer_id=cid, effective_from="2025-01-01", segment=segment, region=region))
        if i % 5 == 0:
            customers.append(dict(customer_id=cid, effective_from="2026-01-15",
                                  segment="PREMIUM" if segment != "PREMIUM" else "RETAIL", region=region))
    accounts = []
    for i in range(1, 1501):
        accounts.append(dict(account_id=f"A{i:05}", customer_id=f"C{((i-1)%500)+1:04}",
                             currency=rng.choices(["USD","EUR","GBP"], [8,1,1])[0],
                             account_type=rng.choice(["CHECKING", "SAVINGS", "BUSINESS"])))
    csv_write(output / "customers.csv", customers, ["customer_id","effective_from","segment","region"])
    csv_write(output / "accounts.csv", accounts, ["account_id","customer_id","currency","account_type"])
    partitions = [[] for _ in range(batches)]
    final = {}
    for i in range(transactions):
        tid = f"T{i+1:08}"
        acc = rng.choice(accounts)
        txn_time = start + timedelta(seconds=rng.randrange(31*86400))
        day_batch = min(batches-1, (txn_time.day-1)*batches//31)
        amount = rng.randint(100,500000) * rng.choice([-1,-1,1])
        first = dict(event_id=f"E{i+1:08}-1", transaction_id=tid, op="I", version=1,
                     event_ts=iso(txn_time+timedelta(seconds=5)), txn_ts=iso(txn_time),
                     account_id=acc["account_id"], amount_cents=amount, currency=acc["currency"],
                     channel=rng.choice(["CARD","ACH","WIRE","ATM","BRANCH"]),
                     status=rng.choices(["POSTED","PENDING","REVERSED"],[94,4,2])[0])
        partitions[day_batch].append(first)
        final[tid] = first
        if i % 11 == 0:  # transport duplicates
            partitions[day_batch].append(first.copy())
        if i % 13 == 0:
            update = dict(first, event_id=f"E{i+1:08}-2", op="U", version=2,
                          event_ts=iso(txn_time+timedelta(days=1)), amount_cents=amount+1 if amount > 0 else amount-1,
                          status="POSTED")
            partitions[min(batches-1,day_batch+1)].append(update)
            final[tid] = update
            if i % 26 == 0:  # different event ID but same older version (late replay)
                partitions[-1].append(dict(first,event_id=f"E{i+1:08}-late"))
        if i % 101 == 0:  # tombstones
            delete = dict(event_id=f"E{i+1:08}-3", transaction_id=tid, op="D",version=3,
                          event_ts=iso(txn_time+timedelta(days=2)))
            partitions[-1].append(delete)
            final.pop(tid, None)
    # Invalid events, independently excluded from source record set.
    for i in range(15):
        partitions[i%batches].append({"event_id":f"BAD{i}","transaction_id":f"BAD-T{i}","op":"I","version":1})
    # Duplicate event-ID with a different payload is quarantine-worthy.
    sample_event = partitions[0][0].copy()
    sample_event["amount_cents"] += 12
    partitions[-1].append(sample_event)
    for b, records in enumerate(partitions):
        rng.shuffle(records)
        with (inbox/f"batch_{b+1:02}.jsonl").open("w",encoding="utf-8") as f:
            for row in records:
                f.write(json.dumps(row,sort_keys=True)+"\n")
    # Independent legacy control totals derived from final source state, not pipeline output.
    totals = {}
    for row in final.values():
        if row["status"] != "POSTED":
            continue
        key = (row["txn_ts"][:10],row["currency"])
        agg = totals.setdefault(key, [0,0,0])
        agg[0] += 1
        agg[1] += -min(0,row["amount_cents"])
        agg[2] += max(0,row["amount_cents"])
    control = [dict(day=k[0],currency=k[1],txn_count=v[0],debit_cents=v[1],credit_cents=v[2])
               for k,v in sorted(totals.items())]
    if mismatch:
        control[0]["debit_cents"] += 500
    csv_write(output/"legacy_controls.csv",control,["day","currency","txn_count","debit_cents","credit_cents"])
    summary = {"seed":seed,"source_transactions":transactions,"customers":500,"customer_versions":len(customers),
               "accounts":len(accounts),"batches":batches,"events":sum(map(len,partitions)),
               "expected_active_transactions":len(final),"expected_posted_transactions":sum(r["status"]=="POSTED" for r in final.values()),
               "expected_control_groups":len(control),"injected_control_mismatch":mismatch}
    (output/"fixture_manifest.json").write_text(json.dumps(summary,indent=2)+"\n")
    return summary


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",default="work/source")
    parser.add_argument("--transactions",type=int,default=25000)
    parser.add_argument("--seed",type=int,default=42)
    parser.add_argument("--batches",type=int,default=7)
    parser.add_argument("--inject-mismatch",action="store_true")
    args=parser.parse_args()
    print(json.dumps(generate(args.output,args.transactions,args.seed,args.batches,args.inject_mismatch),indent=2))
