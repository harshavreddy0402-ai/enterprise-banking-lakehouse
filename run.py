"""One-command local workflow or manual ingest/replay."""
import argparse
import json
from pathlib import Path
from src.generate import generate
from src.pipeline import pipeline
from src.reporting import export


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--source",default="work/source")
    parser.add_argument("--database",default="work/lakehouse.sqlite")
    parser.add_argument("--output",default="work/reports")
    parser.add_argument("--generate",action="store_true")
    parser.add_argument("--transactions",type=int,default=25000)
    parser.add_argument("--seed",type=int,default=42)
    parser.add_argument("--inject-mismatch",action="store_true")
    parser.add_argument("--max-quarantine-rate",type=float,default=0.01)
    args=parser.parse_args()
    if args.generate:
        generate(args.source,args.transactions,args.seed,mismatch=args.inject_mismatch)
    metrics=pipeline(args.source,args.database,args.max_quarantine_rate)
    export(args.database,metrics,args.output)
    print(json.dumps(metrics,indent=2))
    return 0 if metrics["result"]=="PUBLISHED" else 2

if __name__=="__main__":
    raise SystemExit(main())
