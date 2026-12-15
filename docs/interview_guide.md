# Interview guide

Use this as a study aid after running and reviewing the project. Present it as a personal, AI-assisted synthetic-data portfolio project; do not represent it as work completed for an employer.

## 60-second explanation

I explored a banking migration reference architecture with synthetic legacy transaction events. The local pipeline reconstructs the current state using versioned CDC, validates duplicate and late events, and checks independent currency-day control totals before publishing dimensional reporting tables. It uses Python and SQL locally, plus optional Spark/Delta, Airflow, Kafka and Snowflake migration examples. On the deterministic sample, 30,423 source event records produced 23,448 posted facts and matched 93 control groups. The published dashboard exposes run quality and currency-specific trends. I can demonstrate the local runner, replay, and a failure case; the cloud examples would need runtime integration validation.

## Questions to practice hands-on

- Why is version ordering more reliable than arrival time? Walk through the test that processes update version 2 before insert version 1.
- How is event-level deduplication different from file-level idempotency? Inspect event_registry and source_manifest.
- Why retain tombstones? Run the delete before insert test and inspect silver state.
- How are source totals independent of target totals? Read generate.py and reconcile.sql.
- Why does the gate compare count, debit and credit instead of only net? Opposing errors can net to zero.
- What happens if the control discrepancy is 500 cents? Use the failure drill and inspect reconciliation.csv.
- How do reporting facts preserve historical customer segments? Trace effective-from and exclusive effective-to in customer_history and fact join.
- How would you implement this with Delta Lake and Spark Structured Streaming? Explain checkpointed microbatches, global event registry, Delta MERGE, replay windows and controls. Distinguish the provided candidate batch template from a live streaming deployment.
- Why use separate currency totals? FX conversion requires a defined rate source, valuation timestamp and rounding policy.
- How would you scale to millions of events? Explain partitioning, source lag, incremental marts, distributed manifests, file maintenance and benchmark measurement rather than inventing throughput numbers.
