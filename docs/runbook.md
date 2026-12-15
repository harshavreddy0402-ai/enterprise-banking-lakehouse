# Operations runbook

## Local run and controls

1. Run `python -m unittest discover -v`.
2. Generate and process `python run.py --generate --transactions 25000`.
3. Check the JSON returned: result PUBLISHED, zero reconciliation mismatches, zero failed quality checks.
4. Inspect `work/reports/reconciliation.csv` for the 93 group-level matches and `batch_audit.csv` for exhaustive record counts.
5. Run `python run.py` to simulate transport replay. batches_new should be 0, audit counts unchanged.
6. View `work/reports/dashboard.html` and verify the same posted facts and control results.

## Incident playbook

- **Gate blocked:** preserve last published Gold, inspect mismatch rows, compare source batch and legacy controls, investigate version, source-account mapping and missing files. Do not change controls to force a match.
- **Unexpected event-ID collision:** retain both Bronze evidence and registry hash. Escalate to source owner. Corrected version or event identifier must be delivered through a new immutable batch.
- **Schema change:** version contracts and run a new-state rebuild. Validate data mappings and re-reconcile before cutover.
- **Batch checksum changed:** reestablish the genuine file from the source. Keep old evidence; do not silently replace immutable data.
- **Quarantine surge:** inspect reason distribution. Correct source mapping first, then replay properly versioned events.
- **Crash between stages:** each batch commits raw, registry, Silver and audit together; retry from unchanged manifest. A Gold rebuild uses one atomic transaction.
- **Dimension change:** reference runner rejects changed dimension snapshot against an existing DB. Use a clean versioned DB, full control checks, then switch downstream readers.

## Deployment checklist

Confirm complete manifest and controls, source data ownership and authorized development paths; no personal account data; isolated secrets and scoped cloud roles; set Airflow task concurrency to one; ensure all workers can access state and inputs; monitor batch accounting, source-to-target delta, row conservation and quarantine rate. Record provenance, run IDs and rollback instructions. Do not run this as a production financial system without independent risk, security and integration reviews.

## What to discuss in an interview

Demonstrate the success run, replay run and intentional failure. Explain the difference between source ordering and processing order, how tombstones work, why a reconciliation gate checks both counts and amounts, and what remains to migrate to a distributed transactional platform. 
