# Data dictionary and reporting grain

## Synthetic source contracts

| Field | Type | Meaning |
|---|---|---|
| event_id | string | Stable transport identity, compared via payload hash |
| transaction_id | string | Natural key for state |
| op | I/U/D | Insert, update, tombstone |
| version | positive integer | Source ordering per transaction |
| event_ts | ISO UTC | Event observation timestamp |
| txn_ts | ISO UTC | Business transaction timestamp, absent on delete |
| account_id | string | Must reference account snapshot |
| amount_cents | signed integer | Debit negative; credit positive, nonzero |
| currency | USD/EUR/GBP | Must equal account currency |
| channel | CARD/ACH/WIRE/ATM/BRANCH | Originating channel |
| status | POSTED/PENDING/REVERSED | Only POSTED, nondeleted rows reach Gold |

Account snapshot: account_id primary key; customer_id, account_type, currency.
Customer snapshot: customer_id and effective_from composite natural key; segment and region.
Customer history uses exclusive effective_to derived from the next effective_from and stable generated customer_sk.
Legacy controls: day, currency, transaction count, positive debit cents, positive credit cents.

## Tables

| Table | Grain / key | Purpose |
|---|---|---|
| source_manifest | batch_id | Hash, raw count, committed time |
| bronze_raw | batch_id, row_no | Exact raw payload and row checksum |
| event_registry | event_id | Accepted hash and first batch |
| silver_transaction | transaction_id | Latest state or tombstone |
| quarantine | batch_id, row_no | Rejected raw line and reason |
| batch_audit | batch_id | Exhaustive classification counts |
| account | account_id | Static account dimension |
| customer_history | customer_sk | SCD2 business attributes |
| reconciliation | report_id, day, currency | Legacy vs target exact control result |
| pipeline_run | report_id | Outcome and metrics |
| gold_fact_transaction | transaction_id | Published posted transaction and historical customer key |
| gold_daily_currency | txn_day, currency | Daily control-compatible measures |
| gold_channel_segment | currency, channel, segment | Posted volume and flows |

## KPI definitions

- Posted count: distinct published transaction fact rows.
- Debits: positive magnitude of negative amount_cents.
- Credits: positive amount_cents.
- Net flow: credits minus debits per currency.
- Quarantine rate: quarantined raw records / all Bronze records.
- Reconciliation mismatches: number of currency-day groups where count, debit or credit differ; missing keys also count.
- Trailing 7 observed days: rolling number of posted transactions over seven observed date rows, not necessarily seven calendar days for sparse datasets.

Customer segment reflects transaction date, not current segment. The sample monthly data spans January 2026 and contains no FX valuation or monetary cross-currency rollup.
