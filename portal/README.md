# Meridian Banking Lakehouse — interactive portal

Run from the repository root:

```bash
python3 run.py --generate --transactions 25000  # only if work/lakehouse.sqlite does not exist
python3 -m portal.app
```

Open http://127.0.0.1:8765 in your browser. Keep the terminal running. Stop the server with Ctrl+C.

## Application pages

- Overview: interactive currency, channel, segment and date filters; transaction and currency-level reporting.
- Transactions: searchable and paginated Gold ledger, Silver record drill-down and filtered CSV export.
- Customers: synthetic customer directory and SCD2 history, with associated accounts.
- Accounts: filter by currency and drill into account transactions.
- Reconciliation: select a recorded run and compare count/debit/credit controls by currency and date.
- Data quality: quality gates, quarantine totals, reason breakdowns and raw event inspection.
- Pipeline monitor: Bronze/Silver/Gold row counts, immutable batch hashes and run history.
- Architecture: data flow, schema and local/cloud implementation boundaries.

All pages read the actual locally generated SQLite lakehouse. The portal binds only to localhost and is read-only; it is a portfolio demonstration, not a public banking service. No additional packages, logins, or external APIs are required.

Run tests: `python3 -m unittest discover -v`. For a different database or port, use `python3 -m portal.app --database work/failing.sqlite --port 8766`. If a run is blocked, the reconciliation view describes the latest run; Gold represents the prior successful publication, if one exists.
