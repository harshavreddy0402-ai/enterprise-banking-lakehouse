PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS account (
 account_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL, currency TEXT NOT NULL,
 account_type TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS customer_history (
 customer_sk INTEGER PRIMARY KEY, customer_id TEXT NOT NULL, effective_from TEXT NOT NULL,
 effective_to TEXT, segment TEXT NOT NULL, region TEXT NOT NULL,
 UNIQUE(customer_id,effective_from)
);
CREATE INDEX IF NOT EXISTS idx_customer_asof ON customer_history(customer_id,effective_from,effective_to);
CREATE TABLE IF NOT EXISTS source_manifest (
 batch_id TEXT PRIMARY KEY, sha256 TEXT NOT NULL, records INTEGER NOT NULL, committed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bronze_raw (
 batch_id TEXT NOT NULL, row_no INTEGER NOT NULL, raw_json TEXT NOT NULL,
 raw_sha256 TEXT NOT NULL, PRIMARY KEY(batch_id,row_no)
);
CREATE TABLE IF NOT EXISTS event_registry (
 event_id TEXT PRIMARY KEY, payload_sha256 TEXT NOT NULL, batch_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS silver_transaction (
 transaction_id TEXT PRIMARY KEY, source_version INTEGER NOT NULL, event_id TEXT NOT NULL,
 event_ts TEXT NOT NULL, deleted INTEGER NOT NULL CHECK(deleted IN(0,1)),
 txn_ts TEXT, account_id TEXT REFERENCES account(account_id), amount_cents INTEGER,
 currency TEXT, channel TEXT, status TEXT, state_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_silver_active ON silver_transaction(deleted,status,txn_ts,currency);
CREATE TABLE IF NOT EXISTS quarantine (
 batch_id TEXT NOT NULL, row_no INTEGER NOT NULL, event_id TEXT, reason TEXT NOT NULL,
 raw_json TEXT NOT NULL, PRIMARY KEY(batch_id,row_no)
);
CREATE TABLE IF NOT EXISTS batch_audit (
 batch_id TEXT PRIMARY KEY, raw_records INTEGER NOT NULL, applied INTEGER NOT NULL,
 duplicate INTEGER NOT NULL, stale INTEGER NOT NULL, quarantined INTEGER NOT NULL,
 committed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reconciliation (
 report_id TEXT NOT NULL, day TEXT NOT NULL, currency TEXT NOT NULL,
 source_count INTEGER, target_count INTEGER, source_debit INTEGER,target_debit INTEGER,
 source_credit INTEGER,target_credit INTEGER, result TEXT NOT NULL,
 PRIMARY KEY(report_id,day,currency)
);
CREATE TABLE IF NOT EXISTS pipeline_run (
 report_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT NOT NULL,
 result TEXT NOT NULL, metrics_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS gold_fact_transaction (
 transaction_id TEXT PRIMARY KEY, txn_day TEXT NOT NULL, account_id TEXT NOT NULL,
 customer_sk INTEGER NOT NULL, currency TEXT NOT NULL, channel TEXT NOT NULL,
 amount_cents INTEGER NOT NULL, FOREIGN KEY(customer_sk) REFERENCES customer_history(customer_sk)
);
CREATE INDEX IF NOT EXISTS idx_gold_day_currency ON gold_fact_transaction(txn_day,currency);
CREATE TABLE IF NOT EXISTS gold_daily_currency (
 txn_day TEXT NOT NULL,currency TEXT NOT NULL,txn_count INTEGER NOT NULL,
 debit_cents INTEGER NOT NULL,credit_cents INTEGER NOT NULL,net_cents INTEGER NOT NULL,
 PRIMARY KEY(txn_day,currency)
);
CREATE TABLE IF NOT EXISTS gold_channel_segment (
 currency TEXT NOT NULL,channel TEXT NOT NULL,segment TEXT NOT NULL,
 txn_count INTEGER NOT NULL,debit_cents INTEGER NOT NULL,credit_cents INTEGER NOT NULL,
 PRIMARY KEY(currency,channel,segment)
);
