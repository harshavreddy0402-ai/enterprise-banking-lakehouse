# Optional Azure/AWS/Databricks migration

The local reference workflow is fully runnable and verified without a cloud account. Cloud examples are source code only; no cloud credentials, resources, billing, or account access were used.

## Cloud architecture choice

| Component | Azure option | AWS option |
|---|---|---|
| Immutable input | ADLS Gen2 container | S3 bucket with versioning |
| Compute | Azure Databricks jobs | Databricks on AWS or managed Spark |
| Silver/Gold | Delta Lake tables | Delta Lake tables |
| Orchestration | Airflow or Databricks workflows | Airflow or Databricks workflows |
| Reporting | Power BI or Tableau | Snowflake reporting integration, Tableau/Power BI |
| Secrets | Managed identity and Key Vault | IAM role and Secrets Manager |

Use separate dev/prod identities and storage paths; do not hardcode keys or upload real financial data. Adapt URI paths (abfss:// or s3://) according to the authorized platform. Review data residency, encryption, access controls and retention with the relevant organization.

## Spark and Delta candidate

1. Generate and execute the local reference. Run `python -m cloud.prepare_spark_source --destination work/spark_input` to export vetted events; the exporter verifies each normalized payload against the event registry and removes duplicate IDs.
2. Stage these generated files to authorized cloud object storage. Use a Delta-enabled Spark environment compatible with its runtime.
3. Run `spark-submit cloud/spark_delta_job.py --source PATH --target PATH` using a new development target.
4. Inspect candidate silver state, reject candidates and candidate controls. Compare them independently against legacy_controls.csv before switching consumers.
5. The template demonstrates SQL/DataFrame expressions, a version-ordered window, Delta MERGE and conflict rejection; it is not a cross-batch event registry replacement, production ingestion service, or full Gold publication implementation. Add a durable distributed global registry, checkpoints, strict raw type validation and atomic multi-table publish design for production.

The original fixture has intentional event-ID collision and malformed input. Do not pass it directly to the candidate Spark job: the local approval exporter is the contract boundary. The cluster integration was not executed here.

## Airflow

Mount the repository at BANKING_PROJECT_DIR, set BANKING_SOURCE_DIR, BANKING_STATE_DB and BANKING_REPORT_DIR to authorized persistent paths, and add orchestration/banking_lakehouse_dag.py to your DAG directory. Airflow 2.x with compatible dependencies is required. Trigger once after complete source and control extracts arrive. Single-active-run protects the local DB from concurrent DAG executions. Production distributed state needs a replacement of the SQLite reference engine.

## Kafka

For learning, replay synthetic CDC to your own authorized Kafka topic with cloud/kafka_replay.py. Transactions are keyed by transaction_id. Acks protect delivery; retries do not establish exactly-once semantics. Implement a checkpointed consumer and independent batch/offset manifest before connecting a live stream. There is no live broker connection in the verified local workflow.

## Snowflake and BI

Load the generated daily CSV into a controlled development schema using your organization's approved stage and identity. Run cloud/snowflake_reporting.sql after the load, validate date/currency grain uniqueness, and query the view. In Power BI/Tableau import daily_currency.csv and channel_segment.csv as separate facts; use date, currency, channel and segment dimensions and avoid joining different fact grains directly. Ensure totals are filtered by currency. No live Snowflake session or proprietary BI workbook was created.
