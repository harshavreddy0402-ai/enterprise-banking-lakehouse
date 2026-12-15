"""Optional Spark/Delta implementation of versioned state; requires a Delta-enabled Spark cluster.

This is a migration template, not the authoritative local publish/reconciliation engine.
Run against a generated source snapshot in a fresh, authorized development location.
The input must already pass the Bronze contract/reconciliation controls.
"""
import argparse
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F, Window, types as T

SCHEMA = T.StructType([
    T.StructField("event_id",T.StringType()),T.StructField("transaction_id",T.StringType()),
    T.StructField("op",T.StringType()),T.StructField("version",T.LongType()),
    T.StructField("event_ts",T.StringType()),T.StructField("txn_ts",T.StringType()),
    T.StructField("account_id",T.StringType()),T.StructField("amount_cents",T.LongType()),
    T.StructField("currency",T.StringType()),T.StructField("channel",T.StringType()),T.StructField("status",T.StringType())
])


def spark_session():
    return (SparkSession.builder.appName("BankingDeltaMigration")
            .config("spark.sql.session.timeZone","UTC").getOrCreate())


def transform(spark,source,target):
    bronze = spark.read.schema(SCHEMA).json(source.rstrip("/")+"/inbox/*.jsonl")
    accounts = (spark.read.option("header",True).csv(source.rstrip("/")+"/accounts.csv")
                .select("account_id",F.col("currency").alias("account_currency")))
    enriched = bronze.join(accounts,"account_id","left")
    base = (F.col("event_id").isNotNull() & F.col("transaction_id").isNotNull() &
            (F.col("version")>0) & F.col("op").isin("I","U","D") &
            F.to_timestamp("event_ts").isNotNull())
    live = (F.col("account_currency").isNotNull() & (F.col("currency")==F.col("account_currency")) &
            F.col("amount_cents").isNotNull() & (F.abs("amount_cents")>0) &
            (F.abs("amount_cents")<=10**10) & F.col("channel").isin("CARD","ACH","WIRE","ATM","BRANCH") &
            F.col("status").isin("POSTED","PENDING","REVERSED") & F.to_timestamp("txn_ts").isNotNull())
    valid = F.coalesce(base & ((F.col("op")=="D")|live),F.lit(False))
    # Write reject candidates separately. For event-ID collisions, block merge instead
    # of silently deciding which candidate is correct in a distributed batch.
    content_fields=[f.name for f in SCHEMA.fields]
    clean = enriched.filter(valid).select(*content_fields).withColumn(
        "payload_sha",F.sha2(F.to_json(F.struct(*[F.col(c) for c in content_fields])),256))
    conflicts=clean.groupBy("event_id").agg(F.countDistinct("payload_sha").alias("variants")).filter("variants>1")
    if conflicts.limit(1).count():
        raise ValueError("Conflicting event IDs. Review quarantine before continuing Delta migration.")
    clean=clean.dropDuplicates(["event_id"])
    # Same transaction version cannot carry two differing business states.
    state_fields=[c for c in content_fields if c not in {"event_ts","event_id"}]
    clean=clean.withColumn("state_sha",F.sha2(F.to_json(F.struct(*[F.col(c) for c in state_fields])),256))
    if clean.groupBy("transaction_id","version").agg(F.countDistinct("state_sha").alias("variants")).filter("variants>1").limit(1).count():
        raise ValueError("Conflicting transaction versions")
    newest=Window.partitionBy("transaction_id").orderBy(F.col("version").desc(),F.col("event_id").asc())
    candidate=(clean.withColumn("rn",F.row_number().over(newest)).filter("rn=1").drop("rn","payload_sha")
               .withColumn("deleted",F.col("op")=="D"))
    path=target.rstrip("/")+"/silver_transactions"
    if DeltaTable.isDeltaTable(spark,path):
        old=DeltaTable.forPath(spark,path)
        conflict=(candidate.alias("s").join(old.toDF().alias("t"),"transaction_id")
                  .where("s.version=t.version AND s.state_sha<>t.state_sha"))
        if conflict.limit(1).count():
            raise ValueError("Incoming version conflicts with existing Delta state")
        (old.alias("t").merge(candidate.alias("s"),"t.transaction_id=s.transaction_id")
         .whenMatchedUpdateAll(condition="s.version>t.version")
         .whenNotMatchedInsertAll().execute())
    else:
        candidate.write.format("delta").mode("errorifexists").save(path)
    enriched.filter(~valid).write.format("delta").mode("overwrite").save(target.rstrip("/")+"/reject_candidates")
    active=spark.read.format("delta").load(path).filter("deleted=false AND status='POSTED'")
    controls=(active.withColumn("day",F.to_date("txn_ts")).groupBy("day","currency")
              .agg(F.count("*").alias("txn_count"),
                   F.sum(F.when(F.col("amount_cents")<0,-F.col("amount_cents")).otherwise(0)).alias("debit_cents"),
                   F.sum(F.when(F.col("amount_cents")>0,F.col("amount_cents")).otherwise(0)).alias("credit_cents")))
    controls.write.format("delta").mode("overwrite").save(target.rstrip("/")+"/candidate_controls")
    # Candidate outputs intentionally not published as Gold until legacy reconciliation.


if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--source",required=True);p.add_argument("--target",required=True)
    args=p.parse_args();transform(spark_session(),args.source,args.target)
