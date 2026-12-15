"""Airflow 2.x example: deploy only with the project mounted on every worker.

Generation is intentionally not scheduled in this DAG. The source team delivers
complete immutable source files and legacy controls before the DAG is triggered.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import os
import sys
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

PROJECT=Path(os.environ.get("BANKING_PROJECT_DIR",str(Path(__file__).resolve().parents[1])))
sys.path.insert(0,str(PROJECT))
from src.pipeline import pipeline
from src.reporting import export

@dag(dag_id="banking_lakehouse",schedule=None,start_date=datetime(2026,1,1,tzinfo=timezone.utc),
     catchup=False,max_active_runs=1,default_args={"retries":1,"retry_delay":timedelta(minutes=3)},
     tags=["portfolio","banking","cdc"])
def banking_lakehouse():
    @task
    def process_and_publish():
        source=Path(os.environ["BANKING_SOURCE_DIR"])
        db=Path(os.environ["BANKING_STATE_DB"])
        report_dir=Path(os.environ["BANKING_REPORT_DIR"])
        result=pipeline(source,db)
        export(db,result,report_dir)
        if result["result"]!="PUBLISHED":
            raise AirflowFailException("Publication blocked. Review run summary and reconciliation report.")
        return {"report_id":result["report_id"],"posted_transactions":result["published_posted_transactions"],
                "reconciliation_mismatches":result["reconciliation_mismatches"]}
    process_and_publish()

banking_lakehouse()
