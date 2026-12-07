from datetime import datetime, timedelta
from airflow import DAG
from cloudera.awc.airflow.operators.cde import CdeTriggerRunOperator

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="trigger_basic_cde_spark_job",
    default_args=default_args,
    description="Triggers a basic PySpark job in CDE",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # Manual trigger; change to "@daily" or a cron expression to schedule
    catchup=False,
    tags=["cde", "spark"],
) as dag:

    run_cde_job = CdeTriggerRunOperator(
        task_id="run_cde_job",
        job_name="testcwo-cde",
        cde_conn_id="cde_onsdemo_cde_job_management",
        # Optional: specify a compute cluster if needed
        # compute_id="<CDE compute ID>",
    )

    run_cde_job
