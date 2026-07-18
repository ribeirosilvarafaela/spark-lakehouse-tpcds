from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from common import DAG_DEFAULTS, spark_job

with DAG(
    "bronze_ingestion",
    schedule=None,
    max_active_runs=1,
    tags=["bronze"],
    **DAG_DEFAULTS,
) as dag:
    merge_bronze = spark_job(
        "merge_bronze",
        "bronze.py",
        ["--batch-id", "{{ dag_run.conf.get('batch_id', ds_nodash) }}"],
    )
    merge_bronze >> TriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="silver_transform",
        conf={"batch_id": "{{ dag_run.conf.get('batch_id', ds_nodash) }}"},
    )
