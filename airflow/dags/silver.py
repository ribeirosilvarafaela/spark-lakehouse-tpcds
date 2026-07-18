from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from common import DAG_DEFAULTS, spark_job

with DAG(
    "silver_transform",
    schedule=None,
    max_active_runs=1,
    tags=["silver"],
    **DAG_DEFAULTS,
) as dag:
    build_sales_enriched = spark_job(
        "build_sales_enriched",
        "silver.py",
        ["--batch-id", "{{ dag_run.conf.get('batch_id', ds_nodash) }}"],
    )
    build_sales_enriched >> TriggerDagRunOperator(
        task_id="trigger_gold",
        trigger_dag_id="gold_build",
        conf={"batch_id": "{{ dag_run.conf.get('batch_id', ds_nodash) }}"},
    )
