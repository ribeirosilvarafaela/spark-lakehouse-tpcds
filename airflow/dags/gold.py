from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from common import DAG_DEFAULTS, spark_job

with DAG(
    "gold_build",
    schedule=None,
    max_active_runs=1,
    tags=["gold"],
    **DAG_DEFAULTS,
) as dag:
    build_analytics = spark_job(
        "build_analytics",
        "gold.py",
        ["--batch-id", "{{ dag_run.conf.get('batch_id', ds_nodash) }}"],
    )
    build_analytics >> TriggerDagRunOperator(
        task_id="trigger_quality",
        trigger_dag_id="data_quality",
        conf={"batch_id": "{{ dag_run.conf.get('batch_id', ds_nodash) }}"},
    )
