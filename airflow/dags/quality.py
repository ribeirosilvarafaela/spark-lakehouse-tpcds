from airflow import DAG

from common import DAG_DEFAULTS, spark_job

with DAG(
    "data_quality",
    schedule=None,
    max_active_runs=1,
    tags=["quality"],
    **DAG_DEFAULTS,
) as dag:
    spark_job(
        "run_quality_checks",
        "quality.py",
        ["--batch-id", "{{ dag_run.conf.get('batch_id', ds_nodash) }}"],
    )
