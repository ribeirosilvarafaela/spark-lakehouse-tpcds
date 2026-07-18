from airflow import DAG

from common import DAG_DEFAULTS, spark_job

with DAG(
    "iceberg_maintenance",
    schedule="0 3 * * 0",
    tags=["iceberg", "maintenance"],
    **DAG_DEFAULTS,
) as dag:
    spark_job(
        "compact_expire_vacuum",
        "maintenance.py",
        ["--retention-days", "{{ params.get('retention_days', 7) }}"],
    )
