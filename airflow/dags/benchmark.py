
from airflow import DAG

from common import DAG_DEFAULTS, spark_job

with DAG(
    "spark_benchmark",
    schedule=None,
    tags=["spark", "benchmark"],
    **DAG_DEFAULTS,
) as dag:
    spark_job("compare_optimizations", "benchmark.py", ["--batch-id", "{{ ds_nodash }}"])
