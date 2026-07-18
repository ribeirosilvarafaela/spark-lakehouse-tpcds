from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

from common import DAG_DEFAULTS

with DAG(
    "tpcds_generate",
    schedule=None,
    max_active_runs=1,
    params={"scale_factor": 1, "batch_count": 4},
    tags=["tpcds", "raw"],
    **DAG_DEFAULTS,
) as dag:
    generate = DockerOperator(
        task_id="generate_raw_batch",
        image="spark-lakehouse-tpcds-generator:local",
        command=[
            "--scale",
            "{{ params.scale_factor }}",
            "--batch-id",
            "{{ ds_nodash }}",
            "--batch-count",
            "{{ params.batch_count }}",
            "--batch-index",
            "{{ macros.datetime.strptime(ds, '%Y-%m-%d').toordinal() % params.batch_count }}",
        ],
        mounts=[Mount(source="spark_lakehouse_data", target="/data", type="volume")],
        mount_tmp_dir=False,
        auto_remove="success",
    )
    generate >> TriggerDagRunOperator(
        task_id="trigger_bronze",
        trigger_dag_id="bronze_ingestion",
        conf={"batch_id": "{{ ds_nodash }}"},
    )
