from datetime import datetime, timedelta, timezone

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

DAG_DEFAULTS = {
    "default_args": {
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=2),
    },
    "start_date": datetime(2025, 1, 1, tzinfo=timezone.utc),
    "catchup": False,
}


def spark_job(task_id: str, application: str, arguments: list[str]) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"/opt/spark/jobs/{application}",
        application_args=arguments,
        conn_id="spark_default",
        conf={
            "spark.executor.cores": "2",
            "spark.executor.memory": "2g",
            "spark.driver.memory": "1g",
        },
        verbose=True,
    )
