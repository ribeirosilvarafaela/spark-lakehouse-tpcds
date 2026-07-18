import json
import os
import subprocess
import unittest
from pathlib import Path


ROOT = Path(__file__).parents[1]
IMAGE = "spark-lakehouse-tpcds-airflow:local"


@unittest.skipUnless(os.getenv("RUN_DOCKER_TESTS") == "1", "set RUN_DOCKER_TESTS=1")
class RuntimeIntegrationTest(unittest.TestCase):
    def test_airflow_spark_and_dags_are_runnable(self):
        airflow = subprocess.run(
            ["docker", "run", "--rm", IMAGE, "airflow", "version"],
            check=True,
            capture_output=True,
            text=True,
        )
        self.assertEqual("2.10.5", airflow.stdout.strip())

        spark = subprocess.run(
            ["docker", "run", "--rm", "--entrypoint", "/opt/spark/bin/spark-submit", IMAGE, "--version"],
            check=True,
            capture_output=True,
            text=True,
        )
        self.assertIn("version 3.5.7", spark.stderr + spark.stdout)

        script = (
            "import json; from airflow.models import DagBag; "
            "b=DagBag('/opt/airflow/dags', include_examples=False); "
            "assert not b.import_errors, b.import_errors; print(json.dumps(sorted(b.dag_ids)))"
        )
        dags = subprocess.run(
            [
                "docker", "run", "--rm", "--entrypoint", "python",
                "-e", "PYTHONPATH=/opt/airflow/dags",
                "-v", f"{ROOT / 'airflow' / 'dags'}:/opt/airflow/dags:ro",
                IMAGE, "-c", script,
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        loaded = set(json.loads(dags.stdout.strip().splitlines()[-1]))
        self.assertEqual(
            {
                "tpcds_generate", "bronze_ingestion", "silver_transform", "gold_build",
                "data_quality", "iceberg_maintenance", "spark_benchmark",
            },
            loaded,
        )


if __name__ == "__main__":
    unittest.main()
