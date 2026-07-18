import ast
import unittest
from pathlib import Path

ROOT = Path(__file__).parents[1]


class ProjectSmokeTest(unittest.TestCase):
    def test_all_python_is_valid(self):
        for path in ROOT.rglob("*.py"):
            ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    def test_required_dags_and_jobs_exist(self):
        dags = {path.stem for path in (ROOT / "airflow" / "dags").glob("*.py")}
        jobs = {path.stem for path in (ROOT / "spark" / "jobs").glob("*.py")}
        self.assertTrue({"generate", "bronze", "silver", "gold", "maintenance", "quality", "benchmark"} <= dags)
        self.assertTrue({"bronze", "silver", "gold", "maintenance", "quality", "benchmark"} <= jobs)

    def test_iceberg_and_performance_configuration(self):
        config = (ROOT / "configs" / "spark-defaults.conf").read_text(encoding="utf-8")
        for required in ("IcebergSparkSessionExtensions", "S3FileIO", "adaptive.enabled", "zstd"):
            self.assertIn(required, config)

    def test_warehouse_root_is_absolute_for_namespace_listing(self):
        config = (ROOT / "configs" / "spark-defaults.conf").read_text(encoding="utf-8")
        self.assertIn("s3a://warehouse/.", config)

    def test_spark_images_include_s3a_runtime(self):
        dockerfiles = (
            (ROOT / "infra" / image / "Dockerfile").read_text(encoding="utf-8")
            for image in ("airflow", "spark")
        )
        config = (ROOT / "configs" / "spark-defaults.conf").read_text(encoding="utf-8")
        self.assertTrue(
            "s3a://warehouse" in config
            and all(
                "hadoop-aws-${HADOOP_VERSION}.jar" in dockerfile
                and "aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" in dockerfile
                for dockerfile in dockerfiles
            )
        )

    def test_airflow_python_matches_spark(self):
        dockerfile = (ROOT / "infra" / "airflow" / "Dockerfile").read_text(encoding="utf-8")
        self.assertTrue(
            "apache/airflow:2.10.5-python3.10" in dockerfile
            and "constraints-3.10.txt" in dockerfile
        )

    def test_airflow_spark_connection_preserves_master_scheme(self):
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn('"host":"spark://spark-master"', compose)

    def test_pipeline_propagates_batch_id(self):
        for name in ("bronze", "silver", "gold", "quality"):
            source = (ROOT / "airflow" / "dags" / f"{name}.py").read_text(encoding="utf-8")
            self.assertIn("dag_run.conf.get('batch_id'", source)

    def test_bronze_merge_source_is_deterministic(self):
        source = (ROOT / "spark" / "jobs" / "bronze.py").read_text(encoding="utf-8")
        self.assertNotIn("input_file_name()", source)

    def test_silver_uses_bounded_write_partitions(self):
        source = (ROOT / "spark" / "jobs" / "silver.py").read_text(encoding="utf-8")
        self.assertIn('(\"months\", \"sold_date\")', source)


if __name__ == "__main__":
    unittest.main()
