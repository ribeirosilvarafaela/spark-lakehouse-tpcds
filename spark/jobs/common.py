"""Small shared surface for Spark jobs: session, Iceberg merge and metrics."""

from datetime import datetime, timezone
from time import monotonic

from pyspark.sql import DataFrame, SparkSession, functions as F


def spark_session(app_name: str) -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    for namespace in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{namespace}")
    return spark


def table_exists(spark: SparkSession, table: str) -> bool:
    try:
        spark.table(table).limit(0).collect()
        return True
    except Exception as exc:  # Spark does not expose one stable exception across patch versions.
        if "TABLE_OR_VIEW_NOT_FOUND" in str(exc) or "NoSuchTable" in type(exc).__name__:
            return False
        raise


def _add_new_columns(spark: SparkSession, table: str, frame: DataFrame) -> None:
    target_columns = set(spark.table(table).columns)
    additions = [f"`{field.name}` {field.dataType.simpleString()}" for field in frame.schema if field.name not in target_columns]
    if additions:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(additions)})")


def merge_upsert(
    spark: SparkSession,
    frame: DataFrame,
    table: str,
    keys: tuple[str, ...],
    partition: tuple[str, str | int] | None = None,
) -> None:
    if not table_exists(spark, table):
        writer = frame.writeTo(table).using("iceberg").tableProperty("format-version", "2")
        writer = writer.tableProperty("write.parquet.compression-codec", "zstd")
        if partition:
            transform, column = partition
            expression = F.bucket(32, column) if transform == "bucket" else getattr(F, transform)(column)
            writer = writer.partitionedBy(expression)
        writer.create()
        return

    _add_new_columns(spark, table, frame)
    frame.createOrReplaceTempView("incoming")
    columns = frame.columns
    condition = " AND ".join(f"target.`{key}` <=> source.`{key}`" for key in keys)
    updates = ", ".join(f"target.`{column}` = source.`{column}`" for column in columns if column not in keys)
    names = ", ".join(f"`{column}`" for column in columns)
    values = ", ".join(f"source.`{column}`" for column in columns)
    spark.sql(
        f"MERGE INTO {table} target USING incoming source ON {condition} "
        f"WHEN MATCHED THEN UPDATE SET {updates} "
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )


def append_records(spark: SparkSession, records: list[dict], table: str) -> None:
    frame = spark.createDataFrame(records)
    if table_exists(spark, table):
        frame.writeTo(table).append()
    else:
        frame.writeTo(table).using("iceberg").partitionedBy(F.days("recorded_at")).create()


class JobMetric:
    def __init__(self, spark: SparkSession, job: str, batch_id: str):
        self.spark, self.job, self.batch_id = spark, job, batch_id
        self.started_at = datetime.now(timezone.utc)
        self.started = monotonic()

    def finish(self, rows: int) -> None:
        append_records(
            self.spark,
            [{
                "job": self.job,
                "batch_id": self.batch_id,
                "status": "success",
                "rows": rows,
                "elapsed_seconds": round(monotonic() - self.started, 3),
                "recorded_at": self.started_at,
            }],
            "lakehouse.ops.pipeline_metrics",
        )
