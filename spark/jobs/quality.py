import argparse
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common import append_records, spark_session


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    spark = spark_session("data_quality")
    sales = spark.table("lakehouse.silver.sales_enriched")
    gold = spark.table("lakehouse.gold.daily_store_sales")
    checks = [
        ("silver_has_rows", sales.limit(1).count(), 1, "gte"),
        ("gold_has_rows", gold.limit(1).count(), 1, "gte"),
        ("sales_pk_not_null", sales.where("ticket_number IS NULL OR item_sk IS NULL").count(), 0, "eq"),
        ("sales_pk_unique", sales.groupBy("ticket_number", "item_sk").count().where("count > 1").count(), 0, "eq"),
        ("quantity_non_negative", sales.where(F.col("quantity") < 0).count(), 0, "eq"),
        ("item_fk_resolved", sales.where(F.col("i_item_id").isNull()).count(), 0, "eq"),
        ("batch_reached_silver", sales.where(F.col("_batch_id") == args.batch_id).limit(1).count(), 1, "gte"),
    ]
    now = datetime.now(timezone.utc)
    records = [{
        "check_name": name,
        "batch_id": args.batch_id,
        "observed": observed,
        "expected": expected,
        "operator": operator,
        "passed": observed == expected if operator == "eq" else observed >= expected,
        "recorded_at": now,
    } for name, observed, expected, operator in checks]
    append_records(spark, records, "lakehouse.ops.data_quality_results")
    failures = [record["check_name"] for record in records if not record["passed"]]
    if failures:
        raise RuntimeError(f"Data quality failed: {', '.join(failures)}")
    spark.stop()


if __name__ == "__main__":
    main()

