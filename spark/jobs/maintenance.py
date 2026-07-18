import argparse
from datetime import datetime, timedelta, timezone

from common import JobMetric, spark_session, table_exists

TABLES = (
    "bronze.store_sales",
    "silver.sales_enriched",
    "gold.daily_store_sales",
    "gold.customer_value",
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--retention-days", type=int, default=7)
    parser.add_argument("--evolve-partition", action="store_true")
    args = parser.parse_args()
    if args.retention_days < 3:
        parser.error("retention-days must be at least 3 to protect in-flight files")
    spark = spark_session("iceberg_maintenance")
    metric = JobMetric(spark, "maintenance", "scheduled")

    if args.evolve_partition:
        evolved = spark.sql("SHOW TBLPROPERTIES lakehouse.silver.sales_enriched").where("key = 'portfolio.partition-evolution'").count()
        if not evolved:
            spark.sql("ALTER TABLE lakehouse.silver.sales_enriched ADD PARTITION FIELD months(sold_date)")
            spark.sql("ALTER TABLE lakehouse.silver.sales_enriched SET TBLPROPERTIES ('portfolio.partition-evolution'='months')")

    cutoff = (datetime.now(timezone.utc) - timedelta(days=args.retention_days)).strftime("%Y-%m-%d %H:%M:%S")
    existing_tables = [table for table in TABLES if table_exists(spark, f"lakehouse.{table}")]
    for table in existing_tables:
        spark.sql(f"CALL lakehouse.system.rewrite_data_files(table => '{table}', options => map('target-file-size-bytes','536870912'))")
        spark.sql(f"CALL lakehouse.system.expire_snapshots(table => '{table}', older_than => TIMESTAMP '{cutoff}', retain_last => 2)")
        spark.sql(f"CALL lakehouse.system.remove_orphan_files(table => '{table}', older_than => TIMESTAMP '{cutoff}')")
    metric.finish(len(existing_tables))
    spark.stop()


if __name__ == "__main__":
    main()

