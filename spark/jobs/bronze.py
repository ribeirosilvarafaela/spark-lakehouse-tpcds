import argparse

from pyspark.sql import functions as F

from common import JobMetric, merge_upsert, spark_session

TABLES = {
    "store_sales": (("ss_ticket_number", "ss_item_sk"), ("bucket", "ss_ticket_number")),
    "date_dim": (("d_date_sk",), None),
    "item": (("i_item_sk",), None),
    "customer": (("c_customer_sk",), None),
    "customer_address": (("ca_address_sk",), None),
    "store": (("s_store_sk",), None),
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    spark = spark_session("bronze_incremental")
    metric = JobMetric(spark, "bronze", args.batch_id)
    total = 0
    for name, (keys, partition) in TABLES.items():
        path = f"/data/raw/tpcds/batch_id={args.batch_id}/{name}.parquet"
        frame = (
            spark.read.parquet(path)
            .withColumn("_batch_id", F.lit(args.batch_id))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(path))
        )
        rows = frame.count()
        merge_upsert(spark, frame, f"lakehouse.bronze.{name}", keys, partition)
        total += rows
    metric.finish(total)
    spark.stop()


if __name__ == "__main__":
    main()
