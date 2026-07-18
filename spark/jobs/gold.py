import argparse

from pyspark.sql import functions as F

from common import JobMetric, merge_upsert, spark_session


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    spark = spark_session("gold_analytics")
    metric = JobMetric(spark, "gold", args.batch_id)
    sales = spark.table("lakehouse.silver.sales_enriched")

    daily = sales.groupBy("sold_date", "store_sk", "s_store_name", "s_state", "i_category").agg(
        F.countDistinct("ticket_number").alias("tickets"),
        F.sum("quantity").alias("units"),
        F.round(F.sum("net_paid"), 2).alias("net_sales"),
        F.round(F.sum("net_profit"), 2).alias("net_profit"),
    ).withColumn("_refreshed_at", F.current_timestamp())
    merge_upsert(
        spark, daily, "lakehouse.gold.daily_store_sales",
        ("sold_date", "store_sk", "i_category"), ("months", "sold_date"),
    )

    customer = sales.where(F.col("customer_sk").isNotNull()).groupBy("customer_sk", "c_customer_id", "ca_state").agg(
        F.min("sold_date").alias("first_purchase_date"),
        F.max("sold_date").alias("last_purchase_date"),
        F.countDistinct("ticket_number").alias("orders"),
        F.round(F.sum("net_paid"), 2).alias("lifetime_value"),
    ).withColumn("_refreshed_at", F.current_timestamp())
    merge_upsert(spark, customer, "lakehouse.gold.customer_value", ("customer_sk",))
    metric.finish(daily.count() + customer.count())
    spark.stop()


if __name__ == "__main__":
    main()

