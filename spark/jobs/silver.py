import argparse

from pyspark.sql import functions as F

from common import JobMetric, merge_upsert, spark_session


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    spark = spark_session("silver_sales_enriched")
    metric = JobMetric(spark, "silver", args.batch_id)

    sales = spark.table("lakehouse.bronze.store_sales").where(F.col("_batch_id") == args.batch_id).alias("ss")
    dates = F.broadcast(spark.table("lakehouse.bronze.date_dim").select("d_date_sk", "d_date", "d_year", "d_moy")).alias("d")
    stores = F.broadcast(spark.table("lakehouse.bronze.store").select("s_store_sk", "s_store_name", "s_state")).alias("s")
    items = spark.table("lakehouse.bronze.item").select("i_item_sk", "i_item_id", "i_category", "i_class", "i_brand").alias("i")
    customers = spark.table("lakehouse.bronze.customer").select("c_customer_sk", "c_customer_id", "c_current_addr_sk").alias("c")
    addresses = F.broadcast(spark.table("lakehouse.bronze.customer_address").select("ca_address_sk", "ca_state", "ca_country")).alias("a")

    enriched = (
        sales.join(dates, F.col("ss.ss_sold_date_sk") == F.col("d.d_date_sk"))
        .join(stores, F.col("ss.ss_store_sk") == F.col("s.s_store_sk"))
        .join(items, F.col("ss.ss_item_sk") == F.col("i.i_item_sk"))
        .join(customers, F.col("ss.ss_customer_sk") == F.col("c.c_customer_sk"), "left")
        .join(addresses, F.col("c.c_current_addr_sk") == F.col("a.ca_address_sk"), "left")
        .select(
            F.col("ss.ss_ticket_number").alias("ticket_number"),
            F.col("ss.ss_item_sk").alias("item_sk"),
            F.col("ss.ss_customer_sk").alias("customer_sk"),
            F.col("d.d_date").alias("sold_date"),
            F.col("d.d_year").alias("sold_year"),
            F.col("d.d_moy").alias("sold_month"),
            F.col("s.s_store_sk").alias("store_sk"),
            "s_store_name", "s_state", "i_item_id", "i_category", "i_class", "i_brand",
            "c_customer_id", "ca_state", "ca_country",
            F.col("ss.ss_quantity").alias("quantity"),
            F.col("ss.ss_sales_price").alias("sales_price"),
            F.col("ss.ss_net_paid").alias("net_paid"),
            F.col("ss.ss_net_profit").alias("net_profit"),
            F.lit(args.batch_id).alias("_batch_id"),
            F.current_timestamp().alias("_processed_at"),
        )
    )
    rows = enriched.count()
    merge_upsert(
        spark, enriched, "lakehouse.silver.sales_enriched",
        ("ticket_number", "item_sk"), ("months", "sold_date"),
    )
    metric.finish(rows)
    spark.stop()


if __name__ == "__main__":
    main()
