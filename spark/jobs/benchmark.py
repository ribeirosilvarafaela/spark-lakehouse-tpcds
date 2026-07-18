import argparse
from datetime import datetime, timezone
from time import monotonic

from pyspark.sql import DataFrame, functions as F

from common import append_records, spark_session


def sales_query(spark, optimized: bool) -> DataFrame:
    sales = spark.table("lakehouse.bronze.store_sales")
    items = spark.table("lakehouse.bronze.item").select("i_item_sk", "i_category")
    dates = spark.table("lakehouse.bronze.date_dim").select("d_date_sk", "d_year")
    if optimized:
        items, dates = F.broadcast(items), F.broadcast(dates)
    return (
        sales.join(items, sales.ss_item_sk == items.i_item_sk)
        .join(dates, sales.ss_sold_date_sk == dates.d_date_sk)
        .where(F.col("d_year").isNotNull())
        .groupBy("d_year", "i_category")
        .agg(F.sum("ss_net_paid").alias("net_sales"))
    )


def measure(name: str, frame: DataFrame) -> dict:
    started = monotonic()
    rows = frame.count()
    return {
        "strategy": name,
        "rows": rows,
        "elapsed_seconds": round(monotonic() - started, 3),
        "plan": frame._jdf.queryExecution().executedPlan().toString()[:12000],
        "recorded_at": datetime.now(timezone.utc),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    spark = spark_session("performance_benchmark")
    results = []

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    results.append(measure("baseline_sort_merge", sales_query(spark, False)))

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    spark.conf.set("spark.sql.shuffle.partitions", "64")
    optimized = sales_query(spark, True)
    results.append(measure("aqe_broadcast", optimized))
    cached = optimized.persist()
    cached.count()
    results.append(measure("cached_warm_read", cached))
    cached.unpersist()

    sales = spark.table("lakehouse.bronze.store_sales")
    results.append(measure("repartition_64", sales.repartition(64, "ss_sold_date_sk")))
    results.append(measure("coalesce_8", sales.coalesce(8)))
    for result in results:
        result["batch_id"] = args.batch_id
    append_records(spark, results, "lakehouse.ops.performance_benchmarks")
    spark.stop()


if __name__ == "__main__":
    main()

