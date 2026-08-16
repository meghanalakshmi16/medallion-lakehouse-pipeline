"""
Gold layer: business-level aggregates ready for BI tools (Power BI /
Tableau / Looker) or ad-hoc SQL. Built from Silver only -- Gold never
reads Bronze directly, keeping a clean, testable lineage chain.
"""

from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark, WRITE_FORMAT

BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_PATH = BASE_DIR / "data" / "delta" / "silver_orders"
GOLD_REVENUE_BY_REGION = BASE_DIR / "data" / "delta" / "gold_revenue_by_region_channel"
GOLD_DAILY_TREND = BASE_DIR / "data" / "delta" / "gold_daily_revenue_trend"


def main():
    spark = get_spark()

    silver = spark.read.format(WRITE_FORMAT).load(str(SILVER_PATH))
    completed = silver.filter(F.col("status") == "completed")

    # Mart 1: revenue by region + channel
    revenue_by_region_channel = completed.groupBy("region", "channel").agg(
        F.count("*").alias("order_count"),
        F.round(F.sum("amount_usd"), 2).alias("total_revenue_usd"),
        F.round(F.avg("amount_usd"), 2).alias("avg_order_value_usd"),
    )

    # Mart 2: daily revenue trend
    daily_trend = (
        completed.withColumn("order_date", F.to_date("order_ts"))
        .groupBy("order_date")
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("amount_usd"), 2).alias("total_revenue_usd"),
        )
        .orderBy("order_date")
    )

    (
        revenue_by_region_channel.write.format(WRITE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(GOLD_REVENUE_BY_REGION))
    )
    (
        daily_trend.write.format(WRITE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(GOLD_DAILY_TREND))
    )

    print("[gold] revenue_by_region_channel:")
    revenue_by_region_channel.orderBy(F.desc("total_revenue_usd")).show(10, truncate=False)

    print("[gold] daily_revenue_trend (first 5 rows):")
    daily_trend.show(5, truncate=False)

    print(f"[gold] wrote marts to {GOLD_REVENUE_BY_REGION} and {GOLD_DAILY_TREND}")
    spark.stop()


if __name__ == "__main__":
    main()
