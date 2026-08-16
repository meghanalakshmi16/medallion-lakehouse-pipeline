"""
Silver layer: cleaned, conformed, deduplicated.

Applies the data-quality rules a real pipeline would enforce before
anything downstream trusts the data:
  - drop rows missing a required business key (customer_id)
  - dedupe on order_id, keeping the most recently ingested record
  - normalize inconsistent region casing/values
  - quarantine rows with impossible amounts instead of silently keeping them
"""

from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import get_spark, WRITE_FORMAT

BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_PATH = BASE_DIR / "data" / "delta" / "bronze_orders"
SILVER_PATH = BASE_DIR / "data" / "delta" / "silver_orders"
QUARANTINE_PATH = BASE_DIR / "data" / "delta" / "silver_orders_quarantine"

VALID_REGIONS = ["US-EAST", "US-WEST", "EU-CENTRAL", "APAC", "UNKNOWN"]
MAX_REASONABLE_AMOUNT = 10000.0


def main():
    spark = get_spark()

    bronze = spark.read.format(WRITE_FORMAT).load(str(BRONZE_PATH))

    # Dedupe on order_id, keep latest by ingested_at
    window = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())
    deduped = (
        bronze.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Drop rows missing the required business key
    with_key = deduped.filter(
        (F.col("customer_id").isNotNull()) & (F.col("customer_id") != "")
    )

    # Normalize region values
    normalized = with_key.withColumn(
        "region",
        F.when(F.upper(F.col("region")) == "US-WEST", "US-WEST")
        .when(F.col("region").isNull(), "UNKNOWN")
        .otherwise(F.upper(F.col("region"))),
    ).withColumn(
        "region",
        F.when(F.col("region").isin(VALID_REGIONS), F.col("region")).otherwise(
            "UNKNOWN"
        ),
    )

    # Split out rows with implausible amounts rather than silently keeping bad data
    valid = normalized.filter(
        (F.col("amount_usd") > 0) & (F.col("amount_usd") <= MAX_REASONABLE_AMOUNT)
    ).withColumn("_silver_processed_at", F.current_timestamp())

    quarantined = normalized.filter(
        (F.col("amount_usd") <= 0) | (F.col("amount_usd") > MAX_REASONABLE_AMOUNT)
    ).withColumn("_quarantine_reason", F.lit("amount_out_of_range"))

    valid_count = valid.count()
    quarantined_count = quarantined.count()
    print(f"[silver] valid rows: {valid_count}, quarantined rows: {quarantined_count}")

    (
        valid.write.format(WRITE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(SILVER_PATH))
    )

    (
        quarantined.write.format(WRITE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(QUARANTINE_PATH))
    )

    print(f"[silver] wrote clean Delta table to {SILVER_PATH}")
    print(f"[silver] wrote quarantine Delta table to {QUARANTINE_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
