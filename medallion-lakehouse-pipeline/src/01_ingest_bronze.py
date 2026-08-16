"""
Bronze layer: raw ingestion, no transformation.

Reads the vendor CSV feed as-is and writes it to a Delta table, adding
only technical/lineage columns (source file, load timestamp). This
mirrors an Auto Loader-style "land it exactly as received" pattern so
Silver can always re-derive from a trustworthy raw copy.
"""

from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark, WRITE_FORMAT

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_PATH = BASE_DIR / "data" / "raw"
BRONZE_PATH = BASE_DIR / "data" / "delta" / "bronze_orders"


def main():
    spark = get_spark()

    df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(RAW_PATH / "*.csv"))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_bronze_loaded_at", F.current_timestamp())
    )

    row_count = df.count()
    print(f"[bronze] read {row_count} raw rows from {RAW_PATH}")

    (
        df.write.format(WRITE_FORMAT)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(BRONZE_PATH))
    )

    print(f"[bronze] wrote Delta table to {BRONZE_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
