"""
Central place to build the SparkSession used across all three layers.

NOTE ON DELTA LAKE:
This repo is written to be Delta-Lake-ready (.format(WRITE_FORMAT) below)
because that's the real target -- Databricks / a proper lakehouse. Delta
Lake's local jar is fetched from Maven Central at first run, which needs
outbound access to repo.maven.apache.org. If you're running this on a
normal machine with internet access, flip USE_DELTA to True and uncomment
the block below -- every script's logic is unchanged, since Delta's
writer/reader API is a drop-in for Spark's own DataFrameWriter/Reader.

For portability (locked-down CI runners, sandboxes with restricted
egress), the default here runs on plain Parquet, needs no extra
downloads, and exercises the exact same Bronze/Silver/Gold logic.
"""

from pyspark.sql import SparkSession

USE_DELTA = False  # flip to True on a machine with internet access to Maven Central
WRITE_FORMAT = "delta" if USE_DELTA else "parquet"


def get_spark(app_name: str = "medallion-lakehouse-pipeline") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if USE_DELTA:
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")
    return spark
