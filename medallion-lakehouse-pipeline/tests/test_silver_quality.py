"""
Data-quality tests for the Silver layer. Run after the pipeline has been
executed once (pytest -q from the repo root).

These are the kind of checks that, in production, would run as a
Great Expectations suite or dbt tests -- expressed here directly against
the Silver Delta/Parquet table so they're runnable with no extra infra.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from spark_session import get_spark, WRITE_FORMAT  # noqa: E402

BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_PATH = BASE_DIR / "data" / "delta" / "silver_orders"


@pytest.fixture(scope="module")
def silver_df():
    spark = get_spark(app_name="silver-quality-tests")
    df = spark.read.format(WRITE_FORMAT).load(str(SILVER_PATH))
    yield df
    spark.stop()


def test_no_null_customer_id(silver_df):
    null_count = silver_df.filter(
        silver_df.customer_id.isNull() | (silver_df.customer_id == "")
    ).count()
    assert null_count == 0, "Silver layer must never contain a missing customer_id"


def test_no_duplicate_order_ids(silver_df):
    total = silver_df.count()
    distinct = silver_df.select("order_id").distinct().count()
    assert total == distinct, "order_id must be unique in the Silver layer"


def test_amount_within_expected_range(silver_df):
    bad = silver_df.filter((silver_df.amount_usd <= 0) | (silver_df.amount_usd > 10000)).count()
    assert bad == 0, "Out-of-range amounts should have been quarantined, not kept in Silver"


def test_region_is_normalized(silver_df):
    valid_regions = {"US-EAST", "US-WEST", "EU-CENTRAL", "APAC", "UNKNOWN"}
    regions = {r["region"] for r in silver_df.select("region").distinct().collect()}
    assert regions.issubset(valid_regions), f"Unexpected region values: {regions - valid_regions}"


def test_row_count_is_reasonable(silver_df):
    count = silver_df.count()
    assert count > 0, "Silver table should not be empty"
