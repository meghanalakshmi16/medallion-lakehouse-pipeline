# Medallion Lakehouse Pipeline

A Bronze → Silver → Gold data pipeline built with PySpark, designed to run
on Delta Lake / Databricks in production and on local Parquet for easy
local development and CI. It ingests a simulated vendor order feed,
applies real data-quality rules, and produces BI-ready aggregate marts.

## Why this project

This mirrors the Medallion Lakehouse architecture pattern used in
production data platforms: raw data lands untouched in Bronze, gets
cleaned/deduplicated/validated in Silver, and only fully-trusted data
reaches Gold, where BI tools query it. The goal isn't just "move data
from A to B" — it's demonstrating the data-quality judgment calls that
separate a real pipeline from a tutorial script (what to drop, what to
quarantine, what to normalize, and why).

## Architecture

```
data/raw/*.csv (simulated vendor feed, intentionally messy)
        │
        ▼
┌───────────────┐   01_ingest_bronze.py
│  BRONZE       │   Raw ingestion, no transformation. Adds lineage columns
│  (as-is copy) │   (_source_file, _bronze_loaded_at) only.
└───────┬───────┘
        │
        ▼
┌───────────────┐   02_transform_bronze_to_silver.py
│  SILVER       │   Dedupe on order_id (keep latest), drop rows missing
│  (cleaned)    │   customer_id, normalize region values, quarantine rows
│               │   with impossible amounts instead of silently keeping them.
└───────┬───────┘
        │
        ▼
┌───────────────┐   03_build_gold_marts.py
│  GOLD         │   Business-ready aggregates: revenue by region/channel,
│  (BI marts)   │   daily revenue trend. Reads Silver only — never Bronze.
└───────────────┘
```

Orchestration: `dags/medallion_pipeline_dag.py` runs the three stages
plus the Silver quality-test gate daily via Airflow, with retries and
failure email alerts configured — the same shape as a production MWAA DAG.

## Data quality approach

The sample generator (`src/generate_sample_data.py`) deliberately injects
real-world mess: ~2% duplicate order IDs (simulating an upstream CDC
replay), ~3% missing customer IDs, inconsistent region casing, and a
small number of negative/absurd order amounts. The Silver transform has
to actually handle all of it:

- **Dedup** — window function on `order_id`, keep the most recently
  ingested row.
- **Required-field enforcement** — rows without `customer_id` are
  dropped, not nulled-out downstream.
- **Normalization** — region values are upper-cased and mapped to a
  fixed valid set; anything unrecognized becomes `UNKNOWN` rather than
  polluting the dimension.
- **Quarantine, not silent drop** — rows with an amount outside a
  plausible range are written to a separate `silver_orders_quarantine`
  table instead of being deleted, so they can be investigated.

`tests/test_silver_quality.py` asserts these rules actually held after a
pipeline run (no nulls, no duplicate keys, no out-of-range amounts, a
normalized region set) — the same kind of checks a Great Expectations
suite would enforce in production.

## Running it

```bash
pip install -r requirements.txt

cd src
python generate_sample_data.py      # writes data/raw/orders_<date>.csv
python 01_ingest_bronze.py
python 02_transform_bronze_to_silver.py
python 03_build_gold_marts.py       # prints the Gold marts to console

cd ..
python -m pytest tests/ -q          # run the Silver data-quality suite
```

### About the storage format

The code is written against the Delta Lake API pattern (`.format(...)`
via `WRITE_FORMAT` in `src/spark_session.py`), because Delta/Databricks is
the real production target. Delta's local jar downloads from Maven
Central on first run — if your machine has normal internet access, set
`USE_DELTA = True` in `spark_session.py` and everything else is unchanged
(Delta's writer/reader API is a drop-in replacement for Spark's own).
By default it runs on plain Parquet so the pipeline works with zero extra
downloads on any machine, including locked-down CI runners.

## What I'd do differently at production scale

- Partition Bronze/Silver by ingestion date instead of overwriting the
  whole table each run, and switch to `MERGE INTO` (Delta upsert) instead
  of full overwrite for Silver.
- Move the quality checks in `tests/` into a proper Great Expectations
  suite with a documented data contract, so failures block the DAG
  instead of just failing a test run after the fact.
- Add schema evolution handling (Auto Loader-style) for when the vendor
  feed adds/renames columns.

## Stack

PySpark · Delta Lake (Databricks-ready) · Apache Airflow (MWAA-style DAG) · pytest
