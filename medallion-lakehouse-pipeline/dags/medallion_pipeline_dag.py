"""
Airflow DAG orchestrating the Bronze -> Silver -> Gold pipeline daily.

This mirrors how the same three scripts would be scheduled in production
(e.g. via MWAA) -- each stage is a separate task so a Silver failure
doesn't silently corrupt Gold, and each stage can be retried/alerted on
independently.

To run for real: drop this file into your Airflow DAGs folder and make
sure PROJECT_ROOT below points at this repo's location on that machine.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = "/opt/airflow/projects/medallion-lakehouse-pipeline"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}

with DAG(
    dag_id="medallion_lakehouse_pipeline",
    description="Bronze -> Silver -> Gold orders pipeline",
    default_args=default_args,
    schedule="0 3 * * *",  # daily at 3am
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["lakehouse", "orders", "medallion"],
) as dag:

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=f"python {PROJECT_ROOT}/src/01_ingest_bronze.py",
    )

    transform_silver = BashOperator(
        task_id="transform_bronze_to_silver",
        bash_command=f"python {PROJECT_ROOT}/src/02_transform_bronze_to_silver.py",
    )

    build_gold = BashOperator(
        task_id="build_gold_marts",
        bash_command=f"python {PROJECT_ROOT}/src/03_build_gold_marts.py",
    )

    run_quality_tests = BashOperator(
        task_id="run_silver_quality_tests",
        bash_command=f"cd {PROJECT_ROOT} && python -m pytest tests/ -q",
    )

    ingest_bronze >> transform_silver >> run_quality_tests >> build_gold
