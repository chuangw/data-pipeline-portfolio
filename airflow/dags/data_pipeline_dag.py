"""
data_pipeline_dag.py - Daily orchestration for the customer/order/product
pipeline.

Task graph:

    extract_customers  ─┐
    extract_orders      ├─► dbt_snapshot (SCD2) ─► dbt_run (marts) ─► dbt_test ─► spark_product_performance ─► quality_report
    extract_products   ─┘

- extract_* tasks run in parallel (independent sources -> the "parallel
  processing" / "modular extractors that can run concurrently" requirement).
- dbt_snapshot must run before dbt_run because fct_daily_orders/dim_customers
  depend on the SCD2 snapshot existing.
- dbt_test is its own gate: if staging/mart tests fail, spark_product_performance
  never runs, satisfying "data quality checks as pipeline gates that prevent
  downstream processing".
- Retries with exponential-ish backoff + email alerting live in default_args,
  satisfying "graceful failure handling, retries, alerting".
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path


from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from src.config import load_config
from src.pipeline import (
    extract_and_load_customers,
    extract_and_load_orders,
    extract_and_load_products,
)

# Derived from AIRFLOW_HOME rather than hardcoded, so this DAG works whether
# you're running Airflow locally (AIRFLOW_HOME=<repo>/airflow) or in a
# container (AIRFLOW_HOME=/opt/airflow with the repo mounted there) --
# both layouts put "airflow/" and "dbt_project/"/"src/" as siblings under
# the same project root.
PROJECT_ROOT = Path(os.environ["AIRFLOW_HOME"]).parent
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_project"
SPARK_JOB_PATH = PROJECT_ROOT / "src" / "spark_jobs" / "product_performance.py"
OUTPUT_PATH = PROJECT_ROOT / "data" / "output" / "product_performance"

default_args = {
    "owner": "data-engineering-team",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email": ["data-eng-alerts@example.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


def _extract_customers(**context):
    config = load_config()
    return extract_and_load_customers(config, dag_run_id=context["run_id"])


def _extract_orders(**context):
    config = load_config()
    mock_path = config.input_path / "orders_sample.json"
    return extract_and_load_orders(config, dag_run_id=context["run_id"], mock_path=mock_path)


def _extract_products(**context):
    config = load_config()
    return extract_and_load_products(config, dag_run_id=context["run_id"])


def _publish_quality_report(**context):
    """Pulls each upstream task's validation report via XCom and logs a
    single consolidated summary -- this is the "Data Quality Report" output
    named in the requirements doc."""
    ti = context["ti"]
    reports = {
        "customers": ti.xcom_pull(task_ids="extract_customers"),
        "orders": ti.xcom_pull(task_ids="extract_orders"),
        "products": ti.xcom_pull(task_ids="extract_products"),
    }
    print("=== Data Quality Report ===")
    for source, result in reports.items():
        print(f"{source}: {result}")


with DAG(
    dag_id="customer_order_product_pipeline",
    default_args=default_args,
    description="Daily ELT: Postgres/API/CSV -> raw -> dbt (SCD2 + marts) -> Spark product performance",
    schedule_interval="0 6 * * *",  # daily at 06:00
    catchup=False,
    max_active_runs=1,
    tags=["portfolio", "elt", "spark", "dbt"],
) as dag:

    extract_customers = PythonOperator(
        task_id="extract_customers",
        python_callable=_extract_customers,
    )

    extract_orders = PythonOperator(
        task_id="extract_orders",
        python_callable=_extract_orders,
    )

    extract_products = PythonOperator(
        task_id="extract_products",
        python_callable=_extract_products,
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt deps",
    )

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt run --select stg_customers stg_orders stg_order_items stg_products"
        ),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt snapshot",
    )

    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --select dim_customers fct_daily_orders",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test",
    )

    spark_product_performance = BashOperator(
        task_id="spark_product_performance",
        bash_command=(
            f"spark-submit --packages org.postgresql:postgresql:42.7.1 {SPARK_JOB_PATH} "
            "--jdbc-url jdbc:postgresql://{{ var.value.get('db_host', 'localhost') }}:5432/analytics "
            "--db-user {{ var.value.get('db_user', 'pipeline_user') }} "
            "--db-password {{ var.value.get('db_password', 'secure_password') }} "
            f"--output-path {OUTPUT_PATH}"
        ),
    )

    quality_report = PythonOperator(
        task_id="quality_report",
        python_callable=_publish_quality_report,
        trigger_rule=TriggerRule.ALL_DONE,  # publish report even if something failed upstream
    )

    [extract_customers, extract_orders, extract_products] >> dbt_deps
    dbt_deps >> dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test >> spark_product_performance >> quality_report