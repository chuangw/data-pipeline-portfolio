"""
pipeline.py - Extract -> validate -> load orchestration for the "Python
side" of the pipeline. Each function here is called from its own Airflow
task (see airflow/dags/data_pipeline_dag.py), so a failure in one stage
doesn't force re-running the others -- this is the "restart from
intermediate points" / checkpointing requirement: Airflow retries just the
failed task, and each function is idempotent (safe to re-run) because loads
are additive and the incremental watermark only advances on success.

dbt and Spark are NOT called from here -- they're invoked directly as their
own Airflow tasks (BashOperator running `dbt run`/`dbt snapshot`,
SparkSubmitOperator running product_performance.py) so each tool's native
tooling (dbt's DAG, Spark's cluster submission) stays in charge of its own
execution rather than being wrapped a second time.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

from src.config import PipelineConfig, load_config
from src.extractors.api_extractor import APIExtractor
from src.extractors.db_extractor import DatabaseExtractor
from src.extractors.file_extractor import FileExtractor
from src.loaders.raw_loader import RawLoader
from src.loaders.validators import DataValidator
from src.utils.logging_config import get_logger

logger = get_logger(__name__)


def _get_last_watermark(loader: RawLoader, stage: str) -> Optional[str]:
    """Reads the most recent successful run's finished_at for this stage,
    used as the incremental extraction watermark. Returns None on first run
    (full extract)."""
    query = """
        select max(finished_at) as last_success
        from raw.pipeline_runs
        where stage = %(stage)s and status = 'success'
    """
    df = pd.read_sql(query, loader.engine, params={"stage": stage})
    value = df.iloc[0]["last_success"]
    return None if pd.isna(value) else str(value)


def extract_and_load_customers(config: PipelineConfig, dag_run_id: str) -> Dict:
    started_at = datetime.utcnow()
    loader = RawLoader(config.database)
    validator = DataValidator(null_tolerance=0.0)
    total_rows = 0

    try:
        watermark = _get_last_watermark(loader, "extract_customers")
        with DatabaseExtractor(config.database) as extractor:
            for chunk in extractor.extract_customers(last_updated=watermark, chunk_size=config.batch_size):
                if chunk.empty:
                    # Nothing new/changed since the watermark -- this is the
                    # expected, successful outcome of incremental extraction
                    # on most days, not a data quality failure.
                    logger.info("No new/changed customer records since last watermark")
                    continue
                validator.validate_data_quality(
                    chunk, "customers",
                    required_columns=["customer_id", "name", "email"],
                    unique_columns=["customer_id"],
                )
                total_rows += loader.load(chunk, table="customers")

        status = "success" if validator.all_passed() else "failed"
        loader.log_run(dag_run_id, "extract_customers", status, total_rows, started_at, datetime.utcnow())
        if status == "failed":
            raise ValueError(f"Customer data quality checks failed: {validator.report()}")
        return {"rows": total_rows, "report": validator.report()}
    except Exception as exc:
        loader.log_run(dag_run_id, "extract_customers", "failed", total_rows, started_at, datetime.utcnow(), str(exc))
        raise


def extract_and_load_orders(config: PipelineConfig, dag_run_id: str, mock_path: Optional[Path] = None) -> Dict:
    started_at = datetime.utcnow()
    loader = RawLoader(config.database)
    validator = DataValidator(null_tolerance=0.0)

    try:
        watermark = _get_last_watermark(loader, "extract_orders") or "2024-01-01"
        extractor = APIExtractor(config.api_endpoint, config.api_key, mock_path=mock_path)
        orders_raw = extractor.extract_orders(date_from=watermark)

        # Flatten into orders + order_items, matching raw.orders / raw.order_items.
        orders_rows, item_rows = [], []
        for order in orders_raw:
            orders_rows.append({
                "order_id": order["order_id"],
                "customer_id": order["customer_id"],
                "order_date": order["order_date"],
                "total_amount": order["total_amount"],
            })
            for item in order.get("items", []):
                item_rows.append({
                    "order_id": order["order_id"],
                    "product_id": item["product_id"],
                    "quantity": item["quantity"],
                    "unit_price": item["unit_price"],
                })

        orders_df = pd.DataFrame(orders_rows)
        items_df = pd.DataFrame(item_rows)

        validator.validate_data_quality(orders_df, "orders", required_columns=["order_id", "customer_id", "total_amount"])
        validator.validate_data_quality(items_df, "order_items", required_columns=["order_id", "product_id"])

        rows_loaded = loader.load(orders_df, table="orders") + loader.load(items_df, table="order_items")

        status = "success" if validator.all_passed() else "failed"
        loader.log_run(dag_run_id, "extract_orders", status, rows_loaded, started_at, datetime.utcnow())
        if status == "failed":
            raise ValueError(f"Order data quality checks failed: {validator.report()}")
        return {"rows": rows_loaded, "report": validator.report()}
    except Exception as exc:
        loader.log_run(dag_run_id, "extract_orders", "failed", 0, started_at, datetime.utcnow(), str(exc))
        raise


def extract_and_load_products(config: PipelineConfig, dag_run_id: str) -> Dict:
    started_at = datetime.utcnow()
    loader = RawLoader(config.database)
    validator = DataValidator(null_tolerance=0.0)
    total_rows = 0

    try:
        extractor = FileExtractor(config.input_path / "products.csv")
        for chunk in extractor.extract_products(chunk_size=config.batch_size):
            validator.validate_data_quality(
                chunk, "products",
                required_columns=["product_id", "name", "price"],
                unique_columns=["product_id"],
            )
            total_rows += loader.load(chunk, table="products")

        status = "success" if validator.all_passed() else "failed"
        loader.log_run(dag_run_id, "extract_products", status, total_rows, started_at, datetime.utcnow())
        if status == "failed":
            raise ValueError(f"Product data quality checks failed: {validator.report()}")
        return {"rows": total_rows, "report": validator.report()}
    except Exception as exc:
        loader.log_run(dag_run_id, "extract_products", "failed", total_rows, started_at, datetime.utcnow(), str(exc))
        raise


def run_all_extractors_locally(dag_run_id: str = "manual_local_run") -> None:
    """Convenience entrypoint for local testing outside Airflow -- runs all
    three extractors in sequence against whatever DB/paths are in .env."""
    config = load_config()
    mock_orders_path = config.input_path / "orders_sample.json"

    results = {
        "customers": extract_and_load_customers(config, dag_run_id),
        "orders": extract_and_load_orders(config, dag_run_id, mock_path=mock_orders_path),
        "products": extract_and_load_products(config, dag_run_id),
    }
    logger.info("Local pipeline run complete: %s", json.dumps(results, default=str, indent=2))


if __name__ == "__main__":
    run_all_extractors_locally()
