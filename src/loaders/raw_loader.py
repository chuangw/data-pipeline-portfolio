"""
raw_loader.py - Loads extracted DataFrames into the `raw` schema.

This is the "L" in ELT: extractors don't transform, they hand a DataFrame
here, and this module's only job is to write it durably. dbt owns every
transformation from this point on (staging -> snapshot -> marts).

Implements:
  - Atomic batch writes: each DataFrame is loaded inside a single
    transaction via pandas.to_sql, so a mid-batch failure doesn't leave
    partial rows -- either the whole chunk lands or none of it does.
  - Duplicate handling: raw.orders/order_items/products get de-duped in
    the dbt staging layer, not here -- raw should hold what was seen, even
    if a source re-sends the same record (keeps a full ingestion audit
    trail, which is useful for debugging pipeline issues).
"""
from __future__ import annotations

import pandas as pd
from sqlalchemy import create_engine

from src.config import DatabaseConfig
from src.utils.logging_config import get_logger

logger = get_logger(__name__)


class RawLoader:
    def __init__(self, config: DatabaseConfig):
        self.engine = create_engine(config.sqlalchemy_url)

    def load(self, df: pd.DataFrame, table: str, schema: str = "raw") -> int:
        """Appends df to raw.<table> inside one transaction. Returns row count loaded."""
        if df.empty:
            logger.info("Skipping load into %s.%s -- empty batch", schema, table)
            return 0

        with self.engine.begin() as conn:  # begin() = one transaction, auto rollback on error
            df.to_sql(table, conn, schema=schema, if_exists="append", index=False)

        logger.info("Loaded %d row(s) into %s.%s", len(df), schema, table)
        return len(df)

    def log_run(
        self, dag_run_id: str, stage: str, status: str,
        rows_processed: int, started_at, finished_at, error_message: str = None,
    ) -> None:
        """Writes a row to raw.pipeline_runs -- feeds the data quality report
        and lets the Airflow DAG check 'did the last run of this stage succeed'
        for the checkpoint/resume-from-failure requirement."""
        record = pd.DataFrame([{
            "dag_run_id": dag_run_id,
            "stage": stage,
            "status": status,
            "rows_processed": rows_processed,
            "started_at": started_at,
            "finished_at": finished_at,
            "error_message": error_message,
        }])
        with self.engine.begin() as conn:
            record.to_sql("pipeline_runs", conn, schema="raw", if_exists="append", index=False)
