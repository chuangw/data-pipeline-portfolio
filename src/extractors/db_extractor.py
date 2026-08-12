"""
db_extractor.py - Pulls customer records from the source Postgres table.

Implements:
  - Incremental extraction via a `last_updated` watermark, so a daily run
    only pulls rows that changed since the last successful run.
  - Connection reuse via a single psycopg2 connection per extractor instance
    (the "connection pooling" requirement -- for a project this size a full
    pool like pgbouncer/SQLAlchemy QueuePool is overkill, but the pattern
    -- open once, reuse, close explicitly -- is the same idea).
  - Chunked reads via pandas.read_sql with chunksize, so a large customers
    table doesn't blow up memory.
"""
from __future__ import annotations

from typing import Iterator, Optional

import pandas as pd
import psycopg2

from src.config import DatabaseConfig
from src.utils.logging_config import get_logger

logger = get_logger(__name__)

CUSTOMER_COLUMNS = [
    "customer_id", "name", "email", "registration_date", "status", "last_updated",
]


class DatabaseExtractor:
    def __init__(self, config: DatabaseConfig):
        self.config = config
        self._conn: Optional[psycopg2.extensions.connection] = None

    def _connection(self) -> psycopg2.extensions.connection:
        if self._conn is None or self._conn.closed:
            logger.info("Opening Postgres connection to %s:%s/%s",
                        self.config.host, self.config.port, self.config.database)
            self._conn = psycopg2.connect(
                host=self.config.host,
                port=self.config.port,
                dbname=self.config.database,
                user=self.config.username,
                password=self.config.password,
            )
        return self._conn

    def extract_customers(
        self, last_updated: Optional[str] = None, chunk_size: int = 1000
    ) -> Iterator[pd.DataFrame]:
        """
        Yields customer data in chunks. Pass last_updated (ISO date/timestamp
        string) to only pull rows changed since the last pipeline run --
        this is the incremental-processing requirement.
        """
        query = f"SELECT {', '.join(CUSTOMER_COLUMNS)} FROM customers"
        params = None
        if last_updated:
            query += " WHERE last_updated > %s"
            params = (last_updated,)
        query += " ORDER BY customer_id"

        logger.info("Extracting customers (incremental since=%s)", last_updated)
        conn = self._connection()
        total_rows = 0
        try:
            for chunk in pd.read_sql(query, conn, params=params, chunksize=chunk_size):
                total_rows += len(chunk)
                yield chunk
        except psycopg2.Error as exc:
            logger.error("Database extraction failed: %s", exc)
            raise
        finally:
            logger.info("Extracted %d customer rows", total_rows)

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
            logger.info("Closed Postgres connection")

    def __enter__(self) -> "DatabaseExtractor":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
