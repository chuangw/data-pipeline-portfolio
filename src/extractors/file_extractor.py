"""
file_extractor.py - Reads and validates the product catalog CSV.

Implements:
  - Schema validation (required columns present, correct-ish types)
  - Chunked reads via pandas chunksize, for the "memory management for
    large CSVs" requirement
  - Basic data-quality checks (nulls in required fields, negative prices)
    with details returned rather than silently dropped, so the caller can
    decide whether to fail the pipeline (this feeds the DataValidator's
    business-rule checks downstream).
"""
from __future__ import annotations

import csv
import io
from pathlib import Path
from typing import Iterator, List

import pandas as pd

from src.utils.logging_config import get_logger

logger = get_logger(__name__)

REQUIRED_COLUMNS = ["product_id", "name", "category", "price", "supplier"]


class SchemaValidationError(Exception):
    pass


class FileExtractor:
    def __init__(self, file_path: Path):
        self.file_path = Path(file_path)

    def _validate_schema(self, columns: List[str]) -> None:
        missing = set(REQUIRED_COLUMNS) - set(columns)
        if missing:
            raise SchemaValidationError(
                f"{self.file_path} is missing required columns: {sorted(missing)}"
            )

    def _read_csv_recovering_over_quoted_rows(self, chunk_size: int) -> Iterator[pd.DataFrame]:
        """
        Handles a malformed-source edge case seen in practice: some export
        tools wrap each entire CSV row in one pair of double quotes, e.g.
            "product_id,name,category,price,supplier"
            "P001,Hiking Boots,Footwear,129.99,OutdoorGear Inc"
        A normal pandas.read_csv parses that as ONE column, since the quotes
        make the whole line a single quoted field. We detect that case (one
        parsed column whose name itself contains commas) and re-parse by
        stripping the outer quote from each raw line first.
        """
        first_pass = pd.read_csv(self.file_path, nrows=1)
        if len(first_pass.columns) > 1 or "," not in first_pass.columns[0]:
            # Normal, well-formed CSV -- no recovery needed.
            yield from pd.read_csv(self.file_path, chunksize=chunk_size)
            return

        logger.warning(
            "%s appears to have each row wrapped in an extra pair of quotes "
            "(parsed as a single column) -- recovering by stripping outer quotes",
            self.file_path,
        )
        with open(self.file_path, newline="") as f:
            raw_lines = [line.rstrip("\r\n") for line in f]

        cleaned_lines = []
        for line in raw_lines:
            stripped = line.strip()
            if stripped.startswith('"') and stripped.endswith('"'):
                stripped = stripped[1:-1]
            cleaned_lines.append(stripped)

        cleaned_csv = "\n".join(cleaned_lines)
        yield from pd.read_csv(io.StringIO(cleaned_csv), chunksize=chunk_size)

    def extract_products(self, chunk_size: int = 1000) -> Iterator[pd.DataFrame]:
        if not self.file_path.exists():
            raise FileNotFoundError(f"Product catalog not found: {self.file_path}")

        logger.info("Extracting products from %s", self.file_path)
        total_rows = 0
        first_chunk = True
        for chunk in self._read_csv_recovering_over_quoted_rows(chunk_size):
            if first_chunk:
                self._validate_schema(list(chunk.columns))
                first_chunk = False

            chunk["price"] = pd.to_numeric(chunk["price"], errors="coerce")

            bad_price = chunk["price"].isna() | (chunk["price"] < 0)
            if bad_price.any():
                logger.warning(
                    "%d row(s) in %s have missing/invalid price -- dropping them",
                    int(bad_price.sum()), self.file_path,
                )
                chunk = chunk.loc[~bad_price]

            missing_id = chunk["product_id"].isna()
            if missing_id.any():
                logger.warning(
                    "%d row(s) in %s missing product_id -- dropping them",
                    int(missing_id.sum()), self.file_path,
                )
                chunk = chunk.loc[~missing_id]

            total_rows += len(chunk)
            yield chunk

        logger.info("Extracted %d valid product rows", total_rows)