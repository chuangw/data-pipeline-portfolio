"""
validators.py - Pre-load data quality checks on extracted DataFrames.

This is deliberately separate from dbt's tests: dbt tests catch issues
*after* data is in the warehouse and transformed (schema-level, relational
integrity). This module catches issues *before* raw data is even loaded --
e.g. "does this batch have an unacceptable fraction of nulls" -- so a
badly-broken source doesn't even make it to raw, and the pipeline can gate
here as well as at the dbt-test stage (defense in depth, matching the
"data quality checks as pipeline gates" requirement).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List

import pandas as pd

from src.utils.logging_config import get_logger

logger = get_logger(__name__)


@dataclass
class ValidationResult:
    table_name: str
    row_count: int
    passed: bool
    issues: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict[str, Any]:
        return {
            "table_name": self.table_name,
            "row_count": self.row_count,
            "passed": self.passed,
            "issues": self.issues,
        }


class DataValidator:
    def __init__(self, null_tolerance: float = 0.0):
        # null_tolerance: fraction of nulls allowed in required columns
        # before a batch is failed (0.0 = zero tolerance for required fields).
        self.null_tolerance = null_tolerance
        self.validation_results: Dict[str, ValidationResult] = {}

    def validate_data_quality(
        self,
        data: pd.DataFrame,
        table_name: str,
        required_columns: List[str],
        unique_columns: List[str] | None = None,
    ) -> ValidationResult:
        issues: List[str] = []
        row_count = len(data)

        if row_count == 0:
            issues.append("Batch is empty")

        missing_cols = set(required_columns) - set(data.columns)
        if missing_cols:
            issues.append(f"Missing required columns: {sorted(missing_cols)}")

        for col in required_columns:
            if col not in data.columns:
                continue
            null_frac = data[col].isna().mean() if row_count else 0.0
            if null_frac > self.null_tolerance:
                issues.append(
                    f"Column '{col}' has {null_frac:.1%} nulls "
                    f"(tolerance {self.null_tolerance:.1%})"
                )

        for col in unique_columns or []:
            if col not in data.columns:
                continue
            dupes = int(data[col].duplicated().sum())
            if dupes > 0:
                issues.append(f"Column '{col}' has {dupes} duplicate value(s)")

        result = ValidationResult(
            table_name=table_name,
            row_count=row_count,
            passed=len(issues) == 0,
            issues=issues,
        )
        self.validation_results[table_name] = result

        log_fn = logger.info if result.passed else logger.warning
        log_fn(
            "Validation %s for %s: %d rows, issues=%s",
            "PASSED" if result.passed else "FAILED",
            table_name, row_count, issues or "none",
        )
        return result

    def report(self) -> Dict[str, Any]:
        return {name: r.as_dict() for name, r in self.validation_results.items()}

    def all_passed(self) -> bool:
        return all(r.passed for r in self.validation_results.values())
