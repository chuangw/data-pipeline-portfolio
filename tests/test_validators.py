"""
test_validators.py - Unit tests for DataValidator. Pure pandas, no DB or
network needed -- run with: pytest tests/
"""
import pandas as pd

from src.loaders.validators import DataValidator


def test_passes_with_clean_data():
    df = pd.DataFrame({"customer_id": [1, 2, 3], "email": ["a@x.com", "b@x.com", "c@x.com"]})
    validator = DataValidator(null_tolerance=0.0)
    result = validator.validate_data_quality(df, "customers", required_columns=["customer_id", "email"])
    assert result.passed
    assert result.issues == []


def test_fails_on_nulls_in_required_column():
    df = pd.DataFrame({"customer_id": [1, None, 3], "email": ["a@x.com", "b@x.com", "c@x.com"]})
    validator = DataValidator(null_tolerance=0.0)
    result = validator.validate_data_quality(df, "customers", required_columns=["customer_id", "email"])
    assert not result.passed
    assert any("customer_id" in issue for issue in result.issues)


def test_fails_on_duplicate_unique_column():
    df = pd.DataFrame({"customer_id": [1, 1, 3], "email": ["a@x.com", "b@x.com", "c@x.com"]})
    validator = DataValidator(null_tolerance=0.0)
    result = validator.validate_data_quality(
        df, "customers", required_columns=["customer_id"], unique_columns=["customer_id"]
    )
    assert not result.passed
    assert any("duplicate" in issue for issue in result.issues)


def test_empty_dataframe_fails():
    df = pd.DataFrame(columns=["customer_id", "email"])
    validator = DataValidator(null_tolerance=0.0)
    result = validator.validate_data_quality(df, "customers", required_columns=["customer_id"])
    assert not result.passed
    assert "empty" in result.issues[0].lower()


def test_all_passed_aggregates_across_tables():
    validator = DataValidator(null_tolerance=0.0)
    validator.validate_data_quality(
        pd.DataFrame({"id": [1, 2]}), "table_a", required_columns=["id"]
    )
    assert validator.all_passed()
    validator.validate_data_quality(
        pd.DataFrame({"id": [1, None]}), "table_b", required_columns=["id"]
    )
    assert not validator.all_passed()
