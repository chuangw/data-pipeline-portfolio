"""
test_file_extractor.py - Tests schema validation and row-level cleaning
in FileExtractor against a temp CSV (no network/DB needed).
"""
import pandas as pd
import pytest

from src.extractors.file_extractor import FileExtractor, SchemaValidationError


def _write_csv(tmp_path, rows: str):
    path = tmp_path / "products.csv"
    path.write_text(rows)
    return path


def test_extracts_valid_rows(tmp_path):
    path = _write_csv(tmp_path, (
        "product_id,name,category,price,supplier\n"
        "P001,Widget,Tools,10.00,Acme\n"
        "P002,Gadget,Tools,5.50,Acme\n"
    ))
    chunks = list(FileExtractor(path).extract_products(chunk_size=10))
    combined = pd.concat(chunks)
    assert len(combined) == 2


def test_drops_rows_with_negative_price(tmp_path):
    path = _write_csv(tmp_path, (
        "product_id,name,category,price,supplier\n"
        "P001,Widget,Tools,10.00,Acme\n"
        "P002,Broken,Tools,-5.00,Acme\n"
    ))
    chunks = list(FileExtractor(path).extract_products(chunk_size=10))
    combined = pd.concat(chunks)
    assert len(combined) == 1
    assert combined.iloc[0]["product_id"] == "P001"


def test_raises_on_missing_required_columns(tmp_path):
    path = _write_csv(tmp_path, "product_id,name\nP001,Widget\n")
    with pytest.raises(SchemaValidationError):
        list(FileExtractor(path).extract_products(chunk_size=10))


def test_raises_on_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        list(FileExtractor(tmp_path / "nope.csv").extract_products())
