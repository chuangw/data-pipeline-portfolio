"""
test_product_performance.py - Tests the pure transformation function from
the Spark job against small in-memory DataFrames, so no cluster/JDBC/
warehouse is needed. Requires pyspark to be installed locally.

Run with: pytest tests/test_product_performance.py
"""
import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from src.spark_jobs.product_performance import compute_product_performance


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("test_product_performance")
        .master("local[1]")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_compute_product_performance_basic(spark):
    order_items = spark.createDataFrame([
        ("ORD-1", "P001", 2, 10.0),
        ("ORD-1", "P002", 1, 5.0),
        ("ORD-2", "P001", 1, 10.0),
    ], ["order_id", "product_id", "quantity", "unit_price"])

    orders = spark.createDataFrame([
        ("ORD-1", "2024-02-01"),
        ("ORD-2", "2024-02-02"),
    ], ["order_id", "order_date"])

    products = spark.createDataFrame([
        ("P001", "Widget", "Tools", "Acme"),
        ("P002", "Gadget", "Tools", "Acme"),
    ], ["product_id", "name", "category", "supplier"])

    result = compute_product_performance(order_items, orders, products).collect()
    by_id = {row["product_id"]: row for row in result}

    # P001: (2*10) + (1*10) = 30 revenue, 3 units, across 2 distinct orders
    assert by_id["P001"]["total_revenue"] == 30.0
    assert by_id["P001"]["total_units_sold"] == 3
    assert by_id["P001"]["distinct_orders"] == 2

    # P002: 1*5 = 5 revenue, 1 unit, 1 order
    assert by_id["P002"]["total_revenue"] == 5.0
    assert by_id["P002"]["distinct_orders"] == 1

    # P001 should outrank P002 within the "Tools" category by revenue
    assert by_id["P001"]["rank_in_category"] == 1
    assert by_id["P002"]["rank_in_category"] == 2
