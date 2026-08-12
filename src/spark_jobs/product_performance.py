"""
product_performance.py - PySpark job that joins order line items against the
product catalog and computes per-product sales metrics.

Why Spark here specifically: this is the one join+aggregate in the pipeline
that's genuinely a "wide" operation (every order item joins to a product,
then rolls up by product/category), which is exactly the shape of workload
Spark is built for and pandas struggles to scale. It's called as its own
Airflow task (spark-submit) after dbt has produced clean staging tables, so
Spark reads from the warehouse rather than re-parsing raw CSV/JSON itself.

Run standalone for local development:
    spark-submit src/spark_jobs/product_performance.py \
        --jdbc-url jdbc:postgresql://localhost:5432/analytics \
        --db-user pipeline_user --db-password secure_password \
        --output-path data/output/product_performance
"""
from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--jdbc-url", required=True, help="e.g. jdbc:postgresql://localhost:5432/analytics")
    parser.add_argument("--db-user", required=True)
    parser.add_argument("--db-password", required=True)
    parser.add_argument("--output-path", required=True, help="Where to write the result (parquet)")
    parser.add_argument("--schema", default="analytics_staging",
        help="Schema the staging tables live in (dbt's default schema-naming "
            "concatenates the profile's base schema with the model config's "
            "+schema, so 'analytics' base + 'staging' config -> 'analytics_staging')",
    )    
    return parser.parse_args()


def read_table(spark: SparkSession, jdbc_url: str, user: str, password: str, table: str):
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .load()
    )


def compute_product_performance(order_items_df, orders_df, products_df):
    """
    Pure transformation function (no I/O) so it's unit-testable with small
    local Spark DataFrames -- see tests/test_product_performance.py.
    """
    line_item_revenue = order_items_df.withColumn(
        "line_revenue", F.col("quantity") * F.col("unit_price")
    )

    enriched = (
        line_item_revenue
        .join(orders_df.select("order_id", "order_date"), on="order_id", how="inner")
        .join(products_df.select("product_id", "name", "category", "supplier"), on="product_id", how="left")
    )

    product_perf = (
        enriched.groupBy("product_id", "name", "category", "supplier")
        .agg(
            F.sum("line_revenue").alias("total_revenue"),
            F.sum("quantity").alias("total_units_sold"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.max("order_date").alias("last_sold_date"),
        )
    )

    # Rank products within their category by revenue -- the kind of
    # window-function analytics that's awkward in plain pandas at scale
    # but idiomatic in Spark.
    category_window = Window.partitionBy("category").orderBy(F.col("total_revenue").desc())
    product_perf = product_perf.withColumn(
        "rank_in_category", F.rank().over(category_window)
    )

    return product_perf.orderBy(F.col("total_revenue").desc())


def main() -> None:
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("product_performance")
        .getOrCreate()
    )

    try:
        order_items_df = read_table(spark, args.jdbc_url, args.db_user, args.db_password, f"{args.schema}.stg_order_items")
        orders_df = read_table(spark, args.jdbc_url, args.db_user, args.db_password, f"{args.schema}.stg_orders")
        products_df = read_table(spark, args.jdbc_url, args.db_user, args.db_password, f"{args.schema}.stg_products")

        result = compute_product_performance(order_items_df, orders_df, products_df)

        row_count = result.count()
        print(f"[product_performance] computed metrics for {row_count} products")

        result.write.mode("overwrite").parquet(args.output_path)
        print(f"[product_performance] wrote output to {args.output_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
