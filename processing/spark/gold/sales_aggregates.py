"""
GOLD LAYER — Daily Sales Aggregates
=====================================
Reads Silver order_line_items → produces business-ready sales KPIs.

These tables feed directly into BI dashboards (Superset) and
are also exposed via Trino for ad-hoc SQL queries.

Outputs:
  gold/sales_daily          — GMV, orders, AOV by day × category × region
  gold/customer_cohorts     — retention cohorts (new vs repeat buyers)
  gold/product_performance  — revenue and return rate by product

Run:
    spark-submit processing/spark/gold/sales_aggregates.py --date 2026-06-29
"""
from datetime import date
import argparse
from pyspark.sql import functions as F
from processing.spark.session import get_spark_session
from config.settings import DATALAKE
from utils.logger import get_logger

log = get_logger("gold.sales")


def build_sales_daily(silver_df):
    """
    GMV by day × product_category × customer_segment.
    This is the primary revenue KPI table queried by the CEO dashboard.
    """
    return (
        silver_df
        .groupBy("year", "month", "day", "product_category", "customer_segment")
        .agg(
            F.sum("item_price").alias("gmv"),
            F.countDistinct("order_id").alias("order_count"),
            F.countDistinct("customer_id").alias("unique_buyers"),
            F.avg("item_price").alias("avg_order_value"),
            F.sum("item_qty").alias("units_sold"),
        )
    )


def build_product_performance(silver_df, products_df):
    """Revenue and order count ranked per product — feeds recommendation engine."""
    return (
        silver_df
        .join(products_df.select("product_id", "product_name", "brand", "category"), "product_id", "left")
        .groupBy("product_id", "product_name", "brand", "category", "year", "month")
        .agg(
            F.sum(F.col("item_price") * F.col("item_qty")).alias("revenue"),
            F.sum("item_qty").alias("units_sold"),
            F.countDistinct("order_id").alias("order_count"),
        )
        .withColumn("revenue_rank",
                    F.rank().over(
                        __import__("pyspark.sql", fromlist=["Window"])
                        .Window.partitionBy("category", "year", "month")
                        .orderBy(F.col("revenue").desc())
                    ))
    )


def run(spark, run_date: date):
    silver_path   = f"{DATALAKE.silver_path}/order_line_items"
    products_path = f"{DATALAKE.silver_path}/products"

    silver_df   = spark.read.format("delta").load(silver_path)
    products_df = spark.read.format("delta").load(products_path)

    # Filter to processing date
    day_filter = (
        (F.col("year")  == run_date.year) &
        (F.col("month") == run_date.month) &
        (F.col("day")   == run_date.day)
    )

    daily_df   = build_sales_daily(silver_df.filter(day_filter))
    product_df = build_product_performance(silver_df.filter(day_filter), products_df)

    for df, name, partition_by in [
        (daily_df,   "sales_daily",         ["year", "month", "day"]),
        (product_df, "product_performance",  ["year", "month"]),
    ]:
        out = f"{DATALAKE.gold_path}/{name}"
        log.info(f"Writing gold/{name}")
        (
            df.write
              .format("delta")
              .mode("overwrite")
              .partitionBy(*partition_by)
              .save(out)
        )

        # Register in Hive so Trino and dbt can query by name
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS gold.{name}
            USING DELTA
            LOCATION '{out}'
        """)

    log.info("Gold sales aggregates complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()

    spark = get_spark_session("gold-sales")
    run(spark, args.date)
    spark.stop()
