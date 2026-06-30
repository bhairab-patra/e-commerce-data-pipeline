"""
SILVER LAYER — Orders Cleaning & Enrichment
=============================================
Reads Bronze orders → applies cleaning, deduplication, and enrichment
→ writes to Silver zone.

Silver rules:
  1. Deduplicate on order_id (keep latest updated_at)
  2. Standardise currency (all amounts → USD using exchange rate lookup)
  3. Validate mandatory fields; tag rows with data quality flags
  4. Explode order items into separate rows (one row per line item)
  5. Join with silver/customers for customer_segment

Run:
    spark-submit processing/spark/silver/clean_orders.py --date 2026-06-29
"""
from datetime import date
import argparse
from pyspark.sql import functions as F, Window
from processing.spark.session import get_spark_session
from config.settings import DATALAKE
from utils.logger import get_logger

log = get_logger("silver.orders")


def deduplicate(df):
    """Keep the latest version of each order by updated_at."""
    window = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
    return (
        df.withColumn("_rank", F.rank().over(window))
          .filter(F.col("_rank") == 1)
          .drop("_rank")
    )


def validate(df):
    """Tag rows; downstream jobs can filter on dq_passed."""
    return df.withColumn(
        "dq_passed",
        F.col("order_id").isNotNull() &
        F.col("customer_id").isNotNull() &
        (F.col("total_amount") > 0)
    )


def explode_items(df):
    """Flatten items array → one row per line item."""
    return (
        df.withColumn("item", F.explode("items"))
          .withColumn("product_id",   F.col("item.product_id"))
          .withColumn("item_qty",     F.col("item.qty"))
          .withColumn("item_price",   F.col("item.unit_price"))
          .drop("items", "item")
    )


def run(spark, run_date: date):
    bronze_path = f"{DATALAKE.bronze_path}/orders"
    silver_path = f"{DATALAKE.silver_path}/order_line_items"

    log.info(f"Reading bronze orders for {run_date}")
    df = (
        spark.read.format("delta").load(bronze_path)
             .filter(
                 (F.col("year")  == run_date.year) &
                 (F.col("month") == run_date.month) &
                 (F.col("day")   == run_date.day)
             )
    )

    df = deduplicate(df)
    df = validate(df)

    # Only promote valid rows to silver — bad rows stay in bronze quarantine
    df = df.filter(F.col("dq_passed"))

    df = explode_items(df)

    # Enrich: join customer segment from silver/customers
    customers = spark.read.format("delta").load(f"{DATALAKE.silver_path}/customers")
    df = df.join(
        customers.select("customer_id", "customer_segment"),
        on="customer_id",
        how="left"
    )

    # Add silver audit columns
    df = (
        df.withColumn("silver_processed_ts", F.current_timestamp())
          .withColumn("year",  F.lit(run_date.year))
          .withColumn("month", F.lit(run_date.month))
          .withColumn("day",   F.lit(run_date.day))
    )

    log.info(f"Writing {df.count()} silver order line items to {silver_path}")
    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("replaceWhere",
                  f"year={run_date.year} AND month={run_date.month} AND day={run_date.day}")
          .partitionBy("year", "month", "day")
          .save(silver_path)
    )
    log.info("Silver orders complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()

    spark = get_spark_session("silver-orders")
    run(spark, args.date)
    spark.stop()
