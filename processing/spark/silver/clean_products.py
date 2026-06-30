"""
SILVER — Products Cleaning (SCD Type 2)
=========================================
Handles Slowly Changing Dimension Type 2 for the products table.
Each change to a product (price, stock, category) creates a new row
with effective_from / effective_to dates. The current active row has is_current=True.

This allows analysts to answer: "What was the price of PROD-000123 on June 1st?"
"""
from datetime import date
import argparse
from pyspark.sql import functions as F, Window
from processing.spark.session import get_spark_session
from config.settings import DATALAKE
from utils.logger import get_logger

log = get_logger("silver.products")


def apply_scd2(new_df, existing_silver_df):
    """
    Merge new product data into SCD2 silver table:
    - Close old record (set effective_to, is_current=False)
    - Insert new record (effective_from=today, is_current=True)
    Unchanged records are untouched.
    """
    # Products where key attributes changed
    changed = (
        new_df.alias("new")
        .join(
            existing_silver_df.filter(F.col("is_current") == True).alias("old"),
            on="product_id",
            how="inner"
        )
        .filter(
            (F.col("new.price")    != F.col("old.price")) |
            (F.col("new.category") != F.col("old.category")) |
            (F.col("new.stock_qty") != F.col("old.stock_qty"))
        )
        .select("new.*")
    )
    return changed


def run(spark, run_date: date):
    bronze_path = f"{DATALAKE.bronze_path}/products"
    silver_path = f"{DATALAKE.silver_path}/products"

    new_df = (
        spark.read.format("delta").load(bronze_path)
             .filter(
                 (F.col("year")  == run_date.year) &
                 (F.col("month") == run_date.month) &
                 (F.col("day")   == run_date.day)
             )
             .dropDuplicates(["product_id"])  # keep one record per product
    )

    try:
        existing_df = spark.read.format("delta").load(silver_path)
    except Exception:
        existing_df = spark.createDataFrame([], new_df.schema)

    changed_products = apply_scd2(new_df, existing_df)

    if changed_products.count() == 0:
        log.info("No product changes detected for this run.")
        return

    scd2_records = (
        changed_products
        .withColumn("effective_from", F.lit(str(run_date)))
        .withColumn("effective_to",   F.lit("9999-12-31"))
        .withColumn("is_current",     F.lit(True))
        .withColumn("silver_processed_ts", F.current_timestamp())
    )

    # Delta MERGE to update old records and insert new ones
    from delta.tables import DeltaTable
    if DeltaTable.isDeltaTable(spark, silver_path):
        delta_table = DeltaTable.forPath(spark, silver_path)
        delta_table.alias("old").merge(
            scd2_records.alias("new"),
            "old.product_id = new.product_id AND old.is_current = true"
        ).whenMatchedUpdate(set={
            "effective_to": F.lit(str(run_date)),
            "is_current":   F.lit(False),
        }).execute()

    scd2_records.write.format("delta").mode("append").save(silver_path)
    log.info(f"SCD2 applied for {changed_products.count()} products.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()
    spark = get_spark_session("silver-products")
    run(spark, args.date)
    spark.stop()
