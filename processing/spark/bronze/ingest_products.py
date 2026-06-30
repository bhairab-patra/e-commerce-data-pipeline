"""
BRONZE — Products Ingestion
Same pattern as ingest_orders.py. Reads product catalog changes from
Kafka topic `ecommerce.products` or nightly S3 dump.

Products change less frequently than orders so batch mode is the primary path.
SCD2 (Slowly Changing Dimension Type 2) is applied in the Silver layer.
"""
import argparse
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, LongType, TimestampType
from processing.spark.session import get_spark_session
from config.settings import DATALAKE
from utils.logger import get_logger

log = get_logger("bronze.products")

PRODUCT_SCHEMA = StructType([
    StructField("product_id",   StringType(),       nullable=False),
    StructField("sku",          StringType(),       nullable=True),
    StructField("product_name", StringType(),       nullable=True),
    StructField("category",     StringType(),       nullable=True),
    StructField("brand",        StringType(),       nullable=True),
    StructField("price",        DecimalType(18,2),  nullable=True),
    StructField("stock_qty",    LongType(),         nullable=True),
    StructField("seller_id",    StringType(),       nullable=True),
    StructField("created_at",   TimestampType(),    nullable=True),
    StructField("updated_at",   TimestampType(),    nullable=True),
])


def run(spark, run_date: date):
    raw_path = f"s3a://ecommerce-raw/products/date={run_date}/"
    out_path = f"{DATALAKE.bronze_path}/products"

    df = (
        spark.read.schema(PRODUCT_SCHEMA)
             .option("mode", "PERMISSIVE")
             .option("columnNameOfCorruptRecord", "_corrupt_record")
             .json(raw_path)
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("year",  F.year("updated_at"))
        .withColumn("month", F.month("updated_at"))
        .withColumn("day",   F.dayofmonth("updated_at"))
    )

    clean_df = df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")

    (
        clean_df.write.format("delta").mode("overwrite")
        .option("replaceWhere",
                f"year={run_date.year} AND month={run_date.month} AND day={run_date.day}")
        .partitionBy("year", "month", "day")
        .save(out_path)
    )
    log.info(f"Bronze products done: {clean_df.count()} rows")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()
    spark = get_spark_session("bronze-products")
    run(spark, args.date)
    spark.stop()
