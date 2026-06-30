"""
BRONZE LAYER — Orders Ingestion
================================
Reads raw order events from Kafka topic `ecommerce.orders` (or a daily S3 dump)
and writes them to the Bronze zone as Parquet with enforced schema.

Bronze = no transformation, no cleaning. Store exactly what arrived.
Only add: ingestion_timestamp, source_system, partition columns (year/month/day).

Run:
    spark-submit processing/spark/bronze/ingest_orders.py \
        --mode batch \
        --date 2026-06-29
"""
import argparse
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DecimalType, TimestampType, ArrayType
)
from processing.spark.session import get_spark_session
from config.settings import DATALAKE, KAFKA
from utils.logger import get_logger

log = get_logger("bronze.orders")

ORDER_SCHEMA = StructType([
    StructField("order_id",       StringType(),  nullable=False),
    StructField("customer_id",    StringType(),  nullable=False),
    StructField("order_status",   StringType(),  nullable=True),
    StructField("total_amount",   DecimalType(18, 2), nullable=True),
    StructField("currency",       StringType(),  nullable=True),
    StructField("items",          ArrayType(StructType([
        StructField("product_id", StringType(), nullable=False),
        StructField("qty",        LongType(),   nullable=True),
        StructField("unit_price", DecimalType(18, 2), nullable=True),
    ])), nullable=True),
    StructField("placed_at",      TimestampType(), nullable=True),
    StructField("updated_at",     TimestampType(), nullable=True),
])


def run_batch(spark, run_date: date):
    """Nightly batch: read from S3 landing zone → Bronze Parquet."""
    raw_path = f"s3a://ecommerce-raw/orders/date={run_date}/"

    log.info(f"Reading raw orders from {raw_path}")

    df = (
        spark.read
        .schema(ORDER_SCHEMA)       # enforce; bad rows go to quarantine
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(raw_path)
    )

    # Add standard Bronze metadata columns
    df = (
        df
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("source_system", F.lit("mysql_orders"))
        .withColumn("year",  F.year("placed_at"))
        .withColumn("month", F.month("placed_at"))
        .withColumn("day",   F.dayofmonth("placed_at"))
    )

    # Separate clean rows from corrupt ones
    clean_df = df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
    bad_df   = df.filter(F.col("_corrupt_record").isNotNull())

    output_path = f"{DATALAKE.bronze_path}/orders"
    log.info(f"Writing {clean_df.count()} clean rows to {output_path}")

    (
        clean_df.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"year={run_date.year} AND month={run_date.month} AND day={run_date.day}")
        .partitionBy("year", "month", "day")
        .save(output_path)
    )

    # Quarantine corrupt records for investigation
    if bad_df.count() > 0:
        quarantine_path = f"{DATALAKE.bronze_path}/_quarantine/orders/date={run_date}"
        log.warning(f"Writing {bad_df.count()} corrupt records to quarantine: {quarantine_path}")
        bad_df.write.mode("overwrite").json(quarantine_path)

    log.info("Bronze orders ingestion complete.")


def run_streaming(spark):
    """Real-time path: Kafka → Bronze (micro-batch every 30 seconds)."""
    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA.bootstrap_servers)
        .option("subscribe", KAFKA.topic_orders)
        .option("startingOffsets", "latest")
        .load()
    )

    # Kafka value is bytes → decode → parse JSON
    parsed = (
        df.select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("data"),
            F.col("timestamp").alias("kafka_ts")
        )
        .select("data.*", "kafka_ts")
        .withColumn("year",  F.year("placed_at"))
        .withColumn("month", F.month("placed_at"))
        .withColumn("day",   F.dayofmonth("placed_at"))
    )

    return (
        parsed.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{DATALAKE.bronze_path}/_checkpoints/orders")
        .partitionBy("year", "month", "day")
        .trigger(processingTime="30 seconds")
        .start(f"{DATALAKE.bronze_path}/orders")
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["batch", "streaming"], default="batch")
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()

    spark = get_spark_session("bronze-orders")

    if args.mode == "batch":
        run_batch(spark, args.date)
    else:
        query = run_streaming(spark)
        query.awaitTermination()

    spark.stop()
