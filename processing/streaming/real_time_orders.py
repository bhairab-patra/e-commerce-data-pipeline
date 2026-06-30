"""
STREAMING — Real-Time Order Processing
========================================
Spark Structured Streaming job.
Kafka topic `ecommerce.orders` → Bronze Delta Lake (micro-batch: 30 seconds)

Also computes a 5-minute rolling window of live GMV and writes to
a "streaming_kpis" table that the real-time dashboard reads.

Architecture note:
  Lambda architecture pattern — this job runs 24x7 alongside the nightly
  batch jobs. The batch jobs overwrite historical partitions with
  fully-accurate data; the streaming job provides low-latency approximations.

Run:
    spark-submit processing/streaming/real_time_orders.py
"""
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DecimalType, TimestampType
from processing.spark.session import get_spark_session
from config.settings import DATALAKE, KAFKA
from utils.logger import get_logger

log = get_logger("streaming.orders")

ORDER_SCHEMA = StructType([
    StructField("order_id",     StringType(),        nullable=False),
    StructField("customer_id",  StringType(),        nullable=False),
    StructField("total_amount", DecimalType(18, 2),  nullable=True),
    StructField("placed_at",    TimestampType(),     nullable=True),
    StructField("order_status", StringType(),        nullable=True),
])


def start_streaming_job(spark):
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA.bootstrap_servers)
        .option("subscribe", KAFKA.topic_orders)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream
        .select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("d"),
            F.col("timestamp").alias("kafka_ingest_ts"),
        )
        .select("d.*", "kafka_ingest_ts")
    )

    # ── Sink 1: Append raw events to Bronze Delta ──────────────────────────
    bronze_query = (
        parsed
        .withColumn("year",  F.year("placed_at"))
        .withColumn("month", F.month("placed_at"))
        .withColumn("day",   F.dayofmonth("placed_at"))
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{DATALAKE.bronze_path}/_checkpoints/orders_stream")
        .partitionBy("year", "month", "day")
        .trigger(processingTime="30 seconds")
        .start(f"{DATALAKE.bronze_path}/orders")
    )

    # ── Sink 2: 5-minute rolling GMV (for live dashboard) ──────────────────
    windowed_gmv = (
        parsed
        .withWatermark("placed_at", "1 minute")   # late data tolerance
        .groupBy(F.window("placed_at", "5 minutes"))
        .agg(
            F.sum("total_amount").alias("gmv_5min"),
            F.count("order_id").alias("orders_5min"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "gmv_5min",
            "orders_5min",
        )
    )

    kpi_query = (
        windowed_gmv.writeStream
        .format("delta")
        .outputMode("update")
        .option("checkpointLocation", f"{DATALAKE.gold_path}/_checkpoints/live_gmv")
        .trigger(processingTime="30 seconds")
        .start(f"{DATALAKE.gold_path}/live_gmv")
    )

    log.info("Streaming jobs started. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    spark = get_spark_session("streaming-orders")
    start_streaming_job(spark)
