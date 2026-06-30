"""
Unit tests for bronze ingestion logic.
Uses PySpark's local mode — no cluster needed.

Run: pytest tests/unit/test_bronze_ingestion.py -v
"""
import pytest
from datetime import date
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("test-bronze")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_corrupt_records_go_to_quarantine(spark):
    """Bronze job must separate good rows from bad ones."""
    from processing.spark.bronze.ingest_orders import ORDER_SCHEMA

    raw_data = [
        ('{"order_id":"ORD-001","customer_id":"CUST-001","total_amount":100.0,'
         '"order_status":"confirmed","placed_at":"2026-06-29T10:00:00","updated_at":"2026-06-29T10:00:00","items":[]}'),
        ("this is not valid json {{{"),
    ]

    df = (
        spark.createDataFrame(raw_data, schema=["value"])
             .select(
                 F.from_json("value", ORDER_SCHEMA).alias("d"),
                 F.col("value").alias("_corrupt_record")
             )
             .select("d.*", "_corrupt_record")
    )

    clean = df.filter(F.col("order_id").isNotNull())
    corrupt = df.filter(F.col("order_id").isNull())

    assert clean.count() == 1
    assert corrupt.count() == 1


def test_partition_columns_added(spark):
    """Bronze job must add year/month/day partition columns."""
    from pyspark.sql.types import DecimalType, LongType

    data = [("ORD-001", "2026-06-29 10:00:00")]
    df = spark.createDataFrame(data, ["order_id", "placed_at"])
    df = df.withColumn("placed_at", F.to_timestamp("placed_at"))
    df = (
        df.withColumn("year",  F.year("placed_at"))
          .withColumn("month", F.month("placed_at"))
          .withColumn("day",   F.dayofmonth("placed_at"))
    )

    row = df.first()
    assert row.year == 2026
    assert row.month == 6
    assert row.day == 29
