"""
Unit tests for Silver cleaning logic.
Focus on deduplication and data quality validation.

Run: pytest tests/unit/test_silver_cleaning.py -v
"""
import pytest
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("test-silver")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def test_deduplication_keeps_latest(spark):
    """Silver dedup: same order_id with 2 timestamps → keep the latest."""
    from processing.spark.silver.clean_orders import deduplicate

    data = [
        ("ORD-001", "CUST-001", "confirmed", datetime(2026, 6, 29, 10, 0, 0)),
        ("ORD-001", "CUST-001", "shipped",   datetime(2026, 6, 29, 12, 0, 0)),  # newer
    ]
    df = spark.createDataFrame(data, ["order_id", "customer_id", "order_status", "updated_at"])

    result = deduplicate(df)
    assert result.count() == 1
    assert result.first().order_status == "shipped"


def test_dq_flag_null_order_id(spark):
    """Silver DQ: rows with null order_id must have dq_passed=False."""
    from processing.spark.silver.clean_orders import validate

    data = [(None, "CUST-001", 100.0), ("ORD-001", "CUST-001", 50.0)]
    df = spark.createDataFrame(data, ["order_id", "customer_id", "total_amount"])

    result = validate(df)
    rows = {r.order_id: r.dq_passed for r in result.collect()}
    assert rows[None]    == False
    assert rows["ORD-001"] == True


def test_dq_flag_negative_amount(spark):
    from processing.spark.silver.clean_orders import validate

    data = [("ORD-002", "CUST-001", -50.0)]
    df = spark.createDataFrame(data, ["order_id", "customer_id", "total_amount"])

    result = validate(df)
    assert result.first().dq_passed == False
