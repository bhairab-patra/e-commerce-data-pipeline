"""
SparkSession factory.
All Bronze/Silver/Gold jobs call get_spark_session() — never create sessions inline.

Key configs set here:
  - Delta Lake / Iceberg extensions
  - Hive metastore thrift URI (shared catalog between Spark, Trino, dbt)
  - S3A (or HDFS) connector settings
  - Adaptive query execution (AQE) for handling data skew at scale
"""
from pyspark.sql import SparkSession
from config.settings import SPARK


def get_spark_session(app_suffix: str = "") -> SparkSession:
    app_name = f"{SPARK.app_name}-{app_suffix}" if app_suffix else SPARK.app_name

    return (
        SparkSession.builder
        .appName(app_name)
        .master(SPARK.master)
        # ── Delta Lake ─────────────────────────────────────────────────────
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # ── Hive Metastore (shared with Trino + dbt) ───────────────────────
        .config("hive.metastore.uris", SPARK.hive_metastore_uri)
        .enableHiveSupport()
        # ── S3A / MinIO connector ──────────────────────────────────────────
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # ── Performance ────────────────────────────────────────────────────
        .config("spark.sql.adaptive.enabled", "true")             # AQE: handles skew
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", "200")            # tune per cluster size
        .config("spark.executor.memory", SPARK.executor_memory)
        .config("spark.executor.cores", str(SPARK.executor_cores))
        # ── Parquet optimisations ──────────────────────────────────────────
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.parquet.filterPushdown", "true")
        .getOrCreate()
    )
