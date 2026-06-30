"""
Central configuration — all environment-specific values come from .env.
Spark jobs, Airflow DAGs, and dbt profiles all import from here.
"""
import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class DataLakeConfig:
    bronze_path: str = os.getenv("BRONZE_PATH", "s3a://ecommerce-datalake/bronze")
    silver_path: str = os.getenv("SILVER_PATH", "s3a://ecommerce-datalake/silver")
    gold_path: str = os.getenv("GOLD_PATH", "s3a://ecommerce-datalake/gold")
    # Partition format used across all jobs
    partition_cols: tuple = ("year", "month", "day")


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    schema_registry_url: str = os.getenv("KAFKA_SCHEMA_REGISTRY_URL", "http://localhost:8081")
    group_id: str = os.getenv("KAFKA_GROUP_ID", "ecommerce-pipeline")

    # Topic names — centralised so renaming is a one-line change
    topic_orders: str = "ecommerce.orders"
    topic_products: str = "ecommerce.products"
    topic_customers: str = "ecommerce.customers"
    topic_inventory: str = "ecommerce.inventory"
    topic_clickstream: str = "ecommerce.clickstream"


@dataclass(frozen=True)
class SparkConfig:
    master: str = os.getenv("SPARK_MASTER", "local[*]")
    app_name: str = os.getenv("SPARK_APP_NAME", "EcommercePipeline")
    executor_memory: str = os.getenv("SPARK_EXECUTOR_MEMORY", "4g")
    executor_cores: int = int(os.getenv("SPARK_EXECUTOR_CORES", "2"))
    hive_metastore_uri: str = os.getenv("HIVE_METASTORE_URI", "thrift://localhost:9083")


# Singletons used throughout the project
DATALAKE = DataLakeConfig()
KAFKA = KafkaConfig()
SPARK = SparkConfig()
