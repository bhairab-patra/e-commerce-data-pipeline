# Ecommerce Data Pipeline — Industry-Grade Architecture (2026)

Scalable data pipeline handling **millions of records** using the **Medallion Architecture**
(Bronze → Silver → Gold), modelled after how Amazon, Flipkart, Meesho, and similar companies
build their data platforms.

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────────────┐ │
│  │ MySQL/PG │  │ MongoDB  │  │ REST APIs│  │ Clickstream / Kafka  │ │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘  └──────────┬───────────┘ │
└───────┼─────────────┼─────────────┼────────────────────┼─────────────┘
        │ CDC         │ Change Feed │ Pull               │ Event Stream
        ▼             ▼             ▼                    ▼
┌──────────────────────────────────────────────────────────────────────┐
│                     INGESTION LAYER                                  │
│  ┌──────────────────────┐      ┌──────────────────────────────────┐  │
│  │  Debezium (CDC)      │      │  Apache Kafka (Event Bus)        │  │
│  │  MySQL Binlog reader │      │  Topics: orders, products,       │  │
│  │  → Kafka topics      │      │  customers, inventory, clicks    │  │
│  └──────────────────────┘      └──────────────────────────────────┘  │
│                                                                      │
│  ┌──────────────────────────────────────────────────────────────┐    │
│  │  Batch Ingestion (nightly) — S3/HDFS file landing zone       │    │
│  └──────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│                  DATA LAKE (Hadoop / S3 / ADLS)                      │
│                                                                      │
│   BRONZE ZONE          SILVER ZONE           GOLD ZONE              │
│   (Raw / As-Is)        (Cleaned/Validated)   (Business Aggregates)  │
│                                                                      │
│   /datalake/           /datalake/            /datalake/             │
│   bronze/              silver/               gold/                  │
│   ├── orders/          ├── orders/           ├── sales_daily/       │
│   ├── products/        ├── products/         ├── customer_360/      │
│   ├── customers/       ├── customers/        ├── funnel_analysis/   │
│   ├── inventory/       ├── inventory/        ├── product_perf/      │
│   └── clickstream/     └── clickstream/      └── revenue_mart/     │
│                                                                      │
│   Format: Parquet + Delta Lake / Apache Iceberg                     │
│   Partitioning: year/month/day                                      │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│                  PROCESSING LAYER (PySpark)                          │
│                                                                      │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────────────┐ │
│  │ Bronze Jobs    │  │ Silver Jobs    │  │ Gold Jobs              │ │
│  │ Raw → Parquet  │  │ Clean/Validate │  │ Aggregations/KPIs      │ │
│  │ Schema enforce │  │ Dedup/Enrich   │  │ Business metrics       │ │
│  └────────────────┘  └────────────────┘  └────────────────────────┘ │
│                                                                      │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │ Spark Structured Streaming — real-time order processing        │  │
│  │ Kafka → Spark → Delta Lake (micro-batch every 30 seconds)      │  │
│  └────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│               TRANSFORMATION LAYER (dbt)                             │
│                                                                      │
│  staging/      →   intermediate/     →    marts/                    │
│  (source views)    (business logic)       (final models)            │
│                                                                      │
│  Gold Zone tables → dbt → Hive / Trino / Redshift / BigQuery        │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│               ORCHESTRATION (Apache Airflow)                         │
│                                                                      │
│  DAGs:                                                               │
│  • ecommerce_batch_pipeline  (daily at 2 AM)                        │
│  • ecommerce_streaming_check (every 30 min health)                  │
│  • dbt_transformation        (daily at 5 AM post-spark)             │
│  • data_quality_check        (post every layer)                     │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│               SERVING LAYER                                          │
│                                                                      │
│  ┌─────────────┐  ┌──────────────┐  ┌──────────────────────────┐   │
│  │  Apache     │  │  Elasticsearch│  │  BI Tools                │   │
│  │  Hive/Trino │  │  (search)    │  │  Superset / Metabase      │   │
│  └─────────────┘  └──────────────┘  └──────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│               OBSERVABILITY                                          │
│  Great Expectations (data quality) + Prometheus + Grafana + Slack   │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Technology Stack

| Layer            | Technology                              | Purpose                              |
|------------------|-----------------------------------------|--------------------------------------|
| Ingestion        | Apache Kafka, Debezium                  | Event streaming, CDC                 |
| Data Lake        | Hadoop HDFS / AWS S3 / Azure ADLS       | Raw + processed storage              |
| Table Format     | Apache Iceberg / Delta Lake             | ACID, time-travel, schema evolution  |
| Batch Processing | Apache Spark (PySpark) 3.5+             | Large-scale ETL                      |
| Stream Processing| Spark Structured Streaming              | Near real-time                       |
| Transformation   | dbt (data build tool)                   | SQL-based transformations + lineage  |
| Orchestration    | Apache Airflow 2.x                      | DAG scheduling + monitoring          |
| Data Quality     | Great Expectations                      | Automated quality checks             |
| Query Engine     | Apache Trino / Hive                     | Ad-hoc SQL over data lake            |
| Catalog          | Apache Atlas / AWS Glue Catalog         | Data discovery + lineage             |
| Monitoring       | Prometheus + Grafana + Alertmanager     | Metrics + alerting                   |
| Containerization | Docker + Kubernetes                     | Deployment at scale                  |
| Secrets          | HashiCorp Vault / AWS Secrets Manager   | Credential management                |

---

## Project Folder Structure

```
DATA-PIPELINE/
├── ingestion/                  # Data ingestion layer
│   ├── kafka/                  # Kafka producers/consumers
│   │   └── schemas/            # Avro schemas (Schema Registry)
│   ├── cdc/                    # Debezium CDC configs
│   └── batch/                  # File/API batch ingestion
│
├── processing/                 # PySpark jobs
│   ├── spark/
│   │   ├── bronze/             # Raw → Parquet (schema enforced)
│   │   ├── silver/             # Clean, deduplicate, enrich
│   │   └── gold/               # Business aggregates / KPIs
│   └── streaming/              # Spark Structured Streaming
│
├── dbt/                        # SQL transformations
│   ├── models/
│   │   ├── staging/            # 1:1 raw source models
│   │   ├── intermediate/       # Business logic joins
│   │   └── marts/              # Final business-facing models
│   │       ├── finance/
│   │       ├── product/
│   │       └── customer/
│   ├── tests/                  # dbt tests
│   ├── macros/                 # Reusable SQL macros
│   └── seeds/                  # Static reference data
│
├── airflow/                    # Workflow orchestration
│   ├── dags/                   # DAG definitions
│   ├── plugins/operators/      # Custom operators
│   └── config/
│
├── data_quality/               # Great Expectations suites
│   ├── expectations/
│   └── validators/
│
├── config/                     # Central configuration
├── utils/                      # Shared utilities
├── infrastructure/
│   ├── docker/                 # Dockerfiles
│   └── k8s/                    # Kubernetes manifests
├── tests/
│   ├── unit/
│   └── integration/
└── docs/                       # Architecture diagrams, runbooks
```

---

## How to Run (Local Dev)

```bash
# 1. Start all services
docker-compose up -d

# 2. Verify Kafka, Spark, Airflow are up
docker-compose ps

# 3. Run bronze ingestion job
spark-submit processing/spark/bronze/ingest_orders.py

# 4. Run silver cleaning job
spark-submit processing/spark/silver/clean_orders.py

# 5. Run gold aggregation
spark-submit processing/spark/gold/sales_aggregates.py

# 6. Run dbt transformations
cd dbt && dbt run --profiles-dir . --target dev

# 7. Trigger Airflow DAG manually
airflow dags trigger ecommerce_batch_pipeline
```

---

## Data Flow for Orders (Example End-to-End)

```
Customer places order
      │
      ▼
MySQL DB (orders table)
      │ Debezium CDC
      ▼
Kafka topic: ecommerce.orders
      │ Spark Structured Streaming (real-time path)
      │ OR Batch ingestion job (nightly path)
      ▼
HDFS/S3: /datalake/bronze/orders/year=2026/month=06/day=29/
      │ PySpark Silver job
      ▼
HDFS/S3: /datalake/silver/orders/ (cleaned, validated, deduped)
      │ PySpark Gold job
      ▼
HDFS/S3: /datalake/gold/sales_daily/ (aggregated metrics)
      │ dbt models
      ▼
Hive / Trino tables → BI Dashboard (Superset)
```

---

## Key Design Decisions

1. **Iceberg over Hive tables** — supports ACID, time-travel queries, schema evolution without rewrites
2. **Medallion Architecture** — clear separation of raw/clean/business layers; each independently queryable
3. **Partitioning strategy** — `year/month/day` for time-series data; `category_id` for products
4. **Idempotent jobs** — every Spark job can be re-run safely (overwrite partitions, not full table)
5. **Schema Registry** — all Kafka messages use Avro + Confluent Schema Registry to enforce contracts
6. **dbt for SQL lineage** — data analysts write dbt models; lineage is auto-documented
7. **Great Expectations** — data quality gates between Bronze → Silver → Gold transitions
