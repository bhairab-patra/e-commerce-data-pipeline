# Architecture Deep Dive — How Amazon/Flipkart Scale Companies Build This

## The Problem at Scale

At 10M+ orders/day, a simple ETL doesn't work because:
- A single DB query for "daily revenue" takes minutes and kills the OLTP DB
- Late-arriving data (CDC lag, network retries) corrupts aggregates
- Schema changes in source systems break downstream pipelines
- Multiple teams (finance, product, ML) need different views of the same data

This is why **Medallion Architecture** with a **Data Lakehouse** exists.

---

## Layer-by-Layer Explanation

### 1. Ingestion Layer

**Two paths run simultaneously:**

```
Real-time path:  App DB → Debezium (binlog) → Kafka → Spark Streaming → Bronze
Batch path:      App DB → Nightly dump → S3 landing zone → Spark Batch → Bronze
```

Why both? Real-time for low-latency (fraud detection, live dashboards).
Batch for reliability and reprocessing history.

**Debezium** reads MySQL binary log (not the DB itself), so zero load on production DB.

**Kafka** decouples producers from consumers. 10 different teams can consume
the same `ecommerce.orders` topic independently without impacting each other.
This is the event bus pattern used by every large tech company.

**Schema Registry** + **Avro** = producers and consumers agree on data shape.
If a producer adds a field incompatibly, the Schema Registry rejects the publish.
This prevents silent data corruption downstream.

---

### 2. Bronze Zone (Raw)

```
/datalake/bronze/orders/year=2026/month=06/day=29/part-0001.parquet
```

**Rules:**
- Stored exactly as received (no transformation)
- Schema enforced via Spark — bad rows go to `_quarantine/`
- Delta Lake format: ACID + time-travel (re-query yesterday's raw data any time)
- Partitioned by `year/month/day` — Spark reads only the relevant partition

**Why Delta Lake over raw Parquet?**
- Concurrent writes from streaming + batch without corruption
- `OPTIMIZE` + `ZORDER` for faster queries (like clustered indexes in SQL)
- `VACUUM` removes old files automatically

---

### 3. Silver Zone (Cleaned)

```
/datalake/silver/order_line_items/year=2026/month=06/day=29/
```

**What happens here:**
1. **Deduplication** — same order can arrive via CDC + batch; keep the latest
2. **Null handling** — tag bad rows with `dq_passed=false` (don't delete)
3. **Explode arrays** — `orders.items[]` → one row per line item (analytics-friendly)
4. **Enrich** — join customer segment from `silver/customers`
5. **Standardise** — all currencies converted to USD using exchange rate lookup

Silver is what 80% of SQL analysts query daily.

---

### 4. Gold Zone (Business Aggregates)

```
/datalake/gold/sales_daily/year=2026/month=06/
```

Pre-aggregated tables at business granularity.
Queries that take 10 minutes on Silver take < 5 seconds on Gold.

Examples:
- `gold.sales_daily` — GMV × category × day (CEO dashboard)
- `gold.customer_360` — lifetime value, RFM score per customer (CRM)
- `gold.product_performance` — revenue rank per product (merchandising)
- `gold.live_gmv` — 5-min rolling window (real-time order ops screen)

---

### 5. dbt Layer (SQL Transformations)

dbt sits on top of Gold (and sometimes Silver) and provides:
- **Lineage graph** — auto-generated, shows which table feeds which
- **Tests** — `not_null`, `unique`, `accepted_values` on every column
- **Documentation** — every model has a description queryable via dbt docs
- **Modularity** — staging → intermediate → marts pattern

Who writes dbt? **Data Analysts and Analytics Engineers** — they don't need Spark/Python.
They write SQL and dbt handles dependency ordering and materialisation.

---

### 6. Airflow (Orchestration)

Airflow is NOT a compute engine. It just:
- Schedules jobs (DAG = Directed Acyclic Graph)
- Passes parameters between tasks
- Retries on failure
- Sends alerts to Slack/email

A DAG for this pipeline:

```
start
  ├── bronze_orders ──┐
  ├── bronze_products ─┤
  └── bronze_customers ┘
                       └── dq_bronze
                                    └── silver_orders ──┐
                                    └── silver_products ─┘
                                                         └── gold_sales
                                                                       └── dq_gold
                                                                                  └── dbt_run
                                                                                             └── notify
```

---

### 7. Data Quality Gates (Great Expectations)

Between every layer, GE runs validations. If critical checks fail:
- Pipeline **stops** (raises exception → Airflow marks task as failed)
- Team gets Slack alert with which rows failed which expectation
- Bad data never makes it to Gold where analysts trust it

Critical vs warning checks:
- `order_id is not null` — **critical** (blocks pipeline)
- `total_amount < 500000` — **warning** (alerts but continues)

---

## Scalability Decisions

| Decision | Why |
|----------|-----|
| Partitioning by year/month/day | Spark reads 1 partition instead of full table — 100x faster |
| Delta Lake over raw Parquet | ACID + concurrent writes + time-travel for reprocessing |
| Adaptive Query Execution (AQE) | Handles skewed data (e.g., one seller has 80% of orders) |
| SparkSubmitOperator in Airflow | Airflow doesn't do compute; Spark cluster scales independently |
| Schema Registry + Avro | Prevents schema drift from breaking the entire pipeline |
| Separate streaming + batch | Streaming for low latency; batch for correctness (late data) |
| Kubernetes + Spark Operator | Each job gets exactly the resources it needs; scales to 1000 executors |

---

## What Flipkart / Amazon Add on Top

1. **Data Catalog** (Apache Atlas / AWS Glue) — automatic discovery, tagging, lineage
2. **Column-level lineage** — which source column feeds which dashboard cell
3. **Cost governance** — track Spark job cost per team; charge-back model
4. **ML Feature Store** — Gold tables are registered as features for ML models (Feast / Hopsworks)
5. **Data Contracts** — producers sign a contract defining the schema; breaking it triggers alerts
6. **Multi-region replication** — data lake replicated across regions for DR and local analytics
