# FLOW.md — End-to-End Execution Flow

This document explains **exactly what happens, step by step**, when the pipeline runs —
from a customer placing an order to a number appearing on the CEO's dashboard.
Read this after [README.md](README.md) and [docs/ARCHITECTURE_DEEP_DIVE.md](docs/ARCHITECTURE_DEEP_DIVE.md).

---

## 0. The Two Entry Points

Data enters the system through exactly two paths. Everything downstream is identical
regardless of which path the data came from.

```
PATH A (Real-time):  Customer action → MySQL → Debezium CDC → Kafka → Spark Streaming
PATH B (Batch):      Nightly export  → S3 landing zone → Spark Batch (Airflow-triggered)
```

---

## 1. PATH A — Real-Time Flow (event happens *now*)

### Step 1.1 — Customer places an order
The ecommerce web/app backend writes a row into MySQL `orders` table (normal `INSERT`).
**Nothing in this pipeline is involved yet** — this is the OLTP application layer.

### Step 1.2 — Debezium reads the binlog
[`ingestion/cdc/debezium_config.json`](ingestion/cdc/debezium_config.json) is deployed into Kafka Connect.
Debezium tails the MySQL **binary log** (not the table itself — zero load added to the live DB).
The moment the `INSERT` commits, Debezium emits an event.

**What happens internally:**
- Debezium serializes the row using the Avro schema in [`ingestion/kafka/schemas/order_schema.avsc`](ingestion/kafka/schemas/order_schema.avsc)
- Registers/validates the schema against Confluent Schema Registry (`localhost:8081`)
- Publishes the event to Kafka topic `ecommerce.orders`

If the schema doesn't match (e.g. backend added a field incompatibly) → **publish is rejected**.
This is the first quality gate, and it happens before any of our code runs.

### Step 1.3 — Spark Structured Streaming picks it up
[`processing/streaming/real_time_orders.py`](processing/streaming/real_time_orders.py) is a long-running job
(started once, runs 24×7) that subscribes to `ecommerce.orders`.

**What happens internally (runs every 30 seconds — a "micro-batch"):**
1. Pulls all new Kafka messages since the last micro-batch
2. Deserializes JSON/Avro into a Spark DataFrame using `ORDER_SCHEMA`
3. **Sink 1**: writes raw events, untouched, to `bronze/orders/year=.../month=.../day=...` as Delta
4. **Sink 2**: computes a 5-minute rolling window aggregate (`gmv_5min`, `orders_5min`) and writes to `gold/live_gmv`

This is why a live "orders right now" dashboard can show numbers within ~30-60 seconds of a real purchase,
while the "official" daily numbers (Path B) are more accurate but arrive hours later.

### Step 1.4 — What can go wrong here
- **Late data**: if a customer's request is delayed by network and arrives 90 seconds late, the
  `withWatermark("placed_at", "1 minute")` setting means it's dropped from `live_gmv` (acceptable —
  this is a live estimate, not the source of truth) but it's **never dropped** from Bronze (Sink 1 has no watermark).
- **Kafka consumer lag**: if Spark Streaming falls behind, the dashboard shows stale numbers but no data is lost
  (Kafka retains messages; Spark just catches up).
- **Checkpoint corruption**: each streaming sink writes its offset progress to
  `_checkpoints/orders_stream`. If the job crashes, restarting it resumes exactly where it left off
  (no duplicate processing, no data loss) — this is Spark's exactly-once guarantee.

---

## 2. PATH B — Batch Flow (the official, audited numbers)

This is triggered every night by **Airflow** at 02:00 UTC. The DAG is
[`airflow/dags/ecommerce_batch_pipeline.py`](airflow/dags/ecommerce_batch_pipeline.py).

### Step 2.1 — Airflow Scheduler wakes up
At 02:00 UTC, Airflow's scheduler sees `ecommerce_batch_pipeline` is due, and creates a
**DAG Run** for `execution_date = yesterday`. Every task in the DAG receives this date as `{{ ds }}`.

### Step 2.2 — `start` → Bronze ingestion (3 parallel tasks)
Airflow uses `SparkSubmitOperator` to launch 3 Spark jobs in parallel on the Spark cluster
(or Kubernetes via the Spark Operator — see [`infrastructure/k8s/spark-deployment.yaml`](infrastructure/k8s/spark-deployment.yaml)):

| Task | Script | What it does |
|------|--------|---------------|
| `bronze_ingest_orders` | [`processing/spark/bronze/ingest_orders.py`](processing/spark/bronze/ingest_orders.py) | Reads `s3a://ecommerce-raw/orders/date=.../`, enforces schema, splits good/bad rows |
| `bronze_ingest_products` | [`processing/spark/bronze/ingest_products.py`](processing/spark/bronze/ingest_products.py) | Same pattern, for product catalog dumps |
| `bronze_ingest_customers` | (same pattern) | Same pattern, for customer data |

**Internally, each job:**
1. Reads raw JSON files for that date with a strict `ORDER_SCHEMA`
2. Spark's `PERMISSIVE` mode puts unparseable rows into `_corrupt_record` instead of crashing the job
3. Splits the DataFrame: `clean_df` (good rows) vs `bad_df` (corrupt rows)
4. Adds metadata columns: `ingestion_ts`, `source_system`, `year`, `month`, `day`
5. Writes `clean_df` to `bronze/orders/` using `.option("replaceWhere", "year=... AND month=... AND day=...")`
   — this **only overwrites that day's partition**, leaving all other days untouched (idempotent — safe to re-run)
6. Writes `bad_df` to `bronze/_quarantine/orders/date=.../` for the data team to inspect later

**If this step fails:** Airflow retries automatically (2 retries, 10 min apart — see `default_args`).
If it fails after retries, the entire DAG run is marked failed and `notify_failure` fires.

### Step 2.3 — `dq_check_bronze` (quality gate #1)
[`data_quality/validators/data_validator.py`](data_quality/validators/data_validator.py) runs Great Expectations
against the suite in [`data_quality/expectations/bronze_orders_suite.json`](data_quality/expectations/bronze_orders_suite.json).

**Checks performed:**
- `order_id` and `customer_id` are never null
- `order_status` is one of the allowed enum values
- `total_amount` is between 0 and 1,000,000
- Row count for the day is between 1,000 and 10,000,000 (catches a broken upstream feed sending 0 rows, or a duplicate dump sending 10x rows)

**If any check fails:** the validator raises a `ValueError`. Airflow sees the non-zero exit code,
marks `dq_check_bronze` as failed, and **the entire downstream pipeline (Silver, Gold, dbt) does not run.**
Bad data never reaches the tables analysts trust.

### Step 2.4 — Silver cleaning (2 parallel tasks)
Only runs if Step 2.3 passed.

**`silver_clean_orders`** → [`processing/spark/silver/clean_orders.py`](processing/spark/silver/clean_orders.py):
1. Reads only today's Bronze partition
2. `deduplicate()` — same order might appear twice (once via CDC, once via nightly batch); keeps the row with the latest `updated_at` using a Spark window function (`RANK() OVER (PARTITION BY order_id ORDER BY updated_at DESC)`)
3. `validate()` — tags each row `dq_passed = true/false` based on business rules (non-null IDs, positive amount). Rows that fail are **dropped before continuing**, but the original Bronze copy still exists for audit.
4. `explode_items()` — an order has an `items` array (e.g. 3 products in 1 order). This explodes it into 3 separate rows — one per line item — because Gold-layer analytics need line-item granularity (revenue per product, not per order).
5. **Enrichment join** — joins against `silver/customers` to attach `customer_segment` (e.g. "premium", "regular") onto every line item.
6. Writes to `silver/order_line_items/` partitioned by day.

**`silver_clean_products`** → [`processing/spark/silver/clean_products.py`](processing/spark/silver/clean_products.py):
- Implements **SCD Type 2**: if a product's price/category/stock changed since yesterday, the old row gets `effective_to = today, is_current = false`, and a brand-new row is inserted with `effective_from = today, is_current = true`.
- This is done via a Delta Lake `MERGE` statement — atomic, no race conditions.
- Why this matters: 6 months from now, someone can ask "what was this product's price on June 1st?" and get the historically accurate answer — not today's price.

### Step 2.5 — `gold_sales_aggregates`
[`processing/spark/gold/sales_aggregates.py`](processing/spark/gold/sales_aggregates.py) reads the freshly-written Silver data:

1. `build_sales_daily()` — groups by `day × product_category × customer_segment`, computes `gmv`, `order_count`, `unique_buyers`, `avg_order_value`, `units_sold`. This single table answers 90% of "how's the business doing" questions.
2. `build_product_performance()` — joins line items with product metadata, computes revenue per product, and ranks products within their category using `RANK() OVER (PARTITION BY category ORDER BY revenue DESC)`.
3. Both tables are written as Delta and **registered in Hive metastore** (`CREATE TABLE IF NOT EXISTS gold.sales_daily USING DELTA LOCATION '...'`) — this is what makes them instantly queryable from Trino/dbt by name, without anyone needing to know the S3 path.

### Step 2.6 — `dq_check_gold` (quality gate #2)
Same mechanism as Step 2.3, but validates business-level sanity: GMV isn't negative, order counts aren't impossibly high, etc. (suite: `gold_sales_suite.json`).

### Step 2.7 — `dbt_run_transformations`
Airflow shells out to `dbt run`. dbt reads its DAG (defined implicitly by `{{ ref() }}` calls in the `.sql` files) and executes models **in dependency order**:

```
stg_orders, stg_products, stg_customers   (staging — thin views over Gold tables)
        ↓
fct_revenue                                (finance mart)
dim_product_catalog                        (product mart)
dim_customer_360                           (customer mart — RFM scoring, churn flag)
```

**What a staging model does** ([`dbt/models/staging/stg_orders.sql`](dbt/models/staging/stg_orders.sql)):
- Selects from `{{ source('gold_zone', 'order_line_items') }}` — a pointer back to the Spark-written Hive table
- Filters to just today's partition using the `run_date` variable Airflow passed in (`--vars '{run_date: ...}'`)
- Renames/casts columns to consistent types — nothing else

**What a mart model does** ([`dbt/models/marts/customer/dim_customer_360.sql`](dbt/models/marts/customer/dim_customer_360.sql)):
- Joins staging models together
- Computes RFM scores (`ntile(5)` window functions for recency/frequency/monetary)
- Flags churn risk (`days_since_last_order > 90 AND lifetime_orders < 3`)
- Materializes as a **table** (not a view) because BI tools query it directly and it needs to be fast

### Step 2.8 — `dbt_test`
Runs the assertions embedded in `dbt_project.yml`/schema files (`not_null`, `unique`, `relationships`).
If a mart table has duplicate `customer_id`s or an order references a non-existent `product_id`, this fails
and blocks the `notify_success` step.

### Step 2.9 — Notification
- All green → `notify_success` posts to Slack: `✅ Ecommerce batch pipeline completed for 2026-06-29`
- Any task failed → `notify_failure` fires instead (this branch uses Airflow's `trigger_rule="one_failed"`)
- `end` task uses `trigger_rule="none_failed_or_skipped"` so the DAG always reaches a clean terminal state

---

## 3. What Happens When You Query the Data (Analyst's perspective)

```
Analyst writes SQL in Superset
        ↓
Superset sends query to Trino (localhost:8090)
        ↓
Trino looks up table location in Hive Metastore (localhost:9083)
        ↓
Trino reads Parquet/Delta files directly from MinIO/S3 (parallelized, columnar scan)
        ↓
Result returned to Superset → rendered as chart
```

No Spark job runs for this — Trino reads the **already-computed Gold/Mart tables** directly.
This is why dashboards stay fast even with millions of rows: the expensive aggregation work
happened once, last night, in Spark — not on every dashboard refresh.

---

## 4. Local Development Flow (what YOU run, step by step)

```bash
# 1. Start infra (Kafka, Spark, Airflow, MinIO, Trino, Hive Metastore, Superset)
docker-compose up -d

# 2. Simulate customer orders flowing into Kafka
python ingestion/kafka/producer.py --count 10000
   → writes 10,000 fake orders to topic `ecommerce.orders`

# 3a. (Real-time path) Start the streaming job — long-running
python processing/spark/streaming/real_time_orders.py
   → continuously drains Kafka into Bronze + live_gmv every 30s

# 3b. (Batch path) Manually trigger what Airflow would do nightly
spark-submit processing/spark/bronze/ingest_orders.py --mode batch --date 2026-06-29
spark-submit processing/spark/silver/clean_orders.py --date 2026-06-29
spark-submit processing/spark/gold/sales_aggregates.py --date 2026-06-29

# 4. Run dbt transformations on top of Gold
cd dbt && dbt run --profiles-dir . --target dev

# 5. Query results via Trino CLI or Superset UI (localhost:8088)
```

---

## 5. Failure Recovery — What Happens If a Step Crashes Mid-Run

| Failure point | Recovery behavior |
|----------------|--------------------|
| Bronze job crashes mid-write | Delta Lake's transaction log ensures the partial write is never visible — readers only see the last *committed* version. Re-run the task; `replaceWhere` makes it idempotent. |
| Streaming job crashes | Restarting reads the checkpoint and resumes from the last committed Kafka offset — no duplicates, no gaps. |
| Silver dedup sees 2 conflicting updates in the same micro-batch | Window function keeps the row with the max `updated_at`; the other is discarded (not an error). |
| Great Expectations gate fails | Airflow task fails → all downstream tasks **skip** (not run) → `notify_failure` fires → no bad data reaches Gold/dbt. |
| dbt test fails (e.g. duplicate customer_id in mart) | `dbt test` exits non-zero → Airflow task fails → `notify_success` never runs. Mart table still has the bad data until fixed, but the team is alerted before analysts see stale/wrong dashboards. |
| Kafka broker down during CDC | Debezium retries connecting; binlog events queue up at the source (MySQL keeps the binlog until Debezium acknowledges) — no data loss, just delay. |

---

## 6. Summary — One Diagram

```
 Customer order
       │
       ├──────────────► MySQL ──► Debezium ──► Kafka ──► Spark Streaming ──► Bronze + live_gmv (seconds)
       │
       └──────────────► Nightly export ──► S3 ──► [Airflow 02:00 UTC]
                                                        │
                                              Bronze (3 parallel Spark jobs)
                                                        │
                                              DQ Gate #1 (Great Expectations)
                                                        │
                                              Silver (dedup, SCD2, enrich)
                                                        │
                                              Gold (business aggregates)
                                                        │
                                              DQ Gate #2 (Great Expectations)
                                                        │
                                              dbt run (staging → marts)
                                                        │
                                              dbt test (data contracts)
                                                        │
                                              Slack notify (success/failure)
                                                        │
                                              Trino/Hive ──► Superset Dashboard
```
