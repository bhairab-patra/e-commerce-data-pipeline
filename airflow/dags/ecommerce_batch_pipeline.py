"""
Airflow DAG — Ecommerce Nightly Batch Pipeline
================================================
Runs daily at 02:00 UTC. Orchestrates:
  Bronze ingestion → Data Quality → Silver cleaning → Gold aggregates → dbt → Notify

Key design decisions:
  - Each task uses SparkSubmitOperator so Airflow doesn't do compute — just orchestration.
  - Great Expectations quality gates between layers; failure stops the pipeline.
  - Slack notification on success AND failure.
  - XCom used to pass the run_date between tasks so all tasks process the same partition.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator

# ── Default args apply to every task unless overridden ─────────────────────────
default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": True,
    "email": ["data-team@yourcompany.com"],
}

SPARK_CONN_ID = "spark_default"
RUN_DATE      = "{{ ds }}"   # Airflow execution date (YYYY-MM-DD)

with DAG(
    dag_id="ecommerce_batch_pipeline",
    default_args=default_args,
    description="Nightly Bronze→Silver→Gold pipeline for ecommerce data",
    schedule_interval="0 2 * * *",     # 02:00 UTC every day
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "batch", "data-platform"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ── BRONZE: Ingest raw data from S3 landing zone ──────────────────────────
    bronze_orders = SparkSubmitOperator(
        task_id="bronze_ingest_orders",
        application="processing/spark/bronze/ingest_orders.py",
        application_args=["--mode", "batch", "--date", RUN_DATE],
        conn_id=SPARK_CONN_ID,
        executor_memory="4g",
        executor_cores=2,
        num_executors=5,
        packages="io.delta:delta-core_2.12:3.1.0",
    )

    bronze_products = SparkSubmitOperator(
        task_id="bronze_ingest_products",
        application="processing/spark/bronze/ingest_products.py",
        application_args=["--mode", "batch", "--date", RUN_DATE],
        conn_id=SPARK_CONN_ID,
        executor_memory="2g",
    )

    bronze_customers = SparkSubmitOperator(
        task_id="bronze_ingest_customers",
        application="processing/spark/bronze/ingest_customers.py",
        application_args=["--mode", "batch", "--date", RUN_DATE],
        conn_id=SPARK_CONN_ID,
        executor_memory="2g",
    )

    # ── DATA QUALITY: Validate Bronze before promoting to Silver ──────────────
    dq_bronze = BashOperator(
        task_id="dq_check_bronze",
        bash_command=(
            "python data_quality/validators/data_validator.py "
            "--layer bronze --date {{ ds }}"
        ),
    )

    # ── SILVER: Clean, deduplicate, enrich ────────────────────────────────────
    silver_orders = SparkSubmitOperator(
        task_id="silver_clean_orders",
        application="processing/spark/silver/clean_orders.py",
        application_args=["--date", RUN_DATE],
        conn_id=SPARK_CONN_ID,
        executor_memory="6g",
        executor_cores=4,
        num_executors=8,
    )

    silver_products = SparkSubmitOperator(
        task_id="silver_clean_products",
        application="processing/spark/silver/clean_products.py",
        application_args=["--date", RUN_DATE],
        conn_id=SPARK_CONN_ID,
        executor_memory="4g",
    )

    # ── GOLD: Business aggregates ─────────────────────────────────────────────
    gold_sales = SparkSubmitOperator(
        task_id="gold_sales_aggregates",
        application="processing/spark/gold/sales_aggregates.py",
        application_args=["--date", RUN_DATE],
        conn_id=SPARK_CONN_ID,
        executor_memory="8g",
        executor_cores=4,
        num_executors=10,
    )

    # ── DATA QUALITY: Validate Gold ───────────────────────────────────────────
    dq_gold = BashOperator(
        task_id="dq_check_gold",
        bash_command=(
            "python data_quality/validators/data_validator.py "
            "--layer gold --date {{ ds }}"
        ),
    )

    # ── DBT: SQL transformations on top of Gold ───────────────────────────────
    dbt_run = BashOperator(
        task_id="dbt_run_transformations",
        bash_command="cd dbt && dbt run --profiles-dir . --target prod --vars '{run_date: {{ ds }}}' ",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd dbt && dbt test --profiles-dir . --target prod",
    )

    # ── NOTIFY ────────────────────────────────────────────────────────────────
    notify_success = SlackWebhookOperator(
        task_id="notify_success",
        slack_webhook_conn_id="slack_data_team",
        message=":white_check_mark: Ecommerce batch pipeline completed for {{ ds }}",
        trigger_rule="all_success",
    )

    notify_failure = SlackWebhookOperator(
        task_id="notify_failure",
        slack_webhook_conn_id="slack_data_team",
        message=":x: Ecommerce batch pipeline FAILED for {{ ds }}. Check Airflow logs.",
        trigger_rule="one_failed",
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_or_skipped")

    # ── Task dependencies ─────────────────────────────────────────────────────
    start >> [bronze_orders, bronze_products, bronze_customers]
    [bronze_orders, bronze_products, bronze_customers] >> dq_bronze
    dq_bronze >> [silver_orders, silver_products]
    [silver_orders, silver_products] >> gold_sales
    gold_sales >> dq_gold >> dbt_run >> dbt_test
    dbt_test >> [notify_success, notify_failure] >> end
