"""
Great Expectations Data Quality Validator
==========================================
Called by Airflow between pipeline layers.
Loads the expectation suite for the given layer, validates the Delta table,
and raises an exception if any critical expectation fails (blocking the pipeline).

Usage:
    python data_quality/validators/data_validator.py --layer bronze --date 2026-06-29

Each layer has its own suite in data_quality/expectations/:
  bronze_orders_suite.json  — basic schema + null checks
  silver_orders_suite.json  — business rule checks
  gold_sales_suite.json     — KPI sanity checks (GMV > 0, no negative counts)
"""
import argparse
import json
from pathlib import Path
from datetime import date

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest

from config.settings import DATALAKE
from utils.logger import get_logger

log = get_logger("data_quality")

SUITE_MAP = {
    "bronze": {
        "orders":   "data_quality/expectations/bronze_orders_suite.json",
        "products": "data_quality/expectations/bronze_products_suite.json",
    },
    "silver": {
        "orders":   "data_quality/expectations/silver_orders_suite.json",
    },
    "gold": {
        "sales_daily": "data_quality/expectations/gold_sales_suite.json",
    },
}

TABLE_MAP = {
    "bronze": {
        "orders":   f"{DATALAKE.bronze_path}/orders",
    },
    "silver": {
        "orders":   f"{DATALAKE.silver_path}/order_line_items",
    },
    "gold": {
        "sales_daily": f"{DATALAKE.gold_path}/sales_daily",
    },
}


def validate(layer: str, run_date: date):
    context = gx.get_context()

    results = []
    for entity, suite_path in SUITE_MAP.get(layer, {}).items():
        table_path = TABLE_MAP[layer][entity]
        log.info(f"Validating {layer}/{entity} from {table_path}")

        # Load suite from JSON
        suite_file = Path(suite_path)
        if not suite_file.exists():
            log.warning(f"Suite not found: {suite_path} — skipping")
            continue

        with open(suite_file) as f:
            suite_config = json.load(f)

        # Run validation — in production this connects to the Spark datasource
        # For this scaffold, shows the pattern; wire datasource per your env
        result = context.run_checkpoint(
            checkpoint_name=f"{layer}_{entity}_checkpoint",
            batch_request=RuntimeBatchRequest(
                datasource_name="spark_datasource",
                data_connector_name="runtime_connector",
                data_asset_name=f"{layer}.{entity}",
                runtime_parameters={"path": table_path},
                batch_identifiers={"run_date": str(run_date)},
            ),
        )
        results.append(result)

        if not result.success:
            failed = [
                r for r in result.run_results.values()
                if not r["validation_result"]["success"]
            ]
            log.error(f"DQ FAILED for {layer}/{entity}: {len(failed)} checks failed")
            raise ValueError(
                f"Data quality gate failed for {layer}/{entity}. "
                "Check Great Expectations docs in data_quality/expectations/"
            )

        log.info(f"DQ PASSED for {layer}/{entity}")

    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", required=True, choices=["bronze", "silver", "gold"])
    parser.add_argument("--date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()

    validate(args.layer, args.date)
