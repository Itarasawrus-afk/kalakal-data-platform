
from __future__ import annotations

import csv
import hashlib
from datetime import date, timedelta
from pathlib import Path

import pendulum

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook


LANDING_DIR = Path("/opt/airflow/data/landing")
SQL_DIR = Path("/opt/airflow/sql")
MANIFEST_PATH = LANDING_DIR / "MANIFEST.csv"

WAREHOUSE_CONN_ID = "kalakal_dw"
MANILA = pendulum.timezone("Asia/Manila")

START_DATE = date(2025, 1, 1)
END_DATE = date(2026, 10, 31)


def get_hook():
    return PostgresHook(
        postgres_conn_id=WAREHOUSE_CONN_ID
    )


def run_sql_file(filename):
    sql = (SQL_DIR / filename).read_text(
        encoding="utf-8"
    )

    get_hook().run(
        sql,
        autocommit=False,
        split_statements=False
    )


@dag(
    dag_id="kalakal_release1_backfill",
    description="Historical Release 1 ingestion and warehouse backfill",
    start_date=pendulum.datetime(2025, 1, 1, tz=MANILA),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "kalakal_team",
        "retries": 1,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["kalakal", "backfill", "release1"]
)
def kalakal_release1_backfill():

    @task
    def validate_release_manifest():

        if not MANIFEST_PATH.is_file():
            raise AirflowFailException(
                f"Manifest not found: {MANIFEST_PATH}"
            )

        with MANIFEST_PATH.open(
            encoding="utf-8-sig",
            newline=""
        ) as handle:
            rows = list(csv.DictReader(handle))

        if not rows:
            raise AirflowFailException("Manifest is empty")

        required = {"path", "bytes", "sha256"}

        if not required.issubset(rows[0]):
            raise AirflowFailException(
                "Invalid manifest columns"
            )

        seen = set()

        for index, row in enumerate(rows, start=1):

            relative_path = row["path"].replace("\\", "/")
            path = (LANDING_DIR / relative_path).resolve()

            if not path.is_relative_to(LANDING_DIR.resolve()):
                raise AirflowFailException(
                    f"Invalid source path: {relative_path}"
                )

            if relative_path in seen:
                raise AirflowFailException(
                    f"Duplicate manifest entry: {relative_path}"
                )

            seen.add(relative_path)

            if not path.is_file():
                raise AirflowFailException(
                    f"Missing file: {relative_path}"
                )

            if path.stat().st_size != int(row["bytes"]):
                raise AirflowFailException(
                    f"File size mismatch: {relative_path}"
                )

            digest = hashlib.sha256()

            with path.open("rb") as handle:
                for chunk in iter(
                    lambda: handle.read(1024 * 1024),
                    b""
                ):
                    digest.update(chunk)

            if digest.hexdigest() != row["sha256"].strip().lower():
                raise AirflowFailException(
                    f"SHA-256 mismatch: {relative_path}"
                )

            if index % 100 == 0:
                print(
                    f"Validated {index}/{len(rows)} files",
                    flush=True
                )

        print(
            f"Manifest validation passed: {len(rows)} files",
            flush=True
        )


    @task
    def ingest_reference_data():

        from etl.ingest_stage import (
            ingest_and_stage_reference
        )

        results = ingest_and_stage_reference()

        print(results, flush=True)


    @task
    def ingest_historical_data():

        from etl.ingest_stage import (
            ingest_and_stage_daily
        )

        current_date = START_DATE

        total_days = (END_DATE - START_DATE).days + 1

        totals = {
            "rows_in": 0,
            "rows_loaded": 0,
            "rows_quarantined": 0
        }

        processed_days = 0

        while current_date <= END_DATE:

            ds = current_date.isoformat()

            result = ingest_and_stage_daily(ds)

            for key in totals:
                totals[key] += result.get(key, 0)

            processed_days += 1

            print(
                f"[{processed_days}/{total_days}] "
                f"{ds} | "
                f"Input: {result.get('rows_in', 0)} | "
                f"Loaded: {result.get('rows_loaded', 0)} | "
                f"Quarantined: "
                f"{result.get('rows_quarantined', 0)}",
                flush=True
            )

            current_date += timedelta(days=1)

        print(
            f"Historical ingestion completed: {totals}",
            flush=True
        )

        return totals


    @task
    def load_dimensions():

        run_sql_file("02_load_dimensions.sql")

        print("Dimension loading completed", flush=True)


    @task
    def load_facts():

        run_sql_file("03_load_facts.sql")

        print("Fact loading completed", flush=True)


    @task
    def run_quality_checks():

        hook = get_hook()

        checks = {

            "pos_duplicate_grain": """
                SELECT COUNT(*)
                FROM (
                    SELECT receipt_no, line_no, txn_type
                    FROM warehouse.fact_pos_sales
                    GROUP BY 1, 2, 3
                    HAVING COUNT(*) > 1
                ) q
            """,

            "online_duplicate_grain": """
                SELECT COUNT(*)
                FROM (
                    SELECT order_id, line_no
                    FROM warehouse.fact_online_sales
                    GROUP BY 1, 2
                    HAVING COUNT(*) > 1
                ) q
            """,

            "fulfillment_duplicate_grain": """
                SELECT COUNT(*)
                FROM (
                    SELECT order_id
                    FROM warehouse.fact_order_fulfillment
                    GROUP BY 1
                    HAVING COUNT(*) > 1
                ) q
            """,

            "inventory_duplicate_grain": """
                SELECT COUNT(*)
                FROM (
                    SELECT date_key, store_key, product_key
                    FROM warehouse.fact_inventory_snapshot
                    GROUP BY 1, 2, 3
                    HAVING COUNT(*) > 1
                ) q
            """,

            "pos_null_foreign_keys": """
                SELECT COUNT(*)
                FROM warehouse.fact_pos_sales
                WHERE date_key IS NULL
                   OR store_key IS NULL
                   OR product_key IS NULL
                   OR customer_key IS NULL
                   OR payment_method_key IS NULL
            """,

            "pos_row_reconciliation": """
                SELECT ABS(
                    (SELECT COUNT(*) FROM staging.pos_sales)
                    -
                    (SELECT COUNT(*) FROM warehouse.fact_pos_sales)
                )
            """
        }

        results = {}

        for name, sql in checks.items():

            failed_records = hook.get_first(sql)[0]

            results[name] = int(failed_records)

            status = (
                "PASS" if failed_records == 0 else "FAIL"
            )

            print(
                f"{name}: {status} ({failed_records})",
                flush=True
            )

        fact_tables = [
            "fact_pos_sales",
            "fact_online_sales",
            "fact_order_fulfillment",
            "fact_inventory_snapshot"
        ]

        for table in fact_tables:

            count = hook.get_first(
                f"SELECT COUNT(*) FROM warehouse.{table}"
            )[0]

            results[f"{table}_empty"] = int(count == 0)

            print(f"{table}: {count} rows", flush=True)

        failures = {
            name: value
            for name, value in results.items()
            if value != 0
        }

        if failures:
            raise AirflowFailException(
                f"Quality checks failed: {failures}"
            )

        return results


    @task
    def refresh_serving():

        get_hook().run(
            "CALL serving.refresh_all();",
            autocommit=False
        )

        print(
            "Serving materialized views refreshed successfully",
            flush=True
        )


    (
        validate_release_manifest()
        >> ingest_reference_data()
        >> ingest_historical_data()
        >> load_dimensions()
        >> load_facts()
        >> run_quality_checks()
        >> refresh_serving()
    )


kalakal_release1_backfill()
