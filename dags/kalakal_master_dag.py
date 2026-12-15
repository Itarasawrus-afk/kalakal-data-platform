
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException, AirflowFailException

from etl.ingest_stage import (
    ingest_and_stage_reference,
    ingest_and_stage_daily,
)

LANDING = Path("/opt/airflow/data/landing")
SQL_DIR = Path("/opt/airflow/sql")
LOCAL_TZ = pendulum.timezone("Asia/Manila")


def get_business_date(**context):
    conf = context["dag_run"].conf or {}
    if conf.get("business_date"):
        return conf["business_date"]

    return context["data_interval_start"].in_timezone(
        "Asia/Manila"
    ).date().isoformat()


def check_source_file(**context):
    business_date = get_business_date(**context)
    year, month, _ = business_date.split("-")

    pos_file = LANDING / f"pos/{year}/{month}/pos_{business_date}.csv"

    if not pos_file.exists():
    	raise AirflowException(
            f"Required POS file has not arrived: {pos_file}"
       	 )

    return business_date


def load_reference():
    return ingest_and_stage_reference()


def ingest_daily(**context):
    business_date = context["ti"].xcom_pull(
        task_ids="check_source_file"
    )
    result = ingest_and_stage_daily(business_date)

    if not result["files"]:
        raise AirflowFailException(
            f"No source files were ingested for {business_date}"
        )

    return result


def execute_sql_file(filename):
    import psycopg2
    import os

    sql_path = SQL_DIR / filename
    if not sql_path.exists():
        raise FileNotFoundError(sql_path)

    conn = psycopg2.connect(os.environ["AIRFLOW_CONN_KALAKAL_DW"])
    try:
        with conn.cursor() as cur:
            cur.execute(sql_path.read_text(encoding="utf-8"))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def load_dimensions():
    execute_sql_file("02_load_dimensions.sql")


def load_facts():
    execute_sql_file("03_load_facts.sql")

def refresh_serving():
    """Refresh Task 6 materialized views after all blocking quality checks pass."""
    import os
    import psycopg2

    conn = psycopg2.connect(os.environ["AIRFLOW_CONN_KALAKAL_DW"])
    try:
        with conn.cursor() as cur:
            cur.execute("CALL serving.refresh_all()")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def run_quality_checks(**context):
    import os
    import time
    import psycopg2

    started_at = time.perf_counter()

    business_date = context["ti"].xcom_pull(
        task_ids="check_source_file"
    )

    conn = psycopg2.connect(
        os.environ["AIRFLOW_CONN_KALAKAL_DW"]
    )

    failure_reasons = []

    try:
        with conn.cursor() as cur:

            # --------------------------------------------------
            # 1. STAGING RECONCILIATION
            # --------------------------------------------------
            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(SUM(net_amount), 0)
                FROM staging.pos_sales
                WHERE business_date = %s::date
                """,
                (business_date,),
            )
            staging_count, staging_sales = cur.fetchone()

            # --------------------------------------------------
            # 2. FACT RECONCILIATION
            # --------------------------------------------------
            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(SUM(net_amount), 0)
                FROM warehouse.fact_pos_sales
                WHERE date_key = TO_CHAR(
                    %s::date, 'YYYYMMDD'
                )::int
                """,
                (business_date,),
            )
            fact_count, fact_sales = cur.fetchone()

            if staging_count == 0:
                failure_reasons.append(
                    "No POS staging records found."
                )

            if staging_count != fact_count:
                failure_reasons.append(
                    f"Row-count mismatch: staging={staging_count}, "
                    f"fact={fact_count}"
                )

            if abs(float(staging_sales - fact_sales)) > 0.01:
                failure_reasons.append(
                    f"Net-sales mismatch: staging={staging_sales}, "
                    f"fact={fact_sales}"
                )

            # --------------------------------------------------
            # 3. DUPLICATE GRAIN CHECK
            # --------------------------------------------------
            cur.execute(
                """
                SELECT COUNT(*)
                FROM (
                    SELECT receipt_no, line_no, txn_type
                    FROM warehouse.fact_pos_sales
                    WHERE date_key = TO_CHAR(
                        %s::date, 'YYYYMMDD'
                    )::int
                    GROUP BY receipt_no, line_no, txn_type
                    HAVING COUNT(*) > 1
                ) duplicates
                """,
                (business_date,),
            )
            duplicates = cur.fetchone()[0]

            if duplicates > 0:
                failure_reasons.append(
                    f"Duplicate POS transaction groups: {duplicates}"
                )

            # --------------------------------------------------
            # 4. REFERENTIAL-INTEGRITY EXCEPTIONS
            # --------------------------------------------------
            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (
                        WHERE store_key = -1
                    ) AS unknown_stores,

                    COUNT(*) FILTER (
                        WHERE product_key = -1
                    ) AS unknown_products,

                    COUNT(*) FILTER (
                        WHERE customer_key = -1
                          AND NULLIF(TRIM(suki_card_no), '') IS NOT NULL
                    ) AS unmatched_card_customers,

                    COUNT(*) FILTER (
                        WHERE customer_key = -1
                          AND NULLIF(TRIM(suki_card_no), '') IS NULL
                    ) AS transactions_without_card,

                    COUNT(*) FILTER (
                        WHERE store_key = -1
                           OR product_key = -1
                           OR (
                                customer_key = -1
                                AND NULLIF(TRIM(suki_card_no), '') IS NOT NULL
                           )
                    ) AS rejected_rows

                FROM warehouse.fact_pos_sales
                WHERE date_key = TO_CHAR(
                    %s::date, 'YYYYMMDD'
                )::int
                """,
                (business_date,),
            )

            (
                unknown_stores,
                unknown_products,
                unmatched_card_customers,
                transactions_without_card,
                rejected_rows,
            ) = cur.fetchone()

            # --------------------------------------------------
            # 5. AUDIT TABLE
            # --------------------------------------------------
            cur.execute(
                """
                CREATE SCHEMA IF NOT EXISTS audit;

                CREATE TABLE IF NOT EXISTS audit.task_execution_log (
                    log_id BIGSERIAL PRIMARY KEY,
                    task_name TEXT NOT NULL,
                    business_date DATE NOT NULL,
                    rows_in BIGINT DEFAULT 0,
                    rows_out BIGINT DEFAULT 0,
                    rejected_rows BIGINT DEFAULT 0,
                    duration_seconds NUMERIC(12,2),
                    status TEXT NOT NULL,
                    logged_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )

            # Determine final status.
            if failure_reasons:
                status = "FAILURE"
            elif rejected_rows > 0:
                status = "SUCCESS_WITH_EXCEPTIONS"
            else:
                status = "SUCCESS"

            duration = round(
                time.perf_counter() - started_at, 2
            )

            cur.execute(
                """
                INSERT INTO audit.task_execution_log (
                    task_name,
                    business_date,
                    rows_in,
                    rows_out,
                    rejected_rows,
                    duration_seconds,
                    status
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    "pos_quality_checks",
                    business_date,
                    staging_count,
                    fact_count,
                    rejected_rows,
                    duration,
                    status,
                ),
            )

        # Commit audit information even when a critical
        # quality check has failed.
        conn.commit()

        print(f"QUALITY CHECK RESULTS: {business_date}")
        print(f"Staging rows: {staging_count}")
        print(f"Fact rows: {fact_count}")
        print(f"Staging net sales: {staging_sales}")
        print(f"Fact net sales: {fact_sales}")
        print(f"Duplicate groups: {duplicates}")
        print(f"Unknown stores: {unknown_stores}")
        print(f"Unknown products: {unknown_products}")
        print(
            f"Unmatched loyalty-card customers: "
            f"{unmatched_card_customers}"
        )
        print(
            f"Transactions without loyalty cards: "
            f"{transactions_without_card}"
        )
        print(f"Rejected rows: {rejected_rows}")
        print(f"Duration: {duration} seconds")
        print(f"Status: {status}")

        if failure_reasons:
            raise AirflowFailException(
                "Critical data-quality failures: "
                + "; ".join(failure_reasons)
            )

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()

def notify_task_failure(context):
    ti = context.get("task_instance")
    exception = context.get("exception")

    message = (
        f"TASK FAILURE: DAG={ti.dag_id}, "
        f"TASK={ti.task_id}, "
        f"RUN_ID={ti.run_id}, "
        f"ERROR={exception}"
    )

    print(message)

with DAG(
    dag_id="kalakal_retail_pipeline",
    description="Kalakal ingestion, warehouse loading, and quality checks",
    start_date=pendulum.datetime(2025, 1, 1, tz=LOCAL_TZ),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "owner": "kalakal_team",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_task_failure,
    },
    tags=["kalakal", "task4", "task5"],
) as dag:

    check_file = PythonOperator(
        task_id="check_source_file",
        python_callable=check_source_file,
    )

    reference = PythonOperator(
        task_id="ingest_reference_data",
        python_callable=load_reference,
    )

    daily = PythonOperator(
        task_id="ingest_daily_data",
        python_callable=ingest_daily,
    )

    dimensions = PythonOperator(
        task_id="load_dimensions",
        python_callable=load_dimensions,
    )

    facts = PythonOperator(
        task_id="load_facts",
        python_callable=load_facts,
    )

    quality = PythonOperator(
        task_id="run_quality_checks",
        python_callable=run_quality_checks,
    )
	
    serving = PythonOperator(
    	task_id="refresh_serving_layer",
    	python_callable=refresh_serving,
    )

    check_file >> reference >> daily >> dimensions >> facts >> quality >> serving
