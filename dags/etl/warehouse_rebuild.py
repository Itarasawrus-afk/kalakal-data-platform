
from contextlib import closing
from pathlib import Path
from time import perf_counter

from etl.ingest_stage import get_conn
from etl.warehouse_state import mark_warehouse_current

SQL_DIR = Path("/opt/airflow/sql")


def execute_sql_file(cur, filename):
    path = SQL_DIR / filename

    if not path.is_file():
        raise FileNotFoundError(path)

    print(f"Executing {filename}", flush=True)

    started = perf_counter()

    cur.execute(
        path.read_text(encoding="utf-8-sig")
    )

    elapsed = perf_counter() - started

    print(
        f"Completed {filename} "
        f"in {elapsed:.2f} seconds",
        flush=True,
    )


def rebuild_warehouse(
    quality_check_function,
    run_id,
    dry_run=False
):
    started = perf_counter()

    with closing(get_conn()) as conn:
        try:
            with conn.cursor() as cur:

                # Prevent concurrent rebuilds using this module.
                cur.execute(
                    """
                    SELECT pg_advisory_xact_lock(4156001)
                    """
                )

                # Remove old warehouse records.
                execute_sql_file(
                    cur,
                    "08_reset_warehouse.sql",
                )

                # Recreate unknown dimension members.
                execute_sql_file(
                    cur,
                    "01_warehouse_ddl.sql",
                )

                # Reconstruct dimensions and SCD history.
                execute_sql_file(
                    cur,
                    "02_load_dimensions.sql",
                )

                # Reconstruct facts from staging.
                execute_sql_file(
                    cur,
                    "03_load_facts.sql",
                )

                # Quality checks must raise an exception
                # if a blocking validation fails.
                quality_results = (
                    quality_check_function(cur)
                )

                # Refresh dashboard serving objects.
                print(
                    "Refreshing serving layer",
                    flush=True,
                )

                cur.execute(
                    "CALL serving.refresh_all();"
                )
                mark_warehouse_current(cur, run_id)

            if dry_run:
                conn.rollback()

                print(
                    "Dry run completed. "
                    "Transaction rolled back.",
                    flush=True,
                )

            else:
                conn.commit()

                print(
                    "Warehouse rebuild committed.",
                    flush=True,
                )

            return {
                "status": (
                    "DRY_RUN"
                    if dry_run
                    else "SUCCESS"
                ),
                "duration_seconds": round(
                    perf_counter() - started,
                    3,
                ),
                "quality_results": quality_results,
            }

        except BaseException:
            conn.rollback()

            print(
                "Warehouse rebuild failed. "
                "Transaction rolled back.",
                flush=True,
            )

            raise
