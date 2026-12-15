
from contextlib import closing

from etl.ingest_stage import get_conn


def execute(sql, params=()):
    """
    Execute audit operations using a separate
    database transaction.

    Audit records survive warehouse rollbacks.
    """

    with closing(get_conn()) as conn:
        with conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)


def start_run(
    run_id,
    dag_id,
    run_mode,
    manifest_sha256=None,
    requested_business_date=None,
    period_start=None,
    period_end=None,
):
    execute(
        """
        INSERT INTO audit.pipeline_runs (
            run_id,
            dag_id,
            run_mode,
            manifest_sha256,
            requested_business_date,
            period_start,
            period_end,
            started_at,
            status
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s,
            NOW(), 'RUNNING'
        )
        ON CONFLICT (run_id)
        DO UPDATE SET
            status = 'RUNNING',
            finished_at = NULL,
            error_message = NULL
        """,
        (
            run_id,
            dag_id,
            run_mode,
            manifest_sha256,
            requested_business_date,
            period_start,
            period_end,
        ),
    )

    print(
        f"[AUDIT] Run started: {run_id}",
        flush=True,
    )


def finish_run(
    run_id,
    status,
    error_message=None,
):
    execute(
        """
        UPDATE audit.pipeline_runs
        SET
            finished_at = NOW(),
            status = %s,
            error_message = %s
        WHERE run_id = %s
        """,
        (
            status,
            error_message,
            run_id,
        ),
    )

    print(
        f"[AUDIT] Run finished: "
        f"{run_id} | {status}",
        flush=True,
    )


def start_task(
    run_id,
    task_name,
    attempt_number=1,
):
    execute(
        """
        INSERT INTO audit.pipeline_task_results (
            run_id,
            task_name,
            attempt_number,
            started_at,
            status
        )
        VALUES (
            %s, %s, %s,
            NOW(), 'RUNNING'
        )
        ON CONFLICT (
            run_id,
            task_name,
            attempt_number
        )
        DO UPDATE SET
            started_at = NOW(),
            finished_at = NULL,
            duration_seconds = NULL,
            status = 'RUNNING',
            error_message = NULL
        """,
        (
            run_id,
            task_name,
            attempt_number,
        ),
    )


def finish_task(
    run_id,
    task_name,
    status,
    attempt_number=1,
    error_message=None,
):
    execute(
        """
        UPDATE audit.pipeline_task_results
        SET
            finished_at = NOW(),
            duration_seconds = EXTRACT(
                EPOCH FROM (NOW() - started_at)
            ),
            status = %s,
            error_message = %s
        WHERE run_id = %s
          AND task_name = %s
          AND attempt_number = %s
        """,
        (
            status,
            error_message,
            run_id,
            task_name,
            attempt_number,
        ),
    )


def record_file_results(run_id, results):

    rows = [
        (
            run_id,
            result["file"],
            result["business_date"],
            result["sha256"],
            result["status"],
            result["rows_in"],
            result["rows_loaded"],
            result["rows_quarantined"],
        )
        for result in results
    ]

    if not rows:
        return

    with closing(get_conn()) as conn:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO
                        audit.pipeline_file_results (
                            run_id,
                            file_path,
                            business_date,
                            sha256,
                            file_status,
                            rows_in,
                            rows_loaded,
                            rows_quarantined
                        )
                    VALUES (
                        %s, %s, %s, %s,
                        %s, %s, %s, %s
                    )
                    ON CONFLICT (
                        run_id,
                        file_path
                    )
                    DO UPDATE SET
                        business_date =
                            EXCLUDED.business_date,
                        sha256 =
                            EXCLUDED.sha256,
                        file_status =
                            EXCLUDED.file_status,
                        rows_in =
                            EXCLUDED.rows_in,
                        rows_loaded =
                            EXCLUDED.rows_loaded,
                        rows_quarantined =
                            EXCLUDED.rows_quarantined,
                        recorded_at = NOW()
                    """,
                    rows,
                )

    print(
        f"[AUDIT] Recorded {len(rows)} "
        f"file results",
        flush=True,
    )


def record_quality_results(run_id, results):

    rows = [
        (
            run_id,
            result["check_name"],
            result["expected_value"],
            result["actual_value"],
            result["difference"],
            result["check_status"],
            result["is_blocking"],
            result.get("details"),
        )
        for result in results
    ]

    if not rows:
        return

    with closing(get_conn()) as conn:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO
                        audit.pipeline_quality_results (
                            run_id,
                            check_name,
                            expected_value,
                            actual_value,
                            difference,
                            check_status,
                            is_blocking,
                            details
                        )
                    VALUES (
                        %s, %s, %s, %s,
                        %s, %s, %s, %s
                    )
                    ON CONFLICT (
                        run_id,
                        check_name
                    )
                    DO UPDATE SET
                        expected_value =
                            EXCLUDED.expected_value,
                        actual_value =
                            EXCLUDED.actual_value,
                        difference =
                            EXCLUDED.difference,
                        check_status =
                            EXCLUDED.check_status,
                        is_blocking =
                            EXCLUDED.is_blocking,
                        details =
                            EXCLUDED.details,
                        checked_at = NOW()
                    """,
                    rows,
                )

    print(
        f"[AUDIT] Recorded {len(rows)} "
        f"quality results",
        flush=True,
    )
