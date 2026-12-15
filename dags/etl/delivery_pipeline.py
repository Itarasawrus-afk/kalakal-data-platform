
import json

from contextlib import closing, contextmanager

from etl.ingest_stage import get_conn

from etl.delivery_manifest import (
    read_delivery_manifests,
    get_delivery_fingerprint,
    select_entries,
    validate_entries,
)

from etl.delivery_ingestion import (
    classify_entries,
    ingest_delivery,
)

from etl.pipeline_audit import (
    start_run,
    finish_run,
    start_task,
    finish_task,
    record_file_results,
    record_quality_results,
    execute,
)

from etl.warehouse_state import (
    get_warehouse_state,
    mark_warehouse_dirty,
    mark_warehouse_current,
)

from etl.warehouse_quality import (
    run_quality_checks,
    WarehouseQualityError,
)

from etl.warehouse_rebuild import rebuild_warehouse


DAG_ID = "kalakal_delivery_pipeline"


@contextmanager
def audited_step(run_id, task_name, attempt=1):
    start_task(run_id, task_name, attempt)

    print(
        f"START: {task_name}",
        flush=True,
    )

    try:
        yield

    except BaseException as exc:
        finish_task(
            run_id,
            task_name,
            "FAILED",
            attempt,
            error_message=str(exc),
        )

        raise

    else:
        finish_task(
            run_id,
            task_name,
            "SUCCESS",
            attempt,
        )

        print(
            f"SUCCESS: {task_name}",
            flush=True,
        )


def validate_existing_warehouse(
    run_id,
    initialize_baseline=False,
):
    with closing(get_conn()) as conn:
        with conn:
            with conn.cursor() as cur:

                results = run_quality_checks(cur)

                if initialize_baseline:
                    cur.execute(
                        "CALL serving.refresh_all();"
                    )

                    mark_warehouse_current(
                        cur,
                        run_id,
                    )

    return results


def run_delivery_pipeline(
    run_id,
    manifest_names,
    business_date=None,
    initialize_baseline=False,
    attempt=1,
):
    mode = (
        "BASELINE"
        if initialize_baseline
        else "DATE_RERUN"
        if business_date
        else "DELIVERY"
    )

    start_run(
        run_id=run_id,
        dag_id=DAG_ID,
        run_mode=mode,
        requested_business_date=business_date,
    )

    try:
        # Prevent concurrent executions of this
        # orchestration workflow.
        with closing(get_conn()) as lock_conn:
            lock_conn.autocommit = True

            with lock_conn.cursor() as lock_cur:
                lock_cur.execute(
                    "SELECT pg_try_advisory_lock(4156002)"
                )

                if not lock_cur.fetchone()[0]:
                    raise RuntimeError(
                        "Another delivery pipeline is running."
                    )

                with audited_step(
                    run_id,
                    "validate_manifest",
                    attempt,
                ):
                    entries = read_delivery_manifests(
                        manifest_names
                    )

                    selected = select_entries(
                        entries,
                        business_date,
                    )

                    fingerprint = get_delivery_fingerprint(
                        manifest_names
                    )

                    dates = [
                        entry["business_date"]
                        for entry in selected
                        if entry["business_date"]
                    ]

                    execute(
                        """
                        UPDATE audit.pipeline_runs
                        SET manifest_sha256 = %s,
                            period_start = %s,
                            period_end = %s
                        WHERE run_id = %s
                        """,
                        (
                            fingerprint,
                            min(dates) if dates else None,
                            max(dates) if dates else None,
                            run_id,
                        ),
                    )

                    validate_entries(selected)

                    classified = classify_entries(selected)

                    changed = [
                        entry
                        for entry in classified
                        if entry["processing_status"]
                        != "unchanged"
                    ]

                    print(
                        f"Changed files: {len(changed):,}",
                        flush=True,
                    )

                    if initialize_baseline:
                        if business_date is not None:
                            raise ValueError(
                                "Baseline initialization "
                                "requires a full manifest."
                            )

                        if changed:
                            raise ValueError(
                                "Cannot initialize baseline "
                                "with changed source files."
                            )

                        state = get_warehouse_state()

                        if state["warehouse_fingerprint"] is not None:
                            raise ValueError(
                                "Warehouse baseline already exists."
                            )

                        # Ensure that the baseline covers every
                        # previously processed source file.
                        with closing(get_conn()) as conn:
                            with conn.cursor() as cur:
                                cur.execute("""
                                    SELECT file_path
                                    FROM raw.file_manifest
                                """)

                                existing_paths = {
                                    row[0]
                                    for row in cur.fetchall()
                                }

                        declared_paths = {
                            entry["path"]
                            for entry in selected
                        }

                        if existing_paths != declared_paths:
                            raise ValueError(
                                "Baseline manifest does not "
                                "match processed source files."
                            )

                with audited_step(
                    run_id,
                    "ingest_delivery",
                    attempt,
                ):
                    if changed:
                        mark_warehouse_dirty()

                    ingestion = ingest_delivery(
                        selected,
                        on_batch_committed=lambda results:
                            record_file_results(
                                run_id,
                                results,
                            ),
                    )

                with audited_step(
                    run_id,
                    "warehouse_processing",
                    attempt,
                ):
                    state = get_warehouse_state()

                    print(
                        json.dumps(state, indent=2),
                        flush=True,
                    )

                    if initialize_baseline:
                        quality_results = (
                            validate_existing_warehouse(
                                run_id,
                                initialize_baseline=True,
                            )
                        )

                        warehouse_action = (
                            "BASELINE_INITIALIZED"
                        )

                    elif state["needs_rebuild"]:
                        rebuilt = rebuild_warehouse(
                            run_quality_checks,
                            run_id=run_id,
                        )

                        quality_results = (
                            rebuilt["quality_results"]
                        )

                        warehouse_action = "REBUILT"

                    else:
                        quality_results = (
                            validate_existing_warehouse(
                                run_id
                            )
                        )

                        warehouse_action = "UNCHANGED"

                    record_quality_results(
                        run_id,
                        quality_results,
                    )

                with audited_step(
                    run_id,
                    "verify_final_state",
                    attempt,
                ):
                    final_state = get_warehouse_state()

                    if final_state["needs_rebuild"]:
                        raise RuntimeError(
                            "Warehouse remains unsynchronized."
                        )

                    summary = {
                        **ingestion["summary"],
                        "warehouse_action": warehouse_action,
                        "quality_checks": len(
                            quality_results
                        ),
                        "quality_passed": sum(
                            result["check_status"] == "PASS"
                            for result in quality_results
                        ),
                        "warehouse_state": final_state,
                    }

                    print(
                        "FINAL PIPELINE SUMMARY",
                        flush=True,
                    )

                    print(
                        json.dumps(summary, indent=2),
                        flush=True,
                    )

        finish_run(run_id, "SUCCESS")

        return summary

    except BaseException as exc:
        if isinstance(exc, WarehouseQualityError):
            record_quality_results(
                run_id,
                exc.results,
            )

        finish_run(
            run_id,
            "FAILED",
            error_message=str(exc),
        )

        raise
