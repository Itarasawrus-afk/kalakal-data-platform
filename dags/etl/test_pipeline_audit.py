
from datetime import datetime, timezone

from etl.pipeline_audit import (
    start_run,
    finish_run,
    start_task,
    finish_task,
    record_file_results,
    record_quality_results,
)


def main():

    run_id = (
        "audit_test__"
        + datetime.now(timezone.utc).isoformat()
    )

    start_run(
        run_id=run_id,
        dag_id="audit_test",
        run_mode="TEST",
        manifest_sha256="0" * 64,
        requested_business_date="2026-10-03",
        period_start="2026-10-03",
        period_end="2026-10-03",
    )

    start_task(
        run_id,
        "test_validation",
    )

    record_file_results(
        run_id,
        [
            {
                "file": "__test__/sample.csv",
                "business_date": "2026-10-03",
                "sha256": "0" * 64,
                "status": "new",
                "rows_in": 100,
                "rows_loaded": 95,
                "rows_quarantined": 5,
            }
        ],
    )

    record_quality_results(
        run_id,
        [
            {
                "check_name": "test_reconciliation",
                "expected_value": "100",
                "actual_value": "100",
                "difference": "0",
                "check_status": "PASS",
                "is_blocking": True,
                "details": "Intentional audit test",
            },
            {
                "check_name": "test_blocking_failure",
                "expected_value": "0",
                "actual_value": "1",
                "difference": "1",
                "check_status": "FAIL",
                "is_blocking": True,
                "details": "Intentional failure test",
            },
        ],
    )

    finish_task(
        run_id,
        "test_validation",
        "FAILED",
        error_message="Intentional test failure",
    )

    finish_run(
        run_id,
        "FAILED",
        error_message="Intentional test failure",
    )

    print("\nAUDIT TEST COMPLETED")
    print(f"Run ID: {run_id}")


if __name__ == "__main__":
    main()
