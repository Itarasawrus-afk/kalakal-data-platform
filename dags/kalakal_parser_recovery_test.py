import pendulum

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

from etl.ingest_stage import (
    get_conn,
    ingest_and_stage_daily,
)

TEST_DATE = "2025-01-23"


@dag(
    dag_id="kalakal_parser_recovery_test",
    schedule=None,
    start_date=pendulum.datetime(
        2025, 1, 1, tz="Asia/Manila"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["kalakal", "recovery", "testing"],
)
def parser_recovery_test():

    @task
    def test_reprocessing():

        def get_manifest():
            conn = get_conn()

            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                            file_path,
                            parser_version,
                            rows_in,
                            rows_loaded,
                            rows_quarantined,
                            sha256,
                            loaded_at
                        FROM raw.file_manifest
                        WHERE business_date = %s
                        ORDER BY file_path
                        """,
                        (TEST_DATE,),
                    )

                    return {
                        row[0]: row[1:]
                        for row in cur.fetchall()
                    }
            finally:
                conn.close()

        before = get_manifest()

        print("=== BEFORE REPROCESSING ===")
        for path, values in before.items():
            print(path, values)

        print("\n=== FIRST EXECUTION ===")
        result = ingest_and_stage_daily(TEST_DATE)
        print(result)

        after = get_manifest()

        print("\n=== AFTER REPROCESSING ===")
        for path, values in after.items():
            print(path, values)

        affected = [
            path for path in before
            if path.startswith(("pos/", "ecom/orders/"))
        ]

        if len(affected) != 2:
            raise AirflowFailException(
                "Expected one POS and one online order file"
            )

        for path in affected:
            old = before[path]
            new = after[path]

            assert new[0] == 2, "Incorrect parser version"
            assert old[1] == new[1], "Input count changed"
            assert new[1] == new[2] + new[3], (
                "Reconciliation failed"
            )
            assert old[4] == new[4], "Checksum changed"

            print(f"\nFILE: {path}")
            print(f"Loaded before: {old[2]}")
            print(f"Loaded after:  {new[2]}")
            print(f"Rejected before: {old[3]}")
            print(f"Rejected after:  {new[3]}")
            print(f"Recovered records: {new[2] - old[2]}")

        print("\n=== IDEMPOTENCY TEST ===")
        second_result = ingest_and_stage_daily(TEST_DATE)
        print(second_result)

        final = get_manifest()

        if after != final:
            raise AirflowFailException(
                "Manifest changed during identical rerun"
            )

        if second_result["rows_in"] != 0:
            raise AirflowFailException(
                "Previously processed files were not skipped"
            )

        print("\nALL RECOVERY TESTS PASSED")

    test_reprocessing()


parser_recovery_test()