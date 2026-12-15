
"""
Persistent warehouse synchronization state.

Tracks whether the warehouse and serving layer represent
the currently processed source manifest.
"""

import hashlib
import json

from contextlib import closing

from etl.ingest_stage import get_conn


def get_staging_fingerprint(cur):
    """
    Generate a deterministic fingerprint from the processed
    source manifest.
    """

    cur.execute("""
        SELECT
            file_path,
            sha256,
            parser_version,
            rows_in,
            rows_loaded,
            rows_quarantined
        FROM raw.file_manifest
        ORDER BY file_path
    """)

    records = cur.fetchall()

    payload = json.dumps(
        records,
        default=str,
        separators=(",", ":")
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


def get_warehouse_state():
    """
    Compare the current staging fingerprint with the
    last successfully processed warehouse fingerprint.
    """

    with closing(get_conn()) as conn:
        with conn.cursor() as cur:

            current_fingerprint = get_staging_fingerprint(cur)

            cur.execute("""
                SELECT
                    staging_fingerprint,
                    last_successful_run_id,
                    needs_rebuild
                FROM audit.warehouse_state
                WHERE state_id = 1
            """)

            row = cur.fetchone()

            if row is None:
                raise RuntimeError(
                    "Warehouse state record is missing."
                )

            warehouse_fingerprint = row[0]
            last_successful_run_id = row[1]
            dirty_flag = row[2]

            needs_rebuild = (
                dirty_flag
                or current_fingerprint != warehouse_fingerprint
            )

            return {
                "current_fingerprint": current_fingerprint,
                "warehouse_fingerprint": warehouse_fingerprint,
                "needs_rebuild": needs_rebuild,
                "last_successful_run_id": last_successful_run_id
            }


def mark_warehouse_dirty():
    """
    Mark the warehouse as requiring synchronization.
    Persist this state independently of warehouse processing.
    """

    with closing(get_conn()) as conn:
        with conn:
            with conn.cursor() as cur:

                cur.execute("""
                    UPDATE audit.warehouse_state
                    SET needs_rebuild = TRUE
                    WHERE state_id = 1
                """)

                if cur.rowcount != 1:
                    raise RuntimeError(
                        "Unable to mark warehouse as dirty."
                    )


def mark_warehouse_current(cur, run_id):
    """
    Mark the warehouse as synchronized.

    This must execute inside the same transaction as
    warehouse rebuilding and serving refresh.
    """

    fingerprint = get_staging_fingerprint(cur)

    cur.execute("""
        UPDATE audit.warehouse_state
        SET
            staging_fingerprint = %s,
            last_successful_run_id = %s,
            refreshed_at = NOW(),
            needs_rebuild = FALSE
        WHERE state_id = 1
    """, (fingerprint, run_id))

    if cur.rowcount != 1:
        raise RuntimeError(
            "Unable to update warehouse synchronization state."
        )
