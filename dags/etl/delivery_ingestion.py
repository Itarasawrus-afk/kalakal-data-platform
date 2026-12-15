
from collections import defaultdict
from contextlib import closing
from datetime import date

from etl.delivery_manifest import (
    resolve_safe_path,
    sha256_file,
    validate_entries,
)

from etl.ingest_stage import (
    get_conn,
    get_parser_version,
    ingest_and_stage_reference,
    process_pos_file,
    process_orders_file,
    process_delivery_file,
    process_customers_file,
    process_inventory_file,
    process_products_file,
    process_stores_file,
)


PROCESSORS = {
    "pos": process_pos_file,
    "orders": process_orders_file,
    "delivery": process_delivery_file,
    "customers": process_customers_file,
    "inventory": process_inventory_file,
    "products": process_products_file,
    "stores": process_stores_file,
}


def get_manifest_state(entries):
    paths = [entry["path"] for entry in entries]

    with closing(get_conn()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT file_path, sha256, parser_version
                FROM raw.file_manifest
                WHERE file_path = ANY(%s)
                """,
                (paths,),
            )

            return {
                row[0]: {
                    "sha256": row[1],
                    "parser_version": row[2],
                }
                for row in cur.fetchall()
            }


def classify_entries(entries):
    existing = get_manifest_state(entries)
    classified = []

    for entry in entries:
        previous = existing.get(entry["path"])

        if previous is None:
            status = "new"
        elif previous["sha256"] != entry["sha256"]:
            status = "corrected"
        elif previous["parser_version"] != get_parser_version(
            entry["path"]
        ):
            status = "parser_update"
        else:
            status = "unchanged"

        classified.append({
            **entry,
            "processing_status": status,
        })

    return classified


def verify_file(entry):
    path = resolve_safe_path(entry["path"])

    if not path.is_file():
        raise FileNotFoundError(entry["path"])

    if path.stat().st_size != entry["bytes"]:
        raise ValueError(
            f"File size changed: {entry['path']}"
        )

    if sha256_file(path) != entry["sha256"]:
        raise ValueError(
            f"Checksum changed: {entry['path']}"
        )

    return path


def normalize_result(entry, result):
    status = result["status"]

    if status == "loaded":
        status = entry["processing_status"]

    normalized = {
        "file": entry["path"],
        "business_date": entry["business_date"],
        "sha256": entry["sha256"],
        "status": status,
        "rows_in": result["rows_in"],
        "rows_loaded": result["rows_loaded"],
        "rows_quarantined": result["rows_quarantined"],
    }

    if normalized["rows_in"] != (
        normalized["rows_loaded"]
        + normalized["rows_quarantined"]
    ):
        raise ValueError(
            f"Reconciliation failed: {entry['path']}"
        )

    return normalized


def ingest_delivery(entries, on_batch_committed=None):
    validate_entries(entries)
    classified = classify_entries(entries)

    results = []
    reference_entries = []
    dated_entries = defaultdict(list)

    for entry in classified:
        if entry["processing_status"] == "unchanged":
            results.append(
                normalize_result(
                    entry,
                    {
                        "status": "skipped",
                        "rows_in": 0,
                        "rows_loaded": 0,
                        "rows_quarantined": 0,
                    },
                )
            )

        elif entry["source_type"] in {
            "reference", "riders"
        }:
            reference_entries.append(entry)

        else:
            dated_entries[
                entry["business_date"]
            ].append(entry)

    # Persist unchanged-file results.
    if on_batch_committed is not None and results:
        on_batch_committed(list(results))

    # Reference and rider ingestion
    if reference_entries:
        for entry in reference_entries:
            verify_file(entry)

        allowed_paths = {
            entry["path"]
            for entry in reference_entries
        }

        reference_results = ingest_and_stage_reference(
            allowed_paths=allowed_paths
        )

        reference_start = len(results)

        reference_map = {
            result["file"]: result
            for result in reference_results
        }

        for entry in reference_entries:
            result = reference_map.get(entry["path"])

            if result is None:
                raise RuntimeError(
                    "Expected reference file not processed: "
                    f"{entry['path']}"
                )

            results.append(
                normalize_result(entry, result)
            )

        if on_batch_committed is not None:
            on_batch_committed(
                results[reference_start:]
            )

    # Dated source ingestion
    for business_date in sorted(dated_entries):
        date_results = []

        with closing(get_conn()) as conn:
            with conn:
                with conn.cursor() as cur:
                    for entry in dated_entries[business_date]:
                        path = verify_file(entry)

                        processor = PROCESSORS[
                            entry["source_type"]
                        ]

                        result = processor(
                            cur,
                            path,
                            date.fromisoformat(business_date),
                        )

                        date_results.append(
                            normalize_result(entry, result)
                        )

        results.extend(date_results)
        if on_batch_committed is not None:
            on_batch_committed(date_results)
        print(
            f"Processed {business_date}: "
            f"{len(date_results)} changed files"
        )

    # Verify that every declared file was accounted for
    if len(results) != len(entries):
        raise RuntimeError(
            "Not all manifest entries were accounted for."
        )

    final_state = get_manifest_state(entries)

    for entry in entries:
        state = final_state.get(entry["path"])

        if state is None:
            raise RuntimeError(
                f"Missing manifest record: {entry['path']}"
            )

        if state["sha256"] != entry["sha256"]:
            raise RuntimeError(
                f"Manifest checksum mismatch: {entry['path']}"
            )

        if state["parser_version"] != get_parser_version(
            entry["path"]
        ):
            raise RuntimeError(
                f"Parser version mismatch: {entry['path']}"
            )

    summary = {
        "files_declared": len(entries),
        "files_new": sum(
            r["status"] == "new" for r in results
        ),
        "files_corrected": sum(
            r["status"] == "corrected" for r in results
        ),
        "files_parser_updated": sum(
            r["status"] == "parser_update" for r in results
        ),
        "files_skipped": sum(
            r["status"] == "skipped" for r in results
        ),
        "rows_in": sum(
            r["rows_in"] for r in results
        ),
        "rows_loaded": sum(
            r["rows_loaded"] for r in results
        ),
        "rows_quarantined": sum(
            r["rows_quarantined"] for r in results
        ),
    }

    print("DELIVERY INGESTION SUMMARY")

    for key, value in summary.items():
        print(f"{key}: {value:,}")

    return {
        "summary": summary,
        "files": results,
    }
