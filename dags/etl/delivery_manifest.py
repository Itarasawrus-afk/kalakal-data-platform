
import csv
import hashlib
import re

from datetime import date
from pathlib import Path, PurePosixPath


LANDING_DIR = Path("/opt/airflow/data/landing")


SOURCE_PATTERNS = {
    "pos": (
        r"pos/\d{4}/\d{2}/"
        r"pos_(\d{4}-\d{2}-\d{2})\.csv"
    ),
    "orders": (
        r"ecom/orders/\d{4}/\d{2}/"
        r"orders_(\d{4}-\d{2}-\d{2})\.json"
    ),
    "delivery": (
        r"ecom/delivery_events/\d{4}/\d{2}/"
        r"delivery_events_(\d{4}-\d{2}-\d{2})\.parquet"
    ),
    "customers": (
        r"master/customers/\d{4}/"
        r"customers_(\d{4}-\d{2}-\d{2})\.csv"
    ),
    "inventory": (
        r"inventory/\d{4}/"
        r"inventory_(\d{4}-\d{2}-\d{2})\.parquet"
    ),
    "products": (
        r"master/products/"
        r"products_(\d{4}-\d{2}-\d{2})\.xlsx"
    ),
    "stores": (
        r"master/stores/"
        r"stores_(\d{4}-\d{2}-\d{2})\.xlsx"
    ),
}


def sha256_file(path):
    digest = hashlib.sha256()

    with Path(path).open("rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def classify_source(relative_path):
    for source_type, pattern in SOURCE_PATTERNS.items():
        match = re.fullmatch(pattern, relative_path)

        if match:
            business_date = date.fromisoformat(
                match.group(1)
            )

            return source_type, business_date.isoformat()

    if relative_path == "master/riders.xlsx":
        return "riders", None

    if (
        relative_path.startswith("reference/")
        and Path(relative_path).suffix.lower()
        in {".csv", ".xlsx", ".json"}
    ):
        return "reference", None

    raise ValueError(
        f"Unsupported source file: {relative_path}"
    )


def resolve_safe_path(relative_path):
    relative_path = relative_path.replace("\\", "/")
    relative = PurePosixPath(relative_path)

    if (
        relative.is_absolute()
        or ".." in relative.parts
        or ":" in relative_path
        or not relative.parts
    ):
        raise ValueError(
            f"Unsafe file path: {relative_path}"
        )

    root = LANDING_DIR.resolve()
    resolved = (root / relative_path).resolve()

    if not resolved.is_relative_to(root):
        raise ValueError(
            f"Path outside landing directory: {relative_path}"
        )

    return resolved


def read_manifest(manifest_name="MANIFEST.csv"):
    manifest_path = resolve_safe_path(manifest_name)

    if not manifest_path.is_file():
        raise FileNotFoundError(
            f"Manifest not found: {manifest_path}"
        )

    entries = []
    seen_paths = set()

    with manifest_path.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        required_columns = {
            "path",
            "bytes",
            "sha256"
        }

        if not required_columns.issubset(
            set(reader.fieldnames or [])
        ):
            raise ValueError(
                "Manifest is missing required columns."
            )

        for row in reader:
            relative_path = PurePosixPath(
                row["path"].strip().replace("\\", "/")
            ).as_posix()

            resolve_safe_path(relative_path)

            if relative_path in seen_paths:
                raise ValueError(
                    f"Duplicate manifest path: {relative_path}"
                )

            seen_paths.add(relative_path)

            expected_bytes = int(row["bytes"])
            expected_sha256 = row["sha256"].strip().lower()

            if expected_bytes < 0:
                raise ValueError(
                    f"Invalid file size: {relative_path}"
                )

            if not re.fullmatch(
                r"[0-9a-f]{64}",
                expected_sha256
            ):
                raise ValueError(
                    f"Invalid SHA-256: {relative_path}"
                )

            source_type, business_date = classify_source(
                relative_path
            )

            entries.append({
                "path": relative_path,
                "bytes": expected_bytes,
                "sha256": expected_sha256,
                "source_type": source_type,
                "business_date": business_date
            })

    if not entries:
        raise ValueError("Manifest contains no files.")

    return entries


def select_entries(entries, business_date=None):
    if business_date is None:
        return entries

    requested_date = date.fromisoformat(
        business_date
    ).isoformat()

    selected = [
        entry
        for entry in entries
        if entry["business_date"] == requested_date
    ]

    if not selected:
        raise ValueError(
            f"No manifest files declared for {requested_date}"
        )

    return selected


def validate_entries(entries):
    failures = []
    total = len(entries)

    for index, entry in enumerate(entries, start=1):
        relative_path = entry["path"]
        file_path = resolve_safe_path(relative_path)

        if not file_path.is_file():
            failures.append(
                f"Missing file: {relative_path}"
            )
            continue

        actual_bytes = file_path.stat().st_size

        if actual_bytes != entry["bytes"]:
            failures.append(
                f"File size mismatch: {relative_path}"
            )
            continue

        actual_sha256 = sha256_file(file_path)

        if actual_sha256 != entry["sha256"]:
            failures.append(
                f"SHA-256 mismatch: {relative_path}"
            )

        if index % 100 == 0 or index == total:
            print(
                f"Validated {index:,}/{total:,} files"
            )

    if failures:
        raise ValueError(
            f"Manifest validation failed "
            f"({len(failures)} files):\n"
            + "\n".join(failures[:20])
        )

    print(
        f"Manifest validation successful: "
        f"{total:,} files"
    )

    return {
        "validated_files": total,
        "failed_files": 0
    }


def read_delivery_manifests(manifest_names):
    """
    Combine delivery manifests in chronological order.

    Later deliveries override earlier declarations
    for the same relative source path.
    """

    if isinstance(manifest_names, str):
        manifest_names = [manifest_names]

    if not isinstance(manifest_names, list):
        raise ValueError(
            "manifest_names must be a list of filenames."
        )

    if not manifest_names:
        raise ValueError(
            "At least one manifest is required."
        )

    if any(
        not isinstance(name, str) or not name.strip()
        for name in manifest_names
    ):
        raise ValueError("Invalid manifest filename.")

    if len(set(manifest_names)) != len(manifest_names):
        raise ValueError("Duplicate manifest filenames.")

    combined = {}

    for manifest_name in manifest_names:
        entries = read_manifest(manifest_name)

        overridden = 0

        for entry in entries:
            if entry["path"] in combined:
                overridden += 1

            combined[entry["path"]] = entry

        print(
            f"Manifest: {manifest_name} | "
            f"Declared: {len(entries):,} | "
            f"Overrides: {overridden:,}",
            flush=True,
        )

    result = [
        combined[path]
        for path in sorted(combined)
    ]

    print(
        f"Combined delivery: {len(result):,} unique files",
        flush=True,
    )

    return result


def get_delivery_fingerprint(manifest_names):
    """
    Generate a deterministic fingerprint of the ordered
    delivery manifest contents.
    """

    import json

    if isinstance(manifest_names, str):
        manifest_names = [manifest_names]

    records = []

    for manifest_name in manifest_names:
        path = resolve_safe_path(manifest_name)

        records.append({
            "manifest": manifest_name,
            "sha256": sha256_file(path),
        })

    payload = json.dumps(
        records,
        sort_keys=True,
        separators=(",", ":"),
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()
