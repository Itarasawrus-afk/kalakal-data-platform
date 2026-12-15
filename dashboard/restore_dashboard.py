
"""
Restore the Kalakal Retail Intelligence Dashboard.

Target: Metabase v0.50.25
Dependencies: Python standard library only.
"""

import json
import os
import time
import getpass
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE_URL = os.getenv(
    "METABASE_URL", "http://localhost:3000"
).rstrip("/")

EXPORT_FILE = Path(__file__).parent / "dashboard_export.json"


def api(method, endpoint, payload=None, session=None):
    headers = {"Content-Type": "application/json"}

    if session:
        headers["X-Metabase-Session"] = session

    data = (
        json.dumps(payload).encode("utf-8")
        if payload is not None
        else None
    )

    request = Request(
        BASE_URL + endpoint,
        data=data,
        headers=headers,
        method=method
    )

    try:
        with urlopen(request, timeout=120) as response:
            content = response.read()
            return json.loads(content) if content else None

    except HTTPError as error:
        raise RuntimeError(
            f"{method} {endpoint}: HTTP {error.code}\n"
            f"{error.read().decode('utf-8')}"
        ) from error


def remap_fields(value, field_map):
    if isinstance(value, list):
        result = [
            remap_fields(item, field_map)
            for item in value
        ]

        if (
            len(result) >= 2
            and result[0] in ("field", "field-id")
            and isinstance(result[1], int)
        ):
            result[1] = field_map[result[1]]

        return result

    if isinstance(value, dict):
        return {
            key: (
                field_map[item]
                if key in ("field-id", "field_id")
                and isinstance(item, int)
                else remap_fields(item, field_map)
            )
            for key, item in value.items()
        }

    return value


def main():
    print("=" * 60)
    print("KALAKAL DASHBOARD RESTORATION")
    print("=" * 60)
    print(f"Target: {BASE_URL}")

    with EXPORT_FILE.open(encoding="utf-8") as file:
        export = json.load(file)

    username = os.getenv("METABASE_ADMIN_EMAIL")
    password = os.getenv("METABASE_ADMIN_PASSWORD")

    if not username:
        username = input("Metabase email: ").strip()

    if not password:
        password = getpass.getpass("Metabase password: ")

    login = api(
        "POST",
        "/api/session",
        {
            "username": username,
            "password": password
        }
    )

    session = login["id"]
    del password

    def get(endpoint):
        return api("GET", endpoint, session=session)

    def post(endpoint, payload):
        return api("POST", endpoint, payload, session)

    def put(endpoint, payload):
        return api("PUT", endpoint, payload, session)

    try:
        # Prevent accidental duplicate dashboard creation.
        existing = get("/api/dashboard")

        for dashboard in existing:
            if dashboard["name"] == export["dashboard"]["name"]:
                raise RuntimeError(
                    "The Kalakal dashboard already exists. "
                    "Use a fresh Metabase instance for restoration."
                )

        # Locate the target warehouse connection.
        databases = get("/api/database")

        if isinstance(databases, dict):
            databases = databases["data"]

        database = next(
            (
                item for item in databases
                if item["name"] == export["database_name"]
                and item["engine"] == "postgres"
            ),
            None
        )

        if database is None:
            raise RuntimeError(
                "Kalakal Serving Layer database connection "
                "does not exist in the target instance."
            )

        database_id = database["id"]

        print(f"Target database ID: {database_id}")

        # Request metadata synchronization.
        post(
            f"/api/database/{database_id}/sync_schema",
            {}
        )

        # Resolve fields by schema, table and column names.
        field_map = {}

        for attempt in range(30):
            metadata = get(
                f"/api/database/{database_id}/metadata"
            )

            available_fields = {}

            for table in metadata.get("tables", []):
                for field in table.get("fields", []):
                    key = (
                        table.get("schema"),
                        table["name"],
                        field["name"]
                    )

                    available_fields[key] = field["id"]

            field_map = {}
            missing = []

            for old_id, definition in (
                export["field_mappings"].items()
            ):
                key = (
                    definition["schema"],
                    definition["table"],
                    definition["field"]
                )

                if key in available_fields:
                    field_map[int(old_id)] = (
                        available_fields[key]
                    )
                else:
                    missing.append(key)

            if not missing:
                break

            print("Waiting for database metadata...")
            time.sleep(5)

        if missing:
            raise RuntimeError(
                f"Missing database fields: {missing}"
            )

        print(f"Resolved {len(field_map)} field mappings.")

        # Create or reuse the destination collection.
        collections = get("/api/collection")

        collection = next(
            (
                item for item in collections
                if item["name"] == export["collection"]["name"]
                and not item.get("archived", False)
            ),
            None
        )

        if collection is None:
            collection = post(
                "/api/collection",
                export["collection"]
            )

        collection_id = collection["id"]

        # Restore saved questions.
        question_map = {}

        for question in export["questions"]:
            dataset_query = remap_fields(
                question["dataset_query"],
                field_map
            )

            dataset_query["database"] = database_id

            payload = {
                "name": question["name"],
                "description": question.get("description"),
                "display": question["display"],
                "dataset_query": dataset_query,
                "visualization_settings": remap_fields(
                    question.get("visualization_settings", {}),
                    field_map
                ),
                "collection_id": collection_id
            }

            restored = post("/api/card", payload)

            question_map[question["id"]] = restored["id"]

            print(f"Restored: {question['name']}")

        # Create dashboard with its global filters.
        source_dashboard = export["dashboard"]

        dashboard = post(
            "/api/dashboard",
            {
                "name": source_dashboard["name"],
                "description": source_dashboard.get(
                    "description"
                ),
                "collection_id": collection_id,
                "parameters": source_dashboard["parameters"]
            }
        )

        dashboard_id = dashboard["id"]

        # Restore dashboard layout and filter connections.
        cards = []

        for index, source in enumerate(
            export["dashboard_cards"], start=1
        ):
            old_card_id = source.get("card_id")

            new_card_id = (
                question_map[old_card_id]
                if old_card_id is not None
                else None
            )

            mappings = remap_fields(
                source.get("parameter_mappings", []),
                field_map
            )

            for mapping in mappings:
                if mapping.get("card_id") is not None:
                    mapping["card_id"] = question_map[
                        mapping["card_id"]
                    ]

            cards.append({
                "id": -index,
                "card_id": new_card_id,
                "row": source["row"],
                "col": source["col"],
                "size_x": source["size_x"],
                "size_y": source["size_y"],
                "parameter_mappings": mappings,
                "visualization_settings": remap_fields(
                    source.get("visualization_settings", {}),
                    field_map
                ),
                "dashboard_tab_id": None,
                "series": []
            })

        put(
            f"/api/dashboard/{dashboard_id}",
            {
                "name": source_dashboard["name"],
                "description": source_dashboard.get(
                    "description"
                ),
                "parameters": source_dashboard["parameters"],
                "auto_apply_filters": source_dashboard.get(
                    "auto_apply_filters", True
                ),
                "dashcards": cards
            }
        )

        # Verify the restored dashboard.
        restored = get(f"/api/dashboard/{dashboard_id}")

        restored_cards = restored.get(
            "dashcards",
            restored.get("ordered_cards", [])
        )

        question_count = sum(
            card.get("card_id") is not None
            for card in restored_cards
        )

        mapping_count = sum(
            len(card.get("parameter_mappings", []))
            for card in restored_cards
        )

        checks = {
            "Saved questions": (
                question_count,
                len(export["questions"])
            ),
            "Dashboard cards": (
                len(restored_cards),
                len(export["dashboard_cards"])
            ),
            "Global filters": (
                len(restored.get("parameters", [])),
                len(source_dashboard["parameters"])
            ),
            "Filter connections": (
                mapping_count,
                sum(
                    len(card["parameter_mappings"])
                    for card in export["dashboard_cards"]
                )
            )
        }

        print("\nRESTORATION VALIDATION")

        for name, (actual, expected) in checks.items():
            status = "PASS" if actual == expected else "FAIL"
            print(f"{name}: {actual}/{expected} [{status}]")

        if any(
            actual != expected
            for actual, expected in checks.values()
        ):
            raise RuntimeError(
                "Restoration validation failed."
            )

        print("\nRESTORATION SUCCESSFUL")
        print(f"{BASE_URL}/dashboard/{dashboard_id}")

    finally:
        try:
            api("DELETE", "/api/session", session=session)
        except Exception:
            pass


if __name__ == "__main__":
    main()
