
"""
Task 6: Export Kalakal Retail Intelligence Dashboard.

Compatible target: Metabase v0.50.25
Uses Python standard library only.
"""

import json
import getpass
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE_URL = "http://localhost:3000"
DASHBOARD_ID = 2
OUTPUT_FILE = Path(__file__).parent / "dashboard_export.json"


def api(method, endpoint, payload=None, session=None):
    headers = {"Content-Type": "application/json"}

    if session:
        headers["X-Metabase-Session"] = session

    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")

    request = Request(
        BASE_URL + endpoint,
        data=data,
        headers=headers,
        method=method
    )

    try:
        with urlopen(request, timeout=60) as response:
            content = response.read()
            return json.loads(content) if content else None

    except HTTPError as error:
        raise RuntimeError(
            f"{method} {endpoint}: HTTP {error.code}\n"
            f"{error.read().decode('utf-8')}"
        ) from error


def select_fields(source, fields):
    return {
        key: source[key]
        for key in fields
        if key in source
    }


def main():
    print("=" * 60)
    print("KALAKAL DASHBOARD EXPORT")
    print("=" * 60)

    username = input("Metabase email: ").strip()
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

    try:
        dashboard = api(
            "GET",
            f"/api/dashboard/{DASHBOARD_ID}",
            session=session
        )

        export = {
            "export_version": 1,
            "metabase_version": "v0.50.25",
            "database_name": "Kalakal Serving Layer",
            "collection": {
                "name": "Kalakal Retail Intelligence",
                "description": (
                    "Retail sales, fulfillment, inventory "
                    "and historical store analytics."
                )
            },
            "dashboard": select_fields(
                dashboard,
                [
                    "id",
                    "name",
                    "description",
                    "parameters",
                    "auto_apply_filters"
                ]
            ),
            "questions": [],
            "dashboard_cards": [],
            "field_mappings": {},
            "database_mappings": {}
        }

        question_ids = set()
        field_ids = set()
        database_ids = set()

        def collect_field_ids(value):
            if isinstance(value, dict):
                for key, item in value.items():
                    if key in ("field-id", "field_id"):
                        if isinstance(item, int):
                            field_ids.add(item)

                    collect_field_ids(item)

            elif isinstance(value, list):
                if (
                    len(value) >= 2
                    and value[0] in ("field", "field-id")
                    and isinstance(value[1], int)
                ):
                    field_ids.add(value[1])

                for item in value:
                    collect_field_ids(item)

        dashboard_cards = dashboard.get(
            "dashcards",
            dashboard.get("ordered_cards", [])
        )

        for dashcard in dashboard_cards:

            exported_card = select_fields(
                dashcard,
                [
                    "id",
                    "card_id",
                    "row",
                    "col",
                    "size_x",
                    "size_y",
                    "sizeX",
                    "sizeY",
                    "parameter_mappings",
                    "visualization_settings",
                    "dashboard_tab_id"
                ]
            )

            export["dashboard_cards"].append(exported_card)

            card_id = dashcard.get("card_id")

            # Text cards do not have a saved question ID.
            if not card_id:
                continue

            if card_id in question_ids:
                continue

            question = api(
                "GET",
                f"/api/card/{card_id}",
                session=session
            )

            exported_question = select_fields(
                question,
                [
                    "id",
                    "name",
                    "description",
                    "display",
                    "dataset_query",
                    "visualization_settings",
                    "parameters",
                    "parameter_mappings"
                ]
            )

            export["questions"].append(exported_question)
            question_ids.add(card_id)

            dataset_query = question.get("dataset_query", {})
            database_id = dataset_query.get("database")

            if isinstance(database_id, int):
                database_ids.add(database_id)

            print(f"Exported: {question['name']}")

        collect_field_ids(export["questions"])
        collect_field_ids(export["dashboard"])
        collect_field_ids(export["dashboard_cards"])

        for field_id in sorted(field_ids):

            field = api(
                "GET",
                f"/api/field/{field_id}",
                session=session
            )

            table = api(
                "GET",
                f"/api/table/{field['table_id']}",
                session=session
            )

            export["field_mappings"][str(field_id)] = {
                "schema": table.get("schema"),
                "table": table["name"],
                "field": field["name"]
            }

        for database_id in sorted(database_ids):

            database = api(
                "GET",
                f"/api/database/{database_id}",
                session=session
            )

            export["database_mappings"][str(database_id)] = {
                "name": database["name"],
                "engine": database["engine"]
            }

        with OUTPUT_FILE.open("w", encoding="utf-8") as file:
            json.dump(
                export,
                file,
                indent=2,
                ensure_ascii=False
            )

        print("\n" + "=" * 60)
        print("EXPORT SUCCESSFUL")
        print("=" * 60)
        print(f"Dashboard: {dashboard['name']}")
        print(f"Saved questions: {len(export['questions'])}")
        print(f"Dashboard cards: {len(export['dashboard_cards'])}")
        print(
            f"Global filters: "
            f"{len(export['dashboard'].get('parameters', []))}"
        )
        print(f"Field mappings: {len(export['field_mappings'])}")
        print(f"Output: {OUTPUT_FILE}")

    finally:
        try:
            api("DELETE", "/api/session", session=session)
        except Exception:
            pass


if __name__ == "__main__":
    main()
