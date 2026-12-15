"""
Automatically initialize Metabase and restore the
Kalakal Retail Intelligence Dashboard.

Target: Metabase v0.50.25
Dependencies: Python standard library only.
"""

import json
import os
import time

from restore_dashboard import (
    api,
    main as restore_dashboard,
    EXPORT_FILE,
    BASE_URL,
)


def wait_for_metabase():
    print("Waiting for Metabase...")

    for attempt in range(60):
        try:
            health = api("GET", "/api/health")

            if health.get("status") == "ok":
                print("Metabase is healthy.")
                return

        except Exception:
            pass

        time.sleep(5)

    raise RuntimeError("Metabase did not become healthy.")


def initialize_metabase():
    properties = api(
        "GET",
        "/api/session/properties"
    )

    if properties.get("has-user-setup"):
        print("Metabase is already initialized.")
        return

    token = properties.get("setup-token")

    if not token:
        raise RuntimeError(
            "Metabase setup token is unavailable."
        )

    payload = {
        "token": token,
        "user": {
            "first_name": os.getenv(
                "METABASE_ADMIN_FIRST_NAME", "Kalakal"
            ),
            "last_name": os.getenv(
                "METABASE_ADMIN_LAST_NAME", "Administrator"
            ),
            "email": os.environ["METABASE_ADMIN_EMAIL"],
            "password": os.environ["METABASE_ADMIN_PASSWORD"]
        },
        "prefs": {
            "site_name": os.getenv(
                "METABASE_SITE_NAME",
                "Kalakal Retail Intelligence"
            ),
            "site_locale": "en",
            "allow_tracking": False
        }
    }

    api("POST", "/api/setup", payload)

    print("Metabase administrator created.")


def login():
    response = api(
        "POST",
        "/api/session",
        {
            "username": os.environ["METABASE_ADMIN_EMAIL"],
            "password": os.environ["METABASE_ADMIN_PASSWORD"]
        }
    )

    return response["id"]


def ensure_database(session, export):
    databases = api(
        "GET",
        "/api/database",
        session=session
    )

    if isinstance(databases, dict):
        databases = databases["data"]

    matching = [
        db for db in databases
        if db["name"] == export["database_name"]
    ]

    if len(matching) > 1:
        raise RuntimeError(
            "Duplicate warehouse connections detected."
        )

    if matching:
        database = matching[0]

        if database["engine"] != "postgres":
            raise RuntimeError(
                "Existing connection is not PostgreSQL."
            )

        details = database.get("details")

        if not details:
            database = api(
                "GET",
                f"/api/database/{database['id']}",
                session=session
            )
            details = database.get("details", {})

        expected = {
            "host": os.getenv("BI_DB_HOST", "postgres-dw"),
            "dbname": os.getenv("DW_DB_NAME", "kalakal_dw"),
            "user": "bi_reader"
        }

        for key, value in expected.items():
            if details.get(key) != value:
                raise RuntimeError(
                    f"Unexpected warehouse connection setting: {key}"
                )

        if str(details.get("port")) != "5432":
            raise RuntimeError(
                "Unexpected warehouse connection port."
            )

        print("Read-only warehouse connection already exists.")
        return database["id"]

    payload = {
        "name": export["database_name"],
        "engine": "postgres",
        "details": {
            "host": os.getenv("BI_DB_HOST", "postgres-dw"),
            "port": 5432,
            "dbname": os.getenv("DW_DB_NAME", "kalakal_dw"),
            "user": "bi_reader",
            "password": os.environ["BI_READER_PASSWORD"],
            "ssl": False,
            "tunnel-enabled": False,
            "schema-filters-type": "inclusion",
            "schema-filters-patterns": "serving"
        },
        "is_full_sync": True
    }

    database = api(
        "POST",
        "/api/database",
        payload,
        session
    )

    print("Read-only warehouse connection created.")

    return database["id"]


def find_dashboard(session, export):
    dashboards = api(
        "GET",
        "/api/dashboard",
        session=session
    )

    matching = [
        dashboard for dashboard in dashboards
        if dashboard["name"] == export["dashboard"]["name"]
        and not dashboard.get("archived", False)
    ]

    if len(matching) > 1:
        raise RuntimeError(
            "Duplicate Kalakal dashboards detected."
        )

    return matching[0] if matching else None


def validate_dashboard(session, dashboard_id, export):
    dashboard = api(
        "GET",
        f"/api/dashboard/{dashboard_id}",
        session=session
    )

    cards = dashboard.get(
        "dashcards",
        dashboard.get("ordered_cards", [])
    )

    checks = {
        "Saved questions": (
            sum(
                card.get("card_id") is not None
                for card in cards
            ),
            len(export["questions"])
        ),
        "Dashboard cards": (
            len(cards),
            len(export["dashboard_cards"])
        ),
        "Global filters": (
            len(dashboard.get("parameters", [])),
            len(export["dashboard"]["parameters"])
        ),
        "Filter connections": (
            sum(
                len(card.get("parameter_mappings", []))
                for card in cards
            ),
            sum(
                len(card.get("parameter_mappings", []))
                for card in export["dashboard_cards"]
            )
        )
    }

    print("\nDASHBOARD VALIDATION")

    for name, (actual, expected) in checks.items():
        status = "PASS" if actual == expected else "FAIL"
        print(f"{name}: {actual}/{expected} [{status}]")

    if any(
        actual != expected
        for actual, expected in checks.values()
    ):
        raise RuntimeError(
            "Dashboard validation failed."
        )


def logout(session):
    try:
        api(
            "DELETE",
            "/api/session",
            session=session
        )
    except Exception:
        pass


def main():
    print("=" * 60)
    print("KALAKAL METABASE BOOTSTRAP")
    print("=" * 60)

    with EXPORT_FILE.open(encoding="utf-8") as file:
        export = json.load(file)

    wait_for_metabase()
    initialize_metabase()

    session = login()

    try:
        ensure_database(session, export)

        existing = find_dashboard(session, export)

        if existing:
            print("Dashboard already exists.")

            validate_dashboard(
                session,
                existing["id"],
                export
            )

            print("Skipping duplicate restoration.")
            print("BOOTSTRAP SUCCESSFUL")
            return

    finally:
        logout(session)

    # Reuse the previously tested restoration script.
    restore_dashboard()

    session = login()

    try:
        dashboard = find_dashboard(session, export)

        if not dashboard:
            raise RuntimeError(
                "Restored dashboard was not found."
            )

        validate_dashboard(
            session,
            dashboard["id"],
            export
        )

        print("\nBOOTSTRAP SUCCESSFUL")
        print(
            f"{BASE_URL}/dashboard/{dashboard['id']}"
        )

    finally:
        logout(session)


if __name__ == "__main__":
    main()