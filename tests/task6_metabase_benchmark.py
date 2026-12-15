"""
Kalakal Task 6 - Metabase API Performance Benchmark

Measures saved-question API response times.
Target: Metabase v0.50.25
Dependencies: Python standard library only.
"""

import csv
import getpass
import json
import statistics
import sys
import time

from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "dashboard")
)

from restore_dashboard import api, BASE_URL


DASHBOARD_NAME = "Kalakal Retail Intelligence Dashboard"
THRESHOLD_MS = 3000
TRIALS = 3

OUTPUT_FILE = (
    Path(__file__).parent /
    "task6_metabase_benchmark_results.csv"
)


def main():
    print("=" * 70)
    print("KALAKAL METABASE PERFORMANCE BENCHMARK")
    print("=" * 70)
    print(f"Target: {BASE_URL}")
    print(f"Trials per question: {TRIALS}")
    print(f"Threshold: {THRESHOLD_MS} ms")

    email = input("Metabase email: ").strip()
    password = getpass.getpass("Metabase password: ")

    login = api(
        "POST",
        "/api/session",
        {
            "username": email,
            "password": password
        }
    )

    session = login["id"]
    del password

    results = []

    try:
        dashboards = api(
            "GET",
            "/api/dashboard",
            session=session
        )

        dashboard = next(
            (
                item for item in dashboards
                if item["name"] == DASHBOARD_NAME
                and not item.get("archived", False)
            ),
            None
        )

        if dashboard is None:
            raise RuntimeError("Kalakal dashboard not found.")

        dashboard_id = dashboard["id"]

        details = api(
            "GET",
            f"/api/dashboard/{dashboard_id}",
            session=session
        )

        cards = details.get(
            "dashcards",
            details.get("ordered_cards", [])
        )

        questions = [
            card for card in cards
            if card.get("card_id") is not None
        ]

        questions.sort(
            key=lambda card: (
                card.get("row", 0),
                card.get("col", 0)
            )
        )

        if len(questions) != 10:
            raise RuntimeError(
                f"Expected 10 questions, found {len(questions)}."
            )

        for index, dashcard in enumerate(questions, start=1):
            card_id = dashcard["card_id"]

            question = api(
                "GET",
                f"/api/card/{card_id}",
                session=session
            )

            name = question["name"]
            times = []

            print(f"\n[{index}/10] {name}")

            for trial in range(1, TRIALS + 1):
                start = time.perf_counter()

                response = api(
                    "POST",
                    f"/api/card/{card_id}/query",
                    {
                        "parameters": [],
                        "ignore_cache": True
                    },
                    session
                )

                elapsed = (
                    time.perf_counter() - start
                ) * 1000

                if response.get("status") != "completed":
                    raise RuntimeError(
                        f"Query failed: {name}"
                    )

                times.append(elapsed)

                row_count = len(
                    response.get("data", {}).get("rows", [])
                )

                print(
                    f"  Trial {trial}: "
                    f"{elapsed:.3f} ms | "
                    f"Rows: {row_count}"
                )

            average = statistics.mean(times)
            maximum = max(times)
            minimum = min(times)

            status = (
                "PASS"
                if maximum < THRESHOLD_MS
                else "FAIL"
            )

            results.append({
                "question": name,
                "card_id": card_id,
                "trial_1_ms": round(times[0], 3),
                "trial_2_ms": round(times[1], 3),
                "trial_3_ms": round(times[2], 3),
                "average_ms": round(average, 3),
                "minimum_ms": round(minimum, 3),
                "maximum_ms": round(maximum, 3),
                "threshold_ms": THRESHOLD_MS,
                "status": status
            })

            print(
                f"  Average: {average:.3f} ms | "
                f"Maximum: {maximum:.3f} ms | "
                f"[{status}]"
            )

        with OUTPUT_FILE.open(
            "w",
            newline="",
            encoding="utf-8-sig"
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=list(results[0].keys())
            )

            writer.writeheader()
            writer.writerows(results)

        passed = sum(
            result["status"] == "PASS"
            for result in results
        )

        slowest = max(
            result["maximum_ms"]
            for result in results
        )

        overall_average = statistics.mean(
            result["average_ms"]
            for result in results
        )

        print("\n" + "=" * 70)
        print("BENCHMARK SUMMARY")
        print("=" * 70)
        print(f"Questions tested: {len(results)}")
        print(f"Total executions: {len(results) * TRIALS}")
        print(f"Questions passed: {passed}/{len(results)}")
        print(f"Overall average: {overall_average:.3f} ms")
        print(f"Slowest execution: {slowest:.3f} ms")
        print(f"Results saved to: {OUTPUT_FILE}")

        if passed != len(results):
            raise RuntimeError(
                "One or more questions exceeded the threshold."
            )

        print("METABASE PERFORMANCE BENCHMARK PASSED")

    finally:
        try:
            api(
                "DELETE",
                "/api/session",
                session=session
            )
        except Exception:
            pass


if __name__ == "__main__":
    main()