import sys
import json
from types import SimpleNamespace
from unittest.mock import patch

import pendulum

sys.path.insert(0, "/opt/airflow/dags")

import kalakal_delivery_pipeline as module

dag = module.kalakal_delivery_pipeline()
resolver = dag.get_task("resolve_delivery").python_callable

# Bypass only the persistent audit wrapper for this isolated test.
resolve = resolver.__wrapped__

cases = [
    {
        "name": "Scheduled run with unchanged files",
        "run_id": "scheduled__2026-11-04T02:00:00+08:00",
        "conf": {},
        "changed": False,
        "expected": "2026-11-03",
    },
    {
        "name": "Scheduled run with new delivery",
        "run_id": "scheduled__2026-11-04T02:00:00+08:00",
        "conf": {},
        "changed": True,
        "expected": None,
    },
    {
        "name": "Manual date-specific rerun",
        "run_id": "manual__test",
        "conf": {"business_date": "2026-10-03"},
        "changed": False,
        "expected": "2026-10-03",
    },
    {
        "name": "Manual full delivery",
        "run_id": "manual__test",
        "conf": {},
        "changed": False,
        "expected": None,
    },
    {
        "name": "Baseline initialization",
        "run_id": "manual__baseline",
        "conf": {"initialize_baseline": True},
        "changed": False,
        "expected": None,
    },
]

passed = 0

for case in cases:
    context = {
        "dag_run": SimpleNamespace(
            run_id=case["run_id"],
            conf=case["conf"],
        ),
        "logical_date": pendulum.datetime(
            2026, 11, 3, 18, 0, tz="UTC"
        ),
    }

    with patch.object(
        module, "get_current_context", return_value=context
    ), patch.object(
        module.Variable, "get", return_value=[]
    ), patch.object(
        module, "classify_entries",
        return_value=[{
            "processing_status":
                "new" if case["changed"] else "unchanged"
        }]
    ):
        result = resolve()

    assert result["business_date"] == case["expected"], result

    assert result["manifest_names"] == [
        "MANIFEST_RELEASE1.csv",
        "MANIFEST_RELEASE2.csv",
    ], result

    assert result["initialize_baseline"] == case["conf"].get(
        "initialize_baseline", False
    ), result

    print("PASS:", case["name"])
    print(json.dumps(result, indent=2))
    passed += 1

print(f"\nFINAL RESULT: {passed}/{len(cases)} PASS")
