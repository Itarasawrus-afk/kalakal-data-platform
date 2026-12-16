
from datetime import timedelta
import logging
import os
import json
from urllib.request import Request, urlopen

import pendulum

from airflow.sdk import dag, task, get_current_context, Variable

from etl.delivery_pipeline import run_delivery_pipeline
from etl.delivery_manifest import LANDING_DIR, read_delivery_manifests, select_entries, validate_entries, get_delivery_fingerprint
from etl.delivery_ingestion import classify_entries
from datetime import date, timedelta as day_delta
import re
from functools import wraps
from etl.pipeline_audit import start_run, finish_run, record_quality_results


MANILA = "Asia/Manila"


def audit_preflight(fn):
    @wraps(fn)
    def wrapped(*args, **kwargs):
        context = get_current_context()
        ti = context["ti"]
        run_id = f"kalakal_delivery_pipeline__{ti.run_id}__{fn.__name__}__attempt_{ti.try_number}"
        start_run(run_id, ti.dag_id, "PREFLIGHT")
        try:
            result = fn(*args, **kwargs)
        except Exception as exc:
            record_quality_results(run_id, [{"check_name": fn.__name__, "expected_value": 1, "actual_value": 0, "difference": -1, "check_status": "FAIL", "is_blocking": True, "details": str(exc)}])
            finish_run(run_id, "FAILED", str(exc))
            raise
        record_quality_results(run_id, [{"check_name": fn.__name__, "expected_value": 1, "actual_value": 1, "difference": 0, "check_status": "PASS", "is_blocking": True, "details": json.dumps(result, default=str)}])
        finish_run(run_id, "SUCCESS")
        return result
    return wrapped


def notify_failure(context):
    ti = context["ti"]
    message = f"Kalakal task failed: {ti.dag_id}/{ti.task_id}, run {ti.run_id}"
    logging.getLogger(__name__).error(message)
    webhook = os.environ.get("KALAKAL_FAILURE_WEBHOOK_URL")
    if webhook:
        try:
            request = Request(webhook, data=json.dumps({"text": message}).encode(),
                              headers={"Content-Type": "application/json"}, method="POST")
            with urlopen(request, timeout=10) as response:
                response.read()
        except Exception:
            logging.getLogger(__name__).error("Failure notification delivery failed")



@dag(
    dag_id="kalakal_delivery_pipeline",
    description=(
        "Manifest-driven retail warehouse pipeline "
        "with correction recovery and persistent auditing"
    ),
    schedule="0 2 * * *",
    start_date=pendulum.datetime(
        2025, 1, 1,
        tz=MANILA,
    ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={
        "owner": "kalakal_team",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": notify_failure,
    },
    tags=[
        "kalakal",
        "production",
        "manifest",
        "warehouse",
    ],
)
def kalakal_delivery_pipeline():

    @task
    @audit_preflight
    def resolve_delivery():
        context = get_current_context()
        conf = context["dag_run"].conf or {}
        names = conf.get("manifest_names")
        if names is None:
            names = Variable.get("kalakal_manifest_names", default=[], deserialize_json=True)
            if isinstance(names, str):
                names = [names]
            discovered = sorted(
                (p.name for p in LANDING_DIR.glob("MANIFEST_RELEASE*.csv")
                 if re.fullmatch(r"MANIFEST_RELEASE\d+\.csv", p.name)),
                key=lambda n: int(re.search(r"\d+", n).group()),
            )
            if discovered:
                names = list(dict.fromkeys([n for n in names if n != "MANIFEST.csv" and n not in discovered] + discovered))
            elif not names:
                names = ["MANIFEST.csv"]
        if isinstance(names, str):
            names = [names]
        entries = read_delivery_manifests(names)
        business_date = conf.get("business_date")
        baseline = conf.get("initialize_baseline", False)
        if not isinstance(baseline, bool):
            raise ValueError("initialize_baseline must be boolean")
        # A new delivery or correction takes precedence over daily slicing.
        if business_date is None and not baseline and context["dag_run"].run_id.startswith("scheduled__"):
            changed = any(e["processing_status"] != "unchanged" for e in classify_entries(entries))
            if not changed:
                target = pendulum.instance(context["logical_date"]).in_timezone(MANILA).date() - day_delta(days=1)
                business_date = target.isoformat()
        return {"manifest_names": names, "business_date": business_date,
                "initialize_baseline": baseline, "fingerprint": get_delivery_fingerprint(names)}

    @task
    @audit_preflight
    def validate_delivery(plan):
        entries = read_delivery_manifests(plan["manifest_names"])
        selected = select_entries(entries, plan["business_date"])
        # Check expected source cadence independently of manifest membership.
        dated = [date.fromisoformat(e["business_date"]) for e in selected
                 if e["business_date"] and e["source_type"] == "pos"]
        if plan["business_date"]:
            first = last = date.fromisoformat(plan["business_date"])
        elif dated:
            first, last = min(dated), max(dated)
        else:
            raise ValueError("No POS coverage in delivery")
        available = {(e["source_type"], e["business_date"]) for e in selected}
        missing = []
        current = first
        while current <= last:
            expected = {"pos", "orders", "delivery", "customers"}
            if current.weekday() == 6:
                expected.add("inventory")
            if current.weekday() == 0:
                expected.add("products")
            if current.day == 1:
                expected.add("stores")
            # Documented Release 1 late delivery; Release 2 supplies it.
            if current.isoformat() == "2026-10-17" and not any("RELEASE2" in n for n in plan["manifest_names"]):
                expected.discard("orders")
            for source in sorted(expected):
                if (source, current.isoformat()) not in available:
                    missing.append(f"{source}: {current}")
            current += day_delta(days=1)
        if missing:
            raise ValueError("Missing expected deliveries: " + ", ".join(missing[:20]))
        validate_entries(selected)
        if get_delivery_fingerprint(plan["manifest_names"]) != plan["fingerprint"]:
            raise ValueError("Manifest changed during validation")
        return plan

    @task(task_id="process_delivery", execution_timeout=timedelta(hours=12))
    def process_delivery(plan):
        context = get_current_context()
        dag_run = context["dag_run"]
        manifest_names = plan["manifest_names"]
        business_date = plan["business_date"]
        initialize_baseline = plan["initialize_baseline"]
        if get_delivery_fingerprint(manifest_names) != plan["fingerprint"]:
            raise ValueError("Manifest changed after preflight")

        run_id = (
            f"kalakal_delivery_pipeline__"
            f"{dag_run.run_id}"
        )

        # Keep each retry audit distinct; do not overwrite committed file counts.
        attempt = context["ti"].try_number
        if attempt > 1:
            run_id += f"__attempt_{attempt}"

        return run_delivery_pipeline(
            run_id=run_id,
            manifest_names=manifest_names,
            business_date=business_date,
            initialize_baseline=initialize_baseline,
            attempt=context["ti"].try_number,
        )

    @task
    def verify_delivery(summary):
        from etl.warehouse_state import get_warehouse_state
        if get_warehouse_state()["needs_rebuild"]:
            raise RuntimeError("Warehouse is not synchronized")
        print(json.dumps(summary, indent=2))

    verify_delivery(process_delivery(validate_delivery(resolve_delivery())))


kalakal_delivery_pipeline()
