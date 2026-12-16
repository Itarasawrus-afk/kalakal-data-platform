
from datetime import timedelta
import logging
import os
import json
from urllib.request import Request, urlopen

import pendulum

from airflow.sdk import dag, task, get_current_context, Variable

from etl.delivery_pipeline import run_delivery_pipeline


MANILA = "Asia/Manila"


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

    @task(
        task_id="process_delivery",
        execution_timeout=timedelta(hours=12),
    )
    def process_delivery():
        context = get_current_context()

        dag_run = context["dag_run"]
        conf = dag_run.conf or {}

        manifest_names = conf.get("manifest_names")
        if manifest_names is None:
            manifest_names = Variable.get(
                "kalakal_manifest_names",
                default=["MANIFEST.csv"],
                deserialize_json=True,
            )

        if isinstance(manifest_names, str):
            manifest_names = [manifest_names]

        business_date = conf.get(
            "business_date"
        )

        initialize_baseline = conf.get(
            "initialize_baseline",
            False,
        )

        if not isinstance(
            initialize_baseline,
            bool,
        ):
            raise ValueError(
                "initialize_baseline must be boolean."
            )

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

    process_delivery()


kalakal_delivery_pipeline()
