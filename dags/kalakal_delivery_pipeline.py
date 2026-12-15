
from datetime import timedelta

import pendulum

from airflow.sdk import dag, task, get_current_context, Variable

from etl.delivery_pipeline import run_delivery_pipeline


MANILA = "Asia/Manila"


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
        "retries": 0,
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

        return run_delivery_pipeline(
            run_id=run_id,
            manifest_names=manifest_names,
            business_date=business_date,
            initialize_baseline=initialize_baseline,
            attempt=context["ti"].try_number,
        )

    process_delivery()


kalakal_delivery_pipeline()
