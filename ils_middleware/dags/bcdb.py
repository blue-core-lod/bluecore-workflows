"""Publish Blue Core activity streams as static nginx files."""

import os

import pendulum
from airflow.sdk import dag, task

from ils_middleware.tasks.bcdb_activity_streams import generate_feeds
from ils_middleware.tasks.bluecore import get_bluecore_db

schedule = os.environ.get("AIRFLOW_VAR_BCDB_SCHEDULE") or None


# should be scheduled some time after bfdb dag starts (e.g., 2 hours later)
@dag(
    schedule=schedule,
    is_paused_upon_creation=True,
    start_date=pendulum.datetime(2026, 9, 15, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    tags=["bcdb", "activity-streams"],
    default_args={"owner": "airflow"},
)
def publish_bluecore_activity_streams():
    @task
    def publish() -> int:
        return generate_feeds(
            get_bluecore_db(),
            output_directory=os.environ.get(
                "BLUECORE_ACTIVITY_STREAMS_DIR", "/opt/airflow/bcdb"
            ),
            base_url=os.environ.get("AIRFLOW_VAR_BLUECORE_URL", "https://bcld.info"),
            batch_size=10_000,
        )

    publish()


publish_bluecore_activity_streams_dag = publish_bluecore_activity_streams()
