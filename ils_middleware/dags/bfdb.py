"""BFDB activity streams consumer DAG."""

import logging
import os
import pathlib

import pendulum
from airflow.sdk import dag, task

from ils_middleware.tasks.bfdb_activity_streams import (
    ACTIVITY_STREAM_FEEDS,
    BFDB_DOWNLOAD_DIR,
    FeedDownload,
    combine_downloads,
    commit_feed_cursors,
    create_activity_stream_run,
    current_run_date,
    process_activity_stream_feed,
    prune_expired_downloads,
)
from ils_middleware.tasks.bluecore import (
    batch_files,
    delete_upload,
    get_bluecore_db,
    load_files,
)

logger = logging.getLogger(__name__)

BFDB_AGENT_USER_UID = "BFDB Agent"

schedule = os.environ.get("AIRFLOW_VAR_BFDB_SCHEDULE") or None


@dag(
    schedule=schedule,
    is_paused_upon_creation=True,
    start_date=pendulum.datetime(2026, 9, 11, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    tags=["bfdb", "activity-streams"],
    default_args={"owner": "airflow"},
)
def process_activity_streams():
    @task
    def create_run_id() -> str:
        return create_activity_stream_run()

    @task
    def cleanup_expired_downloads(activity_stream_run_id: str) -> None:
        prune_expired_downloads(activity_stream_run_id)

    @task
    def read_run_date() -> str:
        return current_run_date()

    @task(
        map_index_template=(
            "Process {{ task.op_kwargs['feed_config']['feed_name'] }} feed"
        )
    )
    def process_feed(
        feed_config: dict[str, str],
        activity_stream_run_id: str,
        current_date: str,
    ) -> FeedDownload:
        feed_name = feed_config["feed_name"]
        feed_url = feed_config["feed_url"]
        logger.info(f"Processing activity stream feed {feed_url}")
        return process_activity_stream_feed(
            get_bluecore_db(), feed_url, feed_name, current_date, activity_stream_run_id
        )

    @task
    def collect_downloads(feed_downloads: list[FeedDownload]) -> list[str]:
        return combine_downloads([feed["files"] for feed in feed_downloads])

    @task(trigger_rule="none_failed")
    def commit_cursors(
        feed_downloads: list[FeedDownload],
        errors: list[list[str]],
    ) -> None:
        commit_feed_cursors(get_bluecore_db(), feed_downloads, errors)

    @task(trigger_rule="none_failed")
    def delete_file_path(files: list[str], errors: list[list[str]]):
        if not files:
            return

        if any(name for batch in errors for name in batch):
            msg = f"Errors exist; keeping {files}"
            logger.error(msg)
            return

        current_path = pathlib.Path(files[0])
        remove_empty_parent = current_path.parent.name not in {
            "uploads",
            pathlib.Path(BFDB_DOWNLOAD_DIR).name,
        }
        delete_upload(
            upload=files, remove_empty_parent=remove_empty_parent, missing_ok=True
        )

    @task
    def bfdb_batch_files(files: list[str]) -> list[list[str]]:
        """Extracts list of CBD files from zip and creates batches of filenames"""
        return batch_files(files)

    @task
    def bfdb_file_loader(files: list[str], user_uid: str) -> list[str]:
        return load_files(
            bluecore_db=get_bluecore_db(),
            user_uid=user_uid,
            files=files,
        )

    activity_stream_run_id = create_run_id()
    current_date = read_run_date()
    feed_downloads = process_feed.partial(
        activity_stream_run_id=activity_stream_run_id,
        current_date=current_date,
    ).expand(feed_config=ACTIVITY_STREAM_FEEDS)
    cleanup_expired_downloads(activity_stream_run_id) >> feed_downloads

    files = collect_downloads(feed_downloads)
    bfdb_batches = bfdb_batch_files(files=files)
    errors = bfdb_file_loader.partial(user_uid=BFDB_AGENT_USER_UID).expand(
        files=bfdb_batches
    )
    delete_task = delete_file_path(files=files, errors=errors)
    committed = commit_cursors(feed_downloads=feed_downloads, errors=errors)
    committed >> delete_task


process_activity_streams_dag = process_activity_streams()
