import pytest

from ils_middleware.dags.bfdb import process_activity_streams_dag as dag
from ils_middleware.tasks import bfdb_activity_streams as bfdb


def test_cursor_commit_follows_load_and_precedes_cleanup():
    commit = dag.get_task("commit_cursors")
    cleanup = dag.get_task("delete_file_path")
    assert "bfdb_file_loader" in commit.upstream_task_ids
    assert "commit_cursors" in cleanup.upstream_task_ids
    assert commit.trigger_rule == "none_failed"
    assert cleanup.trigger_rule == "none_failed"
    assert dag.max_active_runs == 1


def test_process_feed_stages_downloads_on_shared_worker_volume(mocker):
    mocker.patch.object(bfdb, "get_last_cursor", return_value="2026-12-01")

    def fake_ingest(url, run_id, feed_name, cursor, current_date, airflow_path):
        return [
            str(bfdb.feed_run_path(airflow_path, run_id) / "123.work")
        ], current_date

    mocker.patch.object(bfdb, "ingest_activity_stream_feed", side_effect=fake_ingest)

    result = dag.get_task("process_feed").python_callable(
        bfdb.ACTIVITY_STREAM_FEEDS[0], "run", "db", "2026-12-02"
    )

    assert result["files"] == ["/opt/airflow/uploads/run/123.work"]


@pytest.mark.parametrize("errors", [[], [[]], [[], []]])
def test_cleanup_removes_successful_downloads(tmp_path, errors):
    uploads = tmp_path / "uploads"
    run_path = uploads / "run"
    run_path.mkdir(parents=True)
    paths = [run_path / "1234.json", run_path / "5678.json"]
    for path in paths:
        path.write_text("{}")
    unrelated = uploads / "other.json"
    unrelated.write_text("{}")

    dag.get_task("delete_file_path").python_callable(
        [str(path) for path in paths], errors
    )

    assert not run_path.exists()
    assert unrelated.exists()


def test_cleanup_keeps_downloads_when_any_batch_has_errors(tmp_path):
    path = tmp_path / "1234.hub"
    path.write_text("{}")

    dag.get_task("delete_file_path").python_callable([str(path)], [[], [str(path)], []])

    assert path.exists()


def test_loader_passes_files(mocker):
    load = mocker.patch("ils_middleware.dags.bfdb.load_files", return_value=[])
    assert (
        dag.get_task("bfdb_file_loader").python_callable(
            bluecore_db="db", user_uid="BFDB Agent", files=["1234.hub"]
        )
        == []
    )
    load.assert_called_once_with(
        bluecore_db="db",
        user_uid="BFDB Agent",
        files=["1234.hub"],
    )
