from pathlib import Path

import pytest

from ils_middleware.dags.bfdb import process_activity_streams
from ils_middleware.dags.bfdb import process_activity_streams_dag as dag
from ils_middleware.tasks import bfdb_activity_streams as bfdb


@pytest.fixture
def get_db(mocker):
    return mocker.patch("ils_middleware.dags.bfdb.get_bluecore_db", return_value="db")


def test_database_connection_is_resolved_only_at_task_runtime(get_db):
    built_dag = process_activity_streams()
    get_db.assert_not_called()
    assert "bluecore_db_info" not in built_dag.task_ids


@pytest.mark.parametrize(
    ("setting", "hubs_expected"),
    [
        (None, False),
        ("false", False),
        ("true", True),
    ],
)
def test_hubs_environment_flag_controls_mapped_feeds(
    monkeypatch, setting, hubs_expected
):
    if setting is None:
        monkeypatch.delenv("AIRFLOW_VAR_BFDB_HUBS_ENABLED", raising=False)
    else:
        monkeypatch.setenv("AIRFLOW_VAR_BFDB_HUBS_ENABLED", setting)

    built_dag = process_activity_streams()
    task = built_dag.get_task("process_feed")
    feed_configs = task.op_kwargs_expand_input.value["feed_config"]
    assert [feed["feed_name"] for feed in feed_configs] == ["works", "instances"]
    assert ("process_hubs" in built_dag.task_ids) == hubs_expected
    if hubs_expected:
        hub_task = built_dag.get_task("process_hubs")
        hub_feeds = hub_task.op_kwargs_expand_input.value["feed_config"]
        assert [feed["feed_name"] for feed in hub_feeds] == ["hubs"]


def test_hubs_wait_for_successful_work_and_instance_loads(monkeypatch):
    monkeypatch.setenv("AIRFLOW_VAR_BFDB_HUBS_ENABLED", "true")
    built_dag = process_activity_streams()
    check = built_dag.get_task("check_work_and_instance_loads")
    hubs = built_dag.get_task("process_hubs")
    commit = built_dag.get_task("commit_cursors")

    assert check.upstream_task_ids == {"bfdb_file_loader"}
    assert check.trigger_rule == "none_failed"
    assert check.task_id in hubs.upstream_task_ids
    assert {"bfdb_file_loader", "bfdb_hub_loader"} <= commit.upstream_task_ids
    assert check.python_callable([]) is None
    assert check.python_callable([[], []]) is None
    with pytest.raises(ValueError, match="failed-work.json"):
        check.python_callable([[], ["failed-work.json"]])


def test_hub_collection_keeps_work_output_with_the_same_id(monkeypatch, tmp_path):
    monkeypatch.setenv("AIRFLOW_VAR_BFDB_HUBS_ENABLED", "true")
    built_dag = process_activity_streams()
    work = tmp_path / "1234.json"
    work.write_text("work")
    source = tmp_path / "1234.hub"
    source.write_text("hub")
    task = built_dag.get_task("collect_hub_downloads")
    arguments = {**task.op_kwargs, "feed_downloads": [{"files": [str(source)]}]}

    assert task.python_callable(**arguments) == [str(tmp_path / "1234.hub.json")]
    assert work.read_text() == "work"
    assert (tmp_path / "1234.hub.json").read_text() == "hub"


def test_cursor_commit_follows_load_and_precedes_cleanup():
    commit = dag.get_task("commit_cursors")
    cleanup = dag.get_task("delete_file_path")
    assert "bfdb_file_loader" in commit.upstream_task_ids
    assert "commit_cursors" in cleanup.upstream_task_ids
    assert commit.trigger_rule == "none_failed"
    assert cleanup.trigger_rule == "none_failed"
    assert dag.max_active_runs == 1


def test_expired_download_cleanup_runs_before_downloads(mocker):
    prune = mocker.patch("ils_middleware.dags.bfdb.prune_expired_downloads")
    cleanup = dag.get_task("cleanup_expired_downloads")

    assert "create_run_id" in cleanup.upstream_task_ids
    assert cleanup.task_id in dag.get_task("process_feed").upstream_task_ids
    cleanup.python_callable("current")
    prune.assert_called_once_with("current")


def test_process_feed_stages_downloads_on_shared_worker_volume(mocker, get_db):
    get_cursor = mocker.patch.object(bfdb, "get_last_cursor", return_value="2026-12-01")

    def fake_ingest(url, run_id, feed_name, cursor, current_date, airflow_path):
        return [
            str(bfdb.feed_run_path(airflow_path, run_id) / "123.work")
        ], current_date

    mocker.patch.object(bfdb, "ingest_activity_stream_feed", side_effect=fake_ingest)

    result = dag.get_task("process_feed").python_callable(
        bfdb.ACTIVITY_STREAM_FEEDS[0], "run", "2026-12-02"
    )

    get_db.assert_called_once_with()
    get_cursor.assert_called_once_with("db", "bfdb_works")
    assert result["files"] == ["/opt/airflow/uploads/bfdb/run/123.work"]


def test_cursor_commit_resolves_database_connection(mocker, get_db):
    commit = mocker.patch("ils_middleware.dags.bfdb.commit_feed_cursors")
    downloads = [{"cursor_name": "bfdb_works", "cursor": "2026-12-02", "files": []}]
    errors = [[]]

    assert dag.get_task("commit_cursors").python_callable(downloads, errors) is None

    get_db.assert_called_once_with()
    commit.assert_called_once_with("db", downloads, errors)


def test_cursor_commit_passes_results_from_both_load_phases(mocker, get_db):
    commit = mocker.patch("ils_middleware.dags.bfdb.commit_feed_cursors")
    works = [{"cursor_name": "bfdb_works", "cursor": "2026-12-02", "files": []}]
    hubs = [{"cursor_name": "bfdb_hubs", "cursor": "2026-12-02", "files": []}]
    hub_errors = [["failed.hub.json"]]

    dag.get_task("commit_cursors").python_callable(works, [[]], hubs, hub_errors)

    commit.assert_called_once_with("db", works + hubs, [[], *hub_errors])


@pytest.mark.parametrize("errors", [[], [[]], [[], []]])
def test_cleanup_removes_successful_downloads(tmp_path, errors):
    uploads = tmp_path / "uploads"
    run_path = uploads / "bfdb" / "run"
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
    assert run_path.parent.is_dir()
    assert unrelated.exists()


def test_cleanup_keeps_downloads_when_any_batch_has_errors(tmp_path):
    path = tmp_path / "1234.hub"
    path.write_text("{}")

    dag.get_task("delete_file_path").python_callable([str(path)], [[], [str(path)], []])

    assert path.exists()


def test_cleanup_resumes_after_an_interrupted_deletion(tmp_path, monkeypatch):
    run_path = tmp_path / "uploads" / "bfdb" / "run"
    run_path.mkdir(parents=True)
    paths = [run_path / f"{number}.json" for number in range(3)]
    for path in paths:
        path.touch()
    files = [str(path) for path in paths]
    cleanup = dag.get_task("delete_file_path").python_callable
    unlink = Path.unlink

    def interrupt_deletion(path, *, missing_ok=False):
        if path == paths[1]:
            raise PermissionError("deletion interrupted")
        return unlink(path, missing_ok=missing_ok)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", interrupt_deletion)
        with pytest.raises(PermissionError, match="deletion interrupted"):
            cleanup(files, [[]])

    assert not paths[0].exists()
    assert all(path.exists() for path in paths[1:])

    cleanup(files, [[]])
    cleanup(files, [[]])

    assert not run_path.exists()
    assert run_path.parent.is_dir()


@pytest.mark.parametrize("directory", ["uploads", "uploads/bfdb"])
def test_cleanup_preserves_upload_roots(tmp_path, mocker, directory):
    root = tmp_path / directory
    root.mkdir(parents=True)
    path = root / "unexpected.json"
    path.touch()
    remove_dir = mocker.spy(Path, "rmdir")

    dag.get_task("delete_file_path").python_callable([str(path)], [])

    assert not path.exists()
    assert root.is_dir()
    remove_dir.assert_not_called()


def test_loader_passes_files(mocker, get_db):
    load = mocker.patch("ils_middleware.dags.bfdb.load_files", return_value=[])
    assert (
        dag.get_task("bfdb_file_loader").python_callable(
            user_uid="BFDB Agent", files=["1234.hub"]
        )
        == []
    )
    get_db.assert_called_once_with()
    load.assert_called_once_with(
        bluecore_db="db",
        user_uid="BFDB Agent",
        files=["1234.hub"],
    )
