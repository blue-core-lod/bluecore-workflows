import pathlib

import pytest
from airflow.sdk import DAG, Variable

DAG_PATHS = [
    p
    for p in (pathlib.Path(__file__).parents[2] / "ils_middleware/dags").glob(
        "[!_]*.py"
    )
]


@pytest.fixture
def mock_variable(monkeypatch):
    def mock_get(key):
        if key == "sqs_url":
            return "http://aws.com/12345/"

    monkeypatch.setattr(Variable, "get", mock_get)


@pytest.mark.parametrize("dag_path", DAG_PATHS)
def test_dag_integrity(dag_path, mock_variable):
    module = _import_file(dag_path.name, dag_path)

    dag_objects = [var for var in vars(module).values() if isinstance(var, DAG)]
    assert dag_objects

    # For every DAG object, test for cycles
    for dag in dag_objects:
        dag.check_cycle()


@pytest.mark.parametrize(
    "dag_file, prefix",
    [("stanford.py", "process_folio."), ("cornell.py", "")],
)
def test_record_instance_exports_follows_folio(dag_file, prefix, mock_variable):
    dag_path = pathlib.Path(__file__).parents[2] / "ils_middleware/dags" / dag_file
    module = _import_file(dag_file, dag_path)

    record_exports = module.dag.get_task(f"{prefix}record-instance-exports")
    assert record_exports.upstream_task_ids == {f"{prefix}new-or-upsert-folio-records"}


def test_folio_sync_dag_settings(mock_variable):
    dag_path = pathlib.Path(__file__).parents[2] / "ils_middleware/dags/folio_sync.py"
    module = _import_file("folio_sync.py", dag_path)
    (dag,) = [var for var in vars(module).values() if isinstance(var, DAG)]

    assert dag.dag_id == "folio_sync"
    assert dag.schedule == "@hourly"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation is True
    assert dag.params["dry_run"] is False
    assert set(dag.task_ids) == {"find_stale", "prepare_triggers", "trigger"}
    assert dag.get_task("prepare_triggers").upstream_task_ids == {"find_stale"}
    trigger = dag.get_task("trigger")
    assert trigger.upstream_task_ids == {"prepare_triggers"}
    assert type(trigger).__name__ == "MappedOperator"
    assert trigger.operator_name == "TriggerDagRunOperator"


def test_folio_sync_xcom_round_trip(mock_variable):
    from datetime import datetime

    from ils_middleware.tasks.folio_sync import ExportState

    dag_path = pathlib.Path(__file__).parents[2] / "ils_middleware/dags/folio_sync.py"
    module = _import_file("folio_sync.py", dag_path)
    state = ExportState(
        instance_uri="https://bcld.info/instances/1",
        group="stanford",
        target_identifier=None,
        keycloak_user_id="u1",
        exported_at=datetime(2026, 12, 1, 12),
        instance_updated_at=datetime(2026, 12, 1, 13),
        work_updated_at=None,
        exported_version_at=datetime(2026, 12, 1, 11),
    )

    assert module._from_xcom(module._to_xcom(state)) == state


def _import_file(module_name, module_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location(module_name, str(module_path))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
