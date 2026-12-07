from datetime import datetime
from types import SimpleNamespace

import httpx
import pytest
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from sqlalchemy.dialects import postgresql

from ils_middleware.tasks import folio_sync
from ils_middleware.tasks.folio_sync import (
    ExportState,
    build_sync_conf,
    build_triggers,
    fetch_export_states,
    select_stale,
)

URI = "https://bcld.info/instances/7922d096-9b45-4235-be9a-a89d390bee83"


def _at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, 1, hour, minute)


def _state(**overrides) -> ExportState:
    values = {
        "instance_uri": URI,
        "group": "stanford",
        "target_identifier": "in000780",
        "keycloak_user_id": "48bac4b4-a4f1-4008-9f16-7dc0b51fd85e",
        "exported_at": _at(12),
        "instance_updated_at": _at(11),
        "work_updated_at": _at(11),
    }
    values.update(overrides)
    return ExportState(**values)


def test_instance_edited_after_export_is_stale():
    state = _state(instance_updated_at=_at(13))

    assert select_stale([state]) == [state]


def test_work_edited_after_export_is_stale():
    state = _state(work_updated_at=_at(13))

    assert select_stale([state]) == [state]


def test_unchanged_since_export_is_not_stale():
    state = _state(instance_updated_at=_at(12), work_updated_at=_at(12))

    assert select_stale([state]) == []


def test_instance_without_work():
    edited = _state(work_updated_at=None, instance_updated_at=_at(13))
    unedited = _state(work_updated_at=None, instance_updated_at=_at(11))

    assert select_stale([edited]) == [edited]
    assert select_stale([unedited]) == []


def test_non_folio_group_ignored():
    state = _state(group="penn", instance_updated_at=_at(13))

    assert select_stale([state]) == []


def test_group_slash_normalized_and_latest_export_wins():
    older = _state(
        group="/stanford",
        exported_at=_at(10),
        target_identifier="in001",
        instance_updated_at=_at(13),
    )
    newer = _state(
        group="stanford",
        exported_at=_at(12),
        target_identifier="in002",
        instance_updated_at=_at(13),
    )

    result = select_stale([older, newer])

    assert len(result) == 1
    assert result[0].group == "stanford"
    assert result[0].target_identifier == "in002"
    assert result[0].exported_at == _at(12)


def test_slash_group_alone_is_normalized():
    state = _state(group="/cornell", instance_updated_at=_at(13))

    assert [s.group for s in select_stale([state])] == ["cornell"]


def test_oldest_edits_first():
    states = [
        _state(instance_uri=f"{URI}-{hour}", instance_updated_at=_at(hour))
        for hour in (15, 13, 14)
    ]

    result = select_stale(states)

    assert [s.instance_uri for s in result] == [
        f"{URI}-13",
        f"{URI}-14",
        f"{URI}-15",
    ]


def test_instance_edited_during_export_is_stale():
    # the export fetched the 11:00 version; an edit at 11:30 landed before
    # the export was recorded at 12:00, so FOLIO has the older version
    state = _state(exported_version_at=_at(11), instance_updated_at=_at(11, 30))

    assert select_stale([state]) == [state]


def test_exported_version_still_current_is_not_stale():
    state = _state(exported_version_at=_at(11), instance_updated_at=_at(11))

    assert select_stale([state]) == []


def test_build_sync_conf():
    profile = {"id": "u1", "groups": []}

    conf = build_sync_conf(_state(target_identifier="in002"), profile)

    assert conf == {
        "message": {
            "resource": URI,
            "local_id": "in002",
            "user": {"id": "u1", "groups": ["stanford"]},
        }
    }
    assert profile == {"id": "u1", "groups": []}


def test_build_sync_conf_without_hrid():
    conf = build_sync_conf(_state(target_identifier=None), {"id": "u1"})

    assert conf["message"]["local_id"] is None


def _session_returning(mocker, *rows):
    session = mocker.MagicMock()
    session.execute.return_value.all.return_value = list(rows)
    return session


def test_fetch_export_states_maps_rows(mocker):
    row = SimpleNamespace(
        instance_uri=URI,
        keycloak_group="/stanford",
        target_identifier="in000780",
        keycloak_user_id="u1",
        exported_at=_at(12),
        instance_updated_at=_at(13),
        work_updated_at=None,
        exported_version_at=_at(11),
    )

    states = fetch_export_states(_session_returning(mocker, row))

    assert states == [
        ExportState(
            instance_uri=URI,
            group="/stanford",
            target_identifier="in000780",
            keycloak_user_id="u1",
            exported_at=_at(12),
            instance_updated_at=_at(13),
            work_updated_at=None,
            exported_version_at=_at(11),
        )
    ]


def test_fetch_export_states_query(mocker):
    session = _session_returning(mocker)

    fetch_export_states(session)

    statement = session.execute.call_args.args[0]
    compiled = statement.compile(dialect=postgresql.dialect())
    sql = str(compiled)
    # exports of deleted Instances drop out; Instances without a Work stay
    assert (
        "FROM instance_exports JOIN (resource_base JOIN instances "
        "ON resource_base.id = instances.id) "
        "ON instance_exports.instance_id = instances.id"
    ) in sql
    assert "LEFT OUTER JOIN (resource_base AS resource_base_1 JOIN works" in sql
    assert "resource_base_1.updated_at AS work_updated_at" in sql
    assert (
        "LEFT OUTER JOIN versions ON instance_exports.version_id = versions.id"
    ) in sql
    assert "versions.created_at AS exported_version_at" in sql
    groups = next(v for v in compiled.params.values() if isinstance(v, list))
    assert sorted(groups) == ["/cornell", "/stanford", "cornell", "stanford"]


PROFILE = {"id": "u1", "username": "dev_op", "email": "dev@example.com"}


@pytest.fixture
def user_profile(mocker):
    return mocker.patch.object(
        folio_sync, "get_user_profile", return_value=dict(PROFILE)
    )


def _http_error(status: int) -> httpx.HTTPStatusError:
    request = httpx.Request("GET", "http://keycloak/admin/realms/bluecore/users/u1")
    return httpx.HTTPStatusError(
        "error", request=request, response=httpx.Response(status, request=request)
    )


def _states(count: int) -> list[ExportState]:
    return [_state(instance_uri=f"{URI}-{n}") for n in range(1, count + 1)]


def test_build_triggers_dry_run_triggers_nothing(user_profile):
    result = build_triggers(_states(2), dry_run=True, max_records=50)

    user_profile.assert_not_called()
    assert result == {
        "dry_run": True,
        "triggered": [f"{URI}-1", f"{URI}-2"],
        "skipped": [],
        "triggers": [],
    }


def test_build_triggers_dry_run_capped(user_profile):
    result = build_triggers(_states(3), dry_run=True, max_records=2)

    assert result["triggered"] == [f"{URI}-1", f"{URI}-2"]


def test_build_triggers_builds_group_trigger(user_profile):
    state = _state(target_identifier="in002")

    result = build_triggers([state], dry_run=False, max_records=50)

    user_profile.assert_called_once_with(state.keycloak_user_id)
    (trigger,) = result["triggers"]
    assert trigger["trigger_dag_id"] == "stanford"
    assert trigger["conf"] == build_sync_conf(state, PROFILE)
    assert trigger["trigger_run_id"].startswith("folio_sync__")
    assert result["triggered"] == [URI]


def test_build_triggers_are_valid_operator_kwargs(user_profile):
    (trigger,) = build_triggers([_state()], dry_run=False, max_records=50)["triggers"]

    operator = TriggerDagRunOperator(task_id="trigger", **trigger)

    assert operator.trigger_dag_id == "stanford"


def test_build_triggers_unique_run_ids(user_profile):
    triggers = build_triggers(_states(2), dry_run=False, max_records=50)["triggers"]

    assert len({t["trigger_run_id"] for t in triggers}) == 2


def test_build_triggers_skips_missing_exporter(user_profile):
    user_profile.side_effect = [_http_error(404), dict(PROFILE)]

    result = build_triggers(_states(2), dry_run=False, max_records=50)

    assert result["skipped"] == [f"{URI}-1"]
    assert result["triggered"] == [f"{URI}-2"]
    assert len(result["triggers"]) == 1


def test_build_triggers_cap_counts_only_triggered(user_profile):
    user_profile.side_effect = [_http_error(404), dict(PROFILE), dict(PROFILE)]

    result = build_triggers(_states(3), dry_run=False, max_records=2)

    assert result["skipped"] == [f"{URI}-1"]
    assert result["triggered"] == [f"{URI}-2", f"{URI}-3"]


def test_build_triggers_skips_profile_without_email(user_profile):
    # the downstream DAG reads user["email"] and would drop the record
    user_profile.return_value = {"id": "u1", "username": "dev_op"}

    result = build_triggers([_state()], dry_run=False, max_records=50)

    assert result["skipped"] == [URI]
    assert result["triggers"] == []


def test_build_triggers_other_http_error_raises(user_profile):
    user_profile.side_effect = _http_error(500)

    with pytest.raises(httpx.HTTPStatusError):
        build_triggers([_state()], dry_run=False, max_records=50)
