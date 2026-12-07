from datetime import datetime
from types import SimpleNamespace

from sqlalchemy.dialects import postgresql

from ils_middleware.tasks.folio_sync import (
    ExportState,
    build_sync_conf,
    fetch_export_states,
    select_stale,
)

URI = "https://bcld.info/instances/7922d096-9b45-4235-be9a-a89d390bee83"


def _at(hour: int) -> datetime:
    return datetime(2026, 12, 1, hour)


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

    assert select_stale([state], 50) == [state]


def test_work_edited_after_export_is_stale():
    state = _state(work_updated_at=_at(13))

    assert select_stale([state], 50) == [state]


def test_unchanged_since_export_is_not_stale():
    state = _state(instance_updated_at=_at(12), work_updated_at=_at(12))

    assert select_stale([state], 50) == []


def test_instance_without_work():
    edited = _state(work_updated_at=None, instance_updated_at=_at(13))
    unedited = _state(work_updated_at=None, instance_updated_at=_at(11))

    assert select_stale([edited], 50) == [edited]
    assert select_stale([unedited], 50) == []


def test_non_folio_group_ignored():
    state = _state(group="penn", instance_updated_at=_at(13))

    assert select_stale([state], 50) == []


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

    result = select_stale([older, newer], 50)

    assert len(result) == 1
    assert result[0].group == "stanford"
    assert result[0].target_identifier == "in002"
    assert result[0].exported_at == _at(12)


def test_slash_group_alone_is_normalized():
    state = _state(group="/cornell", instance_updated_at=_at(13))

    assert [s.group for s in select_stale([state], 50)] == ["cornell"]


def test_oldest_edits_first_and_capped():
    states = [
        _state(instance_uri=f"{URI}-{hour}", instance_updated_at=_at(hour))
        for hour in (15, 13, 14)
    ]

    result = select_stale(states, 2)

    assert [s.instance_uri for s in result] == [f"{URI}-13", f"{URI}-14"]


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
    groups = next(v for v in compiled.params.values() if isinstance(v, list))
    assert sorted(groups) == ["/cornell", "/stanford", "cornell", "stanford"]
