"""Re-sends Instances to FOLIO when they're edited after their last export."""

import dataclasses
from dataclasses import dataclass
from datetime import datetime

FOLIO_GROUPS: tuple[str, ...] = ("stanford", "cornell")


@dataclass(frozen=True)
class ExportState:
    """One export of an Instance to a FOLIO institution, with its last edit times."""

    instance_uri: str
    group: str
    target_identifier: str | None
    keycloak_user_id: str
    exported_at: datetime
    instance_updated_at: datetime
    work_updated_at: datetime | None

    @property
    def last_edited_at(self) -> datetime:
        if self.work_updated_at is None:
            return self.instance_updated_at
        return max(self.instance_updated_at, self.work_updated_at)


def select_stale(states: list[ExportState], max_records: int) -> list[ExportState]:
    """
    The latest export per Instance and institution, if out of date, oldest
    edits first, at most max_records.
    """
    latest: dict[tuple[str, str], ExportState] = {}
    for state in states:
        # The DAGs record "stanford", the Keycloak group path is "/stanford"
        state = dataclasses.replace(state, group=state.group.lstrip("/"))
        if state.group not in FOLIO_GROUPS:
            continue
        key = (state.instance_uri, state.group)
        if key not in latest or state.exported_at > latest[key].exported_at:
            latest[key] = state

    stale = [s for s in latest.values() if s.last_edited_at > s.exported_at]
    stale.sort(key=lambda s: s.last_edited_at)
    return stale[:max_records]


def build_sync_conf(state: ExportState, user_profile: dict) -> dict:
    """
    The conf the institution's DAG expects, as api_monitor sends it. groups is
    set to the synced institution, since the exporter may have left it.
    """
    user = dict(user_profile, groups=[state.group])
    return {
        "message": {
            "resource": state.instance_uri,
            "local_id": state.target_identifier,
            "user": user,
        }
    }
