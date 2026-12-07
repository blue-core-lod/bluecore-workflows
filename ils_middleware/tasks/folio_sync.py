"""Re-sends Instances to FOLIO when they're edited after their last export."""

import dataclasses
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime

import httpx
from bluecore_models.models import Instance, InstanceExport, Version, Work
from sqlalchemy import select
from sqlalchemy.orm import Session, aliased

from ils_middleware.tasks.keycloak import get_user_profile

logger = logging.getLogger(__name__)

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
    # When the exported Version was saved. An edit made while an export runs
    # is later than this but earlier than exported_at, which is recorded
    # after FOLIO accepts the record.
    exported_version_at: datetime | None = None

    @property
    def last_edited_at(self) -> datetime:
        if self.work_updated_at is None:
            return self.instance_updated_at
        return max(self.instance_updated_at, self.work_updated_at)

    @property
    def is_stale(self) -> bool:
        instance_exported_at = self.exported_version_at or self.exported_at
        if self.instance_updated_at > instance_exported_at:
            return True
        return self.work_updated_at is not None and (
            self.work_updated_at > self.exported_at
        )


def fetch_export_states(session: Session) -> list[ExportState]:
    """Every FOLIO export of an Instance that still exists, with its last edit times."""
    work = aliased(Work, flat=True)
    groups = [*FOLIO_GROUPS, *(f"/{group}" for group in FOLIO_GROUPS)]
    statement = (
        select(
            InstanceExport.instance_uri.label("instance_uri"),
            InstanceExport.keycloak_group.label("keycloak_group"),
            InstanceExport.target_identifier.label("target_identifier"),
            InstanceExport.keycloak_user_id.label("keycloak_user_id"),
            InstanceExport.exported_at.label("exported_at"),
            Instance.updated_at.label("instance_updated_at"),
            work.updated_at.label("work_updated_at"),
            Version.created_at.label("exported_version_at"),
        )
        .join(Instance, InstanceExport.instance_id == Instance.id)
        .outerjoin(work, Instance.work_id == work.id)
        .outerjoin(Version, InstanceExport.version_id == Version.id)
        .where(InstanceExport.keycloak_group.in_(groups))
    )
    return [
        ExportState(
            instance_uri=row.instance_uri,
            group=row.keycloak_group,
            target_identifier=row.target_identifier,
            keycloak_user_id=row.keycloak_user_id,
            exported_at=row.exported_at,
            instance_updated_at=row.instance_updated_at,
            work_updated_at=row.work_updated_at,
            exported_version_at=row.exported_version_at,
        )
        for row in session.execute(statement).all()
    ]


def select_stale(states: list[ExportState]) -> list[ExportState]:
    """
    The latest export per Instance and institution, if out of date, oldest
    edits first.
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

    stale = [s for s in latest.values() if s.is_stale]
    stale.sort(key=lambda s: s.last_edited_at)
    return stale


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


def build_triggers(states: list[ExportState], dry_run: bool, max_records: int) -> dict:
    """
    Trigger arguments for up to max_records stale exports, sent as the user who
    last exported each. Skips users missing from Keycloak or without an email.
    """
    report: dict = {"dry_run": dry_run, "triggered": [], "skipped": [], "triggers": []}
    for state in states:
        if len(report["triggered"]) >= max_records:
            break
        if dry_run:
            logger.info(f"Dry run: would sync {state.instance_uri} to {state.group}")
            report["triggered"].append(state.instance_uri)
            continue
        try:
            user_profile = get_user_profile(state.keycloak_user_id)
        except httpx.HTTPStatusError as error:
            if error.response.status_code != 404:
                raise
            logger.warning(
                f"Skipping {state.instance_uri}: exporting user "
                f"{state.keycloak_user_id} no longer exists in Keycloak"
            )
            report["skipped"].append(state.instance_uri)
            continue
        if not user_profile.get("email"):
            logger.warning(
                f"Skipping {state.instance_uri}: exporting user "
                f"{state.keycloak_user_id} has no email in Keycloak"
            )
            report["skipped"].append(state.instance_uri)
            continue
        logger.info(f"Syncing {state.instance_uri} to {state.group}")
        report["triggers"].append(
            {
                "trigger_dag_id": state.group,
                "trigger_run_id": f"folio_sync__{uuid.uuid4()}",
                "conf": build_sync_conf(state, user_profile),
            }
        )
        report["triggered"].append(state.instance_uri)
    return report
