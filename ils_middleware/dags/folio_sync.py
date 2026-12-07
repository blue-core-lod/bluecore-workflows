"""Hourly re-send of edited Blue Core descriptions to FOLIO."""

import dataclasses
import logging
from datetime import datetime

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, Variable, dag, get_current_context, task
from sqlalchemy.orm import sessionmaker

from ils_middleware.tasks.bluecore import get_bluecore_db, get_engine
from ils_middleware.tasks.folio_sync import (
    ExportState,
    build_triggers,
    fetch_export_states,
    select_stale,
)

logger = logging.getLogger(__name__)

DEFAULT_MAX_RECORDS = 50
DATETIME_FIELDS = (
    "exported_at",
    "instance_updated_at",
    "work_updated_at",
    "exported_version_at",
)


def _to_xcom(state: ExportState) -> dict:
    values = dataclasses.asdict(state)
    for field in DATETIME_FIELDS:
        if values[field] is not None:
            values[field] = values[field].isoformat()
    return values


def _from_xcom(values: dict) -> ExportState:
    values = dict(values)
    for field in DATETIME_FIELDS:
        if values[field] is not None:
            values[field] = datetime.fromisoformat(values[field])
    return ExportState(**values)


@dag(
    dag_id="folio_sync",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    # A deploy never starts sending to FOLIO on its own
    is_paused_upon_creation=True,
    tags=["folio", "sync"],
    params={
        "dry_run": Param(
            False,
            type="boolean",
            description="Log what would be sent to FOLIO without sending it",
        )
    },
)
def folio_sync():
    """
    ### Re-sends edited Instances to FOLIO

    Triggers the stanford or cornell DAG for each Instance edited since its last
    export, up to `folio_sync_max_records` (default 50) per run.
    """

    @task
    def find_stale() -> list[dict]:
        session_maker = sessionmaker(bind=get_engine(get_bluecore_db()))
        with session_maker() as session:
            stale = select_stale(fetch_export_states(session))
        logger.info(f"{len(stale)} Instance(s) edited since their FOLIO export")
        return [_to_xcom(state) for state in stale]

    @task
    def prepare_triggers(stale: list[dict]) -> list[dict]:
        context = get_current_context()
        max_records = int(
            Variable.get("folio_sync_max_records", default=DEFAULT_MAX_RECORDS)
        )
        report = build_triggers(
            [_from_xcom(s) for s in stale],
            dry_run=bool(context["params"]["dry_run"]),
            max_records=max_records,
        )
        logger.info(
            f"FOLIO sync report: dry_run={report['dry_run']} "
            f"triggered={report['triggered']} skipped={report['skipped']}"
        )
        return report["triggers"]

    # One mapped task per record: in Airflow 3 an operator triggers only one run
    TriggerDagRunOperator.partial(task_id="trigger").expand_kwargs(
        prepare_triggers(find_stale())
    )


folio_sync_dag = folio_sync()
