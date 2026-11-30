"""Load a file of MARC records into Blue Core as BIBFRAME."""

import logging
from datetime import datetime

from airflow.exceptions import AirflowException
from airflow.sdk import Param, dag, get_current_context, task

from ils_middleware.tasks.bluecore import get_bluecore_db
from ils_middleware.tasks.marc_loader import (
    MAX_BATCH_SIZE,
    check_conf,
    load_records,
    merge_parts,
    merge_reports,
    parts_dir,
    scan,
    summarize,
)
from ils_middleware.tasks.report import run_dir, write_report

logger = logging.getLogger(__name__)

DAG_ID = "marc_loader"

DOC_MD = f"""
Converts each record in a MARC file to BIBFRAME and saves it in Blue Core. The
Graph Toolbox starts it
([graph-toolbox#46](https://github.com/blue-core-lod/graph-toolbox/issues/46)),
and its options are the Toolbox's job options.

- **marc_file** is binary MARC or MARC XML on the uploads volume. The run reads
  it and leaves it there: the Toolbox serves and deletes its uploads.
- **dry_run** (on by default) reports what each record would do, writing
  nothing.
- **duplicate_policy** is what happens to a record already in Blue Core:
  `skip_report` leaves it alone and reports it, `create_new` loads it again as
  a new copy. `replace` and `export_only` are not supported yet, nor is
  **export_to_lsp**.
- **duplicate_report** also writes `duplicates.csv`, the records found in Blue
  Core.
- **org_code** (optional, not sent by the Toolbox yet) names the organization
  for records without a 003.
- **batch_size** is how many records each parallel task loads, at most
  {MAX_BATCH_SIZE:,}.

A record is found in Blue Core by its 003 and 001: the save keeps
`urn:x-marc-bibframe:<003>:<001>#Work` as the Work's `bf:derivedFrom`, and
`…#Instance` as the Instance's. A record without both is loaded under a URN for
this run only, so loading it again makes another copy.

Every record saved gets a version recorded against the Keycloak user in
`dag_run.conf["user_uid"]`. The report is written to the reports volume, under
`{DAG_ID}/<run_id>/`: `import.csv` with a row for every record, and
`duplicates.csv` when asked for.
"""


def _conf() -> dict:
    """The run's options: its params, which Airflow fills from the conf."""
    context = get_current_context()
    dag_run = context.get("dag_run")
    params = dict(context.get("params") or {})
    params["user_uid"] = (getattr(dag_run, "conf", None) or {}).get("user_uid")
    return check_conf(params)


def _run_ids() -> tuple[str, str]:
    dag_run = get_current_context().get("dag_run")
    return getattr(dag_run, "dag_id", DAG_ID), getattr(dag_run, "run_id", "unknown")


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2026, 11, 30),
    catchup=False,
    tags=["bulk", "marc", "bibframe"],
    default_args={"owner": "airflow"},
    doc_md=DOC_MD,
    params={
        "marc_file": Param(
            "",
            type="string",
            title="MARC file",
            description="Path to a binary MARC or MARC XML file on the uploads volume.",
        ),
        "dry_run": Param(
            True,
            type="boolean",
            title="Dry run",
            description="Report what each record would do without writing anything.",
        ),
        "duplicate_policy": Param(
            "skip_report",
            enum=["skip_report", "create_new", "replace", "export_only"],
            title="Duplicate policy",
            description="What to do with a record already in Blue Core.",
        ),
        "duplicate_report": Param(
            False,
            type="boolean",
            title="Duplicate report",
            description="Also write duplicates.csv, the records found in Blue Core.",
        ),
        "export_to_lsp": Param(
            False,
            type="boolean",
            title="Export to LSP",
            description="Not supported yet.",
        ),
        "org_code": Param(
            None,
            type=["null", "string"],
            title="Organization code",
            description="The MARC organization code for records without a 003.",
        ),
        "batch_size": Param(
            MAX_BATCH_SIZE,
            type="integer",
            minimum=1,
            maximum=MAX_BATCH_SIZE,
            title="Records per task",
            description="How many records each parallel task loads.",
        ),
    },
)
def marc_loader():
    @task
    def plan() -> list[dict]:
        """
        Check the options and the file, and split the records into batches,
        before any record is loaded, so a bad option or a file that isn't MARC
        fails the run rather than part of it.
        """
        conf = _conf()
        scanned = scan(conf["marc_file"], conf["org_code"], conf["batch_size"])
        logger.info(
            f"{scanned['count']:,} records, dry_run={conf['dry_run']}, "
            f"duplicate_policy={conf['duplicate_policy']}"
        )
        return scanned["batches"]

    @task
    def bluecore_db_info() -> str:
        return get_bluecore_db()

    @task(max_active_tis_per_dag=5)
    def load_batch(batch: dict, bluecore_db: str) -> dict:
        conf = _conf()
        dag_id, run_id = _run_ids()
        return load_records(
            bluecore_db,
            conf["marc_file"],
            batch,
            conf=conf,
            run_id=run_id,
            part_dir=parts_dir(run_dir(dag_id, run_id)),
            # -1 when unmapped, as in a test run of the task
            map_index=max(get_current_context()["ti"].map_index or 0, 0),
        )

    # all_done, as in bulk_update: when a batch dies outright, the records the
    # other batches saved still need reporting.
    @task(trigger_rule="all_done")
    def report(batches: list[dict], reports: list[dict]) -> str:
        """
        Join the batches' rows into import.csv (and duplicates.csv), write the
        summary, then fail if any record failed or any batch didn't report.
        """
        conf = _conf()
        dag_id, run_id = _run_ids()
        directory = run_dir(dag_id, run_id)
        merge_parts(directory, "import")
        if conf["duplicate_report"]:
            merge_parts(directory, "duplicates")

        merged = merge_reports(reports, conf["dry_run"])
        summary, sections = summarize(merged)
        path = write_report(
            dag_id=dag_id,
            run_id=run_id,
            report=merged,
            title="Blue Core MARC Load",
            summary=summary,
            sections=sections,
        )
        # A batch that died pushed no XCom, so it is absent from reports
        # rather than None in it: count the reports against the batches.
        missing = len(batches) - sum(1 for batch_report in reports if batch_report)
        if merged["failed"] or missing:
            raise AirflowException(
                f"{merged['failed']:,} records failed and {missing:,} batches "
                f"did not report, see {directory / 'import.csv'}"
            )
        return path

    batches = plan()
    results = load_batch.partial(bluecore_db=bluecore_db_info()).expand(batch=batches)
    report(batches, results)


marc_loader_dag = marc_loader()
