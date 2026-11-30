"""
Tests for the wiring the marc_loader DAG adds. The work itself lives in
ils_middleware.tasks.marc_loader, which is tested directly.
"""

import types

import pymarc
import pytest
from airflow.exceptions import AirflowException

from ils_middleware.dags.marc_loader import marc_loader_dag
from ils_middleware.tasks.marc_loader import IMPORT_COLUMNS, new_report

RUN_ID = "toolbox__20261130T120000_abc123"
BATCH = {"start": 0, "stop": 1, "duplicates": {}}


def callable_for(task_id):
    return marc_loader_dag.get_task(task_id).python_callable


def toolbox_conf(marc_file):
    """What graph-toolbox#60's job_conf sends: the contract with the Toolbox."""
    return {
        "user_uid": "uid-1",
        "marc_file": str(marc_file),
        "batch_size": 1000,
        "duplicate_policy": "skip_report",
        "duplicate_report": True,
        "export_to_lsp": False,
        "dry_run": True,
    }


@pytest.fixture
def marc_file(tmp_path):
    rec = pymarc.Record()
    rec.add_field(pymarc.Field(tag="001", data="1"))
    rec.add_field(pymarc.Field(tag="003", data="DLC"))
    rec.add_field(
        pymarc.Field(
            tag="245",
            indicators=pymarc.Indicators("0", "0"),
            subfields=[pymarc.Subfield("a", "A title")],
        )
    )
    path = tmp_path / "upload.mrc"
    path.write_bytes(rec.as_marc() * 3)
    return path


@pytest.fixture
def context(mocker, tmp_path, monkeypatch):
    """
    Stand in for the Airflow task context. Airflow merges a run's conf into its
    params, so a test sets both from the same conf.
    """
    monkeypatch.setenv("BLUECORE_REPORTS_DIR", str(tmp_path / "reports"))
    context = {
        "params": {},
        "dag_run": types.SimpleNamespace(dag_id="marc_loader", run_id=RUN_ID, conf={}),
        "ti": types.SimpleNamespace(map_index=0),
    }
    mocker.patch(
        "ils_middleware.dags.marc_loader.get_current_context", return_value=context
    )

    def set_conf(conf):
        context["params"] = dict(marc_loader_dag.params) | conf
        context["dag_run"].conf = conf

    context["set_conf"] = set_conf
    return context


def test_dag_structure():
    assert marc_loader_dag.dag_id == "marc_loader"
    assert sorted(task.task_id for task in marc_loader_dag.tasks) == [
        "bluecore_db_info",
        "load_batch",
        "plan",
        "report",
    ]
    # a run only writes if someone asks it to
    assert marc_loader_dag.params["dry_run"] is True
    assert marc_loader_dag.params["duplicate_policy"] == "skip_report"
    assert marc_loader_dag.params["batch_size"] == 1000


def test_plan_accepts_the_toolbox_conf(context, marc_file):
    context["set_conf"](toolbox_conf(marc_file) | {"batch_size": 2})

    assert callable_for("plan")() == [
        {"start": 0, "stop": 2, "duplicates": {"1": 0}},
        {"start": 2, "stop": 3, "duplicates": {"2": 0}},
    ]


@pytest.mark.parametrize(
    "overrides",
    [
        {"duplicate_policy": "replace"},
        {"duplicate_policy": "export_only", "export_to_lsp": True},
        {"export_to_lsp": True},
    ],
)
def test_plan_refuses_what_isnt_supported_yet(context, marc_file, overrides):
    context["set_conf"](toolbox_conf(marc_file) | overrides)

    with pytest.raises(Exception, match="not supported yet"):
        callable_for("plan")()


def test_load_batch_reads_the_user_from_conf(context, marc_file, mocker, tmp_path):
    load_records = mocker.patch(
        "ils_middleware.dags.marc_loader.load_records", return_value=new_report(True)
    )
    context["set_conf"](toolbox_conf(marc_file))
    batch = {"start": 0, "stop": 3, "duplicates": {}}

    callable_for("load_batch")(batch=batch, bluecore_db="postgresql://db")

    kwargs = load_records.call_args.kwargs
    assert kwargs["conf"]["user_uid"] == "uid-1"
    assert kwargs["run_id"] == RUN_ID
    assert kwargs["part_dir"] == (
        tmp_path / "reports" / "marc_loader" / RUN_ID / "parts"
    )


def test_report(context, marc_file, tmp_path):
    context["set_conf"](toolbox_conf(marc_file))
    run_dir = tmp_path / "reports" / "marc_loader" / RUN_ID
    (run_dir / "parts").mkdir(parents=True)
    (run_dir / "parts" / "import-00000.csv").write_text(
        "1,1,DLC,A title,would create,,,,\n"
    )
    (run_dir / "parts" / "duplicates-00000.csv").write_text("")

    callable_for("report")(
        [BATCH], [new_report(True) | {"processed": 1, "would_create": 1}]
    )

    lines = (run_dir / "import.csv").read_text().splitlines()
    assert lines == [",".join(IMPORT_COLUMNS), "1,1,DLC,A title,would create,,,,"]
    assert (run_dir / "duplicates.csv").exists()
    assert (run_dir / "index.html").exists()
    # the upload belongs to the Toolbox, which serves and deletes it
    assert marc_file.exists()


def test_report_writes_no_duplicate_report_unless_asked(context, marc_file, tmp_path):
    context["set_conf"](toolbox_conf(marc_file) | {"duplicate_report": False})
    run_dir = tmp_path / "reports" / "marc_loader" / RUN_ID
    (run_dir / "parts").mkdir(parents=True)
    (run_dir / "parts" / "duplicates-00000.csv").write_text(
        "1,1,DLC,A title,matched,,,,\n"
    )

    callable_for("report")([BATCH], [new_report(True)])

    assert (run_dir / "import.csv").exists()
    assert not (run_dir / "duplicates.csv").exists()


def test_report_run_again_keeps_every_batch(context, marc_file, tmp_path):
    """
    In the Airflow UI, a failed batch can be cleared and run again in the same
    run, and the report after it. The report still has every batch's rows.
    """
    context["set_conf"](toolbox_conf(marc_file))
    parts = tmp_path / "reports" / "marc_loader" / RUN_ID / "parts"
    parts.mkdir(parents=True)
    (parts / "import-00000.csv").write_text("1,1,DLC,One,would create,,,,\n")
    with pytest.raises(AirflowException, match="1 batches did not report"):
        callable_for("report")([BATCH, BATCH], [new_report(True)])

    # the cleared batch runs again and writes its part
    (parts / "import-00001.csv").write_text("2,2,DLC,Two,would create,,,,\n")
    callable_for("report")([BATCH, BATCH], [new_report(True), new_report(True)])

    lines = (parts.parent / "import.csv").read_text().splitlines()
    assert lines[1:] == [
        "1,1,DLC,One,would create,,,,",
        "2,2,DLC,Two,would create,,,,",
    ]


def test_report_fails_on_errors(context, marc_file):
    context["set_conf"](toolbox_conf(marc_file))
    failed = new_report(True) | {
        "processed": 1,
        "failed": 1,
        "errors": [{"record": 1, "001": "1", "error": "boom"}],
    }

    with pytest.raises(AirflowException, match="1 records failed"):
        callable_for("report")([BATCH], [failed])


def test_report_fails_on_a_missing_batch(context, marc_file):
    context["set_conf"](toolbox_conf(marc_file))

    # a batch that died pushed no XCom: Airflow leaves it out of the list
    with pytest.raises(AirflowException, match="1 batches did not report"):
        callable_for("report")([BATCH, BATCH], [new_report(True)])
