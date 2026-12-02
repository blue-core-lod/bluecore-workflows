"""
Tests for the wiring the marc_loader DAG adds. The work itself lives in
ils_middleware.tasks.marc_loader, which is tested directly.
"""

import types

import pymarc
import pytest
from airflow.exceptions import AirflowException

from ils_middleware.dags.marc_loader import marc_loader_dag
from ils_middleware.tasks.marc_loader import new_report

RUN_ID = "toolbox__20261130T120000_abc123"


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
        "load",
    ]
    # a run only writes if someone asks it to
    assert marc_loader_dag.params["dry_run"] is True
    assert marc_loader_dag.params["duplicate_policy"] == "skip_report"


@pytest.fixture
def load_records(mocker):
    return mocker.patch(
        "ils_middleware.dags.marc_loader.load_records",
        return_value=new_report(True) | {"processed": 3, "would_create": 3},
    )


def test_load_accepts_the_toolbox_conf(context, marc_file, load_records, tmp_path):
    context["set_conf"](toolbox_conf(marc_file))

    callable_for("load")(bluecore_db="postgresql://db")

    kwargs = load_records.call_args.kwargs
    assert kwargs["conf"]["user_uid"] == "uid-1"
    assert kwargs["run_id"] == RUN_ID
    assert kwargs["run_dir"] == tmp_path / "reports" / "marc_loader" / RUN_ID


@pytest.mark.parametrize(
    "overrides",
    [
        {"duplicate_policy": "replace"},
        {"duplicate_policy": "export_only", "export_to_lsp": True},
        {"export_to_lsp": True},
    ],
)
def test_load_refuses_what_isnt_supported_yet(
    context, marc_file, load_records, overrides
):
    context["set_conf"](toolbox_conf(marc_file) | overrides)

    with pytest.raises(Exception, match="not supported yet"):
        callable_for("load")(bluecore_db="postgresql://db")
    load_records.assert_not_called()


def test_load_refuses_a_file_that_isnt_marc(context, load_records, tmp_path):
    path = tmp_path / "upload.mrc"
    path.write_text("not MARC")
    context["set_conf"](toolbox_conf(path))

    with pytest.raises(Exception, match="no MARC records"):
        callable_for("load")(bluecore_db="postgresql://db")
    load_records.assert_not_called()


def test_load_writes_the_summary(context, marc_file, load_records, tmp_path):
    context["set_conf"](toolbox_conf(marc_file))

    callable_for("load")(bluecore_db="postgresql://db")

    run_dir = tmp_path / "reports" / "marc_loader" / RUN_ID
    assert (run_dir / "index.html").exists()
    # the upload belongs to the Toolbox, which serves and deletes it
    assert marc_file.exists()


def test_load_fails_on_errors(context, marc_file, load_records):
    context["set_conf"](toolbox_conf(marc_file))
    load_records.return_value = new_report(True) | {
        "processed": 1,
        "failed": 1,
        "errors": [{"record": 1, "001": "1", "error": "boom"}],
    }

    with pytest.raises(AirflowException, match="1 records failed"):
        callable_for("load")(bluecore_db="postgresql://db")
