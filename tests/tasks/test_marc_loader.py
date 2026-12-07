"""
Tests for ils_middleware.tasks.marc_loader, the work behind the marc_loader DAG.
The MARC files are built in each test from pymarc records, so a test shows the
003 and 001 it depends on. The database is stubbed, as in test_bulk_update:
resolve_graph and BluecoreGraph.save are what these tests control.
"""

import csv
import inspect
import types

import pymarc
import pytest
from bluecore_models.bluecore_graph import (
    Action,
    BluecoreGraph,
    Kind,
    Role,
    resolve_graph,
)
from rdflib import BNode, URIRef

from ils_middleware.tasks import marc_loader
from ils_middleware.tasks.marc_loader import (
    IMPORT_COLUMNS,
    MarcLoaderError,
    _iter_records,
    _record_identity,
    _urn_base,
    check_conf,
    load_records,
    scan,
    summarize,
)

RUN_ID = "toolbox__20261130T120000_abc123"


def record(control_number=None, org=None, title="A title"):
    """A minimal bibliographic record with the 001 and 003 given."""
    rec = pymarc.Record()
    rec.leader = pymarc.Leader("00000nam a2200000 a 4500")
    if control_number is not None:
        rec.add_field(pymarc.Field(tag="001", data=control_number))
    if org is not None:
        rec.add_field(pymarc.Field(tag="003", data=org))
    rec.add_field(
        pymarc.Field(tag="008", data="200915s2020    enk           000 0 eng d")
    )
    rec.add_field(
        pymarc.Field(
            tag="245",
            indicators=pymarc.Indicators("0", "0"),
            subfields=[pymarc.Subfield("a", title)],
        )
    )
    rec.add_field(
        pymarc.Field(
            tag="650",
            indicators=pymarc.Indicators(" ", "0"),
            subfields=[pymarc.Subfield("a", "Herbs")],
        )
    )
    return rec


def write_binary(path, records):
    with open(path, "wb") as fh:
        fh.writelines(rec.as_marc() for rec in records)
    return path


def write_marcxml(path, records):
    with open(path, "wb") as fh:
        writer = pymarc.XMLWriter(fh)
        for rec in records:
            writer.write(rec)
        writer.close(close_fh=False)
    return path


@pytest.fixture(params=["binary", "marcxml"])
def marc_file(request, tmp_path):
    """A writer for a MARC file in either format, so each test covers both."""

    def make(records):
        if request.param == "binary":
            return str(write_binary(tmp_path / "records.mrc", records))
        return str(write_marcxml(tmp_path / "records.xml", records))

    return make


def conf(**overrides):
    """The conf graph-toolbox#60's job_conf sends, with overrides."""
    return {
        "user_uid": "uid-1",
        "marc_file": "/opt/airflow/uploads/graph-toolbox/uid-1/abc.mrc",
        "batch_size": 1000,
        "duplicate_policy": "skip_report",
        "duplicate_report": False,
        "export_to_lsp": False,
        "dry_run": True,
    } | overrides


# --- check_conf ---------------------------------------------------------------


def test_check_conf_accepts_the_toolbox_conf():
    checked = check_conf(conf())
    assert checked["dry_run"] is True
    assert checked["duplicate_policy"] == "skip_report"
    assert checked["org_code"] is None


def test_check_conf_defaults():
    checked = check_conf({"marc_file": "/tmp/x.mrc"})
    assert checked["dry_run"] is True
    assert checked["duplicate_policy"] == "skip_report"
    assert checked["duplicate_report"] is False


def test_check_conf_needs_a_file():
    with pytest.raises(MarcLoaderError, match="marc_file"):
        check_conf(conf(marc_file=""))


def test_check_conf_accepts_replace():
    assert check_conf(conf(duplicate_policy="replace"))["duplicate_policy"] == (
        "replace"
    )


def test_check_conf_refuses_export_only():
    with pytest.raises(MarcLoaderError, match="not supported yet"):
        check_conf(conf(duplicate_policy="export_only", export_to_lsp=True))


def test_check_conf_refuses_an_unknown_policy():
    with pytest.raises(MarcLoaderError, match="unknown duplicate_policy"):
        check_conf(conf(duplicate_policy="overwrite"))


def test_check_conf_refuses_export_to_lsp():
    with pytest.raises(MarcLoaderError, match="export_to_lsp"):
        check_conf(conf(export_to_lsp=True))


# --- identity -----------------------------------------------------------------


def test_record_identity_uses_003_and_001():
    assert _record_identity(record(" 92005291 ", "DLC"), "CSt") == ("DLC", "92005291")


def test_record_identity_falls_back_to_org_code():
    assert _record_identity(record("92005291"), "CSt") == ("CSt", "92005291")


def test_record_identity_without_an_org_or_001():
    assert _record_identity(record(), None) == (None, None)


def test_urn_base_is_stable_with_an_org_and_001():
    assert _urn_base("DLC", "92005291", RUN_ID, 7) == ("urn:x-marc-bibframe:DLC:", True)


def test_urn_base_quotes_the_org():
    assert _urn_base("C St", "1", RUN_ID, 7)[0] == "urn:x-marc-bibframe:C%20St:"


@pytest.mark.parametrize("org,control", [("DLC", None), (None, "92005291")])
def test_urn_base_is_per_load_without_a_stable_identity(org, control):
    base, stable = _urn_base(org, control, "manual__2026-11-30T12:00:00+00:00", 7)
    assert not stable
    assert base.startswith("urn:x-marc-bibframe:")
    assert "manual__2026-11-30T12%3A00%3A00%2B00%3A00-7:" in base


# --- reading files ------------------------------------------------------------


def test_iter_records(marc_file):
    path = marc_file([record(str(n), "DLC") for n in range(3)])

    read = [(index, rec["001"].data) for index, rec, _ in _iter_records(path)]

    assert read == [(0, "0"), (1, "1"), (2, "2")]


@pytest.mark.parametrize("trailer", [b"\r\n", b"\x1a", b"\r\n\x1a", b" \n"])
def test_iter_records_ignores_a_trailer_after_the_last_record(tmp_path, trailer):
    path = tmp_path / "records.mrc"
    path.write_bytes(record("1", "DLC").as_marc() * 2 + trailer)

    read = list(_iter_records(str(path)))

    assert [(index, error) for index, _, error in read] == [(0, None), (1, None)]


@pytest.mark.parametrize("separator", [b"\n", b"\r\n"])
def test_iter_records_reads_records_separated_by_newlines(tmp_path, separator):
    path = tmp_path / "records.mrc"
    path.write_bytes(
        record("1", "DLC").as_marc()
        + separator
        + record("2", "DLC").as_marc()
        + separator
    )

    read = list(_iter_records(str(path)))

    assert [error for _, _, error in read] == [None, None]
    assert [rec["001"].data for _, rec, _ in read] == ["1", "2"]


def test_iter_records_reads_no_external_entities(tmp_path):
    secret = tmp_path / "secret.txt"
    secret.write_text("SECRET")
    path = tmp_path / "records.xml"
    path.write_text(
        f'<!DOCTYPE collection [<!ENTITY xxe SYSTEM "file://{secret}">]>'
        '<collection xmlns="http://www.loc.gov/MARC21/slim"><record>'
        "<leader>00000nam a2200000 a 4500</leader>"
        '<controlfield tag="001">&xxe;</controlfield>'
        "</record></collection>"
    )

    read = list(_iter_records(str(path)))

    assert len(read) == 1
    record_ = read[0][1]
    assert record_ is None or "SECRET" not in str(record_)


def test_iter_records_reports_a_bad_binary_record(tmp_path):
    path = tmp_path / "records.mrc"
    path.write_bytes(record("1", "DLC").as_marc() + b"garbage\x1d")

    read = list(_iter_records(str(path)))

    assert read[0][2] is None
    assert read[1][0] == 1 and read[1][1] is None and read[1][2]


def test_scan(marc_file):
    path = marc_file([record("1", "DLC"), record("2", "DLC"), record()])

    assert scan(path) == 3


def test_scan_refuses_a_file_that_isnt_marc(tmp_path):
    path = tmp_path / "records.mrc"
    path.write_text("uri\nhttps://bcld.info/works/1\n")

    with pytest.raises(MarcLoaderError, match="no MARC records"):
        scan(str(path))


def test_scan_refuses_malformed_marcxml(tmp_path):
    path = tmp_path / "records.xml"
    write_marcxml(path, [record("1", "DLC")])
    path.write_bytes(path.read_bytes().replace(b"</collection>", b"<collection>"))

    with pytest.raises(MarcLoaderError, match="not readable MARC XML"):
        scan(str(path))


def test_scan_refuses_a_missing_file(tmp_path):
    with pytest.raises(MarcLoaderError, match="not found"):
        scan(str(tmp_path / "nope.mrc"))


# --- loading ------------------------------------------------------------------


WORK = "https://bcld.info/works/1"
INSTANCE = "https://bcld.info/instances/1"


def resolution(actions):
    """
    A stand-in for a Resolution: the record's Work and Instance, renamed to
    Blue Core URIs, with the actions given as (work action, instance action).
    """
    work_action, instance_action = actions
    entries = {
        Kind.WORK: [
            types.SimpleNamespace(
                subject=URIRef(WORK), role=Role.PRIMARY, original=URIRef("urn:w")
            ),
            # a linked Work the record only points at: not the record's own
            types.SimpleNamespace(
                subject=URIRef("https://bcld.info/works/2"),
                role=Role.STUB,
                original=URIRef("urn:w2"),
            ),
        ],
        Kind.INSTANCE: [
            types.SimpleNamespace(
                subject=URIRef(INSTANCE), role=Role.PRIMARY, original=URIRef("urn:i")
            )
        ],
    }
    return types.SimpleNamespace(
        entries=entries,
        actions={
            WORK: work_action,
            INSTANCE: instance_action,
            "https://bcld.info/works/2": Action.KEEP,
        },
    )


@pytest.fixture
def plans(mocker):
    """
    Stub the database, resolve_graph and BluecoreGraph. A test sets
    plans.resolved to the actions each graph resolves to, graph by graph, and
    reads plans.graphs for what was resolved, plans.applied for what was saved,
    and plans.calls for the arguments of each, checked against the real
    signatures.
    """
    mocker.patch("ils_middleware.tasks.marc_loader.get_engine")
    mocker.patch("ils_middleware.tasks.marc_loader.sessionmaker")
    state = types.SimpleNamespace(resolved=[], graphs=[], applied=[], calls=[])
    # a graph's save does what resolving it said it would
    actions = {}

    def actions_for(graph):
        if id(graph) not in actions:
            actions[id(graph)] = (
                state.resolved.pop(0) if state.resolved else (Action.INSERT,) * 2
            )
        return actions[id(graph)]

    def called(name, function, *args, **kwargs):
        bound = inspect.signature(function).bind(*args, **kwargs)
        bound.apply_defaults()
        state.calls.append((name, bound.arguments))
        return bound.arguments

    def resolving(*args, **kwargs):
        graph = called("resolve", resolve_graph, *args, **kwargs)["graph"]
        state.graphs.append(graph)
        return resolution(actions_for(graph))

    class Saving:
        def __init__(self, *args, **kwargs):
            self.graph = called("init", BluecoreGraph, *args, **kwargs)["graph"]
            self.resolution = None

        def save(self, *args, **kwargs):
            called("save", BluecoreGraph.save, self, *args, **kwargs)
            state.applied.append(self.graph)
            self.resolution = resolution(actions_for(self.graph))

    mocker.patch(
        "ils_middleware.tasks.marc_loader.resolve_graph", side_effect=resolving
    )
    mocker.patch("ils_middleware.tasks.marc_loader.BluecoreGraph", Saving)
    return state


def replaces(plans):
    """Each resolve and save, and whether it replaced."""
    return [
        (name, arguments["replace"])
        for name, arguments in plans.calls
        if name != "init"
    ]


def load(path, run_dir, **overrides):
    return load_records(
        "postgresql://db",
        path,
        conf=check_conf(conf(marc_file=path) | overrides),
        run_id=RUN_ID,
        run_dir=run_dir,
    )


def rows(run_dir, name="import"):
    with open(run_dir / f"{name}.csv", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == IMPORT_COLUMNS
        return list(reader)


def subjects(graph):
    return {str(s) for s in graph.subjects() if isinstance(s, URIRef)}


def test_load_records_dry_run_writes_nothing(marc_file, plans, tmp_path):
    path = marc_file([record("92005291", "DLC", "Physica")])

    report = load(path, tmp_path)

    assert plans.applied == []
    assert report["dry_run"] is True
    assert report["would_create"] == 1
    [row] = rows(tmp_path)
    assert row["status"] == "would create"
    assert row["001"] == "92005291" and row["003"] == "DLC"
    assert row["title"] == "Physica"
    assert row["source_uri"] == "urn:x-marc-bibframe:DLC:92005291#Work"
    # a dry run's new URIs are thrown away, so they aren't reported
    assert row["work"] == "" and row["instance"] == ""


def test_load_records_mints_record_urns(marc_file, plans, tmp_path):
    path = marc_file([record("92005291", "DLC")])

    load(path, tmp_path)

    [graph] = plans.graphs
    assert "urn:x-marc-bibframe:DLC:92005291#Work" in subjects(graph)
    assert "urn:x-marc-bibframe:DLC:92005291#Instance" in subjects(graph)
    # a heading with no $0 is a blank node, not a minted Other Resource
    assert not any("#Topic" in s for s in subjects(graph))
    assert any(isinstance(o, BNode) for o in graph.objects())


def test_load_records_saves(marc_file, plans, tmp_path):
    path = marc_file([record("92005291", "DLC")])

    report = load(path, tmp_path, dry_run=False)

    assert len(plans.applied) == 1
    assert report["created"] == 1
    [row] = rows(tmp_path)
    assert row["status"] == "created"
    assert (row["work"], row["instance"]) == (WORK, INSTANCE)


def test_load_records_saves_with_the_loaders_options(
    marc_file, plans, tmp_path, monkeypatch
):
    monkeypatch.setenv("AIRFLOW_VAR_BLUECORE_URL", "https://bluecore.example.edu")
    path = marc_file([record("92005291", "DLC")])

    load(path, tmp_path, dry_run=False)

    resolved, init, saved = (arguments for _, arguments in plans.calls)
    for arguments in (resolved, init):
        assert arguments["namespace"] == "https://bluecore.example.edu"
        assert arguments["source"] == f"{path}#1"
    # Other Resources are only created, never re-described, by every record
    for arguments in (resolved, saved):
        assert arguments["update_other_resources"] is False
        assert arguments["primary_class"] is None


@pytest.mark.parametrize("url", ["", "bcld.info"])
def test_load_records_refuses_a_bluecore_url_that_isnt_one(
    marc_file, plans, tmp_path, monkeypatch, url
):
    monkeypatch.setenv("AIRFLOW_VAR_BLUECORE_URL", url)
    path = marc_file([record("92005291", "DLC")])

    with pytest.raises(MarcLoaderError, match="AIRFLOW_VAR_BLUECORE_URL"):
        load(path, tmp_path, dry_run=False)

    assert plans.calls == []
    assert not (tmp_path / "import.csv").exists()


def test_load_records_skips_a_match(marc_file, plans, tmp_path):
    path = marc_file([record("92005291", "DLC")])
    plans.resolved = [(Action.KEEP, Action.KEEP)]

    report = load(path, tmp_path, dry_run=False, duplicate_report=True)

    assert plans.applied == []
    assert report["skipped"] == 1
    [row] = rows(tmp_path)
    assert row["status"] == "skipped"
    assert (row["work"], row["instance"]) == (WORK, INSTANCE)
    [duplicate] = rows(tmp_path, "duplicates")
    assert duplicate["001"] == "92005291"


def test_load_records_writes_no_duplicate_report_unless_asked(
    marc_file, plans, tmp_path
):
    path = marc_file([record("92005291", "DLC")])
    plans.resolved = [(Action.KEEP, Action.KEEP)]

    load(path, tmp_path / "run")

    assert [p.name for p in (tmp_path / "run").iterdir()] == ["import.csv"]


def test_load_records_create_new_gives_a_match_a_new_identity(
    marc_file, plans, tmp_path
):
    path = marc_file([record("92005291", "DLC")])
    plans.resolved = [(Action.UPDATE, Action.KEEP)]

    report = load(path, tmp_path, dry_run=False, duplicate_policy="create_new")

    assert report["created"] == 1
    # resolved twice: as itself, and again under a per-load identity
    first, second = plans.graphs
    assert "urn:x-marc-bibframe:DLC:92005291#Work" in subjects(first)
    assert "urn:x-marc-bibframe:DLC:92005291#Work" not in subjects(second)
    # the copy keeps the organization it came from
    assert f"urn:x-marc-bibframe:DLC:{RUN_ID}-0:92005291#Work" in subjects(second)
    assert plans.applied == [second]
    [row] = rows(tmp_path)
    assert row["status"] == "created"
    assert row["note"] == "already in Blue Core; a new copy"
    # the record has a 003 and 001: making a copy is what create_new asked for
    assert report["unstable"] == 0


def test_load_records_replaces_a_match(marc_file, plans, tmp_path):
    path = marc_file([record("92005291", "DLC")])
    plans.resolved = [(Action.UPDATE, Action.UPDATE)]

    report = load(path, tmp_path, dry_run=False, duplicate_policy="replace")

    assert (report["replaced"], report["created"], report["skipped"]) == (1, 0, 0)
    # resolved and saved, both to replace: the same graph, so the same URIs
    assert replaces(plans) == [("resolve", True), ("save", True)]
    assert plans.applied == plans.graphs
    [row] = rows(tmp_path)
    assert row["status"] == "replaced"
    assert (row["work"], row["instance"]) == (WORK, INSTANCE)
    assert row["note"] == "already in Blue Core"


def test_load_records_dry_run_reports_what_it_would_replace(marc_file, plans, tmp_path):
    path = marc_file([record("92005291", "DLC")])
    plans.resolved = [(Action.UPDATE, Action.UPDATE)]

    report = load(path, tmp_path, duplicate_policy="replace", duplicate_report=True)

    assert (report["would_replace"], report["replaced"]) == (1, 0)
    assert plans.applied == []
    [row] = rows(tmp_path)
    assert row["status"] == "would replace"
    assert (row["work"], row["instance"]) == (WORK, INSTANCE)
    # the note reads true in a dry run too: the status says what was done
    assert row["note"] == "already in Blue Core"
    [duplicate] = rows(tmp_path, "duplicates")
    assert duplicate["note"] == "replace"


def test_load_records_replace_creates_a_record_it_doesnt_match(
    marc_file, plans, tmp_path
):
    path = marc_file([record("92005291", "DLC")])

    report = load(path, tmp_path, dry_run=False, duplicate_policy="replace")

    assert (report["created"], report["replaced"]) == (1, 0)
    assert rows(tmp_path)[0]["status"] == "created"


@pytest.mark.parametrize("policy", ["skip_report", "create_new"])
def test_load_records_replaces_only_when_asked(marc_file, plans, tmp_path, policy):
    path = marc_file([record("92005291", "DLC")])

    load(path, tmp_path, duplicate_policy=policy)

    assert replaces(plans) == [("resolve", False)]


@pytest.mark.parametrize(
    "dry_run, label",
    [(True, "Records that would be replaced"), (False, "Records replaced")],
)
def test_summarize_counts_replaced_records(marc_file, plans, tmp_path, dry_run, label):
    path = marc_file([record("92005291", "DLC")])
    plans.resolved = [(Action.UPDATE, Action.UPDATE)]

    summary, _ = summarize(
        load(path, tmp_path, dry_run=dry_run, duplicate_policy="replace")
    )

    assert summary[label] == 1


def test_load_records_flags_a_record_without_an_001(marc_file, plans, tmp_path):
    path = marc_file([record(org="DLC", title="No number")])

    report = load(path, tmp_path, dry_run=False)

    assert report["created"] == 1
    assert report["unstable"] == 1
    [row] = rows(tmp_path)
    assert row["001"] == ""
    assert row["title"] == "No number"
    assert "reload" in row["note"]


def test_load_records_fails_an_unreadable_record(plans, tmp_path):
    path = tmp_path / "records.mrc"
    path.write_bytes(b"garbage\x1d" + record("2", "DLC").as_marc())

    report = load(str(path), tmp_path)

    assert report["failed"] == 1
    assert report["would_create"] == 1
    first, second = rows(tmp_path)
    assert first["status"] == "failed"
    assert first["note"].startswith("unreadable record: ")
    assert second["status"] == "would create"


def test_load_records_carries_on_after_a_bad_record(marc_file, plans, tmp_path, mocker):
    path = marc_file([record("1", "DLC"), record("2", "DLC")])
    convert = marc_loader._convert
    mocker.patch(
        "ils_middleware.tasks.marc_loader._convert",
        side_effect=[ValueError("boom"), convert(record("2", "DLC"), "urn:x:")],
    )

    report = load(path, tmp_path)

    assert report["failed"] == 1
    assert report["would_create"] == 1
    assert report["errors"] == [{"record": 1, "001": "1", "error": "boom"}]


def test_load_records_logs_progress(marc_file, plans, tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(marc_loader, "PROGRESS_EVERY", 2)
    path = marc_file([record(str(n), "DLC") for n in range(3)])

    with caplog.at_level("INFO", logger=marc_loader.__name__):
        load(path, tmp_path)

    assert "2 records read" in caplog.messages
    assert "3 records read" not in caplog.messages


def test_load_records_keeps_its_rows_when_it_dies(marc_file, plans, tmp_path, mocker):
    path = marc_file([record("1", "DLC"), record("2", "DLC")])
    read = _iter_records(path)

    def dies(path):
        yield next(read)
        raise OSError("disk gone")

    mocker.patch("ils_middleware.tasks.marc_loader._iter_records", side_effect=dies)

    with pytest.raises(OSError):
        load(path, tmp_path, duplicate_report=True)

    [row] = rows(tmp_path)
    assert row["001"] == "1"
    assert rows(tmp_path, "duplicates") == []
    assert not list(tmp_path.glob("*.partial"))


def test_load_records_attributes_versions(marc_file, plans, tmp_path):
    path = marc_file([record("1", "DLC")])

    load(path, tmp_path, dry_run=False)

    assert marc_loader.CURRENT_USER_ID.get() == "uid-1"
