"""
Tests for ils_middleware.tasks.marc_loader, the work behind the marc_loader DAG.
The MARC files are built in each test from pymarc records, so a test shows the
003 and 001 it depends on. The database is stubbed, as in test_bulk_update:
SavePlan.resolve and SavePlan.apply are what these tests control.
"""

import csv
import types

import pymarc
import pytest
from bluecore_models.bluecore_graph import Action, Kind, Role
from rdflib import BNode, URIRef

from ils_middleware.tasks import marc_loader
from ils_middleware.tasks.marc_loader import (
    IMPORT_COLUMNS,
    MarcLoaderError,
    check_conf,
    iter_records,
    load_records,
    merge_parts,
    merge_reports,
    record_identity,
    scan,
    urn_base,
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
    assert checked["batch_size"] == 1000


def test_check_conf_needs_a_file():
    with pytest.raises(MarcLoaderError, match="marc_file"):
        check_conf(conf(marc_file=""))


@pytest.mark.parametrize("policy", ["replace", "export_only"])
def test_check_conf_refuses_unsupported_policies(policy):
    with pytest.raises(MarcLoaderError, match="not supported yet"):
        check_conf(conf(duplicate_policy=policy, export_to_lsp=True))


def test_check_conf_refuses_an_unknown_policy():
    with pytest.raises(MarcLoaderError, match="unknown duplicate_policy"):
        check_conf(conf(duplicate_policy="overwrite"))


def test_check_conf_refuses_export_to_lsp():
    with pytest.raises(MarcLoaderError, match="export_to_lsp"):
        check_conf(conf(export_to_lsp=True))


@pytest.mark.parametrize("size", [0, 1001])
def test_check_conf_limits_batch_size(size):
    with pytest.raises(MarcLoaderError, match="batch_size"):
        check_conf(conf(batch_size=size))


# --- identity -----------------------------------------------------------------


def test_record_identity_uses_003_and_001():
    assert record_identity(record(" 92005291 ", "DLC"), "CSt") == ("DLC", "92005291")


def test_record_identity_falls_back_to_org_code():
    assert record_identity(record("92005291"), "CSt") == ("CSt", "92005291")


def test_record_identity_without_an_org_or_001():
    assert record_identity(record(), None) == (None, None)


def test_urn_base_is_stable_with_an_org_and_001():
    assert urn_base("DLC", "92005291", RUN_ID, 7) == ("urn:x-marc-bibframe:DLC:", True)


def test_urn_base_quotes_the_org():
    assert urn_base("C St", "1", RUN_ID, 7)[0] == "urn:x-marc-bibframe:C%20St:"


@pytest.mark.parametrize("org,control", [("DLC", None), (None, "92005291")])
def test_urn_base_is_per_load_without_a_stable_identity(org, control):
    base, stable = urn_base(org, control, "manual__2026-11-30T12:00:00+00:00", 7)
    assert not stable
    assert base.startswith("urn:x-marc-bibframe:")
    assert "manual__2026-11-30T12%3A00%3A00%2B00%3A00-7:" in base


# --- reading files ------------------------------------------------------------


def test_iter_records_reads_a_range(marc_file):
    path = marc_file([record(str(n), "DLC") for n in range(5)])

    read = [(index, rec["001"].data) for index, rec, _ in iter_records(path, 1, 3)]

    assert read == [(1, "1"), (2, "2")]


@pytest.mark.parametrize("trailer", [b"\r\n", b"\x1a", b"\r\n\x1a", b" \n"])
def test_iter_records_ignores_a_trailer_after_the_last_record(tmp_path, trailer):
    path = tmp_path / "records.mrc"
    path.write_bytes(record("1", "DLC").as_marc() * 2 + trailer)

    read = list(iter_records(str(path)))

    assert [(index, error) for index, _, error in read] == [(0, None), (1, None)]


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

    read = list(iter_records(str(path)))

    assert len(read) == 1
    record_ = read[0][1]
    assert record_ is None or "SECRET" not in str(record_)


def test_iter_records_reports_a_bad_binary_record(tmp_path):
    path = tmp_path / "records.mrc"
    path.write_bytes(record("1", "DLC").as_marc() + b"garbage\x1d")

    read = list(iter_records(str(path)))

    assert read[0][2] is None
    assert read[1][0] == 1 and read[1][1] is None and read[1][2]


def test_scan(marc_file):
    path = marc_file(
        [record("1", "DLC"), record("2", "DLC"), record("1", "DLC"), record()]
    )

    scanned = scan(path, org_code=None, batch_size=2)

    assert scanned["count"] == 4
    # the second copy of DLC 1 can't load alongside the first
    assert scanned["batches"] == [
        {"start": 0, "stop": 2, "duplicates": {}},
        {"start": 2, "stop": 4, "duplicates": {"2": 0}},
    ]


def test_scan_refuses_a_file_that_isnt_marc(tmp_path):
    path = tmp_path / "records.mrc"
    path.write_text("uri\nhttps://bcld.info/works/1\n")

    with pytest.raises(MarcLoaderError, match="no MARC records"):
        scan(str(path), org_code=None, batch_size=10)


def test_scan_refuses_malformed_marcxml(tmp_path):
    path = tmp_path / "records.xml"
    write_marcxml(path, [record("1", "DLC")])
    path.write_bytes(path.read_bytes().replace(b"</collection>", b"<collection>"))

    with pytest.raises(MarcLoaderError, match="not readable MARC XML"):
        scan(str(path), org_code=None, batch_size=10)


def test_scan_refuses_a_missing_file(tmp_path):
    with pytest.raises(MarcLoaderError, match="not found"):
        scan(str(tmp_path / "nope.mrc"), org_code=None, batch_size=10)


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
    Stub the database and SavePlan. A test sets plans.resolved to the actions
    resolving returns, record by record, and reads plans.graphs for what was
    planned and plans.applied for what was saved.
    """
    mocker.patch("ils_middleware.tasks.marc_loader.get_engine")
    mocker.patch("ils_middleware.tasks.marc_loader.sessionmaker")
    state = types.SimpleNamespace(resolved=[], graphs=[], applied=[])

    def from_graph(graph, namespace, mode, source=None):
        state.graphs.append(graph)
        actions = state.resolved.pop(0) if state.resolved else (Action.INSERT,) * 2
        plan = mocker.Mock()
        plan.resolve.return_value = resolution(actions)
        plan.apply.side_effect = lambda session_maker: (
            state.applied.append(graph) or resolution(actions)
        )
        return plan

    mocker.patch(
        "ils_middleware.tasks.marc_loader.SavePlan.from_graph", side_effect=from_graph
    )
    return state


def load(path, part_dir, batch=None, **overrides):
    batch = batch or {"start": 0, "stop": 100, "duplicates": {}}
    return load_records(
        "postgresql://db",
        path,
        batch,
        conf=check_conf(conf(marc_file=path) | overrides),
        run_id=RUN_ID,
        part_dir=part_dir,
        map_index=0,
    )


def rows(part_dir, name="import"):
    with open(part_dir / f"{name}-00000.csv", newline="") as fh:
        return list(csv.DictReader(fh, fieldnames=IMPORT_COLUMNS))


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


def test_load_records_records_matches_for_the_report_to_keep(
    marc_file, plans, tmp_path
):
    """The report task keeps the duplicates part only when asked for."""
    path = marc_file([record("92005291", "DLC"), record("2", "DLC")])
    plans.resolved = [(Action.KEEP, Action.KEEP)]

    load(path, tmp_path)

    [duplicate] = rows(tmp_path, "duplicates")
    assert duplicate["001"] == "92005291"


def test_load_records_create_new_gives_a_match_a_new_identity(
    marc_file, plans, tmp_path
):
    path = marc_file([record("92005291", "DLC")])
    plans.resolved = [(Action.UPDATE, Action.KEEP)]

    report = load(path, tmp_path, dry_run=False, duplicate_policy="create_new")

    assert report["created"] == 1
    # planned twice: as itself, and again under a per-load identity
    first, second = plans.graphs
    assert "urn:x-marc-bibframe:DLC:92005291#Work" in subjects(first)
    assert "urn:x-marc-bibframe:DLC:92005291#Work" not in subjects(second)
    assert plans.applied == [second]
    [row] = rows(tmp_path)
    assert row["status"] == "created"
    assert row["note"] == "already in Blue Core; loaded as a new copy"
    # the record has a 003 and 001: making a copy is what create_new asked for
    assert report["unstable"] == 0


def test_load_records_flags_a_record_without_an_001(marc_file, plans, tmp_path):
    path = marc_file([record(org="DLC", title="No number")])

    report = load(path, tmp_path, dry_run=False)

    assert report["created"] == 1
    assert report["unstable"] == 1
    [row] = rows(tmp_path)
    assert row["001"] == ""
    assert row["title"] == "No number"
    assert "reload" in row["note"]


def test_load_records_fails_an_in_file_duplicate(marc_file, plans, tmp_path):
    path = marc_file([record("1", "DLC"), record("1", "DLC")])

    report = load(path, tmp_path, batch={"start": 0, "stop": 2, "duplicates": {"1": 0}})

    assert report["failed"] == 1
    assert len(plans.graphs) == 1
    failed = rows(tmp_path)[1]
    assert failed["status"] == "failed"
    assert "record 1" in failed["note"]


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
    convert = marc_loader.convert
    mocker.patch(
        "ils_middleware.tasks.marc_loader.convert",
        side_effect=[ValueError("boom"), convert(record("2", "DLC"), "urn:x:")],
    )

    report = load(path, tmp_path)

    assert report["failed"] == 1
    assert report["would_create"] == 1
    assert report["errors"] == [{"record": 1, "001": "1", "error": "boom"}]


def test_load_records_attributes_versions(marc_file, plans, tmp_path):
    path = marc_file([record("1", "DLC")])

    load(path, tmp_path, dry_run=False)

    assert marc_loader.CURRENT_USER_ID.get() == "uid-1"


# --- reporting ----------------------------------------------------------------


def test_merge_parts(tmp_path):
    parts = marc_loader.parts_dir(tmp_path)
    parts.mkdir()
    (parts / "import-00001.csv").write_text("b\n")
    (parts / "import-00000.csv").write_text("a\n")

    path = merge_parts(tmp_path, "import")

    assert path == tmp_path / "import.csv"
    lines = path.read_text().splitlines()
    assert lines[0] == ",".join(IMPORT_COLUMNS)
    assert lines[1:] == ["a", "b"]
    # kept, so a batch run again can rewrite its own and the report rejoin them
    assert len(list(parts.glob("import-*.csv"))) == 2
    assert sorted(p.name for p in tmp_path.iterdir()) == ["import.csv", "parts"]


def test_merge_parts_again_takes_a_rewritten_part(tmp_path):
    parts = marc_loader.parts_dir(tmp_path)
    parts.mkdir()
    (parts / "import-00000.csv").write_text("a\n")
    (parts / "import-00001.csv").write_text("b failed\n")
    merge_parts(tmp_path, "import")

    (parts / "import-00001.csv").write_text("b\n")
    path = merge_parts(tmp_path, "import")

    assert path.read_text().splitlines()[1:] == ["a", "b"]


def test_merge_reports_skips_missing_batches():
    one = marc_loader.new_report(dry_run=False) | {"processed": 2, "created": 2}
    two = marc_loader.new_report(dry_run=False) | {
        "processed": 1,
        "failed": 1,
        "errors": [{"record": 3, "001": "x", "error": "boom"}],
    }

    merged = merge_reports([one, None, two], dry_run=False)

    assert merged["processed"] == 3
    assert merged["created"] == 2
    assert merged["errors"] == [{"record": 3, "001": "x", "error": "boom"}]


def test_merge_reports_keeps_the_mode_when_every_batch_died():
    assert marc_loader.merge_reports([], dry_run=False)["dry_run"] is False
