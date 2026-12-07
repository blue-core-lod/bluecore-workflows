"""
Load a file of MARC records into Blue Core, one record at a time.

This is the work behind the marc_loader DAG, which the Graph Toolbox starts
(https://github.com/blue-core-lod/graph-toolbox/issues/46). Each record is
converted to BIBFRAME with marc-bibframe and saved with bluecore-models. It is
resolved first with resolve_graph, read-only, which is how a dry run knows what
a save would do and how a record that is already in Blue Core is found.

A record's identity in Blue Core is a URN built from its own MARC identity,
the organization in its 003 and the control number in its 001:

    urn:x-marc-bibframe:DLC:92005291#Work
    urn:x-marc-bibframe:DLC:92005291#Instance

The save keeps these URNs as the Work's and Instance's bf:derivedFrom, and on a
later load finds them again through it, as it does for records loaded from
BIBFRAME. A record with no 003 takes its organization from org_code. A record
that still has no organization, or has no 001, gets a URN for this load only,
so it loads, but a second load of it makes a second copy.
"""

import csv
import io
import logging
import os
import pathlib
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote
from xml.sax import SAXException

import pymarc
from bluecore_models.bluecore_graph import (
    Action,
    BluecoreGraph,
    Kind,
    Resolution,
    Role,
    resolve_graph,
)
from bluecore_models.namespaces import BF
from bluecore_models.utils.db import CURRENT_USER_ID
from bluecore_models.utils.marc import replace_dlc_assigner
from lxml import etree
from marc_bibframe import marcxml_to_graph
from pymarc.exceptions import PymarcException
from rdflib import RDF, Graph
from sqlalchemy.orm import sessionmaker

from ils_middleware.tasks.bluecore import get_engine

logger = logging.getLogger(__name__)

URN_PREFIX = "urn:x-marc-bibframe:"

# What to do with a record whose Work or Instance is already in Blue Core.
SUPPORTED_POLICIES = frozenset({"skip_report", "create_new", "replace"})
UNSUPPORTED_POLICIES = frozenset({"export_only"})

# Most errors the run's summary lists. Every one is in import.csv.
MAX_REPORTED_ERRORS = 100

# How often a load logs how far it has got.
PROGRESS_EVERY = 1000

IMPORT_COLUMNS = [
    "record",
    "001",
    "003",
    "title",
    "status",
    "work",
    "instance",
    "source_uri",
    "note",
]

# The end of a binary MARC record.
RECORD_TERMINATOR = b"\x1d"
# What some exports leave between binary records or after the last one:
# spaces, line ends and a DOS end-of-file ^Z. The Toolbox accepts an upload
# ending with them.
TRAILER = b" \t\r\n\x1a"
_CHUNK = 1024 * 1024


class MarcLoaderError(ValueError):
    """A run that can't start: bad options, or a file that isn't MARC."""


def check_conf(conf: dict[str, Any]) -> dict[str, Any]:
    """
    The run's options with their defaults, or MarcLoaderError for a run that
    can't do what it asks. Checked before any record is read, so a bad option
    fails the run rather than part of it.

    The Toolbox also sends batch_size, which is ignored: a run loads its
    records one after another, in one task.
    """
    marc_file = conf.get("marc_file") or ""
    if not marc_file:
        raise MarcLoaderError("marc_file is required")

    policy = conf.get("duplicate_policy") or "skip_report"
    if policy in UNSUPPORTED_POLICIES:
        raise MarcLoaderError(f"duplicate_policy {policy} is not supported yet")
    if policy not in SUPPORTED_POLICIES:
        raise MarcLoaderError(f"unknown duplicate_policy {policy!r}")
    if conf.get("export_to_lsp"):
        raise MarcLoaderError("export_to_lsp is not supported yet")

    return {
        "marc_file": marc_file,
        "org_code": (conf.get("org_code") or "").strip() or None,
        "duplicate_policy": policy,
        "duplicate_report": bool(conf.get("duplicate_report", False)),
        "dry_run": bool(conf.get("dry_run", True)),
        "user_uid": conf.get("user_uid"),
    }


# --- identity -----------------------------------------------------------------


def _control_field(record: pymarc.Record, tag: str) -> str | None:
    field = record.get(tag)
    value = (field.data or "").strip() if field is not None else ""
    return value or None


def _record_identity(
    record: pymarc.Record, org_code: str | None
) -> tuple[str | None, str | None]:
    """The record's organization (its 003, else org_code) and its 001."""
    return (_control_field(record, "003") or org_code), _control_field(record, "001")


def _urn_base(
    org: str | None, control_number: str | None, run_id: str, index: int
) -> tuple[str, bool]:
    """
    The baseuri to convert a record with, and whether it is stable. The
    stylesheet appends the 001 (or id1 when there's none) and #Work, #Instance
    and so on.

    A record with an organization and an 001 is named by them, the same on
    every load. Any other record is named by this run and its place in the
    file, which is unique but not stable.
    """
    if org and control_number:
        return f"{URN_PREFIX}{quote(org, safe='')}:", True
    load = f"{quote(run_id, safe='')}-{index}"
    if org:
        return f"{URN_PREFIX}{quote(org, safe='')}:{load}:", False
    return f"{URN_PREFIX}{load}:", False


def _convert(record: pymarc.Record, baseuri: str) -> Graph:
    """The record as BIBFRAME, with marc-bibframe's blank-node headings."""
    graph = marcxml_to_graph(
        pymarc.record_to_xml(record, namespace=True), baseuri=baseuri
    )
    replace_dlc_assigner(graph)
    return graph


# --- reading files ------------------------------------------------------------


def _is_marcxml(path: str) -> bool:
    """Whether a file is MARC XML rather than binary MARC, from its content."""
    with open(path, "rb") as fh:
        start = fh.read(1024).lstrip(b"\xef\xbb\xbf \t\r\n")
    return start.startswith(b"<")


def _raw_records(path: str) -> Iterator[bytes]:
    """Each binary record's bytes, split on the record terminator unparsed."""
    with open(path, "rb") as fh:
        buffer = b""
        while chunk := fh.read(_CHUNK):
            buffer += chunk
            *records, buffer = buffer.split(RECORD_TERMINATOR)
            for raw in records:
                if raw := raw.lstrip(TRAILER):
                    yield raw + RECORD_TERMINATOR
        if buffer := buffer.lstrip(TRAILER):
            yield buffer


def _xml_records(path: str) -> Iterator[bytes]:
    """Each MARC XML record's element, serialized, streaming the file."""
    # No entity resolution and no network, as in the Toolbox, so a file can't
    # make the parser read anything but itself.
    events = etree.iterparse(
        path,
        events=("end",),
        tag="{*}record",
        resolve_entities=False,
        no_network=True,
    )
    for _, element in events:
        yield etree.tostring(element, with_tail=False)
        # drop what has been read, so a large file doesn't build up in memory
        element.clear()
        while element.getprevious() is not None:
            del element.getparent()[0]


def _iter_records(
    path: str,
) -> Iterator[tuple[int, pymarc.Record | None, str | None]]:
    """
    (index, record, error) for each record in the file. A record that can't be
    parsed comes back as None with the error, so one bad record fails on its
    own.
    """
    xml = _is_marcxml(path)
    raws = _xml_records(path) if xml else _raw_records(path)
    for index, raw in enumerate(raws):
        try:
            if xml:
                record = pymarc.parse_xml_to_array(io.BytesIO(raw))[0]
            else:
                record = pymarc.Record(data=raw, to_unicode=True)
        except (PymarcException, SAXException, ValueError, IndexError) as error:
            yield index, None, f"{type(error).__name__}: {error}"
            continue
        yield index, record, None


def scan(path: str) -> int:
    """
    Read the whole file once before loading it, and count its records, so a
    file that isn't MARC fails the run before any record is loaded.
    """
    if not os.path.isfile(path):
        raise MarcLoaderError(f"{path} not found")

    count = readable = 0
    try:
        for _, record, _ in _iter_records(path):
            count += 1
            readable += record is not None
    except etree.XMLSyntaxError as error:
        raise MarcLoaderError(f"{path} is not readable MARC XML: {error}") from None

    # A file that isn't MARC at all reads as unparseable "records".
    if readable == 0:
        raise MarcLoaderError(f"{path} has no MARC records")
    return count


# --- loading ------------------------------------------------------------------


def new_report(dry_run: bool) -> dict[str, Any]:
    """An empty load report, so every caller agrees on its shape."""
    return {
        "dry_run": dry_run,
        "processed": 0,
        "created": 0,
        "would_create": 0,
        "replaced": 0,
        "would_replace": 0,
        "skipped": 0,
        "failed": 0,
        "unstable": 0,
        "errors": [],
    }


def _own_entries(resolution: Resolution, kind: Kind) -> list[Any]:
    """The entries for the record's own Works or Instances, not ones it cites."""
    return [e for e in resolution.entries.get(kind, []) if e.role == Role.PRIMARY]


def _matched(resolution: Resolution) -> bool:
    """Whether Blue Core already has the record's Work or Instance."""
    return any(
        resolution.actions.get(str(entry.subject)) != Action.INSERT
        for kind in (Kind.WORK, Kind.INSTANCE)
        for entry in _own_entries(resolution, kind)
    )


def _replaced(resolution: Resolution) -> bool:
    """Whether the save writes over the record's Work or Instance in Blue Core."""
    return any(
        resolution.actions.get(str(entry.subject)) == Action.UPDATE
        for kind in (Kind.WORK, Kind.INSTANCE)
        for entry in _own_entries(resolution, kind)
    )


def _uris(resolution: Resolution, kind: Kind, stored_only: bool) -> str:
    """
    The record's Blue Core URIs of kind. With stored_only, just the ones that
    already exist: a dry run's new URIs are minted afresh by the real save.
    """
    return " ".join(
        sorted(
            str(entry.subject)
            for entry in _own_entries(resolution, kind)
            if not stored_only
            or resolution.actions.get(str(entry.subject)) != Action.INSERT
        )
    )


def _record_uri(graph: Graph, base: str) -> str:
    """
    The URN the record's own Work arrived with, as the stylesheet built it from
    base and the 001. Linked Works and Hubs have fragments of their own.
    """
    return next(
        (
            str(subject)
            for subject in graph.subjects(RDF.type, BF.Work)
            if str(subject).startswith(base) and str(subject).endswith("#Work")
        ),
        "",
    )


def _resolve(
    graph: Graph,
    namespace: str,
    source: str,
    session_maker: sessionmaker,
    replace: bool,
) -> Resolution:
    """
    What saving the graph would do now, as _save would save it. Resolving
    writes nothing.
    """
    return resolve_graph(
        session_maker,
        graph,
        namespace=namespace,
        update_other_resources=False,
        source=source,
        replace=replace,
    )


def _save(
    graph: Graph,
    namespace: str,
    source: str,
    session_maker: sessionmaker,
    replace: bool,
) -> Resolution:
    """
    Save the graph, and return what the save did. update_other_resources=False
    as in load_cbd_files: the Other Resources a record cites are created if
    absent, never re-described by every record that mentions them. replace
    saves the record over the Work and Instance it matches, where a save would
    otherwise keep them.
    """
    bluecore_graph = BluecoreGraph(graph, namespace, source=source)
    bluecore_graph.save(session_maker, update_other_resources=False, replace=replace)
    return bluecore_graph.resolution


@dataclass
class _ReportWriters:
    """Where a load writes its rows: import.csv, and duplicates.csv if asked."""

    imports: csv.DictWriter
    duplicates: csv.DictWriter | None


@contextmanager
def _open_reports(
    run_dir: pathlib.Path, duplicate_report: bool
) -> Iterator[_ReportWriters]:
    """
    Open import.csv, and duplicates.csv when asked for, each as name.csv.partial
    renamed into place at the end, so the Toolbox never serves half of one. A
    load that raises still renames them, with the rows it got to.
    """
    run_dir.mkdir(parents=True, exist_ok=True)
    names = ["import", "duplicates"] if duplicate_report else ["import"]
    with ExitStack() as stack:
        writers = {}
        for name in names:
            partial = run_dir / f"{name}.csv.partial"
            # the stack unwinds in reverse: the file closes, then is renamed
            stack.callback(partial.replace, run_dir / f"{name}.csv")
            fh = stack.enter_context(open(partial, "w", newline=""))
            writers[name] = csv.DictWriter(fh, fieldnames=IMPORT_COLUMNS)
            writers[name].writeheader()
        yield _ReportWriters(writers["import"], writers.get("duplicates"))


def load_records(
    bluecore_db: str,
    path: str,
    *,
    conf: dict[str, Any],
    run_id: str,
    run_dir: pathlib.Path,
) -> dict[str, Any]:
    """
    Load the file's records, one at a time, and return a count of what
    happened. Each record's row goes to import.csv in run_dir, and each record
    found in Blue Core to duplicates.csv, when asked for. A record that fails
    is reported and the load carries on.

    Records load in the file's order, so a record repeated in the file finds
    the copy saved before it, as a reload would. A dry run saves nothing, so
    it reports both copies as would create.

    Each record commits on its own, so a run that is cancelled keeps the
    records it saved. Airflow kills a cancelled task without unwinding it,
    so the rows it got to are left in import.csv.partial.
    """
    dry_run = conf["dry_run"]
    report = new_report(dry_run)

    # Set unconditionally, even to None: a worker reuses its process across
    # tasks, and a previous run's user would otherwise get this run's versions.
    CURRENT_USER_ID.set(conf["user_uid"])

    namespace = os.environ.get("AIRFLOW_VAR_BLUECORE_URL", "https://bcld.info")
    # checked once here, or every record would fail on it
    if not namespace.startswith(("http://", "https://")):
        raise MarcLoaderError(f"AIRFLOW_VAR_BLUECORE_URL isn't a URL: {namespace!r}")
    session_maker = sessionmaker(bind=get_engine(bluecore_db))

    with _open_reports(run_dir, conf["duplicate_report"]) as writers:
        for index, record, error in _iter_records(path):
            report["processed"] += 1
            row = {column: "" for column in IMPORT_COLUMNS} | {"record": index + 1}
            try:
                if record is None:
                    raise MarcLoaderError(f"unreadable record: {error}")
                _load_record(
                    record,
                    index,
                    row,
                    report,
                    writers,
                    conf=conf,
                    run_id=run_id,
                    namespace=namespace,
                    session_maker=session_maker,
                )
            # Converting and saving a record can raise from lxml, pyld,
            # bluecore-models and SQLAlchemy; any of them fails just this
            # record, which is reported, and the run fails at the end.
            except Exception as error:  # noqa: BLE001 -- one bad record shouldn't abort the load
                logger.error(f"record {index + 1} of {path}: {error}")
                report["failed"] += 1
                row["status"] = "failed"
                row["note"] = str(error)
                if len(report["errors"]) < MAX_REPORTED_ERRORS:
                    report["errors"].append(
                        {"record": index + 1, "001": row["001"], "error": str(error)}
                    )
            writers.imports.writerow(row)
            if report["processed"] % PROGRESS_EVERY == 0:
                logger.info(f"{report['processed']:,} records read")

    logger.info(
        f"{'previewed' if dry_run else 'loaded'} {report['processed']:,} records: "
        f"{report['would_create' if dry_run else 'created']:,} new, "
        f"{report['would_replace' if dry_run else 'replaced']:,} replaced, "
        f"{report['skipped']:,} skipped, {report['failed']:,} failed"
    )
    return report


def _load_record(
    record: pymarc.Record,
    index: int,
    row: dict[str, Any],
    report: dict[str, Any],
    writers: _ReportWriters,
    *,
    conf: dict[str, Any],
    run_id: str,
    namespace: str,
    session_maker: sessionmaker,
) -> None:
    """Load one record, filling in its row and the load's counts."""
    org, control_number = _record_identity(record, conf["org_code"])
    row.update(
        {"001": control_number or "", "003": org or "", "title": record.title or ""}
    )

    base, stable = _urn_base(org, control_number, run_id, index)
    source = f"{conf['marc_file']}#{index + 1}"
    replace = conf["duplicate_policy"] == "replace"
    graph = _convert(record, base)
    resolution = _resolve(graph, namespace, source, session_maker, replace)
    notes = []

    # Matching is by derivedFrom only: the record's URN, found by resolving.
    # Matching by identifier (#98's criteria) belongs here, beside it,
    # as a lookup of the graph's identifiers. A record matching more than one
    # resource should fail whatever the policy, as graph-toolbox#46 says, and
    # an identifier match has no URN in common with the record, so replacing
    # on one will need a way to tell the save which resource it replaces.
    if _matched(resolution):
        if writers.duplicates is not None:
            writers.duplicates.writerow(
                row
                | {
                    "status": "matched",
                    "work": _uris(resolution, Kind.WORK, stored_only=True),
                    "instance": _uris(resolution, Kind.INSTANCE, stored_only=True),
                    "source_uri": _record_uri(graph, base),
                    "note": conf["duplicate_policy"],
                }
            )
        if conf["duplicate_policy"] == "skip_report":
            report["skipped"] += 1
            row.update(
                {
                    "status": "would skip" if conf["dry_run"] else "skipped",
                    "work": _uris(resolution, Kind.WORK, stored_only=True),
                    "instance": _uris(resolution, Kind.INSTANCE, stored_only=True),
                    "source_uri": _record_uri(graph, base),
                    "note": "already in Blue Core",
                }
            )
            return
        if replace:
            # the save writes over what it matched, keeping its URIs
            notes.append("already in Blue Core")
        else:
            # create_new: the same record again, under an identity of its own.
            # It keeps its stable flag: the copy is what was asked for.
            base, _ = _urn_base(org, None, run_id, index)
            graph = _convert(record, base)
            resolution = _resolve(graph, namespace, source, session_maker, replace)
            notes.append("already in Blue Core; a new copy")

    if not stable:
        report["unstable"] += 1
        notes.append("no stable identity (003 and 001): a reload makes another copy")

    if not conf["dry_run"]:
        resolution = _save(graph, namespace, source, session_maker, replace)
    # what the save did, or would do: a replace of a record matching nothing
    # creates it
    key, label = {
        (True, True): ("would_replace", "would replace"),
        (True, False): ("would_create", "would create"),
        (False, True): ("replaced", "replaced"),
        (False, False): ("created", "created"),
    }[(conf["dry_run"], _replaced(resolution))]
    report[key] += 1

    row.update(
        {
            "status": label,
            "work": _uris(resolution, Kind.WORK, stored_only=conf["dry_run"]),
            "instance": _uris(resolution, Kind.INSTANCE, stored_only=conf["dry_run"]),
            "source_uri": _record_uri(graph, base),
            "note": "; ".join(notes),
        }
    )


# --- reporting ----------------------------------------------------------------


def summarize(report: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """The headline counts and detail tables for write_report."""
    dry_run = report["dry_run"]
    summary = {
        "Mode": "dry run -- nothing was written" if dry_run else "applied",
        "Records read": report["processed"],
        ("Records that would be created" if dry_run else "Records created"): report[
            "would_create" if dry_run else "created"
        ],
        ("Records that would be replaced" if dry_run else "Records replaced"): report[
            "would_replace" if dry_run else "replaced"
        ],
        ("Records that would be skipped" if dry_run else "Records skipped"): report[
            "skipped"
        ],
        "Records without a stable identity": report["unstable"],
        "Records failed": report["failed"],
    }
    return summary, {"Errors": report["errors"]}
