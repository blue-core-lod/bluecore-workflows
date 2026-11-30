"""
Load a file of MARC records into Blue Core, one record at a time.

This is the work behind the marc_loader DAG, which the Graph Toolbox starts
(https://github.com/blue-core-lod/graph-toolbox/issues/46). Each record is
converted to BIBFRAME with marc-bibframe and saved with a bluecore-models
SavePlan. The plan is resolved first, read-only, which is how a dry run knows
what a save would do and how a record that is already in Blue Core is found.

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
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote
from xml.sax import SAXException

import pymarc
from bluecore_models.bluecore_graph import (
    Action,
    Ingest,
    Kind,
    Resolution,
    Role,
    SavePlan,
)
from bluecore_models.utils.db import CURRENT_USER_ID
from bluecore_models.utils.marc import replace_dlc_assigner
from lxml import etree
from marc_bibframe import marcxml_to_graph
from pymarc.exceptions import PymarcException
from rdflib import RDF, Graph, Namespace
from sqlalchemy.orm import sessionmaker

from ils_middleware.tasks.bluecore import get_engine

logger = logging.getLogger(__name__)

URN_PREFIX = "urn:x-marc-bibframe:"
BF = Namespace("http://id.loc.gov/ontologies/bibframe/")

# The Toolbox batches records in thousands (graph-toolbox#46), and a batch is
# what one mapped task loads.
MAX_BATCH_SIZE = 1000

# What to do with a record whose Work or Instance is already in Blue Core.
SUPPORTED_POLICIES = frozenset({"skip_report", "create_new"})
UNSUPPORTED_POLICIES = frozenset({"replace", "export_only"})

# Most errors a batch hands back through XCom. Every one is in import.csv.
MAX_REPORTED_ERRORS = 100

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
# What some exports leave after the last binary record: spaces, line ends and
# a DOS end-of-file ^Z. The Toolbox accepts an upload ending with them.
TRAILER = b" \t\r\n\x1a"
_CHUNK = 1024 * 1024


class MarcLoaderError(ValueError):
    """A run that can't start: bad options, or a file that isn't MARC."""


def check_conf(conf: dict[str, Any]) -> dict[str, Any]:
    """
    The run's options with their defaults, or MarcLoaderError for a run that
    can't do what it asks. Checked before any record is read, so a bad option
    fails the run rather than part of it.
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

    batch_size = conf.get("batch_size")
    batch_size = MAX_BATCH_SIZE if batch_size is None else int(batch_size)
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise MarcLoaderError(
            f"batch_size must be between 1 and {MAX_BATCH_SIZE}, got {batch_size}"
        )

    return {
        "marc_file": marc_file,
        "org_code": (conf.get("org_code") or "").strip() or None,
        "duplicate_policy": policy,
        "duplicate_report": bool(conf.get("duplicate_report", False)),
        "dry_run": bool(conf.get("dry_run", True)),
        "batch_size": batch_size,
        "user_uid": conf.get("user_uid"),
    }


# --- identity -----------------------------------------------------------------


def _control_field(record: pymarc.Record, tag: str) -> str | None:
    field = record.get(tag)
    value = (field.data or "").strip() if field is not None else ""
    return value or None


def record_identity(
    record: pymarc.Record, org_code: str | None
) -> tuple[str | None, str | None]:
    """The record's organization (its 003, else org_code) and its 001."""
    return (_control_field(record, "003") or org_code), _control_field(record, "001")


def urn_base(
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


def convert(record: pymarc.Record, baseuri: str) -> Graph:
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
                if raw.strip(TRAILER):
                    yield raw + RECORD_TERMINATOR
        if buffer.strip(TRAILER):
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


def iter_records(
    path: str, start: int = 0, stop: int | None = None
) -> Iterator[tuple[int, pymarc.Record | None, str | None]]:
    """
    (index, record, error) for each record from start up to stop. A record
    that can't be parsed comes back as None with the error, so one bad record
    fails on its own. Records before start are skipped without parsing them.
    """
    xml = _is_marcxml(path)
    raws = _xml_records(path) if xml else _raw_records(path)
    for index, raw in enumerate(raws):
        if index < start:
            continue
        if stop is not None and index >= stop:
            break
        try:
            if xml:
                record = pymarc.parse_xml_to_array(io.BytesIO(raw))[0]
            else:
                record = pymarc.Record(data=raw, to_unicode=True)
        except (PymarcException, SAXException, ValueError, IndexError) as error:
            yield index, None, f"{type(error).__name__}: {error}"
            continue
        yield index, record, None


def scan(path: str, org_code: str | None, batch_size: int) -> dict[str, Any]:
    """
    Read the whole file once before loading it: count its records, split them
    into batches, and find records that share an organization and 001.

    Only the first of those can load. Two of them in different batches would
    both find nothing in Blue Core and both insert, so each later copy is
    failed in its batch, naming the record it repeats. A batch's duplicates map
    a record's index to the first copy's, with string keys as they come back
    from XCom.
    """
    if not os.path.isfile(path):
        raise MarcLoaderError(f"{path} not found")

    count = readable = 0
    first: dict[tuple[str, str], int] = {}
    duplicates: dict[int, int] = {}
    try:
        for index, record, _ in iter_records(path):
            count += 1
            if record is None:
                continue
            readable += 1
            org, control_number = record_identity(record, org_code)
            if org and control_number:
                seen = first.setdefault((org, control_number), index)
                if seen != index:
                    duplicates[index] = seen
    except etree.XMLSyntaxError as error:
        raise MarcLoaderError(f"{path} is not readable MARC XML: {error}") from None

    # A file that isn't MARC at all reads as unparseable "records".
    if readable == 0:
        raise MarcLoaderError(f"{path} has no MARC records")

    batches = []
    for start in range(0, count, batch_size):
        stop = min(start + batch_size, count)
        # Each batch gets the repeats in its own range: the key is the index of
        # a repeat, which the batch fails, and the value the index of the
        # record it repeats, which the error names. The keys are strings
        # because a batch goes through XCom as JSON, where they would become
        # strings anyway, so the batch looks them up with str(index).
        batches.append(
            {
                "start": start,
                "stop": stop,
                "duplicates": {
                    str(index): seen
                    for index, seen in duplicates.items()
                    if start <= index < stop
                },
            }
        )
    logger.info(
        f"{count:,} records in {len(batches):,} batches, "
        f"{len(duplicates):,} repeated in the file"
    )
    return {"count": count, "batches": batches}


# --- loading ------------------------------------------------------------------


def new_report(dry_run: bool) -> dict[str, Any]:
    """An empty batch report, so every caller agrees on its shape."""
    return {
        "dry_run": dry_run,
        "processed": 0,
        "created": 0,
        "would_create": 0,
        "skipped": 0,
        "failed": 0,
        "unstable": 0,
        "errors": [],
    }


def _own(resolution: Resolution, kind: Kind) -> list[Any]:
    """The entries for the record's own Works or Instances, not ones it cites."""
    return [e for e in resolution.entries.get(kind, []) if e.role == Role.PRIMARY]


def _matched(resolution: Resolution) -> bool:
    """Whether Blue Core already has the record's Work or Instance."""
    return any(
        resolution.actions.get(str(entry.subject)) != Action.INSERT
        for kind in (Kind.WORK, Kind.INSTANCE)
        for entry in _own(resolution, kind)
    )


def _uris(resolution: Resolution, kind: Kind, stored_only: bool) -> str:
    """
    The record's Blue Core URIs of kind. With stored_only, just the ones that
    already exist: a dry run's new URIs are minted afresh by the real save.
    """
    return " ".join(
        sorted(
            str(entry.subject)
            for entry in _own(resolution, kind)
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


def _plan(graph: Graph, namespace: Namespace, source: str) -> SavePlan:
    # update_others=False as in load_cbd_files: the Other Resources a record
    # cites are created if absent, never re-described by every record that
    # mentions them.
    return SavePlan.from_graph(
        graph, namespace=namespace, mode=Ingest(update_others=False), source=source
    )


def _resolve(plan: SavePlan, session_maker: sessionmaker) -> Resolution:
    """What saving the plan would do now. Resolving reads and writes nothing."""
    with session_maker() as session:
        try:
            return plan.resolve(session)
        finally:
            session.rollback()


@dataclass
class _Parts:
    """Where a batch writes its rows of import.csv and duplicates.csv."""

    imports: csv.DictWriter
    duplicates: csv.DictWriter


def load_records(
    bluecore_db: str,
    path: str,
    batch: dict[str, Any],
    conf: dict[str, Any],
    run_id: str,
    part_dir: pathlib.Path,
    map_index: int,
) -> dict[str, Any]:
    """
    Load the batch's records, one at a time, and return a count of what
    happened. Each record's row goes to this batch's part of import.csv, and
    each record found in Blue Core to its part of duplicates.csv, which the
    report keeps only when asked for. A record that fails is reported and the
    batch carries on.

    Each record commits on its own, so a run that is cancelled or dies keeps
    the records it saved, and its report says which they were.
    """
    dry_run = conf["dry_run"]
    report = new_report(dry_run)

    # Set unconditionally, even to None: a worker reuses its process across
    # tasks, and a previous run's user would otherwise get this run's versions.
    CURRENT_USER_ID.set(conf["user_uid"])

    bc_url = os.environ.get("AIRFLOW_VAR_BLUECORE_URL", "https://bcld.info")
    namespace = Namespace(bc_url if bc_url.endswith("/") else f"{bc_url}/")
    session_maker = sessionmaker(bind=get_engine(bluecore_db))
    duplicates = batch.get("duplicates") or {}

    part_dir.mkdir(parents=True, exist_ok=True)
    # "w", so a retried batch replaces its rows rather than repeating them
    with (
        open(part_dir / f"import-{map_index:05d}.csv", "w", newline="") as imports,
        open(part_dir / f"duplicates-{map_index:05d}.csv", "w", newline="") as matches,
    ):
        parts = _Parts(
            csv.DictWriter(imports, fieldnames=IMPORT_COLUMNS),
            csv.DictWriter(matches, fieldnames=IMPORT_COLUMNS),
        )
        for index, record, error in iter_records(path, batch["start"], batch["stop"]):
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
                    parts,
                    conf=conf,
                    run_id=run_id,
                    repeats=duplicates.get(str(index)),
                    namespace=namespace,
                    session_maker=session_maker,
                )
            # Converting and saving a record can raise from lxml, pyld,
            # bluecore-models and SQLAlchemy; any of them fails just this
            # record, which is reported, and the run fails at the end.
            except Exception as error:  # noqa: BLE001 -- one bad record shouldn't abort the batch
                logger.error(f"record {index + 1} of {path}: {error}")
                report["failed"] += 1
                row["status"] = "failed"
                row["note"] = str(error)
                if len(report["errors"]) < MAX_REPORTED_ERRORS:
                    report["errors"].append(
                        {"record": index + 1, "001": row["001"], "error": str(error)}
                    )
            parts.imports.writerow(row)

    logger.info(
        f"{'previewed' if dry_run else 'loaded'} {report['processed']:,} records: "
        f"{report['would_create' if dry_run else 'created']:,} new, "
        f"{report['skipped']:,} skipped, {report['failed']:,} failed"
    )
    return report


def _load_record(
    record: pymarc.Record,
    index: int,
    row: dict[str, Any],
    report: dict[str, Any],
    parts: _Parts,
    *,
    conf: dict[str, Any],
    run_id: str,
    repeats: int | None,
    namespace: Namespace,
    session_maker: sessionmaker,
) -> None:
    """Load one record, filling in its row and the batch's counts."""
    org, control_number = record_identity(record, conf["org_code"])
    row.update(
        {"001": control_number or "", "003": org or "", "title": record.title or ""}
    )

    if repeats is not None:
        raise MarcLoaderError(f"same 003 and 001 as record {repeats + 1} in this file")

    base, stable = urn_base(org, control_number, run_id, index)
    source = f"{conf['marc_file']}#{index + 1}"
    graph = convert(record, base)
    plan = _plan(graph, namespace, source)
    resolution = _resolve(plan, session_maker)
    notes = []

    # Matching is by derivedFrom only: the record's URN, found by resolving.
    # Matching by identifier (ISBN, ISSN, LCCN: #98) belongs here, beside it,
    # as a lookup of the graph's identifiers. A record matching more than one
    # resource should fail whatever the policy, as graph-toolbox#46 says, and
    # an identifier match has no URN in common with the record, so replace
    # will need bluecore-models to save onto the matched resource.
    if _matched(resolution):
        parts.duplicates.writerow(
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
        # create_new: the same record again, under an identity of its own. It
        # keeps its stable flag: the copy is what was asked for.
        base, _ = urn_base(None, None, run_id, index)
        graph = convert(record, base)
        plan = _plan(graph, namespace, source)
        resolution = _resolve(plan, session_maker)
        notes.append("already in Blue Core; loaded as a new copy")

    if not stable:
        report["unstable"] += 1
        notes.append("no stable identity (003 and 001): a reload makes another copy")

    if conf["dry_run"]:
        report["would_create"] += 1
        status = "would create"
    else:
        resolution = plan.apply(session_maker)
        report["created"] += 1
        status = "created"

    row.update(
        {
            "status": status,
            "work": _uris(resolution, Kind.WORK, stored_only=conf["dry_run"]),
            "instance": _uris(resolution, Kind.INSTANCE, stored_only=conf["dry_run"]),
            "source_uri": _record_uri(graph, base),
            "note": "; ".join(notes),
        }
    )


# --- reporting ----------------------------------------------------------------


def parts_dir(run_dir: pathlib.Path) -> pathlib.Path:
    """
    Where the batches write their parts of the reports. The parts are kept:
    when a batch is cleared and run again in the Airflow UI, it rewrites its
    own part, and the report is joined again from all of them.
    """
    return run_dir / "parts"


def merge_parts(run_dir: pathlib.Path, name: str) -> pathlib.Path:
    """
    Join the batches' parts of name.csv into one file with a header, in record
    order (parts are numbered by batch, and batches follow the file). The file
    is replaced whole, so the Toolbox never serves half of one.
    """
    path = run_dir / f"{name}.csv"
    partial = run_dir / f"{name}.csv.partial"
    with open(partial, "w", newline="") as out:
        csv.writer(out).writerow(IMPORT_COLUMNS)
        for part in sorted(parts_dir(run_dir).glob(f"{name}-*.csv")):
            with open(part, newline="") as fh:
                out.write(fh.read())
    partial.replace(path)
    return path


def merge_reports(
    reports: Sequence[dict[str, Any] | None], dry_run: bool
) -> dict[str, Any]:
    """
    Combine the batches' reports. dry_run comes from the run's options, not
    the reports, which there may be none of when every batch died.
    """
    merged = new_report(dry_run)
    for report in filter(None, reports):
        for key, value in report.items():
            if key == "errors":
                merged["errors"].extend(value)
            elif key != "dry_run":
                merged[key] += value
    return merged


def summarize(report: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """The headline counts and detail tables for write_report."""
    dry_run = report["dry_run"]
    summary = {
        "Mode": "dry run -- nothing was written" if dry_run else "applied",
        "Records read": report["processed"],
        ("Records that would be created" if dry_run else "Records created"): report[
            "would_create" if dry_run else "created"
        ],
        ("Records that would be skipped" if dry_run else "Records skipped"): report[
            "skipped"
        ],
        "Records without a stable identity": report["unstable"],
        "Records failed": report["failed"],
    }
    return summary, {"Errors": report["errors"]}
