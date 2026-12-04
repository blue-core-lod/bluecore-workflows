import json
import logging
import pathlib
import shutil
import stat
import uuid
from datetime import date, datetime, timedelta
from time import time
from typing import TypedDict
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import httpx
from bluecore_models.models.activity_streams_cursor import ActivityStreamsCursor
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from ils_middleware.tasks.bfdb.schema.schema_feed import ActivityStreamsFeed
from ils_middleware.tasks.bluecore import get_engine

BFDB_CURSOR_PREFIX = "bfdb_"
BFDB_DOWNLOAD_DIR = "/opt/airflow/uploads/bfdb"
BFDB_DOWNLOAD_RETENTION = timedelta(days=7)
BFDB_TIMEZONE = ZoneInfo("America/New_York")
STALE_PAGE_LIMIT = 2
RETRY_ATTEMPTS = 3
logger = logging.getLogger(__name__)

FEED_FILE_SUFFIXES = {
    "hubs": "hub",
    "works": "work",
    "instances": "instance",
}

ACTIVITY_STREAM_FEEDS = [
    {
        "feed_name": "works",
        "feed_url": "https://id.loc.gov/resources/works/activitystreams/feed/1",
    },
    {
        "feed_name": "instances",
        "feed_url": "https://id.loc.gov/resources/instances/activitystreams/feed/1",
    },
    {
        "feed_name": "hubs",
        "feed_url": "https://id.loc.gov/resources/hubs/activitystreams/feed/1",
    },
]


class FeedDownload(TypedDict):
    files: list[str]
    cursor_name: str
    cursor: str


def create_activity_stream_run() -> str:
    run_id = str(uuid.uuid4())
    return run_id


def feed_run_path(airflow_path: str, run_id: str) -> pathlib.Path:
    return pathlib.Path(airflow_path) / run_id


def prune_expired_downloads(
    current_run_id: str, airflow_path: str = BFDB_DOWNLOAD_DIR
) -> None:
    """Remove old BFDB run directories before starting a new download."""
    root = pathlib.Path(airflow_path)
    cutoff = time() - BFDB_DOWNLOAD_RETENTION.total_seconds()
    try:
        if not stat.S_ISDIR(root.lstat().st_mode):
            return
        entries = list(root.iterdir())
    except FileNotFoundError:
        return
    except OSError as error:
        logger.warning("Could not inspect BFDB download directory %s: %s", root, error)
        return

    for entry in entries:
        if entry.name == current_run_id:
            continue
        try:
            run_id = uuid.UUID(entry.name)
        except ValueError:
            continue
        if run_id.version != 4 or str(run_id) != entry.name:
            continue

        try:
            metadata = entry.lstat()
            if stat.S_ISDIR(metadata.st_mode) and metadata.st_mtime < cutoff:
                shutil.rmtree(entry)
                logger.info("Removed expired BFDB run directory %s", entry)
        except FileNotFoundError:
            continue
        except OSError as error:
            logger.warning("Could not remove expired BFDB run %s: %s", entry, error)


def combine_downloads(feed_downloads: list[list[str]]) -> list[str]:
    """Combine feed types per LC ID, reusing completed output on retries."""
    grouped: dict[tuple[pathlib.Path, str], list[pathlib.Path]] = {}
    for downloads in feed_downloads:
        for file_path in downloads:
            path = pathlib.Path(file_path)
            grouped.setdefault((path.parent, path.stem), []).append(path)

    collected: list[str] = []
    for (parent, lc_id), paths in grouped.items():
        combined_path = parent / f"{lc_id}.json"
        if combined_path.is_file() and any(not path.exists() for path in paths):
            # Output is published atomically before any source is removed.
            for path in paths:
                if path != combined_path:
                    path.unlink(missing_ok=True)
            collected.append(str(combined_path))
            continue
        if len(paths) == 1:
            collected.append(str(_ensure_json_suffix(paths[0])))
            continue
        collected.append(str(_combine_json_arrays(parent, lc_id, paths)))
    return collected


def _ensure_json_suffix(path: pathlib.Path) -> pathlib.Path:
    """
    Rename feed-suffixed downloads (.work/.instance/.hub) to .json so that
    load_files recognizes them as JSON-LD instead of silently skipping them.
    """
    if path.suffix == ".json":
        return path
    json_path = path.with_suffix(".json")
    path.replace(json_path)
    return json_path


def _combine_json_arrays(
    parent: pathlib.Path, lc_id: str, paths: list[pathlib.Path]
) -> pathlib.Path:
    combined: list[object] = []
    for path in paths:
        document = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(document, list):
            raise TypeError(f"{path} does not contain a JSON array")
        combined.extend(document)

    combined_path = parent / f"{lc_id}.json"
    staged_path = parent / f".{lc_id}.json.tmp"
    staged_path.write_text(json.dumps(combined), encoding="utf-8")
    staged_path.replace(combined_path)
    for path in paths:
        path.unlink()
    return combined_path


def current_run_date() -> str:
    return str(datetime.now(BFDB_TIMEZONE).date() - timedelta(days=1))


def cursor_name_for(feed_name: str) -> str:
    return f"{BFDB_CURSOR_PREFIX}{feed_name}"


def get_last_cursor(bluecore_db: str, cursor_name: str) -> str:
    """Return the most recent cursor recorded for the given cursor name."""
    engine = get_engine(bluecore_db)
    session_maker = sessionmaker(bind=engine)
    with session_maker() as session:
        stmt = select(func.max(ActivityStreamsCursor.cursor)).where(
            ActivityStreamsCursor.cursor_name == cursor_name
        )
        result = session.execute(stmt)
        return result.scalar() or ""


@retry(
    retry=retry_if_exception_type(OperationalError),
    stop=stop_after_attempt(RETRY_ATTEMPTS),
    wait=wait_exponential(multiplier=1, min=1, max=4),
    reraise=True,
)
def save_cursors(bluecore_db: str, cursors: list[tuple[str, str]]) -> None:
    """Commit YYYY-MM-DD cursor proposals together, advancing stored dates only."""
    if not cursors:
        return
    with get_engine(bluecore_db).begin() as connection:
        # Concurrent attempts acquire cursor row locks in the same order.
        for cursor_name, cursor in sorted(cursors):
            stmt = insert(ActivityStreamsCursor).values(
                cursor_name=cursor_name, cursor=cursor
            )
            connection.execute(
                stmt.on_conflict_do_update(
                    index_elements=["cursor_name"],
                    set_={"cursor": stmt.excluded.cursor},
                    where=stmt.excluded.cursor > ActivityStreamsCursor.cursor,
                )
            )


def process_activity_stream_feed(
    bluecore_db: str,
    url: str,
    feed_name: str,
    current_date: str,
    run_id: str | None = None,
    airflow_path: str = BFDB_DOWNLOAD_DIR,
) -> FeedDownload:
    """Download new objects and return a cursor proposal without saving it."""
    run_id = run_id or create_activity_stream_run()
    cursor_name = cursor_name_for(feed_name)
    cursor = get_last_cursor(bluecore_db, cursor_name)
    downloaded, newest_published = ingest_activity_stream_feed(
        url, run_id, feed_name, cursor, current_date, airflow_path
    )
    return {
        "files": downloaded,
        "cursor_name": cursor_name,
        "cursor": max(cursor, newest_published),
    }


def commit_feed_cursors(
    bluecore_db: str,
    feed_downloads: list[FeedDownload],
    batch_errors: list[list[str]],
) -> None:
    """Advance cursors only after every downloaded file has loaded."""
    errors = [name for batch in batch_errors for name in batch]
    if errors:
        raise ValueError(
            f"Load errors; keeping downloads and cursors unchanged: {errors}"
        )
    save_cursors(
        bluecore_db, [(feed["cursor_name"], feed["cursor"]) for feed in feed_downloads]
    )


def ingest_activity_stream_feed(
    url: str,
    run_id: str,
    feed_name: str,
    cursor: str,
    current_date: str,
    airflow_path: str = BFDB_DOWNLOAD_DIR,
) -> tuple[list[str], str]:
    """Download objects published after the cursor through the run date."""
    if not cursor:
        raise ValueError(
            f"No cursor found for {cursor_name_for(feed_name)}; "
            "seed activity_streams_cursor before running this feed"
        )

    run_path = feed_run_path(airflow_path, run_id)
    used_file_names: set[str] = set()
    download_object_ids: list[str] = []
    newest_published: str | None = None
    next_url: str | None = url
    visited_urls: set[str] = set()
    cursor_date = date.fromisoformat(cursor)
    window_end = date.fromisoformat(current_date)
    stale_pages = 0

    while next_url and next_url not in visited_urls:
        visited_urls.add(next_url)
        feed = _fetch_feed(next_url)
        eligible_dates: list[date] = []

        for item in feed.orderedItems:
            if item.published is None:
                raise ValueError(
                    f"BFDB item {item.id or item.object.id} has no published date"
                )
            published_date = date.fromisoformat(item.published[:10])
            if published_date > window_end:
                continue
            eligible_dates.append(published_date)
            if published_date <= cursor_date:
                continue
            if item.object.id in download_object_ids:
                continue
            if item.type != "Add":
                continue
            download_object_ids.append(item.object.id)
            published = str(published_date)
            if newest_published is None or published > newest_published:
                newest_published = published

        if eligible_dates and max(eligible_dates) <= cursor_date:
            stale_pages += 1
        else:
            stale_pages = 0
        if stale_pages >= STALE_PAGE_LIMIT:
            break
        next_url = feed.next

    download_paths: list[str] = []
    if download_object_ids:
        run_path.mkdir(parents=True, exist_ok=True)
    for object_id in download_object_ids:
        file_path = _download_feed_item(object_id, feed_name, run_path, used_file_names)
        download_paths.append(str(file_path))

    return download_paths, newest_published or ""


def _translate_url(url: str, format: str = "json") -> str:
    return url.replace("http://", "https://") + "." + format


@retry(
    retry=retry_if_exception_type(httpx.HTTPError),
    stop=stop_after_attempt(RETRY_ATTEMPTS),
    wait=wait_exponential(multiplier=1, min=1, max=4),
    reraise=True,
)
def _fetch_feed(url: str) -> ActivityStreamsFeed:
    response = httpx.get(_translate_url(url))
    response.raise_for_status()
    return ActivityStreamsFeed.model_validate(response.json())


@retry(
    retry=retry_if_exception_type(httpx.HTTPError),
    stop=stop_after_attempt(RETRY_ATTEMPTS),
    wait=wait_exponential(multiplier=1, min=1, max=4),
    reraise=True,
)
def _download_feed_item(
    url: str, feed_name: str, run_path: pathlib.Path, used_file_names: set[str]
) -> pathlib.Path:
    response = httpx.get(_translate_url(url, "bibframe.json"))
    response.raise_for_status()
    file_path = run_path / _local_file_name(
        url, FEED_FILE_SUFFIXES[feed_name], used_file_names
    )
    file_path.write_bytes(response.content)
    return file_path


def _local_file_name(url: str, suffix: str, used_file_names: set[str]) -> str:
    parsed_path = pathlib.PurePosixPath(urlparse(url).path)
    stem = pathlib.PurePosixPath(parsed_path.name or str(uuid.uuid4())).stem
    file_name = f"{stem}.{suffix}"

    if file_name not in used_file_names:
        used_file_names.add(file_name)
        return file_name

    index = 2
    while f"{stem}-{index}.{suffix}" in used_file_names:
        index += 1
    unique_file_name = f"{stem}-{index}.{suffix}"
    used_file_names.add(unique_file_name)
    return unique_file_name
