import json
import os
import uuid
from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

from ils_middleware.tasks import bfdb_activity_streams
from ils_middleware.tasks.bfdb.schema.schema_feed import FeedItem


class MockHTTPXResponse:
    def __init__(self, payload=None, content: bytes = b""):
        self.payload = payload
        self.content = content

    def json(self):
        return self.payload

    def raise_for_status(self):
        return


CREATE_CURSOR_TABLE = (
    "CREATE TABLE activity_streams_cursor ("
    "cursor_name VARCHAR(25), "
    '"cursor" VARCHAR(10), '
    "PRIMARY KEY (cursor_name))"
)


def create_test_engine(db_url: str):
    return create_engine(db_url)


def _feed_payload(
    feed_url: str, items: list[tuple[str, str]], next_url: str | None = None
) -> dict:
    return {
        "id": feed_url,
        "type": "OrderedCollectionPage",
        "partOf": feed_url.rsplit("/", 1)[0],
        "next": next_url,
        "orderedItems": [
            {
                "type": "Add",
                "object": {"id": object_url, "type": ["Object"]},
                "published": published,
            }
            for object_url, published in items
        ],
    }


def _feed_request_url(url: str) -> str:
    return url.removesuffix(".json").replace("http://", "https://", 1) + ".json"


def _object_request_url(url: str) -> str:
    return _feed_request_url(url).removesuffix(".json") + ".bibframe.json"


def _bibframe_document(url: str, resource_class: str = "Work") -> bytes:
    return json.dumps(
        [
            {
                "@id": url.removesuffix(".json").replace("https://", "http://", 1),
                "@type": f"http://id.loc.gov/ontologies/bibframe/{resource_class}",
            }
        ]
    ).encode()


def test_ingest_activity_stream_feed_downloads_item_objects(mocker, tmp_path):
    run_uuid = uuid.UUID("11111111-1111-1111-1111-111111111111")
    run_id = str(run_uuid)
    feed_url = "https://id.loc.gov/resources/works/activitystreams/feed/1.json"
    object_url = "https://id.loc.gov/resources/works/123456.json"

    feed_payload = _feed_payload(feed_url, [(object_url, "2026-09-11T00:00:00Z")])

    def mock_get(url: str):
        if url == _feed_request_url(feed_url):
            return MockHTTPXResponse(payload=feed_payload)
        if url == _object_request_url(object_url):
            return MockHTTPXResponse(content=_bibframe_document(object_url))
        raise AssertionError(f"Unexpected URL {url}")

    mocker.patch.object(bfdb_activity_streams.uuid, "uuid4", return_value=run_uuid)
    mocker.patch.object(bfdb_activity_streams.httpx, "get", side_effect=mock_get)

    assert bfdb_activity_streams.create_activity_stream_run() == run_id
    assert not (tmp_path / run_id).exists()

    downloaded_files, newest_published = (
        bfdb_activity_streams.ingest_activity_stream_feed(
            feed_url,
            run_id,
            "works",
            cursor="2026-09-10",
            current_date="2026-09-14",
            airflow_path=str(tmp_path),
        )
    )

    run_path = tmp_path / run_id
    assert downloaded_files == [str(run_path / "123456.work")]
    assert newest_published == "2026-09-11"
    assert (run_path / "123456.work").read_bytes() == _bibframe_document(object_url)


def test_ingest_activity_stream_feed_requires_published_date(mocker, tmp_path):
    feed_url = "https://id.loc.gov/resources/works/activitystreams/feed/1"
    object_url = "https://id.loc.gov/resources/works/123456"
    payload = _feed_payload(feed_url, [(object_url, "2026-09-11T00:00:00Z")])
    del payload["orderedItems"][0]["published"]
    mocker.patch.object(
        bfdb_activity_streams.httpx,
        "get",
        return_value=MockHTTPXResponse(payload=payload),
    )

    with pytest.raises(ValueError, match="has no published date"):
        bfdb_activity_streams.ingest_activity_stream_feed(
            feed_url, "run", "works", "2026-09-10", "2026-09-14", str(tmp_path)
        )


def test_ingest_rejects_non_lc_feed_before_requesting_it(mocker, tmp_path):
    get = mocker.patch.object(bfdb_activity_streams.httpx, "get")
    with pytest.raises(ValueError, match="Unexpected LC activity stream URL"):
        bfdb_activity_streams.ingest_activity_stream_feed(
            "https://example.test/resources/works/activitystreams/feed/1",
            "run",
            "works",
            "2026-09-10",
            "2026-09-14",
            str(tmp_path),
        )
    get.assert_not_called()


@pytest.mark.parametrize(
    ("field", "value", "error"),
    [
        ("type", "OrderedCollection", "Expected an OrderedCollectionPage"),
        (
            "id",
            "http://id.loc.gov/resources/works/activitystreams/feed/2",
            "Unexpected LC",
        ),
        (
            "partOf",
            "http://id.loc.gov/resources/hubs/activitystreams/feed",
            "Unexpected LC",
        ),
        (
            "next",
            "https://example.test/resources/works/activitystreams/feed/2",
            "Unexpected LC",
        ),
        (
            "next",
            "http://id.loc.gov/resources/works/activitystreams/feed/1.json",
            "Repeated LC",
        ),
    ],
)
def test_ingest_rejects_invalid_lc_pages(mocker, tmp_path, field, value, error):
    url = "https://id.loc.gov/resources/works/activitystreams/feed/1"
    payload = _feed_payload(url, [])
    payload[field] = value
    get = mocker.patch.object(
        bfdb_activity_streams.httpx, "get", return_value=MockHTTPXResponse(payload)
    )

    with pytest.raises(ValueError, match=error):
        bfdb_activity_streams.ingest_activity_stream_feed(
            url, "run", "works", "2026-09-10", "2026-09-14", str(tmp_path)
        )

    get.assert_called_once_with(url + ".json")


def test_ingest_activity_stream_feed_defaults_to_shared_uploads(mocker):
    feed_url = "https://id.loc.gov/resources/works/activitystreams/feed/1"
    object_url = "https://id.loc.gov/resources/works/123456"
    feed_payload = _feed_payload(feed_url, [(object_url, "2026-09-11T00:00:00Z")])
    mocker.patch.object(
        bfdb_activity_streams.httpx,
        "get",
        return_value=MockHTTPXResponse(payload=feed_payload),
    )
    mocker.patch.object(Path, "mkdir")
    mocker.patch.object(
        bfdb_activity_streams,
        "_download_feed_item",
        side_effect=lambda url, feed_name, run_path, used: run_path / "123456.work",
    )

    files, _ = bfdb_activity_streams.ingest_activity_stream_feed(
        feed_url, "run", "works", "2026-09-10", "2026-09-14"
    )

    assert files == ["/opt/airflow/uploads/bfdb/run/123456.work"]


def test_prune_expired_downloads_only_removes_old_bfdb_runs(tmp_path, mocker):
    uploads = tmp_path / "uploads"
    root = uploads / "bfdb"
    root.mkdir(parents=True)
    expired, recent, active, link = (
        root / str(uuid.UUID(int=number, version=4)) for number in range(1, 5)
    )
    unrelated = uploads / expired.name
    non_run = root / "notes"
    for directory in (expired, recent, active, unrelated, non_run):
        directory.mkdir()
        (directory / "record.json").touch()
    link.symlink_to(unrelated, target_is_directory=True)

    now = 2_000_000
    mocker.patch.object(bfdb_activity_streams, "time", return_value=now)
    for directory in (expired, active, unrelated, non_run):
        old_mtime = now - 8 * 86_400
        os.utime(directory, (old_mtime, old_mtime))
    recent_mtime = now - 6 * 86_400
    os.utime(recent, (recent_mtime, recent_mtime))

    bfdb_activity_streams.prune_expired_downloads(active.name, str(root))

    assert not expired.exists()
    assert all(
        (directory / "record.json").is_file()
        for directory in (recent, active, unrelated, non_run)
    )
    assert link.is_symlink()


def test_prune_expired_downloads_skips_a_symlinked_root(tmp_path, mocker):
    uploads = tmp_path / "uploads"
    run_directory = uploads / str(uuid.UUID(int=1, version=4))
    run_directory.mkdir(parents=True)
    bfdb_root = tmp_path / "bfdb"
    bfdb_root.symlink_to(uploads, target_is_directory=True)
    os.utime(run_directory, (0, 0))
    mocker.patch.object(bfdb_activity_streams, "time", return_value=2_000_000)

    bfdb_activity_streams.prune_expired_downloads("current", str(bfdb_root))

    assert run_directory.is_dir()


def test_fetch_feed_retries_transient_http_errors(mocker):
    url = "https://id.loc.gov/resources/works/activitystreams/feed/1"
    response = MockHTTPXResponse(payload=_feed_payload(url, []))
    get = mocker.patch.object(
        bfdb_activity_streams.httpx,
        "get",
        side_effect=[httpx.ConnectError("temporary"), response],
    )
    mocker.patch.object(
        bfdb_activity_streams, "wait_exponential", return_value=lambda _: 0
    )

    feed = bfdb_activity_streams._fetch_feed(
        "/resources/works/activitystreams/feed/1",
        "/resources/works/activitystreams/feed",
    )

    assert feed.id == url
    assert get.call_count == 2


def test_download_feed_item_retries_transient_http_errors(mocker, tmp_path):
    item = FeedItem(
        type="Add",
        published="2026-09-15",
        object={"id": "http://id.loc.gov/resources/works/1", "type": ["Object"]},
    )
    content = _bibframe_document(item.object.id)
    get = mocker.patch.object(
        bfdb_activity_streams.httpx,
        "get",
        side_effect=[
            httpx.ConnectError("temporary"),
            MockHTTPXResponse(content=content),
        ],
    )
    mocker.patch.object(
        bfdb_activity_streams, "wait_exponential", return_value=lambda _: 0
    )

    path = bfdb_activity_streams._download_feed_item(
        item.object.id, "works", tmp_path, set()
    )

    assert path.read_bytes() == content
    assert get.call_count == 2


@pytest.mark.parametrize(
    "content",
    [
        b"[]",
        _bibframe_document("http://id.loc.gov/resources/works/other"),
        _bibframe_document("http://id.loc.gov/resources/works/1", "Instance"),
    ],
)
def test_download_rejects_graph_without_expected_work(mocker, tmp_path, content):
    mocker.patch.object(
        bfdb_activity_streams.httpx,
        "get",
        return_value=MockHTTPXResponse(content=content),
    )

    with pytest.raises(ValueError, match="missing the expected work"):
        bfdb_activity_streams._download_feed_item(
            "http://id.loc.gov/resources/works/1", "works", tmp_path, set()
        )

    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "url",
    [
        "https://example.test/resources/works/1",
        "https://id.loc.gov/resources/instances/1",
    ],
)
def test_download_rejects_resources_outside_lc_feed(mocker, tmp_path, url):
    get = mocker.patch.object(bfdb_activity_streams.httpx, "get")
    with pytest.raises(ValueError, match="Unexpected LC activity stream URL"):
        bfdb_activity_streams._download_feed_item(url, "works", tmp_path, set())
    get.assert_not_called()


def test_ingest_activity_stream_feed_skips_outside_cursor_window(mocker, tmp_path):
    run_id = "22222222-2222-2222-2222-222222222222"
    feed_url = "https://id.loc.gov/resources/works/activitystreams/feed/1.json"
    future_url = "https://id.loc.gov/resources/works/future.json"
    current_url = "https://id.loc.gov/resources/works/current.json"
    stale_url = "https://id.loc.gov/resources/works/stale.json"

    feed_payload = _feed_payload(
        feed_url,
        [
            (future_url, "2026-09-20T00:00:00Z"),
            (current_url, "2026-09-12T00:00:00Z"),
            (stale_url, "2026-09-03T00:00:00Z"),
        ],
    )

    def mock_get(url: str):
        if url == _feed_request_url(feed_url):
            return MockHTTPXResponse(payload=feed_payload)
        if url == _object_request_url(current_url):
            return MockHTTPXResponse(content=_bibframe_document(current_url))
        raise AssertionError(f"Unexpected URL {url}")

    mocker.patch.object(bfdb_activity_streams.httpx, "get", side_effect=mock_get)

    downloaded_files, newest_published = (
        bfdb_activity_streams.ingest_activity_stream_feed(
            feed_url,
            run_id,
            "works",
            cursor="2026-09-10",
            current_date="2026-09-14",
            airflow_path=str(tmp_path),
        )
    )

    run_path = tmp_path / run_id
    assert downloaded_files == [str(run_path / "current.work")]
    assert newest_published == "2026-09-12"
    assert not (run_path / "stale.work").exists()
    assert not (run_path / "future.work").exists()


def test_ingest_activity_stream_feed_skips_cursor_date(mocker, tmp_path):
    run_id = "99999999-9999-9999-9999-999999999999"
    feed_url = "https://id.loc.gov/resources/works/activitystreams/feed/1.json"
    object_url = "https://id.loc.gov/resources/works/late.json"
    feed_payload = _feed_payload(feed_url, [(object_url, "2026-09-10T23:59:59Z")])

    def mock_get(url: str):
        if url == _feed_request_url(feed_url):
            return MockHTTPXResponse(payload=feed_payload)
        raise AssertionError(f"Unexpected URL {url}")

    mocker.patch.object(bfdb_activity_streams.httpx, "get", side_effect=mock_get)

    downloaded_files, newest_published = (
        bfdb_activity_streams.ingest_activity_stream_feed(
            feed_url,
            run_id,
            "works",
            cursor="2026-09-10",
            current_date="2026-09-17",
            airflow_path=str(tmp_path),
        )
    )

    assert downloaded_files == []
    assert newest_published == ""


def test_ingest_activity_stream_feed_ignores_1969_sentinel(mocker, tmp_path):
    run_id = "55555555-5555-5555-5555-555555555555"
    feed_url = "https://id.loc.gov/resources/works/activitystreams/feed/1.json"
    future_url = "https://id.loc.gov/resources/works/future.json"
    current_url = "https://id.loc.gov/resources/works/current.json"
    sentinel_url = "https://id.loc.gov/resources/works/sentinel.json"
    after_stop_url = "https://id.loc.gov/resources/works/after-stop.json"

    feed_payload = _feed_payload(
        feed_url,
        [
            (future_url, "2026-09-20T00:00:00Z"),
            (current_url, "2026-09-12T00:00:00Z"),
            (sentinel_url, "1969-01-01T00:00:00Z"),
            (after_stop_url, "2026-09-13T00:00:00Z"),
        ],
    )

    def mock_get(url: str):
        if url == _feed_request_url(feed_url):
            return MockHTTPXResponse(payload=feed_payload)
        objects = {
            _object_request_url(current_url): _bibframe_document(current_url),
            _object_request_url(after_stop_url): _bibframe_document(after_stop_url),
        }
        if url in objects:
            return MockHTTPXResponse(content=objects[url])
        raise AssertionError(f"Unexpected URL {url}")

    mocker.patch.object(bfdb_activity_streams.httpx, "get", side_effect=mock_get)

    downloaded_files, newest_published = (
        bfdb_activity_streams.ingest_activity_stream_feed(
            feed_url,
            run_id,
            "works",
            cursor="2026-09-10",
            current_date="2026-09-14",
            airflow_path=str(tmp_path),
        )
    )

    run_path = tmp_path / run_id
    assert downloaded_files == [
        str(run_path / "current.work"),
        str(run_path / "after-stop.work"),
    ]
    assert newest_published == "2026-09-13"


def test_ingest_activity_stream_feed_follows_next_until_stale_pages(mocker, tmp_path):
    run_id = "66666666-6666-6666-6666-666666666666"
    page_one_url = "https://id.loc.gov/resources/works/activitystreams/feed/3.json"
    page_two_url = "https://id.loc.gov/resources/works/activitystreams/feed/2.json"
    page_three_url = "https://id.loc.gov/resources/works/activitystreams/feed/1.json"
    newest_url = "https://id.loc.gov/resources/works/newest.json"
    older_url = "https://id.loc.gov/resources/works/older.json"
    at_cursor_url = "https://id.loc.gov/resources/works/at-cursor.json"
    unreached_url = "https://id.loc.gov/resources/works/unreached.json"

    pages = {
        _feed_request_url(page_one_url): _feed_payload(
            page_one_url, [(newest_url, "2026-09-13T00:00:00Z")], next_url=page_two_url
        ),
        _feed_request_url(page_two_url): _feed_payload(
            page_two_url, [(older_url, "2026-09-12T00:00:00Z")], next_url=page_three_url
        ),
        _feed_request_url(page_three_url): _feed_payload(
            page_three_url,
            [
                (at_cursor_url, "2026-09-10T00:00:00Z"),
                (unreached_url, "2026-09-09T00:00:00Z"),
            ],
        ),
    }
    objects = {
        _object_request_url(newest_url): _bibframe_document(newest_url),
        _object_request_url(older_url): _bibframe_document(older_url),
    }

    def mock_get(url: str):
        if url in pages:
            return MockHTTPXResponse(payload=pages[url])
        if url in objects:
            return MockHTTPXResponse(content=objects[url])
        raise AssertionError(f"Unexpected URL {url}")

    mocker.patch.object(bfdb_activity_streams.httpx, "get", side_effect=mock_get)

    downloaded_files, newest_published = (
        bfdb_activity_streams.ingest_activity_stream_feed(
            page_one_url,
            run_id,
            "works",
            cursor="2026-09-10",
            current_date="2026-09-14",
            airflow_path=str(tmp_path),
        )
    )

    print(f"downloaded_files: {downloaded_files}")
    run_path = tmp_path / run_id
    assert downloaded_files == [
        str(run_path / "newest.work"),
        str(run_path / "older.work"),
    ]
    assert newest_published == "2026-09-13"


def test_ingest_activity_stream_feed_requires_cursor(mocker, tmp_path):
    mock_get = mocker.patch.object(bfdb_activity_streams.httpx, "get")

    with pytest.raises(ValueError, match="bfdb_works"):
        bfdb_activity_streams.ingest_activity_stream_feed(
            "https://id.loc.gov/resources/works/activitystreams/feed/1.json",
            "77777777-7777-7777-7777-777777777777",
            "works",
            cursor=None,
            current_date="2026-09-14",
            airflow_path=str(tmp_path),
        )

    mock_get.assert_not_called()


def test_get_last_cursor_returns_latest_cursor(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'bluecore.db'}"
    engine = create_test_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text(CREATE_CURSOR_TABLE))
        connection.execute(
            text(
                'INSERT INTO activity_streams_cursor (cursor_name, "cursor") '
                "VALUES (:cursor_name, :cursor)"
            ),
            [
                {"cursor_name": "bfdb_works", "cursor": "2026-09-12"},
                {"cursor_name": "bfdb_hubs", "cursor": "2026-09-13"},
            ],
        )
    engine.dispose()

    assert (
        bfdb_activity_streams.get_last_cursor(database_url, "bfdb_works")
        == "2026-09-12"
    )
    assert (
        bfdb_activity_streams.get_last_cursor(database_url, "bfdb_hubs") == "2026-09-13"
    )


def test_save_cursors_only_advances_existing_cursor(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'bluecore.db'}"
    engine = create_test_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text(CREATE_CURSOR_TABLE))
    engine.dispose()

    for cursor in ("2026-09-10", "2026-09-12", "2026-09-12", "2026-09-11"):
        bfdb_activity_streams.save_cursors(database_url, [("bfdb_works", cursor)])

    engine = create_test_engine(database_url)
    with engine.connect() as connection:
        rows = connection.execute(
            text('SELECT cursor_name, "cursor" FROM activity_streams_cursor')
        ).all()
    engine.dispose()

    assert rows == [("bfdb_works", "2026-09-12")]


def test_commit_feed_cursors_rolls_back_all_updates_when_one_fails(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'bluecore.db'}"
    engine = create_test_engine(database_url)
    original_cursors = {
        "bfdb_hubs": "2026-09-10",
        "bfdb_instances": "2026-09-10",
        "bfdb_works": "2026-09-12",
    }
    with engine.begin() as connection:
        connection.execute(text(CREATE_CURSOR_TABLE))
        connection.execute(
            text(
                'INSERT INTO activity_streams_cursor (cursor_name, "cursor") '
                "VALUES (:cursor_name, :cursor)"
            ),
            [
                {"cursor_name": name, "cursor": cursor}
                for name, cursor in original_cursors.items()
            ],
        )
        connection.execute(
            text("""
                CREATE TRIGGER reject_instance_cursor
                BEFORE INSERT ON activity_streams_cursor
                WHEN NEW.cursor_name = 'bfdb_instances'
                BEGIN
                    SELECT RAISE(ABORT, 'cursor write failed');
                END
                """)
        )
    downloads = [
        {"files": [], "cursor_name": name, "cursor": "2026-09-11"}
        for name in original_cursors
    ]

    with pytest.raises(IntegrityError, match="cursor write failed"):
        bfdb_activity_streams.commit_feed_cursors(database_url, downloads, [])

    with engine.begin() as connection:
        rows = connection.execute(
            text('SELECT cursor_name, "cursor" FROM activity_streams_cursor')
        ).all()
        assert dict(rows) == original_cursors
        connection.execute(text("DROP TRIGGER reject_instance_cursor"))

    bfdb_activity_streams.commit_feed_cursors(database_url, downloads, [])

    with engine.connect() as connection:
        rows = connection.execute(
            text('SELECT cursor_name, "cursor" FROM activity_streams_cursor')
        ).all()
        assert dict(rows) == {
            "bfdb_hubs": "2026-09-11",
            "bfdb_instances": "2026-09-11",
            "bfdb_works": "2026-09-12",
        }
    engine.dispose()


def test_get_last_cursor_without_rows(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'empty.db'}"
    engine = create_test_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text(CREATE_CURSOR_TABLE))
    engine.dispose()

    assert bfdb_activity_streams.get_last_cursor(database_url, "bfdb_works") == ""


def test_local_file_name_uses_feed_suffix():
    used_file_names: set[str] = set()

    assert (
        bfdb_activity_streams._local_file_name(
            "http://id.loc.gov/resources/works/1234", "work", used_file_names
        )
        == "1234.work"
    )
    assert (
        bfdb_activity_streams._local_file_name(
            "http://id.loc.gov/resources/works/1234", "work", used_file_names
        )
        == "1234-2.work"
    )


def test_combine_downloads_merges_same_lc_id_across_feed_types(tmp_path):
    work_path = tmp_path / "1234.work"
    instance_path = tmp_path / "1234.instance"
    hub_path = tmp_path / "5678.hub"
    work_path.write_text('[{"@id": "work"}]', encoding="utf-8")
    instance_path.write_text('[{"@id": "instance"}]', encoding="utf-8")
    hub_path.write_text('[{"@id": "hub"}]', encoding="utf-8")

    collected = bfdb_activity_streams.combine_downloads(
        [[str(work_path)], [str(instance_path)], [str(hub_path)]]
    )

    combined_path = tmp_path / "1234.json"
    renamed_hub_path = tmp_path / "5678.json"
    assert collected == [str(combined_path), str(renamed_hub_path)]
    assert json.loads(combined_path.read_text(encoding="utf-8")) == [
        {"@id": "work"},
        {"@id": "instance"},
    ]
    assert not work_path.exists()
    assert not instance_path.exists()
    assert not hub_path.exists()
    assert json.loads(renamed_hub_path.read_text(encoding="utf-8")) == [{"@id": "hub"}]


@pytest.mark.parametrize("suffixes", [("work",), ("work", "instance")])
def test_combine_downloads_can_retry_with_same_input_paths(tmp_path, suffixes):
    paths = [tmp_path / f"123.{suffix}" for suffix in suffixes]
    documents = [{"@id": f"urn:{suffix}:123"} for suffix in suffixes]
    for path, document in zip(paths, documents):
        path.write_text(json.dumps([document]), encoding="utf-8")
    downloads = [[str(path)] for path in paths]

    first_attempt = bfdb_activity_streams.combine_downloads(downloads)
    retry = bfdb_activity_streams.combine_downloads(downloads)

    assert retry == first_attempt == [str(tmp_path / "123.json")]
    assert json.loads(Path(retry[0]).read_text(encoding="utf-8")) == documents
    assert all(not path.exists() for path in paths)


def test_combine_downloads_retries_interrupted_cleanup(monkeypatch, tmp_path):
    work = tmp_path / "123.work"
    instance = tmp_path / "123.instance"
    work.write_text('[{"@id": "work"}]', encoding="utf-8")
    instance.write_text('[{"@id": "instance"}]', encoding="utf-8")
    downloads = [[str(work)], [str(instance)]]
    unlink = Path.unlink

    def interrupt_cleanup(path, *args, **kwargs):
        if path == instance:
            raise OSError("cleanup interrupted")
        return unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", interrupt_cleanup)
        with pytest.raises(OSError, match="cleanup interrupted"):
            bfdb_activity_streams.combine_downloads(downloads)

    retry = bfdb_activity_streams.combine_downloads(downloads)

    assert retry == [str(tmp_path / "123.json")]
    assert json.loads(Path(retry[0]).read_text(encoding="utf-8")) == [
        {"@id": "work"},
        {"@id": "instance"},
    ]
    assert not work.exists()
    assert not instance.exists()


@pytest.mark.parametrize("suffixes", [("work",), ("work", "instance")])
def test_combine_downloads_rejects_missing_inputs_without_output(tmp_path, suffixes):
    instance = tmp_path / "123.instance"
    instance.write_text('[{"@id": "instance"}]', encoding="utf-8")

    with pytest.raises(FileNotFoundError):
        bfdb_activity_streams.combine_downloads(
            [[str(tmp_path / f"123.{suffix}")] for suffix in suffixes]
        )

    assert not (tmp_path / "123.json").exists()
    assert instance.exists()


def test_combine_downloads_rejects_non_array_documents(tmp_path):
    work_path = tmp_path / "1234.work"
    instance_path = tmp_path / "1234.instance"
    work_path.write_text('{"@id": "work"}', encoding="utf-8")
    instance_path.write_text('[{"@id": "instance"}]', encoding="utf-8")

    with pytest.raises(TypeError, match="does not contain a JSON array"):
        bfdb_activity_streams.combine_downloads(
            [[str(work_path)], [str(instance_path)]]
        )

    assert work_path.exists()
    assert instance_path.exists()


def test_cursor_name_for_feed():
    assert [
        bfdb_activity_streams.cursor_name_for(feed["feed_name"])
        for feed in bfdb_activity_streams.ACTIVITY_STREAM_FEEDS
    ] == ["bfdb_works", "bfdb_instances", "bfdb_hubs"]


def test_process_activity_stream_feed_defers_cursor_until_load_succeeds(
    mocker, tmp_path
):
    run_uuid = uuid.UUID("33333333-3333-3333-3333-333333333333")
    run_id = str(run_uuid)
    feed_url = "https://id.loc.gov/resources/works/activitystreams/feed/1.json"
    object_url = "https://id.loc.gov/resources/works/654321.json"

    database_url = f"sqlite:///{tmp_path / 'bluecore.db'}"
    engine = create_test_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text(CREATE_CURSOR_TABLE))
        connection.execute(
            text(
                'INSERT INTO activity_streams_cursor (cursor_name, "cursor") '
                "VALUES (:cursor_name, :cursor)"
            ),
            {"cursor_name": "bfdb_works", "cursor": "2026-09-10"},
        )
    engine.dispose()

    feed_payload = _feed_payload(feed_url, [(object_url, "2026-09-12T00:00:00Z")])

    def mock_get(url: str):
        if url == _feed_request_url(feed_url):
            return MockHTTPXResponse(payload=feed_payload)
        if url == _object_request_url(object_url):
            return MockHTTPXResponse(content=_bibframe_document(object_url))
        raise AssertionError(f"Unexpected URL {url}")

    mocker.patch.object(bfdb_activity_streams.httpx, "get", side_effect=mock_get)

    downloaded_files = bfdb_activity_streams.process_activity_stream_feed(
        database_url,
        feed_url,
        "works",
        "2026-09-14",
        run_id,
        airflow_path=str(tmp_path),
    )

    assert downloaded_files == {
        "files": [str(tmp_path / run_id / "654321.work")],
        "cursor_name": "bfdb_works",
        "cursor": "2026-09-12",
    }
    assert (
        bfdb_activity_streams.get_last_cursor(database_url, "bfdb_works")
        == "2026-09-10"
    )
    with pytest.raises(ValueError, match="Load errors"):
        bfdb_activity_streams.commit_feed_cursors(
            database_url, [downloaded_files], [[], downloaded_files["files"]]
        )
    assert (
        bfdb_activity_streams.get_last_cursor(database_url, "bfdb_works")
        == "2026-09-10"
    )
    assert (
        bfdb_activity_streams.process_activity_stream_feed(
            database_url,
            feed_url,
            "works",
            "2026-09-14",
            run_id,
            airflow_path=str(tmp_path),
        )
        == downloaded_files
    )
    bfdb_activity_streams.commit_feed_cursors(
        database_url, [downloaded_files], [[], []]
    )
    assert (
        bfdb_activity_streams.get_last_cursor(database_url, "bfdb_works")
        == "2026-09-12"
    )
    assert bfdb_activity_streams.get_last_cursor(database_url, "bfdb_hubs") == ""


def test_process_activity_stream_feed_keeps_cursor_when_nothing_processed(
    mocker, tmp_path
):
    run_uuid = uuid.UUID("44444444-4444-4444-4444-444444444444")
    feed_url = "https://id.loc.gov/resources/hubs/activitystreams/feed/1.json"

    database_url = f"sqlite:///{tmp_path / 'bluecore.db'}"
    engine = create_test_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text(CREATE_CURSOR_TABLE))
        connection.execute(
            text(
                'INSERT INTO activity_streams_cursor (cursor_name, "cursor") '
                "VALUES (:cursor_name, :cursor)"
            ),
            {"cursor_name": "bfdb_hubs", "cursor": "2026-09-13"},
        )
    engine.dispose()

    feed_payload = _feed_payload(
        feed_url,
        [("https://id.loc.gov/resources/hubs/old.json", "2026-09-06T00:00:00Z")],
    )
    mocker.patch.object(
        bfdb_activity_streams.httpx,
        "get",
        side_effect=lambda url: MockHTTPXResponse(payload=feed_payload),
    )
    downloaded_files = bfdb_activity_streams.process_activity_stream_feed(
        database_url,
        feed_url,
        "hubs",
        "2026-09-14",
        str(run_uuid),
        airflow_path=str(tmp_path),
    )

    assert downloaded_files == {
        "files": [],
        "cursor_name": "bfdb_hubs",
        "cursor": "2026-09-13",
    }
    bfdb_activity_streams.commit_feed_cursors(database_url, [downloaded_files], [])
    assert not (tmp_path / str(run_uuid)).exists()
    assert (
        bfdb_activity_streams.get_last_cursor(database_url, "bfdb_hubs") == "2026-09-13"
    )
