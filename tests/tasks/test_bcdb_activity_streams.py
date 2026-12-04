import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from psycopg.errors import InsufficientPrivilege, LockNotAvailable
from sqlalchemy import create_engine, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import OperationalError

from ils_middleware.tasks import bcdb_activity_streams as feeds

PUBLICATION_TIME = datetime(2026, 12, 4, 15, tzinfo=UTC)


def version_entry(index: int, *, is_first: bool = False) -> feeds.VersionEntry:
    return feeds.VersionEntry(
        id=index,
        uri=f"https://bcld.info/works/{index}",
        created_at=datetime(2026, 9, 15, tzinfo=UTC) - timedelta(minutes=index),
        is_first=is_first,
    )


def test_new_versions_queries_only_the_bounded_id_range(mocker):
    mocker.patch.object(feeds, "get_engine")
    session = mocker.patch.object(feeds, "Session").return_value.__enter__.return_value
    session.execute.return_value = []

    assert feeds.new_versions("postgresql://bluecore", 42, 100, batch_size=50) == {}
    statement = session.execute.call_args.args[0]
    sql = str(
        statement.compile(
            dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
        )
    ).upper()
    assert "NOT (EXISTS" in sql
    assert "VERSIONS.ID > 42" in sql
    assert "VERSIONS.ID <= 100" in sql
    assert "ORDER BY VERSIONS.ID" in sql
    assert "LIMIT 50" in sql
    assert "VERSIONS.DATA" not in sql


@pytest.mark.parametrize(
    ("conflicts", "expected_cutoff", "delays"),
    [(0, 17, []), (3, 17, [1, 2, 4]), (4, None, [1, 2, 4])],
)
def test_get_version_cutoff_retries_busy_table(
    mocker, monkeypatch, conflicts, expected_cutoff, delays
):
    engine = mocker.patch.object(feeds, "get_engine").return_value
    transaction = engine.begin.return_value
    connection = transaction.__enter__.return_value
    busy = OperationalError(None, None, LockNotAvailable("busy"))
    connection.execute.side_effect = [busy] * conflicts + [None]
    connection.scalar.return_value = 17
    sleep = mocker.Mock()
    monkeypatch.setattr(feeds.get_version_cutoff.retry, "sleep", sleep)

    assert feeds.get_version_cutoff("db") == expected_cutoff

    attempts = conflicts + (expected_cutoff is not None)
    assert engine.begin.call_count == attempts
    assert transaction.__exit__.call_count == attempts
    assert all(
        str(call.args[0]) == "LOCK TABLE versions IN SHARE MODE NOWAIT"
        for call in connection.execute.call_args_list
    )
    assert connection.scalar.call_count == (expected_cutoff is not None)
    assert [call.args[0] for call in sleep.call_args_list] == delays


def test_get_version_cutoff_surfaces_permission_errors(mocker, monkeypatch):
    engine = mocker.patch.object(feeds, "get_engine").return_value
    connection = engine.begin.return_value.__enter__.return_value
    connection.execute.side_effect = OperationalError(
        None, None, InsufficientPrivilege("access denied")
    )
    sleep = mocker.Mock()
    monkeypatch.setattr(feeds.get_version_cutoff.retry, "sleep", sleep)

    with pytest.raises(OperationalError, match="access denied"):
        feeds.get_version_cutoff("db")

    engine.begin.assert_called_once_with()
    sleep.assert_not_called()


@pytest.fixture
def version_engine(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        connection.execute(
            text("CREATE TABLE resource_base (id INTEGER, type TEXT, uri TEXT)")
        )
        connection.execute(
            text(
                "CREATE TABLE versions (id INTEGER PRIMARY KEY, resource_id INTEGER, "
                "keycloak_user_id TEXT, created_at DATETIME)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO resource_base VALUES "
                "(1, 'works', 'urn:work:1'), (2, 'instances', 'urn:instance:2'), "
                "(3, 'other_resources', 'urn:other:3')"
            )
        )

    def read_cutoff(_):
        with engine.connect() as connection:
            return connection.scalar(text("SELECT COALESCE(MAX(id), 0) FROM versions"))

    monkeypatch.setattr(feeds, "get_engine", lambda _: engine)
    monkeypatch.setattr(feeds, "get_version_cutoff", read_cutoff)
    yield engine
    engine.dispose()


def test_generate_feeds_defers_until_pending_version_can_be_published_in_order(
    tmp_path, version_engine, monkeypatch, mocker, caplog
):
    insert = text("INSERT INTO versions VALUES (:id, 1, NULL, '2026-12-02 11:50:00')")
    with version_engine.begin() as connection:
        connection.execute(insert, {"id": 1})
    assert feeds.generate_feeds("db", str(tmp_path)) == 1

    manifest = tmp_path / feeds.STATE_FILE_NAME
    page = feeds.page_path(tmp_path / "works", 1)
    published = {path: path.read_bytes() for path in (manifest, page)}
    with version_engine.begin() as connection:
        connection.execute(insert, {"id": 3})

    with monkeypatch.context() as patch:
        patch.setattr(feeds, "get_version_cutoff", lambda _: None)
        query = mocker.Mock()
        patch.setattr(feeds, "new_versions", query)
        assert feeds.generate_feeds("db", str(tmp_path)) == 1
        query.assert_not_called()

    assert "BCDB publication deferred" in caplog.text
    assert {path: path.read_bytes() for path in published} == published
    with version_engine.begin() as connection:
        connection.execute(insert, {"id": 2})

    assert feeds.generate_feeds("db", str(tmp_path), batch_size=1) == 3
    assert [item.id for item in feeds.load_page(page).orderedItems] == [
        "urn:bluecore:version:1",
        "urn:bluecore:version:2",
        "urn:bluecore:version:3",
    ]


def test_generate_feeds_keeps_one_cutoff_across_batches(
    tmp_path, version_engine, monkeypatch
):
    insert = text("INSERT INTO versions VALUES (:id, 1, NULL, '2026-12-02 11:50:00')")
    with version_engine.begin() as connection:
        connection.execute(insert, [{"id": 1}, {"id": 3}])
    publish_batch = feeds.stage_and_publish_batch

    def publish_and_insert_later_version(state, entries, cursor, destination, base_url):
        new_state = publish_batch(state, entries, cursor, destination, base_url)
        if cursor == 1:
            with version_engine.begin() as connection:
                connection.execute(insert, {"id": 4})
        return new_state

    monkeypatch.setattr(
        feeds, "stage_and_publish_batch", publish_and_insert_later_version
    )
    assert feeds.generate_feeds("db", str(tmp_path), batch_size=1) == 3
    page = feeds.page_path(tmp_path / "works", 1)
    assert [item.id for item in feeds.load_page(page).orderedItems] == [
        "urn:bluecore:version:1",
        "urn:bluecore:version:3",
    ]

    assert feeds.generate_feeds("db", str(tmp_path), batch_size=1) == 4
    assert feeds.load_page(page).orderedItems[-1].id == "urn:bluecore:version:4"


def test_generate_feeds_retries_batch_after_manifest_write_fails(
    tmp_path, version_engine, monkeypatch, mocker
):
    clock = mocker.patch.object(feeds, "datetime")
    clock.now.return_value = PUBLICATION_TIME
    insert = text("INSERT INTO versions VALUES (:id, 1, NULL, '2026-12-02 11:50:00')")
    with version_engine.begin() as connection:
        connection.execute(insert, {"id": 1})
    assert feeds.generate_feeds("db", str(tmp_path)) == 1

    with version_engine.begin() as connection:
        connection.execute(insert, [{"id": 2}, {"id": 3}])
    clock.now.return_value += timedelta(hours=1)
    replace_path = Path.replace

    def fail_manifest_replace(path, target):
        if (
            target == tmp_path / feeds.STATE_FILE_NAME
            and json.loads(path.read_text())["version_id"] == 3
        ):
            raise OSError("manifest replace failed")
        return replace_path(path, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_manifest_replace)
        with pytest.raises(OSError, match="manifest replace failed"):
            feeds.generate_feeds("db", str(tmp_path))
    assert feeds.load_state(tmp_path).version_id == 1

    path = feeds.page_path(tmp_path / "works", 1)
    before_retry = path.read_bytes()
    clock.now.return_value += timedelta(hours=1)
    assert feeds.generate_feeds("db", str(tmp_path), batch_size=1) == 3
    assert path.read_bytes() == before_retry
    assert feeds.load_state(tmp_path).pending_publication is None
    page = feeds.load_page(path)
    assert [item.id for item in page.orderedItems] == [
        "urn:bluecore:version:1",
        "urn:bluecore:version:2",
        "urn:bluecore:version:3",
    ]
    assert [datetime.fromisoformat(item.published) for item in page.orderedItems] == [
        PUBLICATION_TIME,
        PUBLICATION_TIME + timedelta(hours=1),
        PUBLICATION_TIME + timedelta(hours=1),
    ]


def test_interrupted_rollover_keeps_existing_feed_links_valid(
    tmp_path, version_engine, monkeypatch
):
    insert = text("INSERT INTO versions VALUES (:id, 1, NULL, '2026-12-02 11:50:00')")
    with version_engine.begin() as connection:
        connection.execute(insert, [{"id": i} for i in range(1, 101)])
    assert feeds.generate_feeds("db", str(tmp_path)) == 100

    feed_dir = tmp_path / "works"
    tail = feeds.page_path(feed_dir, 1)
    next_page = feeds.page_path(feed_dir, 2)
    last_page = feeds.page_path(feed_dir, 3)
    collection = feed_dir / "feed.json"
    original_collection = collection.read_bytes()
    with version_engine.begin() as connection:
        connection.execute(insert, [{"id": i} for i in range(101, 202)])

    replace_path = Path.replace

    def interrupt_rollover(path, target):
        if target == next_page:
            raise OSError("page publication interrupted")
        return replace_path(path, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", interrupt_rollover)
        with pytest.raises(OSError, match="page publication interrupted"):
            feeds.generate_feeds("db", str(tmp_path))

    assert feeds.load_page(tail).next is None
    assert not next_page.exists()
    assert last_page.is_file()
    assert collection.read_bytes() == original_collection
    assert feeds.load_state(tmp_path).version_id == 100

    assert feeds.generate_feeds("db", str(tmp_path)) == 201
    assert feeds.load_page(tail).next == feeds.load_page(next_page).id
    assert feeds.load_page(next_page).next == feeds.load_page(last_page).id
    assert feeds.load_page(last_page).next is None
    assert feeds.load_state(tmp_path).pending_publication is None


def test_stage_feed_limits_pages_and_links_them(tmp_path):
    staging = tmp_path / "staging"
    paths, position = feeds.stage_feed(
        [version_entry(index, is_first=index == 0) for index in range(101)],
        "works",
        feeds.FeedPosition(),
        tmp_path / "published",
        staging,
        "https://example.test",
        published_at=PUBLICATION_TIME,
    )

    first = feeds.load_page(paths[0])
    second = feeds.load_page(paths[1])
    expected_context = [
        {"bf": "http://id.loc.gov/ontologies/bibframe/"},
        "https://www.w3.org/ns/activitystreams",
        "https://emm-spec.org/1.0/context.json",
    ]
    assert first.context == second.context == expected_context
    assert len(first.orderedItems) == 100
    assert len(second.orderedItems) == 1
    assert first.totalItems == 100
    assert second.totalItems == 1
    collection = feeds.build_collection("works", position, "https://example.test")
    assert first.partOf == second.partOf == collection.id
    assert collection.totalItems == 101
    assert position == feeds.FeedPosition(page=2, count=1)
    assert first.next == "https://example.test/works/activitystreams/page/2"
    assert second.prev == "https://example.test/works/activitystreams/page/1"
    assert first.orderedItems[0].type == "Add"
    assert first.orderedItems[1].type == "Update"
    assert first.orderedItems[0].object.type == ["bf:Work"]


def test_build_collection_describes_first_last_and_total_items():
    collection = feeds.build_collection(
        "works", feeds.FeedPosition(page=3, count=27), "http://localhost"
    )

    assert collection.id == "http://localhost/works/activitystreams/feed"
    assert collection.first.id == "http://localhost/works/activitystreams/page/1"
    assert collection.last.id == "http://localhost/works/activitystreams/page/3"
    assert collection.totalItems == 227
    assert collection.context == [
        "https://www.w3.org/ns/activitystreams",
        "https://emm-spec.org/1.0/context.json",
    ]


def test_page_path_uses_two_level_shards(tmp_path):
    feed_directory = tmp_path / "works"

    assert feeds.page_path(feed_directory, 1) == feed_directory / "000/000/1.json"
    assert feeds.page_path(feed_directory, 123) == feed_directory / "000/000/123.json"
    assert (
        feeds.page_path(feed_directory, 1_000) == feed_directory / "000/001/1000.json"
    )
    assert (
        feeds.page_path(feed_directory, 1_000_000)
        == feed_directory / "001/000/1000000.json"
    )

    got = feeds.page_path(feed_directory, 1)
    assert got == feed_directory / "000/000/1.json"
    got = feeds.page_path(feed_directory, 12)
    assert got == feed_directory / "000/000/12.json"
    got = feeds.page_path(feed_directory, 123)
    assert got == feed_directory / "000/000/123.json"
    got = feeds.page_path(feed_directory, 1234)
    assert got == feed_directory / "000/001/1234.json"
    got = feeds.page_path(feed_directory, 12345)
    assert got == feed_directory / "000/012/12345.json"
    got = feeds.page_path(feed_directory, 123456)
    assert got == feed_directory / "000/123/123456.json"
    got = feeds.page_path(feed_directory, 1234567)
    assert got == feed_directory / "001/234/1234567.json"
    got = feeds.page_path(feed_directory, 12345678)
    assert got == feed_directory / "012/345/12345678.json"
    got = feeds.page_path(feed_directory, 123456789)
    assert got == feed_directory / "123/456/123456789.json"
    got = feeds.page_path(feed_directory, 1234567890)
    assert got == feed_directory / "1234/567/1234567890.json"


def test_stage_feed_appends_without_changing_full_pages(tmp_path):
    destination = tmp_path / "published"
    initial_staging = tmp_path / "initial"
    initial_paths, position = feeds.stage_feed(
        [version_entry(index) for index in range(150)],
        "works",
        feeds.FeedPosition(),
        destination,
        initial_staging,
        "https://example.test",
        published_at=PUBLICATION_TIME,
    )
    for path in initial_paths:
        target = destination / path.relative_to(initial_staging)
        target.parent.mkdir(parents=True, exist_ok=True)
        path.replace(target)
    first_page_before = feeds.page_path(destination / "works", 1).read_text()

    paths, position = feeds.stage_feed(
        [version_entry(index) for index in range(150, 175)],
        "works",
        position,
        destination,
        tmp_path / "next",
        "https://example.test",
        published_at=PUBLICATION_TIME,
    )

    assert [path.name for path in paths] == ["2.json"]
    assert len(feeds.load_page(paths[0]).orderedItems) == 75
    assert position == feeds.FeedPosition(page=2, count=75)
    assert feeds.page_path(destination / "works", 1).read_text() == first_page_before


def test_generate_feeds_includes_undated_versions(tmp_path, version_engine, mocker):
    clock = mocker.patch.object(feeds, "datetime")
    clock.now.return_value = PUBLICATION_TIME
    with version_engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO versions VALUES "
                "(1, 1, 'cataloger', NULL), "
                "(2, 1, NULL, '2026-12-02 11:50:00'), "
                "(3, 1, NULL, NULL), "
                "(4, 3, NULL, NULL)"
            )
        )

    assert feeds.generate_feeds("db", str(tmp_path), batch_size=1) == 4
    assert feeds.load_state(tmp_path).version_id == 4
    path = feeds.page_path(tmp_path / "works", 1)
    page = feeds.load_page(path)
    assert [(item.id, item.type) for item in page.orderedItems] == [
        ("urn:bluecore:version:1", "Add"),
        ("urn:bluecore:version:2", "Update"),
        ("urn:bluecore:version:3", "Update"),
    ]
    items = json.loads(path.read_text())["orderedItems"]
    assert all("actor" not in item for item in items)
    assert [datetime.fromisoformat(item["published"]) for item in items] == [
        PUBLICATION_TIME,
        PUBLICATION_TIME,
        PUBLICATION_TIME,
    ]
    for item in (items[0], items[2]):
        assert "updated" not in item["object"]
    assert items[1]["object"]["updated"] == "2026-12-02T11:50:00+00:00"


def test_generate_feeds_backfills_missing_collections_without_changes(
    tmp_path, version_engine
):
    (tmp_path / feeds.STATE_FILE_NAME).write_text(
        feeds.FeedState().model_dump_json(), encoding="utf-8"
    )

    assert feeds.generate_feeds("db", str(tmp_path)) == 0

    for name in feeds.RESOURCE_TYPES:
        collection = feeds.ActivityStreamsCollection.model_validate_json(
            (tmp_path / name / "feed.json").read_text()
        )
        assert collection.totalItems == 0


def test_stale_manifest_rebuilds_without_duplicate_items(tmp_path):
    destination = tmp_path / "published"
    initial_paths, _ = feeds.stage_feed(
        [version_entry(index) for index in range(75)],
        "works",
        feeds.FeedPosition(),
        destination,
        tmp_path / "initial",
        "https://example.test",
        published_at=PUBLICATION_TIME,
    )
    target = feeds.page_path(destination / "works", 1)
    target.parent.mkdir(parents=True)
    initial_paths[0].replace(target)

    paths, position = feeds.stage_feed(
        [version_entry(index) for index in range(50, 75)],
        "works",
        feeds.FeedPosition(page=1, count=50),
        destination,
        tmp_path / "retry",
        "https://example.test",
        published_at=PUBLICATION_TIME,
    )

    rebuilt = feeds.load_page(paths[0])
    assert len(rebuilt.orderedItems) == 75
    assert len({item.id for item in rebuilt.orderedItems}) == 75
    assert position == feeds.FeedPosition(page=1, count=75)
