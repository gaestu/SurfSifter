"""Chromium and Firefox Browser Storage write their IndexedDB databases (#139).

Before #139 both extractors called ``insert_indexeddb_database()`` with the
parsed record as one dict: every database raised ``TypeError``, no
``indexeddb_databases`` / ``indexeddb_entries`` row was written, no origin
URL and no image (Chromium), no analysis of the values (Firefox), and the
run reported ``indexeddb: 0`` without an error. Firefox did not even copy
an IndexedDB file: its discovery gave the file no origin.

The runs are the fixtures of the re-ingestion test
(``tests/extractors/reingest_fixtures``): Chromium has one database with
three records (two strings, one PNG), Firefox one database with two and one
index row.
"""
from __future__ import annotations

import json
import struct
from datetime import datetime
from unittest.mock import Mock

import pytest

from core.image_paths import IMAGE_SOURCE_SUBDIRS
from core.statistics_collector import StatisticsCollector
from extractors._shared.leveldb_wrapper import format_idb_key
from extractors.browser.chromium.storage import _parsers as chromium_parsers
from extractors.browser.chromium.storage._parsers import indexeddb_origin_to_url
from extractors.browser.firefox.storage import _discovery as firefox_discovery
from tests.extractors.reingest_fixtures import FIXTURES, RUN_ID
from tests.extractors.reingest_fixtures._base import registry
from tests.fixtures.firefox_extractor_runs import run_extractor
from tests.fixtures.listed_read_stand_in import listed_read_through_read_file

EXTRACTORS = ("chromium_browser_storage", "firefox_browser_storage")


class Callbacks:
    def __init__(self):
        self.logs = []
        self.errors = []

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, message="", level="info"):
        self.logs.append((level, message))

    def on_error(self, error="", details=""):
        self.errors.append(f"{error} {details}".strip())

    def on_progress(self, *args, **kwargs):
        pass

    def is_cancelled(self):
        return False

    def warnings(self):
        return [message for level, message in self.logs if level == "warning"]


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def ingest(name, tmp_path, evidence_db, monkeypatch, callbacks=None):
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    FIXTURES[name].build(output_dir, monkeypatch)
    callbacks = callbacks or Callbacks()
    result = type(registry().get(name))().run_ingestion(
        output_dir, evidence_db, 1, {"evidence_id": 1, "evidence_label": "evidence"}, callbacks
    )
    return output_dir, result, callbacks


def rows(conn, sql, *params):
    cursor = conn.execute(sql, params)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def finish_status(collector):
    return collector.finish_run.call_args.args[2] if len(collector.finish_run.call_args.args) > 2 \
        else collector.finish_run.call_args.kwargs["status"]


# ---------------------------------------------------------------- Chromium
def test_chromium_writes_the_database_and_its_entries(tmp_path, evidence_db, monkeypatch, collector):
    _, result, callbacks = ingest("chromium_browser_storage", tmp_path, evidence_db, monkeypatch)

    databases = rows(evidence_db, "SELECT * FROM indexeddb_databases")
    assert len(databases) == 1
    database = databases[0]
    assert database["browser"] == "chrome"
    assert database["profile"] == "Default"
    # The URL form, as Local Storage writes it; the identifier in the notes
    assert database["origin"] == "https://idb.example"
    assert database["notes"] == "origin identifier: https_idb.example_0"
    assert database["database_name"] == "mydb"
    assert json.loads(database["object_stores"]) == ["store1"]
    assert database["total_entries"] == 3
    assert database["run_id"] == RUN_ID
    assert database["partition_index"] == 1
    assert database["source_path"].endswith("/Default/IndexedDB")

    entries = rows(evidence_db, "SELECT * FROM indexeddb_entries ORDER BY key")
    assert [entry["key"] for entry in entries] == ["img", "k1", "k2"]
    assert {entry["database_id"] for entry in entries} == {database["id"]}
    assert [entry["value"] for entry in entries[1:]] == ["value one", "value two"]
    # A string key needs no note
    assert {entry["notes"] for entry in entries} == {None}

    assert result.counts["indexeddb"] == 3
    assert callbacks.errors == [] and callbacks.warnings() == []
    ingested = collector.report_ingested.call_args.kwargs
    assert ingested["indexeddb"] == 3
    assert ingested["indexeddb_databases"] == 1
    collector.report_failed.assert_not_called()
    assert finish_status(collector) == "success"


def test_chromium_writes_the_origin_url(tmp_path, evidence_db, monkeypatch, collector):
    ingest("chromium_browser_storage", tmp_path, evidence_db, monkeypatch)

    urls = rows(evidence_db, "SELECT * FROM urls WHERE url = 'https://idb.example'")
    assert len(urls) == 1
    assert urls[0]["context"] == "IndexedDB: mydb"
    assert urls[0]["discovered_by"] == "chromium_browser_storage"
    assert urls[0]["source_path"].endswith("/Default/IndexedDB")


def test_chromium_writes_the_image_with_where_it_was_stored(tmp_path, evidence_db, monkeypatch, collector):
    output_dir, result, _ = ingest("chromium_browser_storage", tmp_path, evidence_db, monkeypatch)

    images = rows(evidence_db, "SELECT * FROM images")
    assert len(images) == 1
    image = images[0]
    assert image["filename"].endswith(".png") and len(image["filename"]) == 16 + len(".png")
    assert image["rel_path"] == f"{RUN_ID}/indexeddb_images/{image['filename']}"
    assert image["first_discovered_by"] == "browser_storage_indexeddb"
    # The file is where the Images tab looks for it: rel_path below the
    # extractor's output folder
    extractor = type(registry().get("chromium_browser_storage"))()
    assert IMAGE_SOURCE_SUBDIRS["browser_storage_indexeddb"] == \
        extractor.get_output_dir(tmp_path, "evidence").name
    stored = output_dir / image["rel_path"]
    assert stored.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"

    discoveries = rows(evidence_db, "SELECT * FROM image_discoveries")
    assert len(discoveries) == 1
    discovery = discoveries[0]
    assert discovery["image_id"] == image["id"]
    assert discovery["discovered_by"] == "browser_storage_indexeddb"
    assert discovery["run_id"] == RUN_ID
    assert discovery["extractor_version"]
    assert discovery["fs_path"].endswith("/Default/IndexedDB")
    assert discovery["partition_index"] == 1
    assert discovery["cache_url"] == "https://idb.example"
    assert discovery["cache_key"] == "https_idb.example_0/mydb/store1/img"
    metadata = json.loads(discovery["source_metadata_json"])
    assert metadata["database_name"] == "mydb"
    assert metadata["object_store"] == "store1"
    assert metadata["key"] == "img"
    assert metadata["key_type"] == "string"
    assert metadata["browser"] == "chrome" and metadata["profile"] == "Default"
    assert result.counts["images"] == 1


def test_chromium_values_and_keys_as_stored(tmp_path, monkeypatch):
    """A stored 0 or false is written as its text; a key that is not text
    gets its type in the notes."""

    class Wrapper:
        def __init__(self, *args, **kwargs):
            pass

        def iter_indexeddb_databases(self):
            yield {
                "origin": "http_localhost_8080",
                "name": "db",
                "version": None,
                "object_store_count": 1,
                "object_stores": ["s"],
                "entries": [
                    {"object_store": "s", "key": "1", "key_type": "number", "value": 0},
                    {"object_store": "s", "key": "1", "key_type": "string", "value": False},
                    {"object_store": "s", "key": "2", "key_type": "number", "value": None},
                ],
            }

        def close(self):
            pass

    monkeypatch.setattr("extractors._shared.leveldb_wrapper.LevelDBWrapper", Wrapper)
    monkeypatch.setattr("extractors._shared.leveldb_wrapper.is_leveldb_available", lambda: True)
    [(database, entries, images)] = chromium_parsers.parse_indexeddb_storage(
        tmp_path, {"browser": "chrome", "logical_path": "/x/IndexedDB", "partition_index": 2},
        "run", 1, 4096, True, False, tmp_path / "images",
    )
    assert database["origin"] == "http://localhost:8080"
    assert database["total_entries"] == 3
    assert [(entry["key"], entry["value"], entry["notes"]) for entry in entries] == [
        ("1", "0", "key_type=number"),
        ("1", "False", None),
        ("2", "", "key_type=number"),
    ]
    assert images == []


@pytest.mark.parametrize("identifier, url", [
    ("https_example.com_0", "https://example.com"),
    ("https_example.com_0@1", "https://example.com"),
    ("http_localhost_8080", "http://localhost:8080"),
    ("https_sub_domain.example_0", "https://sub_domain.example"),
    ("file__0", "file://"),
    ("chrome-extension_abcdefghijklmnop_0", "chrome-extension://abcdefghijklmnop"),
    ("", None),
    ("nounderscore", None),
    ("_x_0", None),
])
def test_indexeddb_origin_to_url(identifier, url):
    assert indexeddb_origin_to_url(identifier) == url


def test_unconvertible_origin_is_written_unchanged(tmp_path, monkeypatch):
    class Wrapper:
        def __init__(self, *args, **kwargs):
            pass

        def iter_indexeddb_databases(self):
            yield {"origin": "nounderscore", "name": "db", "entries": []}

        def close(self):
            pass

    monkeypatch.setattr("extractors._shared.leveldb_wrapper.LevelDBWrapper", Wrapper)
    monkeypatch.setattr("extractors._shared.leveldb_wrapper.is_leveldb_available", lambda: True)
    [(database, _, _)] = chromium_parsers.parse_indexeddb_storage(
        tmp_path, {"browser": "chrome", "logical_path": "/x"}, "run", 1, 4096, True, False, tmp_path,
    )
    assert database["origin"] == "nounderscore"
    assert database["notes"] is None


# ---------------------------------------------------------------- keys
def _idb_key(raw: bytes):
    from ccl_chromium_reader.ccl_chromium_indexeddb import IdbKey

    return IdbKey(raw)


def _number(value: float) -> bytes:
    return b"\x03" + struct.pack("<d", value)


@pytest.mark.parametrize("raw, expected", [
    (b"\x01\x02\x00k\x001", ("k1", "string")),
    (_number(42.0), ("42", "number")),
    (_number(-1.5), ("-1.5", "number")),
    (b"\x02" + struct.pack("<d", 1704164645678.0), ("2024-01-02T03:04:05.678Z", "date")),
    (b"\x06\x02\xab\xcd", ("0xabcd", "binary")),
    (b"\x04\x02" + b"\x01\x01\x00a" + _number(7.0), ('["a", 7]', "array")),
    (b"\x00", ("", "null")),
])
def test_format_idb_key(raw, expected):
    assert format_idb_key(_idb_key(raw)) == expected


def test_format_idb_key_plain_values():
    assert format_idb_key("text") == ("text", "string")
    assert format_idb_key(float("inf")) == ("Infinity", "number")
    assert format_idb_key(datetime(2024, 1, 2)) == ("2024-01-02T00:00:00.000Z", "date")


# ---------------------------------------------------------------- Firefox
def test_firefox_writes_the_database_and_analyses_its_values(tmp_path, evidence_db, monkeypatch, collector):
    _, result, callbacks = ingest("firefox_browser_storage", tmp_path, evidence_db, monkeypatch)

    databases = rows(evidence_db, "SELECT * FROM indexeddb_databases")
    assert len(databases) == 1
    database = databases[0]
    assert database["browser"] == "firefox"
    assert database["origin"] == "https://a.example"
    assert database["database_name"] == "mydb"
    assert database["database_version"] == 1
    assert json.loads(database["object_stores"]) == ["store1"]
    assert database["total_entries"] == 2
    assert database["partition_index"] == 1
    assert database["source_path"].endswith("/idb.sqlite")

    entries = rows(evidence_db, "SELECT * FROM indexeddb_entries ORDER BY id")
    assert [(entry["object_store"], entry["key"], entry["value"], entry["notes"]) for entry in entries] == [
        ("store1", "k1", '{"u":"https://idb.example/"}', None), ("store1", "k2", "second", None),
        # The row of the index, with the key of its record (#258)
        ("store1 (index by_name)", "k1", "b'0obnf'", "source=index_data; key and value as Firefox encodes them, not decoded"),
    ]
    assert {entry["database_id"] for entry in entries} == {database["id"]}

    # The values are analysed: the URL in the first record is found
    urls = rows(evidence_db, "SELECT * FROM urls WHERE discovered_by = 'firefox_storage_indexeddb'")
    assert [url["url"] for url in urls] == ["https://idb.example/"]

    assert result.counts["indexeddb"] == 3
    assert ("info", "Ingested 1 IndexedDB databases with 2 entries and 1 index rows") in callbacks.logs
    assert callbacks.errors == [] and callbacks.warnings() == []
    assert collector.report_ingested.call_args.kwargs["indexeddb_databases"] == 1
    assert finish_status(collector) == "success"


def test_firefox_origin_from_the_database_table(tmp_path, evidence_db, monkeypatch, collector):
    """A file whose folder gave no origin takes the one in its database table."""
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    FIXTURES["firefox_browser_storage"].build(output_dir, monkeypatch)
    manifest = json.loads((output_dir / "manifest.json").read_text())
    for location in manifest["storage_locations"]:
        if location["storage_type"] == "indexeddb":
            location["origin"] = None
    (output_dir / "manifest.json").write_text(json.dumps(manifest))
    type(registry().get("firefox_browser_storage"))().run_ingestion(
        output_dir, evidence_db, 1, {"evidence_id": 1, "evidence_label": "evidence"}, Callbacks()
    )
    assert [row["origin"] for row in rows(evidence_db, "SELECT origin FROM indexeddb_databases")] == [
        "https://a.example"
    ]


def test_firefox_extraction_copies_indexeddb_files(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch
):
    profile = "Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/abc.default-release"
    manifest = run_extractor(
        "firefox_browser_storage", extractor_registry, case_context, evidence_db,
        tmp_path, monkeypatch, [f"{profile}/storage/default/https+++a.example+8443/idb/123abc.sqlite"],
    )
    [location] = manifest["storage_locations"]
    assert location["copy_status"] == "ok"
    assert location["storage_type"] == "indexeddb"
    assert location["origin"] == "https://a.example:8443"
    # The path is relative to the output folder (#174)
    assert (tmp_path / "output" / location["extracted_path"]).is_file()
    assert manifest["status"] == "ok"


def test_firefox_copy_of_a_file_without_origin(tmp_path):
    """The copy step names a file without an origin ``unknown`` (it failed
    on ``None.replace`` before #139)."""
    evidence_fs = Mock()
    evidence_fs.read_file.return_value = b"data"
    listed_read_through_read_file(evidence_fs)
    result = firefox_discovery.extract_storage_file(
        evidence_fs,
        {"logical_path": "/p/idb/1.sqlite", "browser": "firefox", "profile": "abc.default",
         "storage_type": "indexeddb", "storage_format": "indexeddb", "origin": None, "partition_index": 1},
        tmp_path, Mock(),
    )
    assert result["copy_status"] == "ok"
    assert result["extracted_path"].endswith("_indexeddb_unknown.sqlite")


# ---------------------------------------------------------------- failures
def assert_database_reported(name, callbacks, reason):
    if name == "firefox_browser_storage":
        [error] = callbacks.errors
        assert error.startswith("Failed to ingest ") and "/idb.sqlite (copy idb.sqlite)" in error and reason in error
    else:
        reason = reason.replace("<", "\\x3c").replace(">", "\\x3e")
        warnings = callbacks.warnings()
        assert any("IndexedDB database not written" in message and "mydb" in message
                   and reason in message for message in warnings), warnings


@pytest.mark.parametrize("name", EXTRACTORS)
def test_a_database_that_cannot_be_written_is_reported(name, tmp_path, evidence_db, monkeypatch, collector):
    """Neither the database row nor any of its entries is left; the run log
    names it, the statistics count it and the run ends partial. The rest of
    the run is written."""
    import core.database

    def fail(*args, **kwargs):
        raise RuntimeError("disk <full>")

    monkeypatch.setattr(core.database, "insert_indexeddb_entries", fail)
    _, result, callbacks = ingest(name, tmp_path, evidence_db, monkeypatch)

    assert rows(evidence_db, "SELECT * FROM indexeddb_databases") == []
    assert rows(evidence_db, "SELECT * FROM indexeddb_entries") == []
    assert rows(evidence_db, "SELECT * FROM local_storage") != []
    assert result.counts["indexeddb"] == 0

    assert_database_reported(name, callbacks, "disk <full>")
    # Firefox has one database per file, and the file is the unit that failed
    failed = "files" if name == "firefox_browser_storage" else "indexeddb_databases"
    assert collector.report_failed.call_args.kwargs[failed] == 1
    assert finish_status(collector) == "partial"


def test_chromium_image_that_cannot_be_written_is_reported(tmp_path, evidence_db, monkeypatch, collector):
    import core.database

    def fail(*args, **kwargs):
        raise RuntimeError("no image")

    monkeypatch.setattr(core.database, "insert_image_with_discovery", fail)
    _, result, callbacks = ingest("chromium_browser_storage", tmp_path, evidence_db, monkeypatch)

    assert len(rows(evidence_db, "SELECT * FROM indexeddb_databases")) == 1
    assert result.counts["images"] == 0
    assert any("IndexedDB image not written" in message and "/store1/img" in message
               for message in callbacks.warnings())
    assert collector.report_failed.call_args.kwargs["images"] == 1
    assert finish_status(collector) == "partial"


@pytest.mark.parametrize("name", EXTRACTORS)
def test_a_half_written_database_is_taken_back(name, tmp_path, evidence_db, monkeypatch, collector):
    """A database whose entries fail after some were written leaves neither
    its row nor any of its entries; the rest of the run is kept and the
    ingestion ends partial."""
    import core.database

    real_write = core.database.insert_indexeddb_entries

    def write_some_then_fail(conn, evidence_id, entries, **kwargs):
        real_write(conn, evidence_id, list(entries)[:1], **kwargs)
        raise RuntimeError("disk I/O error")

    monkeypatch.setattr(core.database, "insert_indexeddb_entries", write_some_then_fail)

    _, result, callbacks = ingest(name, tmp_path, evidence_db, monkeypatch)

    assert result.status == "partial"
    assert rows(evidence_db, "SELECT * FROM indexeddb_databases") == []
    assert rows(evidence_db, "SELECT * FROM indexeddb_entries") == []
    assert rows(evidence_db, "SELECT * FROM local_storage") != []
    assert_database_reported(name, callbacks, "disk I/O error")
