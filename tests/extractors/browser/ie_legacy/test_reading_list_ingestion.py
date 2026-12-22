"""
Edge Legacy Reading List ingestion (#138).

Entries are written to ``bookmarks`` and ``urls`` with their date in the UTC
ISO 8601 form of the other bookmark extractors. An entry, file or URL batch
that cannot be written is counted, named in the run log and ends the file or
run ``partial``/``error``, never ``ok`` with fewer records. The ingestion
reports it as an error, so it does not end ``success`` either (#155).
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors.browser.ie_legacy.reading_list import EdgeReadingListExtractor
from extractors.browser.ie_legacy.reading_list import extractor as reading_list_module
from tests.fixtures.file_list_discovery import logged_texts, mock_callbacks

RUN_ID = "20240101T000000_rl138"
EVIDENCE_ID = 1
LOGICAL_PATH = (
    "C:/Users/alice/AppData/Local/Packages/Microsoft.MicrosoftEdge_8wekyb3d8bbwe/"
    "AC/MicrosoftEdge/User/Default/ReadingList/readinglist.json"
)


@pytest.fixture
def evidence_conn(evidence_db):
    """An evidence database as the application opens it (evidence id 1)."""
    return evidence_db


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def write_run(out: Path, files: dict) -> None:
    """Write one extracted file per name and a manifest that lists them."""
    entries = []
    for name, content in files.items():
        path = out / name
        path.write_bytes(content if isinstance(content, bytes) else content.encode())
        entries.append({
            "extracted_path": name,
            "logical_path": LOGICAL_PATH.replace("readinglist.json", name),
            "browser": "edge_legacy",
            "user": "alice",
            "partition_index": 2,
            "size_bytes": path.stat().st_size,
            "md5": "0" * 32,
            "sha256": "0" * 64,
        })
    manifest = {"run_id": RUN_ID, "status": "ok", "files": entries}
    (out / "manifest.json").write_text(json.dumps(manifest))


def ingest(out: Path, conn, callbacks=None):
    callbacks = callbacks or mock_callbacks()
    result = EdgeReadingListExtractor().run_ingestion(
        out, conn, EVIDENCE_ID, {"evidence_label": "E1"}, callbacks
    )
    return result, callbacks


def rows(conn, sql):
    return [dict(row) for row in conn.execute(sql, (RUN_ID,))]


def warnings(callbacks):
    return [c.args[0] for c in callbacks.on_log.call_args_list if c.args[1:] == ("warning",)]


TWO_ENTRIES = json.dumps([
    {"url": "https://rl-a.example/page", "title": "A", "dateAdded": 1614852000},
    {"url": "https://rl-b.example/", "title": "B", "dateAdded": "2021-03-04T12:00:00+02:00"},
])


def test_entries_written_to_bookmarks_and_urls(tmp_path, evidence_conn, collector):
    write_run(tmp_path, {"readinglist.json": TWO_ENTRIES})

    result, callbacks = ingest(tmp_path, evidence_conn)

    assert result.status == "success"
    assert result.counts == {"bookmarks": 2, "urls": 2, "failed_files": 0}
    bookmarks = rows(evidence_conn, "SELECT * FROM bookmarks WHERE run_id = ? ORDER BY url")
    assert [(b["url"], b["title"], b["date_added_utc"]) for b in bookmarks] == [
        ("https://rl-a.example/page", "A", "2021-03-04T10:00:00+00:00"),
        ("https://rl-b.example/", "B", "2021-03-04T10:00:00+00:00"),
    ]
    for bookmark in bookmarks:
        assert bookmark["evidence_id"] == EVIDENCE_ID
        assert bookmark["browser"] == "edge_legacy"
        assert bookmark["profile"] == "alice"
        assert bookmark["folder_path"] == "Reading List"
        assert bookmark["source_path"] == LOGICAL_PATH
        assert bookmark["partition_index"] == 2
        assert bookmark["discovered_by"].endswith(f":{RUN_ID}")
        assert bookmark["notes"] is None

    urls = rows(evidence_conn, "SELECT * FROM urls WHERE run_id = ? ORDER BY url")
    assert [(u["url"], u["domain"], u["first_seen_utc"], u["source_path"]) for u in urls] == [
        ("https://rl-a.example/page", "rl-a.example", "2021-03-04T10:00:00+00:00", LOGICAL_PATH),
        ("https://rl-b.example/", "rl-b.example", "2021-03-04T10:00:00+00:00", LOGICAL_PATH),
    ]

    inventory = rows(evidence_conn, "SELECT * FROM browser_cache_inventory WHERE run_id = ?")
    assert [(i["ingestion_status"], i["records_parsed"], i["ingestion_notes"]) for i in inventory] == [
        ("ok", 2, None)
    ]
    assert warnings(callbacks) == []
    collector.finish_run.assert_called_once_with(EVIDENCE_ID, "edge_reading_list", status="success")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1614852000, "2021-03-04T10:00:00+00:00"),                 # Unix seconds
        (1614852000000, "2021-03-04T10:00:00+00:00"),              # Unix milliseconds
        ("1614852000000", "2021-03-04T10:00:00+00:00"),            # digit string, ms
        ("1614852000", "2021-03-04T10:00:00+00:00"),               # digit string, s
        (13259325600000000, "2021-03-04T10:00:00+00:00"),          # WebKit microseconds
        ("2021-03-04T10:00:00Z", "2021-03-04T10:00:00+00:00"),
        ("2021-03-04T11:00:00+01:00", "2021-03-04T10:00:00+00:00"),
        ("2021-03-04T10:00:00", "2021-03-04T10:00:00+00:00"),      # no zone: UTC
        ("2021-03-04 10:00:00.500000", "2021-03-04T10:00:00.500000+00:00"),
        (None, None),
        ("", None),
        (0, None),
        ("not a date", None),
        ("2021-13-45", None),
        (True, None),
        (float("nan"), None),
    ],
)
def test_parse_timestamp(value, expected):
    assert EdgeReadingListExtractor()._parse_timestamp(value) == expected


@pytest.mark.parametrize(
    ("value", "unparsed"),
    [
        (1614852000, None),
        (None, None),
        ("", None),
        (0, None),
        ("0", None),
        ("last tuesday", "last tuesday"),
        ("2021-13-45", "2021-13-45"),
        ("None", "None"),
        ("1" * 5000, "1" * 5000),  # over Python's int() digit limit
        ({"$date": "x"}, '{"$date": "x"}'),
    ],
)
def test_unreadable_date_is_kept(value, unparsed):
    assert EdgeReadingListExtractor()._date_fields(value)["date_unparsed"] == unparsed


def test_unparsed_date_goes_to_notes(tmp_path, evidence_conn, collector):
    content = json.dumps([{"url": "https://rl-a.example/", "title": "A", "dateAdded": "last tuesday"}])
    write_run(tmp_path, {"readinglist.json": content})

    ingest(tmp_path, evidence_conn)

    (bookmark,) = rows(evidence_conn, "SELECT * FROM bookmarks WHERE run_id = ?")
    assert bookmark["date_added_utc"] is None
    assert bookmark["notes"] == "date_added (unparsed): last tuesday"


def failing_insert(fail_url):
    """insert_bookmark_row that raises for one URL."""
    real = reading_list_module.insert_bookmark_row

    def insert(conn, *args, **kwargs):
        if kwargs.get("url") == fail_url:
            raise sqlite3.IntegrityError("bookmark rejected")
        return real(conn, *args, **kwargs)

    return insert


def test_failed_entry_is_counted_and_named(tmp_path, evidence_conn, collector, monkeypatch):
    monkeypatch.setattr(reading_list_module, "insert_bookmark_row", failing_insert("https://rl-b.example/"))
    write_run(tmp_path, {"readinglist.json": TWO_ENTRIES})

    result, callbacks = ingest(tmp_path, evidence_conn)

    assert result.counts == {"bookmarks": 1, "urls": 1, "failed_files": 0}
    # The entry that was not written is reported: the ingestion is partial
    assert result.status == "partial"
    assert any("1 of 2 Reading List entries not inserted" in text for text in result.missing)
    assert [r["url"] for r in rows(evidence_conn, "SELECT url FROM bookmarks WHERE run_id = ?")] == [
        "https://rl-a.example/page"
    ]
    # The URL of an entry that was not written is not cross-posted either
    assert [r["url"] for r in rows(evidence_conn, "SELECT url FROM urls WHERE run_id = ?")] == [
        "https://rl-a.example/page"
    ]
    (inventory,) = rows(evidence_conn, "SELECT * FROM browser_cache_inventory WHERE run_id = ?")
    assert inventory["ingestion_status"] == "partial"
    assert inventory["records_parsed"] == 1
    assert inventory["ingestion_notes"] == (
        "1 of 2 Reading List entries not inserted; first error: bookmark rejected"
    )
    logged = warnings(callbacks)
    assert any("https://rl-b.example/" in text and "bookmark rejected" in text for text in logged)
    assert "Ingested 1 Reading List entries, 1 URLs; 1 entries not inserted" in logged
    collector.report_failed.assert_called_once_with(EVIDENCE_ID, "edge_reading_list", records=1)
    collector.finish_run.assert_called_once_with(EVIDENCE_ID, "edge_reading_list", status="partial")


def test_no_entry_written_keeps_the_inventory_row(tmp_path, evidence_conn, collector, monkeypatch):
    def always_fail(*args, **kwargs):
        raise TypeError("unexpected keyword argument")

    monkeypatch.setattr(reading_list_module, "insert_bookmark_row", always_fail)
    write_run(tmp_path, {"readinglist.json": TWO_ENTRIES})

    result, callbacks = ingest(tmp_path, evidence_conn)

    assert result.counts == {"bookmarks": 0, "urls": 0, "failed_files": 0}
    # Reported; the inventory row of the file is kept with its status
    assert result.status == "partial"
    callbacks.on_error.assert_called_once()
    (inventory,) = rows(evidence_conn, "SELECT * FROM browser_cache_inventory WHERE run_id = ?")
    assert (inventory["ingestion_status"], inventory["records_parsed"]) == ("error", 0)
    assert inventory["ingestion_notes"].startswith("2 of 2 Reading List entries not inserted")
    assert len([t for t in warnings(callbacks) if t.startswith("Reading List entry not inserted")]) == 2
    collector.finish_run.assert_called_once_with(EVIDENCE_ID, "edge_reading_list", status="partial")


def test_entry_text_is_log_safe(tmp_path, evidence_conn, collector, monkeypatch):
    bad_url = "https://rl.example/\nFAKE LOG LINE <b>"
    monkeypatch.setattr(reading_list_module, "insert_bookmark_row", failing_insert(bad_url))
    write_run(tmp_path, {"readinglist.json": json.dumps([{"url": bad_url, "title": "X"}])})

    _, callbacks = ingest(tmp_path, evidence_conn)

    for text in logged_texts(callbacks):
        assert "\n" not in text and "<" not in text


def test_unreadable_file_ends_error(tmp_path, evidence_conn, collector, monkeypatch):
    write_run(tmp_path, {"readinglist.json": TWO_ENTRIES, "other.json": TWO_ENTRIES})
    real_read = Path.read_bytes

    def read_bytes(self):
        if self.name == "readinglist.json":
            raise OSError("read failed")
        return real_read(self)

    monkeypatch.setattr(Path, "read_bytes", read_bytes)

    result, callbacks = ingest(tmp_path, evidence_conn)

    assert result.counts["bookmarks"] == 2
    assert result.status == "partial"
    inventory = {
        Path(i["extracted_path"]).name: i
        for i in rows(evidence_conn, "SELECT * FROM browser_cache_inventory WHERE run_id = ?")
    }
    assert inventory["readinglist.json"]["ingestion_status"] == "error"
    assert inventory["readinglist.json"]["ingestion_notes"] == "read failed"
    assert inventory["other.json"]["ingestion_status"] == "ok"
    callbacks.on_error.assert_called_once()
    collector.finish_run.assert_called_once_with(EVIDENCE_ID, "edge_reading_list", status="partial")


def test_failed_urls_cross_post_is_reported(tmp_path, evidence_conn, collector, monkeypatch):
    """The bookmarks are kept; the URLs that could not be written make the
    ingestion partial (#155)."""
    def fail_urls(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(reading_list_module, "insert_urls", fail_urls)
    write_run(tmp_path, {"readinglist.json": TWO_ENTRIES})

    result, callbacks = ingest(tmp_path, evidence_conn)

    assert result.counts == {"bookmarks": 2, "urls": 0, "failed_files": 0}
    assert result.status == "partial"
    assert len(rows(evidence_conn, "SELECT id FROM bookmarks WHERE run_id = ?")) == 2
    assert rows(evidence_conn, "SELECT id FROM urls WHERE run_id = ?") == []
    assert any("urls table" in text and "database is locked" in text for text in result.missing)
    collector.finish_run.assert_called_once_with(EVIDENCE_ID, "edge_reading_list", status="partial")


def test_inventory_status_failure_does_not_stop_the_run(tmp_path, evidence_conn, collector, monkeypatch):
    """A failed status update of one file does not stop the other files."""
    write_run(tmp_path, {"readinglist.json": TWO_ENTRIES, "other.json": TWO_ENTRIES})
    real_update = reading_list_module.update_inventory_ingestion_status
    calls = []

    def update(conn, **kwargs):
        calls.append(kwargs["status"])
        if len(calls) <= 2:
            raise sqlite3.OperationalError("database is locked")
        return real_update(conn, **kwargs)

    monkeypatch.setattr(reading_list_module, "update_inventory_ingestion_status", update)

    result, callbacks = ingest(tmp_path, evidence_conn)

    assert calls == ["ok", "error", "ok"]
    assert result.counts["bookmarks"] == 2
    assert result.status == "partial"
    # The rows of the file whose status could not be written are taken back
    assert len(rows(evidence_conn, "SELECT id FROM bookmarks WHERE run_id = ?")) == 2
    assert len(rows(evidence_conn, "SELECT id FROM urls WHERE run_id = ?")) == 2
    assert any("Browser Inventory" in text and "database is locked" in text for text in warnings(callbacks))
    collector.finish_run.assert_called_once_with(EVIDENCE_ID, "edge_reading_list", status="partial")
