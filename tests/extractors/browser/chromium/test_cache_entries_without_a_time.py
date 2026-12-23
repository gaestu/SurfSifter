"""Chromium Cache: an entry without a time gives a URL without a time (#256).

Before, the URL got the time of the analysis, or 1970 when the simple cache
index has the entry with no time in it.
"""
from __future__ import annotations

import io
import json
import sqlite3
import struct
from pathlib import Path

import pytest
from PIL import Image

from core.database.helpers.tags import insert_tag, insert_tag_association
from extractors.browser.chromium.cache._appcache_ingestion import _read_appcache_index
from extractors.browser.chromium.cache._schemas import SIMPLE_INDEX_MAGIC, WINDOWS_EPOCH_OFFSET_MICROSECONDS
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.extractors.browser.chromium.test_cache_index import _build_index
from tests.extractors.cache.test_cache_appcache_ingestion import _create_appcache_index
from tests.extractors.reingest_fixtures.chromium import _blockfile_cache, _simple_cache_entry
from tests.fixtures.files_not_read import RUN_ID, RunLog

SECONDS = 1_700_000_000
TIME = SECONDS * 1_000_000 + WINDOWS_EPOCH_OFFSET_MICROSECONDS
ISO = "2023-11-14T22:13:20+00:00"
HEADERS = b"HTTP/1.1 200 OK\nContent-Type: image/png\n\n"
CACHE = "Users/a/AppData/Local/Google/Chrome/User Data/Default"


def _png() -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (8, 8), (200, 10, 10)).save(buffer, "PNG")
    return buffer.getvalue()


class CacheRun:
    """The output of an extraction, and ingestions of it."""

    def __init__(self, output_dir: Path, evidence_db, case_context) -> None:
        self.output_dir = output_dir
        self.evidence_db = evidence_db
        self.case_context = case_context

    def write(self, folder: str) -> None:
        """The manifest for all files below the run folder; ``folder`` is
        the folder of the cache in the evidence."""
        run_dir = self.output_dir / RUN_ID
        files = []
        for path in sorted(p for p in run_dir.rglob("*") if p.is_file()):
            inside = path.relative_to(run_dir).as_posix()
            simple = path.name.endswith("_0")
            files.append({
                "extracted_path": path.relative_to(self.output_dir).as_posix(),
                "source_path": f"{CACHE}/{folder}/{inside}", "logical_path": f"{CACHE}/{folder}/{inside}",
                "browser": "chrome", "profile": "Default", "artifact_type": "cache_simple", "partition_index": 1,
                "file_type": "entry" if simple else "index" if "index" in path.name.lower() else "block",
                "entry_hash": path.name[:16] if simple else None,
                "size_bytes": path.stat().st_size, "md5": "0" * 32, "sha256": "0" * 64,
            })
        (run_dir / "manifest.json").write_text(json.dumps({
            "run_id": RUN_ID, "extractor": "cache_simple", "status": "ok", "files": files,
            "extraction_timestamp_utc": "2026-12-23T00:00:00+00:00",
        }))

    def ingest(self) -> list[tuple]:
        """All of the URL rows but their ids."""
        log = RunLog()
        result = CacheSimpleExtractor().run_ingestion(
            self.output_dir, self.evidence_db, self.case_context.evidence_id,
            {"evidence_label": self.case_context.evidence_label}, log,
        )
        assert (result.status, log.errors) == ("success", [])
        rows = self.evidence_db.execute("SELECT * FROM urls ORDER BY id")
        names = [column[0] for column in rows.description]
        return [
            tuple(value for name, value in zip(names, row) if name not in ("id", "created_at_utc"))
            for row in rows.fetchall()
        ]

    def times(self) -> dict:
        return {
            url: (first, last)
            for url, first, last in self.evidence_db.execute("SELECT url, first_seen_utc, last_seen_utc FROM urls")
        }


@pytest.fixture
def run(tmp_path, evidence_db, case_context) -> CacheRun:
    return CacheRun(tmp_path / "output", evidence_db, case_context)


def _simple_cache(run: CacheRun, index: dict[int, int], count: int) -> None:
    """``count`` entries with the hashes 1, 2, …; ``index``: hash -> the
    last-used field of its index entry."""
    folder = run.output_dir / RUN_ID
    (folder / "index-dir").mkdir(parents=True)
    for number in range(1, count + 1):
        (folder / f"{number:016x}_0").write_bytes(
            _simple_cache_entry(f"https://site{number}.example/", _png() + bytes([number]), HEADERS)
        )
    (folder / "index-dir" / "the-real-index").write_bytes(_build_index(
        magic=SIMPLE_INDEX_MAGIC, version=9, entries=[(*entry, 256) for entry in index.items()],
        entry_struct_fmt="<QqQ",
    ))
    run.write("Cache/Cache_Data")


def test_simple_cache(run) -> None:
    """1 has a time, 2 has 0 (not set), 3 the size of a trailer (as in the
    cache of a CacheStorage), 4 is not in the index."""
    _simple_cache(run, {1: TIME, 2: 0, 3: 4096}, count=4)

    first = run.ingest()

    assert run.times() == {
        "https://site1.example/": (ISO, ISO),
        "https://site2.example/": (None, None),
        "https://site3.example/": (None, None),
        "https://site4.example/": (None, None),
    }
    details = [json.loads(row[0]) for row in run.evidence_db.execute("SELECT tags FROM urls ORDER BY url")]
    assert [detail["last_used_time"] for detail in details] == [ISO, None, None, None]
    assert run.ingest() == first


def test_picture_of_a_simple_cache_entry_without_a_time(run) -> None:
    _simple_cache(run, {1: TIME, 2: 0, 3: 4096}, count=4)
    run.ingest()
    query = "SELECT i.ts_utc, d.cache_response_time FROM images i JOIN image_discoveries d ON d.image_id = i.id"
    assert sorted(map(tuple, run.evidence_db.execute(query)), key=str) == [(ISO, ISO)] + [(None, None)] * 3


def test_blockfile(run) -> None:
    """The first entry has a creation time, the second none."""
    folder = run.output_dir / RUN_ID
    _blockfile_cache(folder, ["https://with.example/", "https://without.example/"])
    data = bytearray((folder / "data_1").read_bytes())
    struct.pack_into("<Q", data, 8192 + 24, TIME)
    (folder / "data_1").write_bytes(data)
    run.write("Cache")

    first = run.ingest()

    assert run.times() == {"https://with.example/": (ISO, ISO), "https://without.example/": (None, None)}
    assert run.ingest() == first


GROUPS = [
    # group_id, origin, manifest, created, last access
    (1, "https://a.example/", "https://a.example/m", TIME, TIME + 60_000_000),
    (2, "https://b.example/", "https://b.example/m", TIME, 0),
    (3, "https://c.example/", "https://c.example/m", 0, 0),
]
# cache_id -> group_id: a group gets a new cache each time its site updates it
CACHES = {7: 1, 3: 2, 1: 3}
ENTRIES = [
    # cache_id, url, flags, response_id, response_size
    (7, "https://a.example/", 1, 10, 100),
    (3, "https://b.example/", 1, 11, 100),
    (1, "https://c.example/", 1, 12, 100),
    # A cache that no group has
    (2, "https://d.example/", 1, 13, 100),
]
APPCACHE_TIMES = {
    "https://a.example/": "2023-11-14T22:14:20+00:00",
    "https://b.example/": ISO,
    "https://c.example/": None,
    "https://d.example/": None,
}


def _appcache_index(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    _create_appcache_index(path, groups=GROUPS, entries=ENTRIES)
    conn = sqlite3.connect(path)
    conn.execute("DELETE FROM Caches")
    conn.executemany("INSERT INTO Caches (cache_id, group_id) VALUES (?, ?)", CACHES.items())
    conn.commit()
    conn.close()


def test_appcache(run) -> None:
    """An entry has the time of the group its cache belongs to. The id of
    the cache was looked up among the ids of the groups before."""
    root = run.output_dir / RUN_ID / "Application Cache"
    _appcache_index(root / "Index")
    _blockfile_cache(root / "Cache", ["10"])
    run.write("x")

    first = run.ingest()

    assert run.times() == {url: (time, time) for url, time in APPCACHE_TIMES.items()}
    assert run.ingest() == first


def test_appcache_time_that_is_no_number(tmp_path) -> None:
    """It costs its own time, not the times and addresses of all groups."""
    path = tmp_path / "Index"
    _appcache_index(path)
    conn = sqlite3.connect(path)
    conn.execute("UPDATE Groups SET last_access_time = 'x', creation_time = x'00' WHERE group_id = 1")
    conn.commit()
    conn.close()
    entries = {entry["url"]: entry for entry in _read_appcache_index(path)["response_id_to_entry"].values()}
    first, second = entries["https://a.example/"], entries["https://b.example/"]
    assert (first["group_time"], first["manifest_url"]) == (None, "https://a.example/m")
    assert (second["group_time"].isoformat(), second["manifest_url"]) == (ISO, "https://b.example/m")


def test_appcache_entry_has_the_manifest_of_its_group(tmp_path) -> None:
    _appcache_index(tmp_path / "Index")
    entries = _read_appcache_index(tmp_path / "Index")["response_id_to_entry"]
    assert {entry["url"]: entry["manifest_url"] for entry in entries.values()} == {
        "https://a.example/": "https://a.example/m", "https://b.example/": "https://b.example/m",
        "https://c.example/": "https://c.example/m", "https://d.example/": None,
    }


def test_a_tag_stays_on_a_url_whose_time_is_corrected(run) -> None:
    """An earlier version stored the time of the ingestion or 1970, and
    another size in the details."""
    _simple_cache(run, {2: 0}, count=2)
    run.ingest()
    evidence_id = run.case_context.evidence_id
    tag_id = insert_tag(run.evidence_db, evidence_id, "seen")
    for url_id, time in ((1, "2026-03-02T19:08:08+00:00"), (2, "1970-01-01T00:00:00+00:00")):
        run.evidence_db.execute(
            "UPDATE urls SET first_seen_utc = ?, last_seen_utc = ?, tags = ? WHERE url = ?",
            (time, time, json.dumps({"index_entry_size": 65536}), f"https://site{url_id}.example/"),
        )
        [(row_id,)] = run.evidence_db.execute(
            "SELECT id FROM urls WHERE url = ?", (f"https://site{url_id}.example/",)
        ).fetchall()
        insert_tag_association(run.evidence_db, tag_id, evidence_id, "url", row_id)
    run.evidence_db.commit()

    run.ingest()

    assert sorted(tuple(row) for row in run.evidence_db.execute(
        "SELECT u.url, u.first_seen_utc FROM urls u JOIN tag_associations t"
        " ON t.artifact_id = u.id AND t.artifact_type = 'url'"
    )) == [("https://site1.example/", None), ("https://site2.example/", None)]
