"""Chromium Cache: an entry gets the time of the index of its own cache (#162).

The ingestion reads the simple cache index (``index-dir/the-real-index``) of
every cache of a run and gives an entry file the last-used time its index
holds for the entry's hash. Since #162 a run copies the disk cache and
Service Worker CacheStorage of every browser and profile, so one run holds
many caches; the same hash in two of them is the same URL key in two caches,
used at different times. The lookup is kept per cache (partition and cache
folder): an entry is looked up in the index of its own cache only.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from extractors.browser.chromium.cache._ingestion import index_scope
from extractors.browser.chromium.cache._schemas import (
    SIMPLE_INDEX_MAGIC,
    WINDOWS_EPOCH_OFFSET_MICROSECONDS,
)
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.extractors.browser.chromium.test_cache_index import _build_index
from tests.extractors.reingest_fixtures.chromium import _simple_cache_entry
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data"
DISK_CACHE = f"{CHROME}/Default/Cache/Cache_Data"
OTHER_PROFILE_DISK_CACHE = f"{CHROME}/Profile 1/Cache/Cache_Data"
CACHE_STORAGE = (
    f"{CHROME}/Default/Service Worker/CacheStorage/"
    "0a1b2c3d4e5f60718293a4b5c6d7e8f9a0b1c2d3/7f6e5d4c-3b2a-1908-a7b6-c5d4e3f2a1b0"
)
# The same key hash in each cache
ENTRY_HASH = 0x0123456789ABCDEF
ENTRY_FILE = f"{ENTRY_HASH:016x}_0"
HEADERS = b"HTTP/1.1 200 OK\nContent-Type: text/html\n\n"


def at(*fields: int) -> datetime:
    return datetime(*fields, tzinfo=timezone.utc)


def real_index(last_used: datetime) -> bytes:
    """A V9 simple cache index with the one entry ENTRY_HASH."""
    since_1601 = int(last_used.timestamp()) * 1_000_000 + WINDOWS_EPOCH_OFFSET_MICROSECONDS
    return _build_index(
        magic=SIMPLE_INDEX_MAGIC, version=9,
        entries=[(ENTRY_HASH, since_1601, 1, 0)], entry_struct_fmt="<QqII",
        cache_last_modified_us=since_1601,
    )


def add_cache(conn, evidence_id: int, root: Path, folder: str, url: str, last_used: datetime) -> None:
    """A simple cache folder with one entry (``url``) and its real index."""
    files = {
        "index": b"not the real index",
        ENTRY_FILE: _simple_cache_entry(url, b"<html></html>", HEADERS),
        "index-dir/the-real-index": real_index(last_used),
    }
    for name, data in files.items():
        write_file(root, f"{folder}/{name}", data)
        add_to_file_list(conn, evidence_id, f"/{folder}/{name}", 1)


def extract_and_ingest(tmp_path, root, evidence_db, case_context):
    output_dir = tmp_path / "output"
    ok = CacheSimpleExtractor().run_extraction(
        PartitionFS(root, 1), output_dir,
        {"evidence_conn": evidence_db, "evidence_id": case_context.evidence_id}, mock_callbacks(),
    )
    assert ok is True
    CacheSimpleExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, mock_callbacks(),
    )
    return {
        url: (datetime.fromisoformat(first), datetime.fromisoformat(last))
        for url, first, last in evidence_db.execute("SELECT url, first_seen_utc, last_seen_utc FROM urls")
    }


@pytest.mark.parametrize("first_folder, second_folder", [
    (DISK_CACHE, CACHE_STORAGE),
    (DISK_CACHE, OTHER_PROFILE_DISK_CACHE),
], ids=["disk-cache-and-cache-storage", "two-profiles"])
def test_each_entry_gets_the_time_of_its_own_index(
    first_folder, second_folder, tmp_path, evidence_db, case_context, monkeypatch
):
    """Before: one lookup for the run; the later of the two times went to both."""
    search_only(monkeypatch, "cache_simple", ("chrome",))
    root = tmp_path / "p1"
    earlier, later = at(2025, 1, 2, 3, 4, 5), at(2025, 6, 7, 8, 9, 10)
    add_cache(evidence_db, case_context.evidence_id, root, first_folder, "https://first.example/", earlier)
    add_cache(evidence_db, case_context.evidence_id, root, second_folder, "https://second.example/", later)

    seen = extract_and_ingest(tmp_path, root, evidence_db, case_context)

    assert seen == {
        "https://first.example/": (earlier, earlier),
        "https://second.example/": (later, later),
    }


class TestIndexScope:
    """The cache an index or entry file of the manifest belongs to."""

    @pytest.mark.parametrize("name", ["index-dir/the-real-index", "index", ENTRY_FILE, "f_000001"])
    def test_files_of_one_cache_have_one_scope(self, name):
        entry = {"source_path": f"/{DISK_CACHE}/{name}", "partition_index": 2}

        assert index_scope(entry) == (2, f"/{DISK_CACHE}")

    def test_same_folder_on_another_partition_is_another_cache(self):
        first = {"source_path": f"/{DISK_CACHE}/{ENTRY_FILE}", "partition_index": 1}
        second = {"source_path": f"/{DISK_CACHE}/{ENTRY_FILE}", "partition_index": 2}

        assert index_scope(first) != index_scope(second)

    def test_logical_path_of_an_entry_without_source_path(self):
        entry = {"logical_path": f"C:\\{DISK_CACHE}\\{ENTRY_FILE}".replace("/", "\\"), "partition_index": 1}

        assert index_scope(entry) == (1, f"C:/{DISK_CACHE}")

    def test_entry_without_a_path_has_no_scope(self):
        """No index time then; there is no run-wide fallback."""
        assert index_scope({"partition_index": 1}) is None
