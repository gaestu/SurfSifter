"""Firefox Cache: deleted cache files are recovered with icat (issue #121).

The file list also lists cache files whose name is deleted. They used to be
left out. Now:

- discovery keeps them, with the File List's ``realloc`` marker and size;
- ``select_deleted`` reads with icat only a deleted row that has an inode, a
  size that is not 0 and a record that no live cache file has; the others
  are listed under ``skipped_deleted`` with the reason. Without icat none is
  read, and the run is ``partial`` only if one of them has an inode;
- a recovered copy is checked against its name: Firefox names an entry file
  after the SHA1 of its key (``content_check``);
- a failed icat read of a deleted file is not a failed copy: the run stays
  ``ok``, the entry has the error and the icat record, and a note says so;
- the manifest has a ``deleted_files`` block with the counts;
- ingestion takes nothing from a copy whose content may belong to another
  file (``withheld_from_ingestion``), and notes on the rows of a recovered
  file that it was recovered and its body is not verified
  (``body_verified: false``). No image is carved from a recovered file, a
  recovered index or journal is not parsed (``withheld_from_index``), and a
  recovered entry file is never the entry file of an index row.

No real icat or image is used: ``subprocess.run`` of the icat strategy is
replaced by a function that writes prepared cache2 bytes.
"""
from __future__ import annotations

import hashlib
import io
import json
import sqlite3
import struct
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.extracted_files_audit import _build_browser_metadata_json
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache._index import FLAG_INITIALIZED, INDEX_VERSION_A
from extractors.browser.firefox.cache.deleted_files import (
    CHECK_MATCH,
    CHECK_MISMATCH,
    CHECK_NOT_A_CACHE_ENTRY,
    CHECK_NOT_CHECKED,
    DELETED_NO_ICAT_REASON,
    DELETED_NO_INODE_REASON,
    DELETED_SAME_RECORD_REASON,
    DELETED_SIZE_ZERO_REASON,
    RECOVERED_NOTE,
    DeletedFileCounts,
    check_content,
    deleted_block,
    record_deleted_results,
    record_skipped_deleted,
    select_deleted,
    withheld_from_index,
    withheld_from_ingestion,
)
from extractors.browser.firefox.cache import parser as parser_module
from extractors.browser.firefox.cache.parser import read_key_sha1
from extractors.browser.firefox.cache.strategies import SequentialExtractionStrategy
from extractors.browser.firefox.cache.strategies import icat as icat_module
from extractors.browser.firefox.cache.strategies.base import DiscoveredFile
from extractors.browser.firefox.cache.strategies.icat import UNKNOWN_OFFSET_REASON
from extractors._shared.file_list_marks import REALLOC_METADATA
from tests.fixtures.cache2.generate_fixtures import create_cache2_entry
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

RUN_ID = "20260101_000000"
ICAT = "/usr/bin/icat"
CACHE2 = (
    "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/cache2"
)
CACHE_DIR = f"{CACHE2}/entries"
# Sector offset of partition 1 (1 MiB)
PARTITION_1_SECTORS = 2048
FAILED_STDERR = "icat: Error reading image file (tsk_fs_attr_read: Invalid address)\n"

KEY_LIVE = ":http://example.com/live.js"
KEY_RECOVERED = ":http://example.com/recovered.js"
KEY_REALLOC = ":http://example.com/realloc.js"
# A reused record: the name stands for KEY_NAMED, the record holds KEY_OTHER
KEY_NAMED = ":http://example.com/named.js"
KEY_OTHER = ":http://example.com/other.js"
KEY_FAILING = ":http://example.com/failing.js"


def entry_name(key: str) -> str:
    """The name Firefox gives the entry file of a key: SHA1, upper-case hex."""
    return hashlib.sha1(key.encode("utf-8")).hexdigest().upper()


def entry_bytes(key: str, body: bytes = b"var x = 1;", content_type: str = "text/javascript") -> bytes:
    return create_cache2_entry(
        body=body,
        cache_key=key,
        elements={"response-head": f"HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\n"},
    )


def entry_path(key: str) -> str:
    return f"{CACHE_DIR}/{entry_name(key)}"


def png_bytes(color=(200, 10, 10)) -> bytes:
    from PIL import Image

    buffer = io.BytesIO()
    Image.new("RGB", (8, 8), color).save(buffer, format="PNG")
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# select_deleted
# ---------------------------------------------------------------------------


def deleted(path: str, inode, size=1000, partition_index=1, realloc=False) -> DiscoveredFile:
    return DiscoveredFile(
        path=path, partition_index=partition_index, inode=inode,
        deleted=True, realloc=realloc, size_bytes=size,
    )


def live(path: str, inode, partition_index=1) -> DiscoveredFile:
    return DiscoveredFile(path=path, partition_index=partition_index, inode=inode)


class TestSelectDeleted:
    def test_recoverable_row_is_read(self):
        row = deleted("cache2/entries/A", 201)

        to_read, skipped = select_deleted([row], [], icat_usable=True)

        assert to_read == [row]
        assert skipped == []

    def test_row_without_inode(self):
        row = deleted("cache2/entries/A", None)

        to_read, skipped = select_deleted([row], [], icat_usable=True)

        assert to_read == []
        assert skipped == [{
            "logical_path": "cache2/entries/A",
            "partition_index": 1,
            "inode": None,
            "reason": DELETED_NO_INODE_REASON,
        }]

    def test_inode_zero_is_no_inode(self):
        """DiscoveredFile turns an inode below 1 into None (#119)."""
        row = deleted("cache2/entries/A", 0)
        assert row.inode is None

        to_read, skipped = select_deleted([row], [], icat_usable=True)

        assert to_read == []
        assert [s["reason"] for s in skipped] == [DELETED_NO_INODE_REASON]
        assert skipped[0]["inode"] is None

    def test_size_zero(self):
        row = deleted("cache2/entries/A", 201, size=0)

        to_read, skipped = select_deleted([row], [], icat_usable=True)

        assert to_read == []
        assert skipped == [{
            "logical_path": "cache2/entries/A",
            "partition_index": 1,
            "inode": 201,
            "reason": DELETED_SIZE_ZERO_REASON,
        }]

    def test_unknown_size_is_read(self):
        row = deleted("cache2/entries/A", 201, size=None)

        to_read, skipped = select_deleted([row], [], icat_usable=True)

        assert to_read == [row]
        assert skipped == []

    def test_same_record_as_a_live_file_is_skipped(self):
        """A name left behind by a rename (index.tmp -> index): the record is
        the live file's."""
        row = deleted("cache2/index.tmp", 300)
        live_index = live("cache2/index", 300)

        to_read, skipped = select_deleted([row], [live_index], icat_usable=True)

        assert to_read == []
        assert skipped == [{
            "logical_path": "cache2/index.tmp",
            "partition_index": 1,
            "inode": 300,
            "reason": DELETED_SAME_RECORD_REASON.format(path="cache2/index"),
        }]
        assert "cache2/index" in skipped[0]["reason"]

    def test_reason_names_the_first_live_file_of_the_record(self):
        row = deleted("cache2/index.tmp", 300)

        _, skipped = select_deleted(
            [row], [live("cache2/index", 300), live("cache2/other", 300)], icat_usable=True,
        )

        assert skipped[0]["reason"] == DELETED_SAME_RECORD_REASON.format(path="cache2/index")

    def test_same_inode_on_another_partition_is_read(self):
        row = deleted("cache2/entries/A", 300, partition_index=2)

        to_read, skipped = select_deleted(
            [row], [live("cache2/index", 300, partition_index=1)], icat_usable=True,
        )

        assert to_read == [row]
        assert skipped == []

    def test_live_file_without_inode_is_no_record(self):
        row = deleted("cache2/entries/A", 300)

        to_read, _ = select_deleted([row], [live("cache2/index", None)], icat_usable=True)

        assert to_read == [row]

    def test_without_icat_every_row_is_skipped(self):
        """A row without an inode keeps its own reason: it could not be read
        with icat either. Every row with an inode gets the no-icat reason,
        before its size or record is looked at."""
        rows = [
            deleted("cache2/entries/A", 201),
            deleted("cache2/entries/B", None),
            deleted("cache2/entries/C", 203, size=0),
            deleted("cache2/entries/D", 300),
        ]

        to_read, skipped = select_deleted(rows, [live("cache2/index", 300)], icat_usable=False)

        assert to_read == []
        assert [(s["logical_path"], s["inode"], s["reason"]) for s in skipped] == [
            ("cache2/entries/A", 201, DELETED_NO_ICAT_REASON),
            ("cache2/entries/B", None, DELETED_NO_INODE_REASON),
            ("cache2/entries/C", 203, DELETED_NO_ICAT_REASON),
            ("cache2/entries/D", 300, DELETED_NO_ICAT_REASON),
        ]

    def test_order_is_kept(self):
        rows = [
            deleted("cache2/entries/E", 205),
            deleted("cache2/entries/D", None),
            deleted("cache2/entries/C", 203),
            deleted("cache2/entries/B", 202, size=0),
            deleted("cache2/entries/A", 201),
        ]

        to_read, skipped = select_deleted(rows, [], icat_usable=True)

        assert [f.path for f in to_read] == [
            "cache2/entries/E", "cache2/entries/C", "cache2/entries/A",
        ]
        assert [s["logical_path"] for s in skipped] == ["cache2/entries/D", "cache2/entries/B"]

    def test_accepts_iterators(self):
        rows = [deleted("cache2/entries/A", 201), deleted("cache2/entries/B", 202)]

        to_read, _ = select_deleted(iter(rows), iter([live("cache2/index", 202)]), icat_usable=True)

        assert [f.path for f in to_read] == ["cache2/entries/A"]


# ---------------------------------------------------------------------------
# check_content and key_sha1
# ---------------------------------------------------------------------------


class TestCheckContent:
    def write(self, tmp_path: Path, content: bytes) -> Path:
        copy = tmp_path / "copy"
        copy.write_bytes(content)
        return copy

    def test_entry_of_its_name_matches(self, tmp_path):
        copy = self.write(tmp_path, entry_bytes(KEY_RECOVERED))

        assert check_content(copy, entry_path(KEY_RECOVERED).lstrip("/")) == CHECK_MATCH

    def test_lower_case_name_matches(self, tmp_path):
        copy = self.write(tmp_path, entry_bytes(KEY_RECOVERED))
        name = entry_name(KEY_RECOVERED).lower()

        assert check_content(copy, f"cache2/entries/{name}") == CHECK_MATCH

    def test_windows_separators_in_the_source_path(self, tmp_path):
        copy = self.write(tmp_path, entry_bytes(KEY_RECOVERED))
        path = f"Users\\alice\\cache2\\entries\\{entry_name(KEY_RECOVERED)}"

        assert check_content(copy, path) == CHECK_MATCH

    def test_entry_of_another_key_is_a_mismatch(self, tmp_path):
        copy = self.write(tmp_path, entry_bytes(KEY_OTHER))

        assert check_content(copy, entry_path(KEY_NAMED)) == CHECK_MISMATCH

    @pytest.mark.parametrize("content", [
        b"garbage that is no cache2 entry at all",
        b"\x00" * 4096,
        b"",
    ])
    def test_content_that_is_no_cache_entry(self, tmp_path, content):
        copy = self.write(tmp_path, content)

        assert check_content(copy, entry_path(KEY_NAMED)) == CHECK_NOT_A_CACHE_ENTRY

    @pytest.mark.parametrize("name", [
        "index",
        "index.log",
        "12345",  # doomed files are numbered
        "A" * 39,
        "A" * 41,
        "G" * 40,  # not hex
    ])
    def test_name_that_is_no_entry_hash_is_not_checked(self, tmp_path, name):
        # Even a valid entry is not checked: the name says nothing about it
        copy = self.write(tmp_path, entry_bytes(KEY_RECOVERED))

        assert check_content(copy, f"{CACHE2}/doomed/{name}") == CHECK_NOT_CHECKED

    def test_hex_name_followed_by_a_newline_is_not_checked(self, tmp_path):
        """The whole name must be the hash (fullmatch; "$" would accept a
        trailing newline)."""
        copy = self.write(tmp_path, entry_bytes(KEY_RECOVERED))
        name = entry_name(KEY_RECOVERED) + "\n"

        assert check_content(copy, f"cache2/entries/{name}") == CHECK_NOT_CHECKED

    def test_missing_copy_is_no_cache_entry(self, tmp_path):
        assert check_content(tmp_path / "missing", entry_path(KEY_RECOVERED)) == (
            CHECK_NOT_A_CACHE_ENTRY
        )


def cache2_tail(key_bytes: bytes, body_size: int) -> bytes:
    """The part of a cache2 entry after a body of ``body_size`` bytes:
    checksum, chunk hashes, header, key and elements, then the offset of the
    metadata (as ``create_cache2_entry`` builds it)."""
    chunk = 262144
    hash_count = (body_size + chunk - 1) // chunk if body_size else 0
    header = struct.pack(">7I", 2, 1, 1700000000, 0, 1000, 0xFFFFFFFF, len(key_bytes))
    header += struct.pack(">I", 0)
    metadata = b"\x00" * 4 + b"\x00\x00" * hash_count + header + key_bytes + b"\x00"
    return metadata + struct.pack(">I", body_size)


class TestReadKeySha1:
    @pytest.mark.parametrize("key", [
        KEY_RECOVERED,
        "O^partitionKey=%28https%2Cexample.com%29,:https://example.com/logo.png",
        "a,:https://example.com/\u00e9t\u00e9.png",
    ])
    def test_sha1_of_the_raw_key_bytes(self, tmp_path, key):
        path = tmp_path / "entry"
        path.write_bytes(entry_bytes(key))

        assert read_key_sha1(path) == hashlib.sha1(key.encode("utf-8")).hexdigest().upper()

    def test_version_1_header(self, tmp_path):
        path = tmp_path / "entry"
        path.write_bytes(create_cache2_entry(body=b"x", cache_key=KEY_RECOVERED, version=1))

        assert read_key_sha1(path) == entry_name(KEY_RECOVERED)

    def test_entry_without_body(self, tmp_path):
        path = tmp_path / "entry"
        path.write_bytes(create_cache2_entry(body=b"", cache_key=KEY_RECOVERED))

        assert read_key_sha1(path) == entry_name(KEY_RECOVERED)

    @pytest.mark.parametrize("content", [
        b"\x00" * 64,
        b"garbage that is no cache2 entry at all",
        b"",
        b"abc",  # shorter than the offset field
        b"\x00\x00\x00\x00",  # only an offset
    ])
    def test_content_that_is_no_entry(self, tmp_path, content):
        path = tmp_path / "entry"
        path.write_bytes(content)

        assert read_key_sha1(path) is None

    def test_key_size_zero(self, tmp_path):
        path = tmp_path / "entry"
        path.write_bytes(b"body" + cache2_tail(b"", 4))

        assert read_key_sha1(path) is None

    def test_key_size_past_the_end(self, tmp_path):
        tail = cache2_tail(b"key", 4)
        # key_size is the seventh header field
        header_offset = 4 + 2  # checksum, one chunk hash
        key_size_at = header_offset + 24
        tail = tail[:key_size_at] + struct.pack(">I", 10_000) + tail[key_size_at + 4:]
        path = tmp_path / "entry"
        path.write_bytes(b"body" + tail)

        assert read_key_sha1(path) is None

    def test_offset_past_the_end(self, tmp_path):
        path = tmp_path / "entry"
        path.write_bytes(b"some body" + struct.pack(">I", 0xFFFFFF00))

        assert read_key_sha1(path) is None

    def test_missing_file(self, tmp_path):
        assert read_key_sha1(tmp_path / "missing") is None

    def test_folder(self, tmp_path):
        assert read_key_sha1(tmp_path) is None

    def test_big_file_is_not_read_whole(self, tmp_path, monkeypatch):
        """
        A reused record can hold a file of any size. A sparse body of 256 MiB
        and a key of 1.5 MiB (hashed in parts): only the header and the key
        are read.
        """
        body_size = 256 * 1024 * 1024
        key = b"k" * (1024 * 1024 + 512 * 1024)
        path = tmp_path / "big"
        with open(path, "wb") as f:
            f.truncate(body_size)
            f.seek(body_size)
            f.write(cache2_tail(key, body_size))

        read_sizes = []
        real_open = open

        class CountingFile:
            def __init__(self, f):
                self._f = f

            def read(self, size=-1):
                data = self._f.read(size)
                read_sizes.append(len(data))
                return data

            def __getattr__(self, name):
                return getattr(self._f, name)

            def __enter__(self):
                self._f.__enter__()
                return self

            def __exit__(self, *exc):
                return self._f.__exit__(*exc)

        monkeypatch.setattr(
            parser_module, "open",
            lambda *args, **kwargs: CountingFile(real_open(*args, **kwargs)),
            raising=False,
        )

        assert read_key_sha1(path) == hashlib.sha1(key).hexdigest().upper()
        assert sum(read_sizes) < len(key) + 1024
        # In parts of at most 1 MiB
        assert max(read_sizes) <= 1024 * 1024


# ---------------------------------------------------------------------------
# withheld_from_ingestion
# ---------------------------------------------------------------------------


class TestWithheldFromIngestion:
    @pytest.mark.parametrize(("entry", "withheld"), [
        # Files that are not deleted are never withheld
        ({}, False),
        ({"content_check": CHECK_MISMATCH}, False),
        ({"deleted": False, "realloc": True, "content_check": CHECK_NOT_A_CACHE_ENTRY}, False),
        # Recovered files
        ({"deleted": True, "content_check": CHECK_MATCH}, False),
        ({"deleted": True, "content_check": CHECK_NOT_CHECKED}, False),
        ({"deleted": True, "content_check": CHECK_MISMATCH}, True),
        ({"deleted": True, "content_check": CHECK_NOT_A_CACHE_ENTRY}, True),
        # Record allocated again: only a match is ingested
        ({"deleted": True, "realloc": True, "content_check": CHECK_MATCH}, False),
        ({"deleted": True, "realloc": True, "content_check": CHECK_NOT_CHECKED}, True),
        ({"deleted": True, "realloc": True, "content_check": CHECK_MISMATCH}, True),
        ({"deleted": True, "realloc": True}, True),
        # Entries of older runs have none of the keys
        ({"source_path": "x", "extracted_path": "x", "success": True}, False),
        # A deleted entry without a check (no copy)
        ({"deleted": True}, False),
    ])
    def test_truth_table(self, entry, withheld):
        assert withheld_from_ingestion(entry) is withheld


class TestWithheldFromIndex:
    @pytest.mark.parametrize(("entry", "withheld"), [
        ({"deleted": True, "artifact_type": "cache_index"}, True),
        ({"deleted": True, "artifact_type": "cache_journal"}, True),
        ({"deleted": True, "artifact_type": "cache_index", "content_check": CHECK_NOT_CHECKED}, True),
        ({"artifact_type": "cache_index"}, False),
        ({"deleted": False, "artifact_type": "cache_journal"}, False),
        ({"deleted": True, "artifact_type": "cache_firefox"}, False),
        ({"deleted": True, "artifact_type": "cache_doomed"}, False),
        ({"deleted": True}, False),
    ])
    def test_truth_table(self, entry, withheld):
        assert withheld_from_index(entry) is withheld


def skipped_row(reason, inode=201):
    return {"logical_path": "cache2/entries/A", "partition_index": 1, "inode": inode, "reason": reason}


class TestRecordSkippedDeleted:
    def test_nothing_skipped_adds_nothing(self):
        record = {"status": "ok"}
        callbacks = mock_callbacks()

        record_skipped_deleted(record, callbacks, [], icat_used=False)

        assert record == {"status": "ok"}
        callbacks.on_log.assert_not_called()

    def test_with_icat_the_status_stays(self):
        record = {"status": "ok", "notes": ["earlier"]}
        callbacks = mock_callbacks()
        rows = [skipped_row(DELETED_NO_INODE_REASON, None), skipped_row(DELETED_SIZE_ZERO_REASON)]

        record_skipped_deleted(record, callbacks, rows, icat_used=True)

        note = "2 deleted cache file(s) cannot be recovered; skipped_deleted gives the reason"
        assert record == {"status": "ok", "notes": ["earlier", note], "skipped_deleted": rows}
        callbacks.on_log.assert_called_once_with(note, level="info")

    def test_without_icat_a_row_with_an_inode_makes_the_run_partial(self):
        record = {"status": "ok"}
        callbacks = mock_callbacks()
        rows = [skipped_row(DELETED_NO_ICAT_REASON), skipped_row(DELETED_NO_INODE_REASON, None)]

        record_skipped_deleted(record, callbacks, rows, icat_used=False)

        note = (
            "2 deleted cache file(s) not recovered; skipped_deleted gives the reason. "
            "1 of them have an inode and could be read, but deleted files are read only "
            "with SleuthKit icat from an E01/Ex01 image, and icat cannot be used for this run"
        )
        assert record["status"] == "partial"
        assert record["notes"] == [note]
        callbacks.on_log.assert_called_once_with(note, level="warning")

    def test_without_icat_rows_without_inode_leave_the_status(self):
        record = {"status": "ok"}
        callbacks = mock_callbacks()

        record_skipped_deleted(
            record, callbacks, [skipped_row(DELETED_NO_INODE_REASON, None)], icat_used=False,
        )

        assert record["status"] == "ok"
        assert callbacks.on_log.call_args.kwargs["level"] == "info"

    def test_a_partial_run_stays_partial(self):
        record = {"status": "partial"}

        record_skipped_deleted(
            record, mock_callbacks(), [skipped_row(DELETED_NO_INODE_REASON, None)], icat_used=False,
        )

        assert record["status"] == "partial"


class TestRecordDeletedResults:
    def test_nothing_discovered_adds_nothing(self):
        record = {"status": "ok"}

        record_deleted_results(
            record, mock_callbacks(), discovered=0, skipped=0, partition_skipped=0,
            counts=DeletedFileCounts(),
        )

        assert record == {"status": "ok"}

    def test_block_and_note_of_failed_reads(self):
        record = {"status": "ok"}
        callbacks = mock_callbacks()
        counts = DeletedFileCounts()
        counts.count_copy(CHECK_MATCH)
        counts.count_copy(CHECK_MISMATCH)
        counts.count_copy(CHECK_MATCH)
        counts.failed = 1

        record_deleted_results(
            record, callbacks, discovered=6, skipped=1, partition_skipped=1, counts=counts,
        )

        note = (
            "1 deleted cache file(s) could not be read with icat; "
            "their entries under files give the error"
        )
        assert record["status"] == "ok"
        assert record["notes"] == [note]
        callbacks.on_log.assert_called_once_with(note)
        assert record["deleted_files"] == deleted_block(
            discovered=6, skipped=1, copied=3, failed=1,
            checks={CHECK_MATCH: 2, CHECK_MISMATCH: 1}, partition_skipped=1,
        )

    def test_no_note_without_failed_reads(self):
        record = {"status": "ok"}
        counts = DeletedFileCounts()
        counts.count_copy(CHECK_NOT_CHECKED)

        record_deleted_results(
            record, mock_callbacks(), discovered=1, skipped=0, partition_skipped=0, counts=counts,
        )

        assert "notes" not in record
        assert record["deleted_files"]["copied"] == 1
        assert record["deleted_files"]["content_check"][CHECK_NOT_CHECKED] == 1


class TestDeletedBlock:
    def test_partition_skipped(self):
        block = deleted_block(
            discovered=2, skipped=0, copied=1, failed=0, checks={}, partition_skipped=1,
        )

        assert block["partition_skipped"] == 1
        assert block["discovered"] == 2

    def test_every_check_is_counted(self):
        block = deleted_block(
            discovered=5, skipped=1, copied=3, failed=1,
            checks={CHECK_MATCH: 2, CHECK_MISMATCH: 1},
        )

        assert block == {
            "discovered": 5,
            "skipped": 1,
            "partition_skipped": 0,
            "copied": 3,
            "failed": 1,
            "content_check": {
                CHECK_MATCH: 2,
                CHECK_MISMATCH: 1,
                CHECK_NOT_A_CACHE_ENTRY: 0,
                CHECK_NOT_CHECKED: 0,
            },
        }


# ---------------------------------------------------------------------------
# _build_browser_metadata_json (extracted_files)
# ---------------------------------------------------------------------------


class TestExtractedFilesMetadata:
    def test_recovered_file_keys(self):
        metadata = _build_browser_metadata_json({
            "profile": "p",
            "deleted": True,
            "realloc": True,
            "content_check": CHECK_MISMATCH,
            "body_verified": False,
        })

        assert json.loads(metadata) == {
            "profile": "p",
            "deleted": True,
            "realloc": True,
            "content_check": CHECK_MISMATCH,
            "body_verified": False,
        }

    def test_only_the_keys_that_are_set(self):
        assert json.loads(_build_browser_metadata_json(
            {"deleted": True, "content_check": CHECK_MATCH}
        )) == {"deleted": True, "content_check": CHECK_MATCH}

    def test_live_file_has_nothing_extra(self):
        metadata = _build_browser_metadata_json({
            "profile": "p", "deleted": False, "realloc": False, "content_check": None,
            "body_verified": None,
        })

        assert json.loads(metadata) == {"profile": "p"}

    def test_no_metadata_at_all(self):
        assert _build_browser_metadata_json({"source_path": "x"}) is None


# ---------------------------------------------------------------------------
# A run of the extractor
# ---------------------------------------------------------------------------


@pytest.fixture
def collector(monkeypatch):
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def output_dir(case_context):
    evidence_dir = case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent
    return evidence_dir / "cache_firefox"


@pytest.fixture
def icat_tool(monkeypatch):
    """icat is available at ICAT, partition 1 starts at PARTITION_1_SECTORS."""
    monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
    monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: ICAT)
    monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: "The Sleuth Kit ver 4.12.1")
    monkeypatch.setattr(
        "core.evidence_fs.list_ewf_partitions",
        lambda ewf_paths: [{"index": 1, "offset": PARTITION_1_SECTORS * 512}],
    )


def fake_icat(monkeypatch, contents: dict, failing=()):
    """Replace subprocess.run in the icat strategy: icat writes
    ``contents[inode]``; the inodes in ``failing`` exit 1 with FAILED_STDERR.
    Gives the inodes icat was run on."""
    inodes = []

    def run(cmd, stdout=None, stderr=None, timeout=None, env=None):
        inode = int(cmd[-1])
        inodes.append(inode)
        if inode in failing:
            return subprocess.CompletedProcess(cmd, 1, stderr=FAILED_STDERR.encode())
        stdout.write(contents[inode])
        return subprocess.CompletedProcess(cmd, 0, stderr=b"")

    monkeypatch.setattr(icat_module.subprocess, "run", run)
    return inodes


def add_cache_file(conn, evidence_id, path, inode=None, *, deleted=False, size=None,
                   realloc=False, partition_index=1):
    """A file list row as the File List writes it (deleted flag, size,
    realloc metadata)."""
    add_to_file_list(
        conn, evidence_id, path, partition_index,
        inode=None if inode is None else str(inode), import_source="fls",
    )
    conn.execute(
        "UPDATE file_list SET deleted = ?, size_bytes = ?, metadata = ? "
        "WHERE file_path = ? AND partition_index = ?",
        (1 if deleted else 0, size, REALLOC_METADATA if realloc else None, path, partition_index),
    )
    conn.commit()


def run(evidence_fs, output_dir, case_context, evidence_conn, callbacks=None):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
        "evidence_conn": evidence_conn,
    }
    callbacks = callbacks or mock_callbacks()
    ok = CacheFirefoxExtractor().run_extraction(evidence_fs, output_dir, config, callbacks)
    return ok, callbacks


def read_manifest(output_dir, name="manifest.json"):
    return json.loads((output_dir / RUN_ID / name).read_text())


def entries_by_inode(manifest):
    return {e["inode"]: e for e in manifest["files"] if e.get("inode") is not None}


def extracted_files_metadata(conn) -> dict:
    """metadata_json of the extracted_files rows of the run, by inode."""
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT source_inode, metadata_json FROM extracted_files "
        "WHERE extractor_name = 'cache_firefox' AND run_id = ?", (RUN_ID,)
    ).fetchall()
    conn.row_factory = None
    return {
        int(row["source_inode"]): json.loads(row["metadata_json"]) if row["metadata_json"] else {}
        for row in rows
    }


def info_notes(callbacks) -> list[str]:
    return [str(c.args[0]) for c in callbacks.on_log.call_args_list if c.args]


# Paths of the scenario below
LIVE = entry_path(KEY_LIVE)
RECOVERED = entry_path(KEY_RECOVERED)
REUSED = entry_path(KEY_NAMED)
REALLOCATED = entry_path(KEY_REALLOC)
FAILING = entry_path(KEY_FAILING)
NO_INODE = f"{CACHE_DIR}/{'D' * 40}"
SIZE_ZERO = f"{CACHE_DIR}/{'E' * 40}"
SAME_RECORD = f"{CACHE_DIR}/{'F' * 40}"

ICAT_CONTENTS = {
    101: entry_bytes(KEY_LIVE),
    201: entry_bytes(KEY_RECOVERED),
    202: entry_bytes(KEY_OTHER),
    203: entry_bytes(KEY_REALLOC),
}


@pytest.fixture
def scenario(tmp_path, case_context, evidence_db):
    """One live cache file and seven deleted rows on partition 1:

    - 201 recovered (its own entry), 202 reused (another key's entry),
      203 realloc (its own entry), 204 icat fails;
    - no inode, size 0 (206), same record as the live file (101): skipped.

    Every file is also on the open partition, so a read through the
    filesystem would copy it.
    """
    evidence_id = case_context.evidence_id
    add_cache_file(evidence_db, evidence_id, LIVE, 101)
    add_cache_file(evidence_db, evidence_id, RECOVERED, 201, deleted=True, size=1000)
    add_cache_file(evidence_db, evidence_id, REUSED, 202, deleted=True, size=1000)
    add_cache_file(evidence_db, evidence_id, REALLOCATED, 203, deleted=True, size=1000, realloc=True)
    add_cache_file(evidence_db, evidence_id, FAILING, 204, deleted=True, size=1000)
    add_cache_file(evidence_db, evidence_id, NO_INODE, None, deleted=True, size=1000)
    add_cache_file(evidence_db, evidence_id, SIZE_ZERO, 206, deleted=True, size=0)
    add_cache_file(evidence_db, evidence_id, SAME_RECORD, 101, deleted=True, size=1000)
    root = tmp_path / "partition1"
    for path in (LIVE, RECOVERED, REUSED, REALLOCATED, FAILING, NO_INODE, SIZE_ZERO, SAME_RECORD):
        write_file(root, path.lstrip("/"), b"read through the filesystem")
    return PartitionFS(root, 1, EWF_PATHS)


class TestRunWithIcat:
    @pytest.fixture
    def result(self, scenario, output_dir, case_context, evidence_db, collector, icat_tool,
               monkeypatch):
        inodes = fake_icat(monkeypatch, ICAT_CONTENTS, failing={204})
        ok, callbacks = run(scenario, output_dir, case_context, evidence_db)
        return ok, callbacks, read_manifest(output_dir), inodes

    def test_status_stays_ok(self, result, collector):
        ok, _callbacks, manifest, inodes = result

        assert ok is True
        assert manifest["extraction_mode"] == "icat"
        assert manifest["status"] == "ok"
        assert "failed_files" not in manifest
        assert "skipped_files" not in manifest
        assert collector.finish_run.call_args.kwargs["status"] == "success"
        # icat ran on the live file and the four deleted files it can read
        assert sorted(inodes) == [101, 201, 202, 203, 204]

    def test_recovered_entry(self, result, output_dir):
        _ok, _callbacks, manifest, _ = result

        entry = entries_by_inode(manifest)[201]
        assert entry["success"] is True
        assert entry["deleted"] is True
        assert entry["content_check"] == CHECK_MATCH
        assert entry["body_verified"] is False
        assert "realloc" not in entry
        assert entry["source_path"] == RECOVERED.lstrip("/")
        assert (output_dir / RUN_ID / entry["extracted_path"]).read_bytes() == ICAT_CONTENTS[201]
        assert entry["md5"] == hashlib.md5(ICAT_CONTENTS[201]).hexdigest()

    def test_reused_record_is_a_mismatch_and_its_copy_is_kept(self, result, output_dir):
        _ok, _callbacks, manifest, _ = result

        entry = entries_by_inode(manifest)[202]
        assert entry["success"] is True
        assert entry["deleted"] is True
        assert entry["content_check"] == CHECK_MISMATCH
        copy = output_dir / RUN_ID / entry["extracted_path"]
        assert copy.read_bytes() == ICAT_CONTENTS[202]
        assert entry["sha256"] == hashlib.sha256(ICAT_CONTENTS[202]).hexdigest()

    def test_reallocated_record(self, result):
        _ok, _callbacks, manifest, _ = result

        entry = entries_by_inode(manifest)[203]
        assert entry["deleted"] is True
        assert entry["realloc"] is True
        assert entry["content_check"] == CHECK_MATCH

    def test_live_entry_has_no_deleted_keys(self, result):
        _ok, _callbacks, manifest, _ = result

        entry = entries_by_inode(manifest)[101]
        assert entry["success"] is True
        assert entry["source_path"] == LIVE.lstrip("/")
        for key in ("deleted", "realloc", "content_check", "body_verified"):
            assert key not in entry

    def test_failed_read_of_a_deleted_file(self, result):
        """The entry has the error and the icat record; a note, no partial."""
        _ok, callbacks, manifest, _ = result

        entry = entries_by_inode(manifest)[204]
        assert entry["success"] is False
        assert entry["deleted"] is True
        assert entry["error"] == FAILED_STDERR[:200]
        assert "extracted_path" not in entry
        assert "content_check" not in entry
        # Only a copy has a body that could be verified
        assert "body_verified" not in entry
        assert entry["icat"] == {
            "command": [ICAT, "-o", str(PARTITION_1_SECTORS), str(EWF_PATHS[0]), "204"],
            "offset_sectors": PARTITION_1_SECTORS,
            "exit_code": 1,
            "stderr": FAILED_STDERR,
        }
        note = (
            "1 deleted cache file(s) could not be read with icat; "
            "their entries under files give the error"
        )
        assert note in manifest["notes"]
        assert note in info_notes(callbacks)
        assert not any(n.startswith("Failed to copy") for n in manifest["notes"])
        assert manifest["total_errors"] == 1
        assert manifest["icat"]["failed_calls"] == 1

    def test_skipped_deleted_rows(self, result):
        _ok, callbacks, manifest, _ = result

        assert sorted(manifest["skipped_deleted"], key=lambda s: s["logical_path"]) == [
            {
                "logical_path": NO_INODE.lstrip("/"),
                "partition_index": 1,
                "inode": None,
                "reason": DELETED_NO_INODE_REASON,
            },
            {
                "logical_path": SIZE_ZERO.lstrip("/"),
                "partition_index": 1,
                "inode": 206,
                "reason": DELETED_SIZE_ZERO_REASON,
            },
            {
                "logical_path": SAME_RECORD.lstrip("/"),
                "partition_index": 1,
                "inode": 101,
                "reason": DELETED_SAME_RECORD_REASON.format(path=LIVE.lstrip("/")),
            },
        ]
        note = "3 deleted cache file(s) cannot be recovered; skipped_deleted gives the reason"
        assert note in manifest["notes"]
        assert note in info_notes(callbacks)
        # No skipped row is in files
        paths = {e["source_path"] for e in manifest["files"]}
        assert not paths & {p.lstrip("/") for p in (NO_INODE, SIZE_ZERO, SAME_RECORD)}

    def test_no_file_is_read_through_the_filesystem(self, result, scenario):
        """The deleted row without an inode is not read from the open
        partition, as a live file without an inode is (#111)."""
        assert scenario.read_paths == []

    def test_deleted_files_block(self, result):
        _ok, _callbacks, manifest, _ = result

        assert manifest["deleted_files"] == {
            "discovered": 7,
            "skipped": 3,
            "partition_skipped": 0,
            "copied": 3,
            "failed": 1,
            "content_check": {
                CHECK_MATCH: 2,
                CHECK_MISMATCH: 1,
                CHECK_NOT_A_CACHE_ENTRY: 0,
                CHECK_NOT_CHECKED: 0,
            },
        }

    def test_extracted_files_metadata(self, result, evidence_db):
        metadata = extracted_files_metadata(evidence_db)

        assert metadata[201]["deleted"] is True
        assert metadata[201]["content_check"] == CHECK_MATCH
        assert metadata[201]["body_verified"] is False
        assert "realloc" not in metadata[201]
        assert metadata[202]["content_check"] == CHECK_MISMATCH
        assert metadata[202]["body_verified"] is False
        assert metadata[203]["realloc"] is True
        assert metadata[204]["deleted"] is True
        assert "content_check" not in metadata[204]
        assert "body_verified" not in metadata[204]
        for key in ("deleted", "realloc", "content_check", "body_verified"):
            assert key not in metadata[101]


class TestRunWithIcatEdgeCases:
    def test_live_file_failure_still_makes_the_run_partial(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """Regression: only deleted files are taken out of the errors."""
        evidence_id = case_context.evidence_id
        add_cache_file(evidence_db, evidence_id, LIVE, 101)
        add_cache_file(evidence_db, evidence_id, RECOVERED, 201, deleted=True, size=1000)
        fake_icat(monkeypatch, ICAT_CONTENTS, failing={101})

        ok, _ = run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        assert (
            "Failed to copy 1 cache file(s); their entries under files give the error"
            in manifest["notes"]
        )
        assert manifest["deleted_files"]["copied"] == 1
        assert manifest["deleted_files"]["failed"] == 0
        assert entries_by_inode(manifest)[201]["content_check"] == CHECK_MATCH
        assert collector.finish_run.call_args.kwargs["status"] == "partial"

    def test_live_and_deleted_failures(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        evidence_id = case_context.evidence_id
        add_cache_file(evidence_db, evidence_id, LIVE, 101)
        add_cache_file(evidence_db, evidence_id, RECOVERED, 201, deleted=True, size=1000)
        fake_icat(monkeypatch, ICAT_CONTENTS, failing={101, 201})

        run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert manifest["status"] == "partial"
        assert "Failed to copy 1 cache file(s); their entries under files give the error" in manifest["notes"]
        assert (
            "1 deleted cache file(s) could not be read with icat; "
            "their entries under files give the error"
        ) in manifest["notes"]
        assert manifest["total_errors"] == 2

    def test_only_deleted_files_are_read_with_icat(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """Without live files the strategy is chosen from the deleted ones."""
        add_cache_file(evidence_db, case_context.evidence_id, RECOVERED, 201, deleted=True, size=1000)
        fake_icat(monkeypatch, ICAT_CONTENTS)

        ok, _ = run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["extraction_mode"] == "icat"
        assert manifest["status"] == "ok"
        [entry] = manifest["files"]
        assert entry["deleted"] is True
        assert entry["content_check"] == CHECK_MATCH
        assert "skipped_deleted" not in manifest

    def test_deleted_file_that_is_no_cache_entry(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        add_cache_file(evidence_db, case_context.evidence_id, LIVE, 101)
        add_cache_file(evidence_db, case_context.evidence_id, RECOVERED, 201, deleted=True, size=1000)
        fake_icat(monkeypatch, {101: ICAT_CONTENTS[101], 201: b"\x00" * 1000})

        run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert entries_by_inode(manifest)[201]["content_check"] == CHECK_NOT_A_CACHE_ENTRY
        assert manifest["deleted_files"]["content_check"][CHECK_NOT_A_CACHE_ENTRY] == 1

    @pytest.mark.parametrize("own_name", ["manifest.part-0001.jsonl", "manifest.json", "carved_images"])
    def test_icat_copy_never_gets_a_name_of_the_run_folder(
        self, own_name, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """
        icat writes into the file it is given. A cache file named like the
        part file of the manifest used to be written into that part file,
        and one named like the manifest was replaced by the manifest.
        """
        named_like_own = f"{LIVE.rsplit('/', 1)[0]}/{own_name}"
        add_cache_file(evidence_db, case_context.evidence_id, LIVE, 101)
        add_cache_file(evidence_db, case_context.evidence_id, named_like_own, 102)
        fake_icat(monkeypatch, {101: ICAT_CONTENTS[101], 102: b"cache entry"})

        run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context, evidence_db)

        entries = entries_by_inode(read_manifest(output_dir))
        assert set(entries) == {101, 102}
        assert entries[102]["extracted_path"] == f"{own_name}_1"
        assert (output_dir / RUN_ID / f"{own_name}_1").read_bytes() == b"cache entry"

    def test_run_without_deleted_files_has_no_deleted_block(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        add_cache_file(evidence_db, case_context.evidence_id, LIVE, 101)
        fake_icat(monkeypatch, ICAT_CONTENTS)

        run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert manifest["status"] == "ok"
        assert "deleted_files" not in manifest
        assert "skipped_deleted" not in manifest

    def test_deleted_file_on_a_partition_icat_cannot_read(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """
        Regression: a deleted file on a partition whose offset is not known
        is skipped with the partition, under skipped_files, and makes the
        run partial like the partition's live files. The deleted_files block
        counts it under partition_skipped, so its counts add up.
        """
        evidence_id = case_context.evidence_id
        add_cache_file(evidence_db, evidence_id, LIVE, 101)
        add_cache_file(
            evidence_db, evidence_id, RECOVERED, 201, deleted=True, size=1000, partition_index=3,
        )
        inodes = fake_icat(monkeypatch, ICAT_CONTENTS)

        ok, _ = run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["skipped_files"] == [{
            "logical_path": RECOVERED.lstrip("/"),
            "partition_index": 3,
            "reason": UNKNOWN_OFFSET_REASON,
        }]
        assert f"Skipped 1 cache file(s) on partition 3: {UNKNOWN_OFFSET_REASON}" in manifest["notes"]
        assert "skipped_deleted" not in manifest
        assert manifest["deleted_files"] == {
            "discovered": 1,
            "skipped": 0,
            "partition_skipped": 1,
            "copied": 0,
            "failed": 0,
            "content_check": {
                CHECK_MATCH: 0,
                CHECK_MISMATCH: 0,
                CHECK_NOT_A_CACHE_ENTRY: 0,
                CHECK_NOT_CHECKED: 0,
            },
        }
        # icat never read the image at another offset in its place
        assert inodes == [101]
        assert [e["inode"] for e in manifest["files"]] == [101]
        assert collector.finish_run.call_args.kwargs["status"] == "partial"

    def test_cancelled_run_keeps_the_deleted_record(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """manifest.partial.json carries skipped_deleted and deleted_files."""
        evidence_id = case_context.evidence_id
        add_cache_file(evidence_db, evidence_id, LIVE, 101)
        add_cache_file(evidence_db, evidence_id, RECOVERED, 201, deleted=True, size=1000)
        add_cache_file(evidence_db, evidence_id, SIZE_ZERO, 206, deleted=True, size=0)
        cancelled = []
        callbacks = mock_callbacks()
        callbacks.is_cancelled = Mock(side_effect=lambda: bool(cancelled))
        contents = dict(ICAT_CONTENTS)

        def run_icat(cmd, stdout=None, stderr=None, timeout=None, env=None):
            stdout.write(contents[int(cmd[-1])])
            cancelled.append(True)
            return subprocess.CompletedProcess(cmd, 0, stderr=b"")

        monkeypatch.setattr(icat_module.subprocess, "run", run_icat)

        ok, _ = run(PartitionFS(tmp_path, 1, EWF_PATHS), output_dir, case_context,
                    evidence_db, callbacks=callbacks)

        assert ok is False
        partial = read_manifest(output_dir, "manifest.partial.json")
        assert partial["status"] == "cancelled"
        assert [s["reason"] for s in partial["skipped_deleted"]] == [DELETED_SIZE_ZERO_REASON]
        assert partial["deleted_files"]["discovered"] == 2
        assert partial["deleted_files"]["skipped"] == 1


class TestRunWithoutIcat:
    @pytest.fixture
    def sequential(self, monkeypatch):
        monkeypatch.setattr(cache_extractor, "icat_available", lambda: False)
        monkeypatch.setattr(
            CacheFirefoxExtractor, "_select_strategy",
            lambda self, evidence_fs, files, worker_count: SequentialExtractionStrategy(),
        )

    def setup_files(self, tmp_path, conn, evidence_id, deleted_rows):
        add_cache_file(conn, evidence_id, LIVE, 101)
        root = tmp_path / "partition1"
        write_file(root, LIVE.lstrip("/"), entry_bytes(KEY_LIVE))
        for path, inode in deleted_rows:
            add_cache_file(conn, evidence_id, path, inode, deleted=True, size=1000)
            # On the open partition, so a read would copy it
            write_file(root, path.lstrip("/"), b"deleted")
        return PartitionFS(root, 1, EWF_PATHS)

    def test_deleted_row_with_an_inode_makes_the_run_partial(
        self, tmp_path, output_dir, case_context, evidence_db, collector, sequential,
    ):
        evidence_fs = self.setup_files(
            tmp_path, evidence_db, case_context.evidence_id,
            [(RECOVERED, 201), (NO_INODE, None)],
        )

        ok, callbacks = run(evidence_fs, output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["extraction_mode"] == "sequential"
        assert manifest["status"] == "partial"
        assert manifest["skipped_deleted"] == [
            {
                "logical_path": RECOVERED.lstrip("/"),
                "partition_index": 1,
                "inode": 201,
                "reason": DELETED_NO_ICAT_REASON,
            },
            {
                "logical_path": NO_INODE.lstrip("/"),
                "partition_index": 1,
                "inode": None,
                "reason": DELETED_NO_INODE_REASON,
            },
        ]
        note = (
            "2 deleted cache file(s) not recovered; skipped_deleted gives the reason. "
            "1 of them have an inode and could be read, but deleted files are read only "
            "with SleuthKit icat from an E01/Ex01 image, and icat cannot be used for this run"
        )
        assert manifest["notes"] == [note]
        callbacks.on_log.assert_any_call(note, level="warning")
        # Only the live file was read and copied
        assert [p.lstrip("/") for p in evidence_fs.read_paths] == [LIVE.lstrip("/")]
        assert [e["source_path"] for e in manifest["files"]] == [LIVE.lstrip("/")]
        assert manifest["deleted_files"] == deleted_block(
            discovered=2, skipped=2, copied=0, failed=0, checks={},
        )
        assert collector.finish_run.call_args.kwargs["status"] == "partial"

    def test_deleted_rows_without_inode_leave_the_status(
        self, tmp_path, output_dir, case_context, evidence_db, collector, sequential,
    ):
        evidence_fs = self.setup_files(
            tmp_path, evidence_db, case_context.evidence_id, [(NO_INODE, None)],
        )

        ok, callbacks = run(evidence_fs, output_dir, case_context, evidence_db)

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "ok"
        assert [(s["logical_path"], s["reason"]) for s in manifest["skipped_deleted"]] == [
            (NO_INODE.lstrip("/"), DELETED_NO_INODE_REASON),
        ]
        note = "1 deleted cache file(s) not recovered; skipped_deleted gives the reason"
        assert manifest["notes"] == [note]
        callbacks.on_log.assert_any_call(note, level="info")
        assert collector.finish_run.call_args.kwargs["status"] == "success"


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------


def write_run(output_dir: Path, entries: list[tuple[dict, bytes]]) -> Path:
    """A finished run whose files are ``entries`` (manifest entry, copy)."""
    run_dir = output_dir / RUN_ID
    run_dir.mkdir(parents=True)
    for entry, content in entries:
        (run_dir / entry["extracted_path"]).write_bytes(content)
    (run_dir / "manifest.json").write_text(json.dumps({
        "status": "ok",
        "run_id": RUN_ID,
        "files": [entry for entry, _ in entries],
    }))
    return run_dir


def manifest_entry(path: str, **extra) -> dict:
    name = Path(path).name
    return {
        "source_path": path.lstrip("/"),
        "logical_path": path.lstrip("/"),
        "extracted_path": name,
        "success": True,
        "artifact_type": "cache_firefox",
        "partition_index": 1,
        **extra,
    }


def ingest(output_dir, evidence_db, case_context, callbacks=None):
    callbacks = callbacks or mock_callbacks()
    stats = CacheFirefoxExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, {}, callbacks,
    )
    return stats, callbacks


def url_notes(conn) -> dict:
    return dict(conn.execute("SELECT url, notes FROM urls WHERE run_id = ?", (RUN_ID,)).fetchall())


def inventory_notes(conn) -> dict:
    return dict(conn.execute(
        "SELECT logical_path, extraction_notes FROM browser_cache_inventory WHERE run_id = ?",
        (RUN_ID,),
    ).fetchall())


class TestIngestion:
    def test_recovered_withheld_and_live_entries(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        write_run(tmp_path, [
            (manifest_entry(LIVE), entry_bytes(KEY_LIVE)),
            (manifest_entry(RECOVERED, deleted=True, content_check=CHECK_MATCH),
             entry_bytes(KEY_RECOVERED)),
            (manifest_entry(REUSED, deleted=True, content_check=CHECK_MISMATCH),
             entry_bytes(KEY_OTHER)),
        ])

        stats, callbacks = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["errors"] == []
        assert stats.counts["entries_parsed"] == 2
        assert stats.counts["deleted_withheld"] == 1
        assert url_notes(evidence_db) == {
            "http://example.com/live.js": None,
            "http://example.com/recovered.js": RECOVERED_NOTE,
        }
        notes = inventory_notes(evidence_db)
        assert set(notes) == {LIVE.lstrip("/"), RECOVERED.lstrip("/")}
        assert notes[RECOVERED.lstrip("/")] == (
            f"{RECOVERED_NOTE}; URL: http://example.com/recovered.js"
        )
        assert notes[LIVE.lstrip("/")] == "URL: http://example.com/live.js"
        callbacks.on_log.assert_any_call(
            "Not ingested: 1 recovered deleted cache file(s) whose content may belong "
            "to another file or was stored compressed (content_check and "
            "stored_compressed in the manifest)",
            level="warning",
        )

    @pytest.mark.parametrize("extra", [
        {"deleted": True, "content_check": CHECK_NOT_A_CACHE_ENTRY},
        {"deleted": True, "realloc": True, "content_check": CHECK_NOT_CHECKED},
    ])
    def test_other_withheld_entries(self, tmp_path, case_context, evidence_db, collector, extra):
        # The copy is a valid entry: only the manifest keys decide
        write_run(tmp_path, [(manifest_entry(RECOVERED, **extra), entry_bytes(KEY_RECOVERED))])

        stats, _ = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["deleted_withheld"] == 1
        assert stats.counts["entries_parsed"] == 0
        assert url_notes(evidence_db) == {}
        assert inventory_notes(evidence_db) == {}

    def test_recovered_entry_without_url(self, tmp_path, case_context, evidence_db, collector):
        """The inventory note is the recovered note alone."""
        # Recovered as a not_checked file (no realloc), whose content has no key
        entry = manifest_entry(RECOVERED, deleted=True, content_check=CHECK_NOT_CHECKED)
        write_run(tmp_path, [(entry, b"\x00" * 64)])

        stats, _ = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["deleted_withheld"] == 0
        assert url_notes(evidence_db) == {}
        assert inventory_notes(evidence_db) == {RECOVERED.lstrip("/"): RECOVERED_NOTE}

    def test_old_manifest_without_keys_is_ingested(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        write_run(tmp_path, [(manifest_entry(LIVE), entry_bytes(KEY_LIVE))])

        stats, callbacks = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["deleted_withheld"] == 0
        assert url_notes(evidence_db) == {"http://example.com/live.js": None}
        assert not any("Not ingested" in text for text in info_notes(callbacks))

    def test_no_image_is_carved_from_a_recovered_file(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        """Its body is not verified: the URL is ingested with the note, no
        image is carved. A live image is carved as before."""
        key_image = ":http://example.com/recovered.png"
        key_live_image = ":http://example.com/live.png"
        recovered_image = entry_path(key_image)
        live_image = entry_path(key_live_image)
        write_run(tmp_path, [
            (manifest_entry(recovered_image, deleted=True, content_check=CHECK_MATCH,
                            body_verified=False),
             entry_bytes(key_image, body=png_bytes(), content_type="image/png")),
            (manifest_entry(live_image),
             entry_bytes(key_live_image, body=png_bytes((10, 10, 200)),
                         content_type="image/png")),
        ])

        stats, callbacks = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["errors"] == []
        assert stats.counts["images_inserted"] == 1
        assert stats.counts["deleted_images_not_carved"] == 1
        assert stats.counts["entries_parsed"] == 2
        rows = evidence_db.execute(
            "SELECT i.notes, d.source_metadata_json, d.cache_filename "
            "FROM images i JOIN image_discoveries d ON d.image_id = i.id "
            "WHERE d.discovered_by = 'cache_firefox'"
        ).fetchall()
        assert [row[2] for row in rows] == [entry_name(key_live_image)]
        live_row = rows[0]
        assert live_row[0] == f"Carved from Firefox cache2 entry {entry_name(key_live_image)}"
        assert "deleted" not in json.loads(live_row[1])
        # Only the live image was carved into the run folder
        assert sorted(p.name for p in (tmp_path / RUN_ID / "carved_images").iterdir()) == [
            f"{entry_name(key_live_image)}.png"
        ]
        assert url_notes(evidence_db) == {
            "http://example.com/recovered.png": RECOVERED_NOTE,
            "http://example.com/live.png": None,
        }
        assert (
            "No image carved from 1 recovered deleted cache file(s): their body is not verified"
            in info_notes(callbacks)
        )

    def test_no_image_log_line_without_recovered_images(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        write_run(tmp_path, [(manifest_entry(LIVE), entry_bytes(KEY_LIVE))])

        stats, callbacks = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["deleted_images_not_carved"] == 0
        assert not any("No image carved" in text for text in info_notes(callbacks))

    def test_withheld_entry_is_left_out_of_the_index(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        """The index row of the reused record's name has no entry file and no
        URL: the URL of the copy belongs to another key."""
        index_entry = manifest_entry(f"{CACHE2}/index", artifact_type="cache_index")
        write_run(tmp_path, [
            (index_entry, index_bytes([entry_name(KEY_RECOVERED), entry_name(KEY_NAMED)])),
            (manifest_entry(RECOVERED, deleted=True, content_check=CHECK_MATCH),
             entry_bytes(KEY_RECOVERED)),
            (manifest_entry(REUSED, deleted=True, content_check=CHECK_MISMATCH),
             entry_bytes(KEY_OTHER)),
        ])

        stats, _ = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["index_entries"] == 2
        rows = {
            row[0]: (row[1], row[2]) for row in evidence_db.execute(
                "SELECT entry_hash, has_entry_file, url FROM firefox_cache_index WHERE run_id = ?",
                (RUN_ID,),
            )
        }
        # A recovered entry file is not the entry file of the row; its URL is
        # still looked up
        assert rows[entry_name(KEY_RECOVERED)] == (0, "http://example.com/recovered.js")
        assert rows[entry_name(KEY_NAMED)] == (0, None)


def index_bytes(hashes) -> bytes:
    """A cache2 index (v0xA) with one initialized record per hash."""
    header = struct.pack("!IIII", INDEX_VERSION_A, 1700000000, 0, 0)
    records = b"".join(
        bytes.fromhex(h)
        + struct.pack("!I", 100) + struct.pack("!Q", 0)
        + struct.pack("!H", 0) + struct.pack("!H", 0)
        + struct.pack("B", 0) + struct.pack("!I", FLAG_INITIALIZED | 1)
        for h in hashes
    )
    return header + records + struct.pack("!I", 0)


def index_rows(conn) -> dict:
    return {
        row[0]: (row[1], row[2], row[3]) for row in conn.execute(
            "SELECT entry_hash, has_entry_file, entry_source, url "
            "FROM firefox_cache_index WHERE run_id = ?", (RUN_ID,),
        )
    }


class TestRecoveredIndexFiles:
    def test_recovered_index_and_journal_are_not_parsed(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        live_index = manifest_entry(f"{CACHE2}/index", artifact_type="cache_index")
        old_index = manifest_entry(
            f"{CACHE2}/index.tmp", artifact_type="cache_index", deleted=True,
            content_check=CHECK_NOT_CHECKED,
        )
        old_journal = manifest_entry(
            f"{CACHE2}/index.log", artifact_type="cache_journal", deleted=True,
            content_check=CHECK_NOT_CHECKED,
        )
        write_run(tmp_path, [
            (live_index, index_bytes([entry_name(KEY_LIVE)])),
            (old_index, index_bytes([entry_name(KEY_RECOVERED), entry_name(KEY_OTHER)])),
            (old_journal, b"\x00" * 41),
            (manifest_entry(LIVE), entry_bytes(KEY_LIVE)),
        ])

        stats, callbacks = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["errors"] == []
        assert stats.counts["deleted_index_withheld"] == 2
        assert stats.counts["index_entries"] == 1
        assert index_rows(evidence_db) == {
            entry_name(KEY_LIVE): (1, "entries", "http://example.com/live.js"),
        }
        assert (
            "Not parsed into the cache index table: 2 recovered deleted index or journal "
            "file(s); their copies are in the run folder"
        ) in info_notes(callbacks)
        # The copies stay
        assert (tmp_path / RUN_ID / "index.tmp").exists()

    def test_only_a_recovered_index(self, tmp_path, case_context, evidence_db, collector):
        old_index = manifest_entry(f"{CACHE2}/index", artifact_type="cache_index", deleted=True)
        write_run(tmp_path, [(old_index, index_bytes([entry_name(KEY_LIVE)]))])

        stats, _ = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["deleted_index_withheld"] == 1
        assert stats.counts["index_entries"] == 0
        assert index_rows(evidence_db) == {}

    def test_live_index_only(self, tmp_path, case_context, evidence_db, collector):
        write_run(tmp_path, [
            (manifest_entry(f"{CACHE2}/index", artifact_type="cache_index"),
             index_bytes([entry_name(KEY_LIVE)])),
        ])

        stats, callbacks = ingest(tmp_path, evidence_db, case_context)

        assert stats.counts["deleted_index_withheld"] == 0
        assert stats.counts["index_entries"] == 1
        assert not any("Not parsed into the cache index" in t for t in info_notes(callbacks))


class TestRecoveredEntryFilesInTheIndex:
    def test_recovered_entry_is_not_the_entry_file_but_gives_the_url(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        write_run(tmp_path, [
            (manifest_entry(f"{CACHE2}/index", artifact_type="cache_index"),
             index_bytes([entry_name(KEY_RECOVERED)])),
            (manifest_entry(RECOVERED, deleted=True, content_check=CHECK_MATCH),
             entry_bytes(KEY_RECOVERED)),
        ])

        ingest(tmp_path, evidence_db, case_context)

        assert index_rows(evidence_db) == {
            entry_name(KEY_RECOVERED): (0, None, "http://example.com/recovered.js"),
        }

    @pytest.mark.parametrize("live_first", [True, False])
    def test_live_file_of_the_same_name_wins(
        self, tmp_path, case_context, evidence_db, collector, live_first,
    ):
        """
        A live and a recovered file with one name (for example the same
        profile path on two partitions). The row's entry file and URL are
        the live file's, whatever the manifest order. The recovered copy here
        holds another URL so the two can be told apart (a match in the
        manifest is taken as given by ingestion).
        """
        live_entry = (manifest_entry(LIVE, partition_index=1), entry_bytes(KEY_LIVE))
        recovered = manifest_entry(
            LIVE, partition_index=2, deleted=True, content_check=CHECK_MATCH,
        )
        recovered["extracted_path"] = f"{entry_name(KEY_LIVE)}_1"
        recovered_entry = (recovered, entry_bytes(":http://example.com/older-version.js"))
        files = [live_entry, recovered_entry] if live_first else [recovered_entry, live_entry]
        write_run(tmp_path, [
            (manifest_entry(f"{CACHE2}/index", artifact_type="cache_index"),
             index_bytes([entry_name(KEY_LIVE)])),
            *files,
        ])

        ingest(tmp_path, evidence_db, case_context)

        assert index_rows(evidence_db) == {
            entry_name(KEY_LIVE): (1, "entries", "http://example.com/live.js"),
        }


class TestExtractionThenIngestion:
    def test_run_of_the_scenario_is_ingested(
        self, scenario, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """End to end: what icat recovered is ingested, the reused record is not."""
        fake_icat(monkeypatch, ICAT_CONTENTS, failing={204})
        run(scenario, output_dir, case_context, evidence_db)

        stats, _ = ingest(output_dir, evidence_db, case_context)

        assert stats.counts["deleted_withheld"] == 1
        assert url_notes(evidence_db) == {
            "http://example.com/live.js": None,
            "http://example.com/recovered.js": RECOVERED_NOTE,
            "http://example.com/realloc.js": RECOVERED_NOTE,
        }
        # KEY_OTHER's URL came from the record of another name
        assert "http://example.com/other.js" not in url_notes(evidence_db)
