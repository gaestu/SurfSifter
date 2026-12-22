"""Chromium Cache copies a CacheStorage file that Windows stores compressed (issue #237).

On two images with Windows 10, Windows kept 121 and 769 files of Edge's
``Service Worker/CacheStorage`` compressed through the Windows Overlay Filter
(WOF). Their default data reads as zeros, so before #227 Chromium Cache copied
zeros, found no entry in them and said nothing. Since then it reads through
``open_listed_for_stream``, which decompresses; these tests keep it so.

The run goes through the production ``PyEwfTskFS`` over a directory
(``tests/fixtures/tsk_stand_in.py``), in which one of two entries of a cache is
stored compressed: by its path on one handle, and with a handle per worker as
on an E01 image.
"""
from __future__ import annotations

import hashlib
import json
import struct

import pytest

from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import EWF_PATHS, add_to_file_list, mock_callbacks, write_file
from tests.fixtures.tsk_stand_in import tsk_fs
from tests.fixtures.wof_data import reparse_point, wof_stream

pytest.importorskip("pyfwnt")

CACHE = (
    "Users/alice/AppData/Local/Microsoft/Edge/User Data/Default/Service Worker/CacheStorage/"
    "0a1b2c3d4e5f60718293a4b5c6d7e8f9a0b1c2d3/7f6e5d4c-3b2a-1908-a7b6-c5d4e3f2a1b0"
)
COMPRESSED = f"{CACHE}/0123456789abcdef_0"
PLAIN = f"{CACHE}/fedcba9876543210_0"
URLS = {
    COMPRESSED: "https://compressed.example/app.js",
    PLAIN: "https://plain.example/style.css",
}


def cache_entry(url: str) -> bytes:
    """A Simple Cache entry file: header, key, body, headers, with the two EOF records."""
    key, body, headers = url.encode(), b"var a = 1;\n" * 1500, b"HTTP/1.1 200 OK\nContent-Type: text/plain\n\n"
    header = struct.pack("<QIIII", 0xFCFB6D1BA7725C30, 5, len(key), 0, 0)
    body_end = struct.pack("<QIIII", 0xF4FA6F45970D41D8, 0, 0, len(body), 0)
    headers_end = struct.pack("<QIIII", 0xF4FA6F45970D41D8, 0, 0, len(headers), 0)
    return header + key + body + body_end + headers + headers_end


CONTENT = {path: cache_entry(url) for path, url in URLS.items()}


@pytest.fixture(params=["one handle", "a handle per worker"])
def run(request, tmp_path, evidence_db, case_context, monkeypatch):
    """Run the extraction with ``COMPRESSED`` stored through WOF; returns
    (returned value, manifest, output folder)."""
    search_only(monkeypatch, "cache_simple", ("edge",))
    root = tmp_path / "partition"
    for path, content in CONTENT.items():
        write_file(root, path, content)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)

    def _run(reparse: bytes):
        wof_files = {COMPRESSED: (wof_stream(CONTENT[COMPRESSED]), reparse)}

        def open_partition(ewf_paths=None, partition_index=1):
            fs = tsk_fs(root, wof_files)
            fs._partition_index = partition_index
            if request.param == "a handle per worker":
                fs.ewf_paths = EWF_PATHS
            return fs

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", open_partition)
        output_dir = tmp_path / "output"
        returned = CacheSimpleExtractor().run_extraction(
            open_partition(), output_dir,
            {"evidence_conn": evidence_db, "evidence_id": case_context.evidence_id}, mock_callbacks(),
        )
        manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
        return returned, manifest, output_dir

    return _run


def test_the_compressed_data_is_shorter_than_the_file():
    """The stand-in really is compressed, not only stored in another stream."""
    assert len(wof_stream(CONTENT[COMPRESSED])) < len(CONTENT[COMPRESSED])


def test_the_copy_is_the_decompressed_content_and_its_entry_is_ingested(run, evidence_db, case_context):
    returned, manifest, output_dir = run(reparse_point())

    assert returned is True
    assert manifest["status"] == "ok"
    entries = {entry["source_path"].lstrip("/"): entry for entry in manifest["files"]}
    assert set(entries) == set(CONTENT)
    for path, content in CONTENT.items():
        entry = entries[path]
        assert (output_dir / entry["extracted_path"]).read_bytes() == content
        assert (entry["size_bytes"], entry["md5"], entry["sha256"]) == (
            len(content), hashlib.md5(content).hexdigest(), hashlib.sha256(content).hexdigest(),
        )
        assert entry["cache_type"] == "cache_storage"
    assert entries[COMPRESSED]["stored_as"] == "wof_xpress4k"
    assert "stored_as" not in entries[PLAIN]

    CacheSimpleExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, mock_callbacks(),
    )

    ingested = {row[0] for row in evidence_db.execute("SELECT url FROM urls")}
    assert set(URLS.values()) <= ingested


def test_a_compressed_file_that_cannot_be_read_is_a_failed_copy(run):
    """A file of WIMBoot: its content is not in this file system. The run
    says so and copies no zeros."""
    _, manifest, output_dir = run(reparse_point(provider=1))

    assert manifest["status"] == "partial"
    assert [entry["source_path"].lstrip("/") for entry in manifest["files"]] == [PLAIN]
    (failed,) = manifest["failed_files"]
    assert COMPRESSED in json.dumps(failed)
    assert "stored in a WIM file" in json.dumps(failed)
    assert not list(output_dir.rglob("0123456789abcdef_0"))
