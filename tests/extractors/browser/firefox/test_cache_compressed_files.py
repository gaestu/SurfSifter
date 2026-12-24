"""Firefox Cache: files that Windows stores compressed (WOF) are not read with icat (issue #254).

The default data of such a file reads as zeros, and ``icat`` reads the
default data: the copy was zeros, recorded as ``ok``. The file list has a row
for the stream that holds the content (``<entry>:WofCompressedData``), which
tells such a file before it is read.

``icat`` is replaced by a function that writes prepared bytes, as in
``test_cache_deleted.py``. The read through the file system is that of
``PartitionFS``, here with the decompressed content or with the error of a
file that cannot be decompressed. ``icat`` and the decompression themselves
run on a real NTFS image in ``test_cache_compressed_files_ntfs_image.py``.
"""
from __future__ import annotations

import hashlib
import json

import pytest

from core.evidence_fs import READ_BY_METADATA_ADDRESS, ListedChunks
from core.wof import WofError
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache.compressed_files import (
    deleted_note,
    left_out_note,
    mark_compressed,
    not_compressed_note,
    stream_row_patterns,
)
from extractors.browser.firefox.cache.deleted_files import withheld_from_ingestion
from extractors.browser.firefox.cache.strategies import icat as icat_module
from extractors.browser.firefox.cache.strategies.base import DiscoveredFile
from tests.fixtures.cache2.generate_fixtures import create_cache2_entry
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    logged_texts,
    mock_callbacks,
)

RUN_ID = "20260101_000000"
CACHE2 = "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/cache2"
WOF = ":WofCompressedData"


def entry_name(key: str) -> str:
    return hashlib.sha1(key.encode()).hexdigest().upper()


def entry_bytes(key: str) -> bytes:
    return create_cache2_entry(
        body=b"var x = 1;", cache_key=key,
        elements={"response-head": "HTTP/1.1 200 OK\r\nContent-Type: text/javascript\r\n"},
    )


KEYS = {name: f":http://example.com/{name}.js" for name in ("plain", "packed", "broken", "gone")}
PATHS = {name: f"{CACHE2}/entries/{entry_name(key)}" for name, key in KEYS.items()}
CONTENT = {name: entry_bytes(key) for name, key in KEYS.items()}
PACKED_STREAM = b"the compressed data of a file"


def row(path, inode, *, deleted=False, partition_index=1) -> DiscoveredFile:
    return DiscoveredFile(path=path, inode=inode, deleted=deleted, partition_index=partition_index)


class TestMarkCompressed:
    def test_live_file_takes_its_stream_row_over(self):
        stream = row("c/A" + WOF, 5)

        kept = mark_compressed([stream, row("c/A", 5), row("c/B", 6)])

        assert [f.path for f in kept] == ["c/A", "c/B"]
        assert kept[0].stream_row is stream
        assert kept[1].stream_row is None
        assert not any(f.stored_compressed for f in kept)

    @pytest.mark.parametrize("stream", [
        row("c/A" + WOF, 5, partition_index=2),
        row("c/A" + WOF, 9),
        row("c/a" + WOF, 5),
        row("c/A:Zone.Identifier", 5),
        row("c/A:wofcompresseddata", 5),
    ])
    def test_row_that_is_not_the_stream_of_the_file(self, stream):
        kept = mark_compressed([row("c/A", 5), stream])

        assert kept == [row("c/A", 5), stream]
        assert not any(f.stored_compressed or f.stream_row for f in kept)

    @pytest.mark.parametrize("inode", [9, 5])
    def test_second_stream_row_of_a_path_is_not_lost(self, inode):
        stream, second = row("c/A" + WOF, 5), row("c/A" + WOF, inode)

        kept = mark_compressed([row("c/A", 5), stream, second])

        assert len(kept) == 2
        assert kept[0].stream_row is stream
        assert kept[1] is second

    def test_file_that_is_in_the_list_twice(self):
        """None of the two may go to icat, which would copy zeros."""
        live = mark_compressed([row("c/A", 5), row("c/A", 5), row("c/A" + WOF, 5)])
        gone = mark_compressed([
            row("c/A", 5, deleted=True), row("c/A", 5, deleted=True), row("c/A" + WOF, 5, deleted=True),
        ])

        assert [bool(f.stream_row) for f in live] == [True, True]
        assert [f.stored_compressed for f in gone] == [True, True, True]

    def test_deleted_file_and_its_stream_row_are_kept_and_marked(self):
        kept = mark_compressed([row("c/A", 5, deleted=True), row("c/A" + WOF, 5, deleted=True)])

        assert [(f.path, f.stored_compressed) for f in kept] == [("c/A", True), ("c/A" + WOF, True)]
        assert not any(f.stream_row for f in kept)

    def test_deleted_and_live_files_of_one_path_are_kept_apart(self):
        """The entry was deleted compressed and written again uncompressed,
        and another deleted record of the same name never was compressed."""
        kept = mark_compressed([
            row("c/A", 9), row("c/A", 5, deleted=True), row("c/A", 7, deleted=True),
            row("c/A" + WOF, 5, deleted=True),
        ])

        assert [(f.inode, f.deleted, f.stored_compressed) for f in kept] == [
            (9, False, False), (5, True, True), (7, True, False), (5, True, True),
        ]
        assert not any(f.stream_row for f in kept)

    def test_stream_of_a_live_file_says_nothing_of_a_deleted_one(self):
        kept = mark_compressed([
            row("c/A", 9), row("c/A" + WOF, 9), row("c/A", 5, deleted=True),
        ])

        assert [(f.inode, f.stored_compressed, bool(f.stream_row)) for f in kept] == [
            (9, False, True), (5, False, False),
        ]


def test_patterns_of_the_exact_names():
    assert stream_row_patterns(["%/cache2/entries/%", "%/cache2/index", "%/cache2/index.log"]) == [
        "%/cache2/index:WofCompressedData", "%/cache2/index.log:WofCompressedData",
    ]


@pytest.mark.parametrize(("entry", "withheld"), [
    ({"deleted": True, "stored_compressed": True, "content_check": "not_checked"}, True),
    ({"deleted": True, "stored_compressed": True, "content_check": "not_a_cache_entry"}, True),
    # Not compressed after all: the content is the entry its name stands for
    ({"deleted": True, "stored_compressed": True, "content_check": "match"}, False),
    ({"stored_compressed": True}, False),
])
def test_withheld_from_ingestion(entry, withheld):
    assert withheld_from_ingestion(entry) is withheld


# ---------------------------------------------------------------------------
# Runs of the extractor
# ---------------------------------------------------------------------------


class CompressedFS(PartitionFS):
    """Reads by the row: a compressed file decompressed, ``broken`` with the error of the read."""

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        self.read_paths.append(path)
        file, _, stream = path.lstrip("/").partition(":")
        name = next(name for name, listed in PATHS.items() if listed.lstrip("/") == file)

        def read(chunks):
            if stream:
                yield PACKED_STREAM
                return
            if name == "broken":
                yield CONTENT[name][:20]
                raise WofError("chunk 1 cannot be decompressed")
            if name == "packed":
                chunks.stored_as = "wof_xpress4k"
            yield CONTENT[name]

        return READ_BY_METADATA_ADDRESS, ListedChunks(read)


@pytest.fixture
def output_dir(case_context):
    return case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent / "cache_firefox"


@pytest.fixture
def icat_addresses(monkeypatch):
    """icat is available; gives the addresses it was run on. It writes zeros
    for a compressed file and exits with 0, as the real one does."""
    monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
    monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: "The Sleuth Kit ver 4.12.1")
    monkeypatch.setattr(
        "core.evidence_fs.list_ewf_partitions", lambda ewf_paths: [{"index": 1, "offset": 1048576}],
    )
    contents = {"101": CONTENT["plain"], "201-128-4": PACKED_STREAM}
    addresses = []

    def run(cmd, stdout=None, stderr=None, timeout=None, env=None):
        addresses.append(cmd[-1])
        stdout.write(contents.get(cmd[-1], bytes(500)))
        return icat_module.subprocess.CompletedProcess(cmd, 0, stderr=b"")

    monkeypatch.setattr(icat_module.subprocess, "run", run)
    return addresses


@pytest.fixture
def add_rows(case_context, evidence_db):
    def add(path, inode, *, compressed=False, deleted=False):
        rows = [(path, "128-2")] + ([(path + WOF, "128-4")] if compressed else [])
        for listed, attribute in rows:
            add_to_file_list(
                evidence_db, case_context.evidence_id, listed, 1,
                inode=f"{inode}-{attribute}", import_source="fls", size_bytes=500,
            )
            evidence_db.execute(
                "UPDATE file_list SET deleted = ? WHERE file_path = ?", (int(deleted), listed),
            )
        evidence_db.commit()
    return add


@pytest.fixture
def extract(tmp_path, case_context, evidence_db, output_dir):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
        "evidence_conn": evidence_db,
    }

    def run():
        callbacks = mock_callbacks()
        fs = CompressedFS(tmp_path, 1, EWF_PATHS)
        ok = CacheFirefoxExtractor().run_extraction(fs, output_dir, config, callbacks)
        manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
        return ok, manifest, {"/" + e["source_path"]: e for e in manifest["files"]}, logged_texts(callbacks)

    run.config = config
    return run


def copy_of(output_dir, entry) -> bytes:
    return (output_dir / RUN_ID / entry["extracted_path"]).read_bytes()


def test_compressed_file_is_read_decompressed_and_the_other_with_icat(
    icat_addresses, add_rows, extract, output_dir,
):
    add_rows(PATHS["plain"], 101)
    add_rows(PATHS["packed"], 102, compressed=True)

    ok, manifest, entries, log = extract()

    assert ok is True
    assert manifest["status"] == "ok"
    assert icat_addresses == ["101"]
    assert set(entries) == {PATHS["plain"], PATHS["packed"]}
    plain, packed = entries[PATHS["plain"]], entries[PATHS["packed"]]
    assert "icat" in plain and "read_by" not in plain
    assert copy_of(output_dir, plain) == CONTENT["plain"]
    assert (packed["read_by"], packed["stored_as"]) == ("metadata_address", "wof_xpress4k")
    assert "icat" not in packed and "stored_compressed" not in packed
    assert copy_of(output_dir, packed) == CONTENT["packed"]
    assert packed["sha256"] == hashlib.sha256(CONTENT["packed"]).hexdigest()
    assert manifest["notes"] == [left_out_note(1)]
    assert left_out_note(1) in log
    assert any(line.startswith("Reading 1 cache file(s) with a WofCompressedData stream") for line in log)
    assert not any("without an inode" in line for line in log)


def test_file_that_cannot_be_decompressed_is_a_failed_copy(icat_addresses, add_rows, extract, output_dir):
    add_rows(PATHS["plain"], 101)
    add_rows(PATHS["broken"], 103, compressed=True)

    ok, manifest, entries, _ = extract()

    assert ok is True
    assert manifest["status"] == "partial"
    broken = entries[PATHS["broken"]]
    assert (broken["success"], broken["copy_status"]) == (False, "error")
    assert broken["error"] == "Read error: chunk 1 cannot be decompressed"
    assert "sha256" not in broken and "extracted_path" not in broken
    # Neither zeros nor the part that was read are left in the run folder
    assert not (output_dir / RUN_ID / entry_name(KEYS["broken"])).exists()
    assert icat_addresses == ["101"]


def test_without_icat_the_stream_row_is_left_out_too(monkeypatch, add_rows, extract):
    monkeypatch.setattr(cache_extractor, "icat_available", lambda: False)
    monkeypatch.setattr(cache_extractor, "get_ewf_paths_from_evidence_fs", lambda fs: None)
    add_rows(PATHS["plain"], 101)
    add_rows(PATHS["packed"], 102, compressed=True)

    _, manifest, entries, _ = extract()

    assert manifest["extraction_mode"] == "sequential"
    assert set(entries) == {PATHS["plain"], PATHS["packed"]}
    assert entries[PATHS["packed"]]["stored_as"] == "wof_xpress4k"
    assert manifest["notes"] == [left_out_note(1)]


@pytest.mark.parametrize("with_icat", [True, False])
def test_stream_of_a_file_that_was_not_decompressed_is_copied(
    monkeypatch, request, add_rows, extract, output_dir, with_icat,
):
    """A stream of this name does not make a file a compressed one: without
    the reparse point the read gives the default data, which may be zeros."""
    if with_icat:
        request.getfixturevalue("icat_addresses")
    else:
        monkeypatch.setattr(cache_extractor, "icat_available", lambda: False)
    add_rows(PATHS["plain"], 101, compressed=True)
    add_rows(PATHS["packed"], 102, compressed=True)

    ok, manifest, entries, log = extract()

    assert ok is True
    assert manifest["extraction_mode"] == ("icat" if with_icat else "concurrent")
    assert manifest["status"] == "partial"
    assert set(entries) == {PATHS["plain"], PATHS["plain"] + WOF, PATHS["packed"]}
    assert "stored_as" not in entries[PATHS["plain"]]
    assert copy_of(output_dir, entries[PATHS["plain"]]) == CONTENT["plain"]
    assert copy_of(output_dir, entries[PATHS["plain"] + WOF]) == PACKED_STREAM
    assert manifest["notes"] == [left_out_note(1), not_compressed_note(1)]
    assert not_compressed_note(1) in log


@pytest.mark.parametrize("name", ["index", "index.log"])
def test_compressed_index_is_recognised(monkeypatch, icat_addresses, add_rows, extract, name):
    """Its name is searched for exactly, so its stream has a pattern of its own."""
    path = f"{CACHE2}/{name}"
    monkeypatch.setitem(PATHS, "packed", path)
    add_rows(path, 104, compressed=True)

    _, _, entries, _ = extract()

    assert icat_addresses == []
    assert set(entries) == {path}
    assert entries[path]["stored_as"] == "wof_xpress4k"
    assert entries[path]["artifact_type"] == ("cache_index" if name == "index" else "cache_journal")


def test_deleted_file_is_marked_and_nothing_is_ingested(
    icat_addresses, add_rows, extract, output_dir, case_context, evidence_db,
):
    add_rows(PATHS["plain"], 101)
    add_rows(PATHS["gone"], 201, compressed=True, deleted=True)

    ok, manifest, entries, log = extract()

    assert ok is True
    assert manifest["status"] == "ok"
    assert sorted(icat_addresses) == ["101", "201", "201-128-4"]
    gone, stream = entries[PATHS["gone"]], entries[PATHS["gone"] + WOF]
    assert gone["stored_compressed"] is stream["stored_compressed"] is True
    assert (gone["content_check"], stream["content_check"]) == ("not_a_cache_entry", "not_checked")
    assert copy_of(output_dir, stream) == PACKED_STREAM
    assert manifest["notes"] == [deleted_note(1)]
    assert deleted_note(1) in log
    metadata = dict(evidence_db.execute(
        "SELECT source_path, metadata_json FROM extracted_files WHERE extractor_name = 'cache_firefox'"
    ).fetchall())
    marked = {path for path, text in metadata.items() if json.loads(text or "{}").get("stored_compressed")}
    assert {path.lstrip("/") for path in marked} == {
        PATHS["gone"].lstrip("/"), (PATHS["gone"] + WOF).lstrip("/"),
    }

    callbacks = mock_callbacks()
    result = CacheFirefoxExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, extract.config, callbacks,
    )

    assert result.counts["deleted_withheld"] == 2
    assert [url for (url,) in evidence_db.execute("SELECT url FROM urls")] == ["http://example.com/plain.js"]
