"""Chromium History reads every file by its file list row, on a real NTFS image (issue #227).

The copy of a database read by its path could be the content of another
file: the row of an alternate data stream (``notes.txt:History``) gave the
bytes of the file itself, and two names of one folder that differ only in
case (``History``, ``HISTORY``) both gave the bytes of one of the two. Now
the extractor reads with the row (``read_listed_file``), by the metadata
address where the entry there is proven to be the listed file, and its
manifest entry says how (``read_by``).

The image is made with ``mkntfs``, ``ntfscp`` and ``ewfacquirestream`` and
read with pyewf and pytsk3. ``ntfscp`` makes no folders, so the files lie in
the root folder, where the path patterns of the discovery find nothing. The
copy step (``_extract_file``) is therefore called with the dict of the file
as the discovery builds it from a ``FileListMatch``; the matches come from
``discover_from_file_list`` on a real evidence database, so the address a
read may use is decided by the rule of the extractor, not by the test.

Chromium Cache, Extensions and Storage find their files by a search of the
partition and read them by path; the core test of the stream path is
``tests/core/test_evidence_fs_stream_rows_ntfs_image.py``.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib

import pytest

from core.evidence_fs import PyEwfTskFS
from extractors._shared.file_list_discovery import discover_from_file_list
from extractors._shared.listed_file_read import listed_row
from extractors.browser.chromium.history.extractor import ChromiumHistoryExtractor
from tests.fixtures.file_list_discovery import mock_callbacks
from tests.fixtures.ntfs_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    add_listed_rows,
    make_ntfs_e01,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]

SQLITE = b"SQLite format 3\x00"
FILES = {
    # Two names that differ only in case, of the same size
    "History": SQLITE + b"lower" * 900,
    "HISTORY": SQLITE + b"UPPER" * 900,
    "notes.txt": b"plain notes " * 300,
}
STREAMS = {"notes.txt": {"History": SQLITE + b"stream" * 700}}
STREAM_ROW = "notes.txt:History"
STREAM_CONTENT = STREAMS["notes.txt"]["History"]


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_chromium"), FILES, streams=STREAMS)


@pytest.fixture
def fs(e01):
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    yield evidence_fs
    evidence_fs.close()


def file_info(match) -> dict:
    """The dict of a file as ``_discover_files_multi_partition`` builds it
    (a root path has no browser and no profile in it)."""
    return {
        "logical_path": match.file_path,
        "browser": "chromium",
        "profile": "Default",
        "artifact_type": "history",
        "display_name": "Chromium",
        "partition_index": match.partition_index,
        "inode": match.inode,
        "size_bytes": match.size_bytes,
        **listed_row(match),
    }


def copy(fs, conn, evidence_id, output_dir) -> dict:
    """Copy every listed file with the copy step of the extractor: path -> (entry, copy)."""
    matches = discover_from_file_list(conn, evidence_id, filename_patterns=["*"]).get_all_matches()
    extractor = ChromiumHistoryExtractor()
    output_dir.mkdir()
    manifest = {"files": [], "status": "ok", "notes": []}
    copies = {}
    for match in matches:
        entry = extractor._extract_file(
            fs, file_info(match), output_dir, mock_callbacks(),
            manifest_data=manifest, evidence_conn=conn, evidence_id=evidence_id,
        )
        copies[match.file_path.lstrip("/")] = (entry, (output_dir / entry["extracted_path"]).read_bytes())
    assert manifest["status"] == "ok"
    return copies


def test_the_row_of_a_stream_gives_the_bytes_of_the_stream(fs, evidence_db, case_context, tmp_path):
    add_listed_rows(evidence_db, case_context.evidence_id, fs, [STREAM_ROW, "notes.txt"])

    copies = copy(fs, evidence_db, case_context.evidence_id, tmp_path / "output")

    entry, content = copies[STREAM_ROW]
    assert content == STREAM_CONTENT
    assert content != FILES["notes.txt"]
    assert (entry["read_by"], entry["size_bytes"], entry["md5"], entry["sha256"]) == (
        "metadata_address", len(STREAM_CONTENT),
        hashlib.md5(STREAM_CONTENT).hexdigest(), hashlib.sha256(STREAM_CONTENT).hexdigest(),
    )
    # The file itself is copied as itself
    entry, content = copies["notes.txt"]
    assert (entry["read_by"], content) == ("metadata_address", FILES["notes.txt"])


def test_two_names_that_differ_only_in_case_give_two_contents(fs, evidence_db, case_context, tmp_path):
    add_listed_rows(evidence_db, case_context.evidence_id, fs, ["History", "HISTORY"])

    copies = copy(fs, evidence_db, case_context.evidence_id, tmp_path / "output")

    assert set(copies) == {"History", "HISTORY"}
    for name, (entry, content) in copies.items():
        assert content == FILES[name], name
        assert entry["read_by"] == "metadata_address"
        assert entry["sha256"] == hashlib.sha256(FILES[name]).hexdigest()
    assert copies["History"][1] != copies["HISTORY"][1]
    assert copies["History"][0]["extracted_path"] != copies["HISTORY"][0]["extracted_path"]


def test_a_row_without_a_usable_address_is_read_by_its_path(fs, evidence_db, case_context, tmp_path):
    """A row of a CSV import of an older case: its ``inode`` may be the
    number of another tool, so it is read by its path, as before."""
    add_listed_rows(
        evidence_db, case_context.evidence_id, fs, ["History", "HISTORY", STREAM_ROW, "notes.txt"],
        import_source="ftk",
    )

    copies = copy(fs, evidence_db, case_context.evidence_id, tmp_path / "output")

    assert {name: entry["read_by"] for name, (entry, _) in copies.items()} == dict.fromkeys(copies, "path")
    assert copies["notes.txt"][1] == FILES["notes.txt"]
    # The path of a stream is still read as the stream
    assert copies[STREAM_ROW][1] == STREAM_CONTENT
    # By path the two names are one file, as before
    assert copies["History"][1] == copies["HISTORY"][1]
    assert copies["History"][1] in (FILES["History"], FILES["HISTORY"])
