"""Firefox Cookies reads every file by its file list row, on a real NTFS image (issue #227).

The copy of a database read by its path could be the content of another
file: the row of an alternate data stream (``notes.txt:cookies.sqlite``) gave
the bytes of the file itself, and two names of one folder that differ only in
case (``cookies.sqlite``, ``COOKIES.sqlite``) both gave the bytes of one of
the two, and the ``-wal`` of one of the two. Now the extractor reads with the
row (``read_listed_file``), by the metadata address where the entry there is
proven to be the listed file, its ``-wal`` with the row of its own path, and
the manifest entries say how (``read_by``).

The image is made with ``mkntfs``, ``ntfscp`` and ``ewfacquirestream`` and
read with pyewf and pytsk3. ``ntfscp`` makes no folders, so the files lie in
the root folder, where the profile patterns of the discovery find nothing.
The copy step (``_extract_file``) is therefore called with the dict of the
file as the discovery builds it from a ``FileListMatch``; the matches come
from ``discover_from_file_list`` on a real evidence database, so the address
a read may use is decided by the rule of the extractor, not by the test.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib

import pytest

from core.evidence_fs import PyEwfTskFS
from extractors._shared.file_list_discovery import discover_from_file_list
from extractors._shared.listed_file_read import listed_row
from extractors.browser.firefox.cookies.extractor import FirefoxCookiesExtractor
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
    # Two names that differ only in case, of the same size, each with its own -wal
    "cookies.sqlite": SQLITE + b"lower" * 900,
    "COOKIES.sqlite": SQLITE + b"UPPER" * 900,
    "cookies.sqlite-wal": b"wal of lower " * 200,
    "COOKIES.sqlite-wal": b"WAL OF UPPER " * 200,
    "notes.txt": b"plain notes " * 300,
}
STREAMS = {"notes.txt": {"cookies.sqlite": SQLITE + b"stream" * 700}}
STREAM_ROW = "notes.txt:cookies.sqlite"
STREAM_CONTENT = STREAMS["notes.txt"]["cookies.sqlite"]
TWINS = ("cookies.sqlite", "COOKIES.sqlite")


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_firefox"), FILES, streams=STREAMS)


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
        "browser": "firefox",
        "profile": None,
        "artifact_type": "cookies",
        "display_name": "Firefox",
        "partition_index": match.partition_index,
        "inode": match.inode,
        "size_bytes": match.size_bytes,
        **listed_row(match),
    }


def copy(fs, conn, evidence_id, output_dir) -> dict:
    """Copy every listed database with the copy step of the extractor: path -> (entry, copy)."""
    matches = discover_from_file_list(conn, evidence_id, filename_patterns=["*"]).get_all_matches()
    extractor = FirefoxCookiesExtractor()
    output_dir.mkdir()
    manifest = {"files": [], "status": "ok", "notes": []}
    copies = {}
    for match in matches:
        # The discovery skips the journal files; they are copied with their database
        if match.file_name.endswith(("-wal", "-shm", "-journal")):
            continue
        entry = extractor._extract_file(
            fs, file_info(match), output_dir, mock_callbacks(),
            partition_index=match.partition_index,
            manifest_data=manifest, evidence_conn=conn, evidence_id=evidence_id,
        )
        copies[match.file_path.lstrip("/")] = (entry, (output_dir / entry["extracted_path"]).read_bytes())
    assert manifest["status"] == "ok"
    return copies


def companion(entry, output_dir) -> tuple[str, bytes]:
    """How the one companion of a database entry was read, and its copy."""
    [wal] = entry["companion_files"]
    assert wal["suffix"] == "-wal"
    return wal["read_by"], (output_dir / wal["extracted_path"]).read_bytes()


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
    entry, content = copies["notes.txt"]
    assert (entry["read_by"], content) == ("metadata_address", FILES["notes.txt"])


def test_two_names_that_differ_only_in_case_give_two_contents(fs, evidence_db, case_context, tmp_path):
    add_listed_rows(evidence_db, case_context.evidence_id, fs, [*TWINS, *(f"{name}-wal" for name in TWINS)])
    output_dir = tmp_path / "output"

    copies = copy(fs, evidence_db, case_context.evidence_id, output_dir)

    assert set(copies) == set(TWINS)
    for name, (entry, content) in copies.items():
        assert content == FILES[name], name
        assert entry["read_by"] == "metadata_address"
        assert entry["sha256"] == hashlib.sha256(FILES[name]).hexdigest()
        # Each database gets the -wal of its own name
        assert companion(entry, output_dir) == ("metadata_address", FILES[f"{name}-wal"]), name
    assert copies["cookies.sqlite"][1] != copies["COOKIES.sqlite"][1]


def test_a_row_without_a_usable_address_is_read_by_its_path(fs, evidence_db, case_context, tmp_path):
    """A row of a CSV import of an older case: its ``inode`` may be the
    number of another tool, so it is read by its path, as before."""
    add_listed_rows(
        evidence_db, case_context.evidence_id, fs,
        [*TWINS, *(f"{name}-wal" for name in TWINS), STREAM_ROW, "notes.txt"],
        import_source="ftk",
    )
    output_dir = tmp_path / "output"

    copies = copy(fs, evidence_db, case_context.evidence_id, output_dir)

    assert {name: entry["read_by"] for name, (entry, _) in copies.items()} == dict.fromkeys(copies, "path")
    assert copies["notes.txt"][1] == FILES["notes.txt"]
    # The path of a stream is still read as the stream
    assert copies[STREAM_ROW][1] == STREAM_CONTENT
    # By path the two names are one file, as before
    assert copies["cookies.sqlite"][1] == copies["COOKIES.sqlite"][1]
    assert copies["cookies.sqlite"][1] in (FILES["cookies.sqlite"], FILES["COOKIES.sqlite"])
    for name in TWINS:
        assert companion(copies[name][0], output_dir)[0] == "path"
