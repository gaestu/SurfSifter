"""Registry Reader and Jump Lists read every file by its file list row, on a real NTFS image (issue #227).

A file read by its path could be the content of another file: the row of an
alternate data stream (``notes.txt:SYSTEM``) gave the bytes of the file
itself, and two names of one folder that differ only in case
(``NTUSER.DAT``, ``ntuser.dat``) both gave the bytes of one of the two. Now
both extractors read with the row, by the metadata address where the entry
there is proven to be the listed file, and the manifest entries say how
(``read_by``).

Registry Reader copies through the shared copy loop ``copy_listed_files``
(also used by DPAPI Decrypt and macOS Plist Reader), and its manifest entry
is made by ``_manifest_entry``; Jump Lists copies with ``_extract_file``.

The image is made with ``mkntfs``, ``ntfscp`` and ``ewfacquirestream`` and
read with pyewf and pytsk3. ``ntfscp`` makes no folders, so the files lie in
the root folder, where the path patterns of the discoveries find nothing.
The copy steps are therefore called with the dicts of the files as the
discoveries build them from a ``FileListMatch``; the matches come from
``discover_from_file_list`` on a real evidence database, so the address a
read may use is decided by the rule of the extractors, not by the test.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib

import pytest

from core.evidence_fs import PyEwfTskFS
from extractors._shared.file_list_discovery import discover_from_file_list
from extractors._shared.listed_file_copy import copy_listed_files
from extractors._shared.listed_file_read import listed_row
from extractors.system.jump_lists.extractor import SOURCE_TYPE_JUMPLIST_AUTO, SystemJumpListsExtractor
from extractors.system.registry.worker import _LOGICAL_HIVES, _manifest_entry, hive_output_name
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

REGF = b"regf"
OLE = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
JUMP_LIST = "1b4dd67f29cb1962.automaticDestinations-ms"
FILES = {
    # Two names that differ only in case, of the same size
    "NTUSER.DAT": REGF + b"UPPER" * 1000,
    "ntuser.dat": REGF + b"lower" * 1000,
    JUMP_LIST: OLE + b"lower" * 800,
    JUMP_LIST.upper(): OLE + b"UPPER" * 800,
    "SYSTEM": REGF + b"system" * 900,
    "notes.txt": b"plain notes " * 300,
}
STREAMS = {"notes.txt": {"SYSTEM": REGF + b"hive in a stream" * 300, JUMP_LIST: OLE + b"stream" * 700}}
HIVE_TWINS = ("NTUSER.DAT", "ntuser.dat")
JUMP_LIST_TWINS = (JUMP_LIST, JUMP_LIST.upper())
HIVE_STREAM_ROW = "notes.txt:SYSTEM"
JUMP_LIST_STREAM_ROW = f"notes.txt:{JUMP_LIST}"
CONTENT = dict(FILES)
CONTENT[HIVE_STREAM_ROW] = STREAMS["notes.txt"]["SYSTEM"]
CONTENT[JUMP_LIST_STREAM_ROW] = STREAMS["notes.txt"][JUMP_LIST]


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_system"), FILES, streams=STREAMS)


@pytest.fixture
def fs(e01):
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    yield evidence_fs
    evidence_fs.close()


def matches(conn, evidence_id) -> list:
    return discover_from_file_list(conn, evidence_id, filename_patterns=["*"]).get_all_matches()


def copy_hives(fs, conn, evidence_id, output_dir) -> dict:
    """Copy the listed files as Registry Reader copies its hives: path ->
    (manifest entry, copy)."""
    hives = []
    for match in matches(conn, evidence_id):
        # The dict of run_registry_extraction
        logical_hive = _LOGICAL_HIVES.get(match.file_name.upper(), "UNKNOWN")
        local_name = hive_output_name(match.file_path, match.partition_index, logical_hive)
        hives.append({
            "logical_path": match.file_path,
            "partition_index": match.partition_index,
            "inode": match.inode,
            "filename": match.file_name,
            "logical_hive": logical_hive,
            "local_filename": f"hives/{local_name}",
            **listed_row(match),
        })
    manifest = {"status": "ok", "notes": []}
    entries, cancelled = copy_listed_files(
        fs, hives, output_dir, manifest, mock_callbacks(), artifact="registry hive",
    )
    assert (cancelled, manifest["status"]) == (False, "ok")
    result = {}
    for entry in map(_manifest_entry, entries):
        assert entry["copy_status"] == "ok"
        result[entry["original_path"].lstrip("/")] = (entry, (output_dir / entry["local_path"]).read_bytes())
    return result


def copy_jump_lists(fs, conn, evidence_id, output_dir) -> dict:
    """Copy the listed files with the copy step of Jump Lists: path -> (entry, copy)."""
    extractor = SystemJumpListsExtractor()
    output_dir.mkdir(parents=True)
    result = {}
    for match in matches(conn, evidence_id):
        filename = match.file_name
        # The dict of _discover_jumplist_files
        file_info = {
            "logical_path": match.file_path,
            "filename": filename,
            "appid": filename.split(".")[0] if not filename.lower().endswith(".lnk") else "",
            "user": "unknown",
            "source_type": SOURCE_TYPE_JUMPLIST_AUTO,
            "partition_index": match.partition_index,
            "inode": match.inode,
            **listed_row(match),
        }
        entry = extractor._extract_file(fs, file_info, output_dir, mock_callbacks(), browser_appids={})
        assert entry["copy_status"] == "ok", entry
        result[match.file_path.lstrip("/")] = (entry, (output_dir / entry["extracted_path"]).read_bytes())
    return result


def assert_copied(entry, content, path, read_by) -> None:
    """The copy and the hashes are those of ``path``, and the entry says how it was read."""
    size = entry["size"] if "size" in entry else entry["size_bytes"]
    assert content == CONTENT[path], path
    assert (entry["read_by"], size, entry["md5"], entry["sha256"]) == (
        read_by, len(CONTENT[path]),
        hashlib.md5(CONTENT[path]).hexdigest(), hashlib.sha256(CONTENT[path]).hexdigest(),
    ), path


COPIES = [
    pytest.param(copy_hives, HIVE_TWINS, HIVE_STREAM_ROW, id="registry"),
    pytest.param(copy_jump_lists, JUMP_LIST_TWINS, JUMP_LIST_STREAM_ROW, id="jump_lists"),
]


@pytest.mark.parametrize("copy, twins, stream_row", COPIES)
def test_the_row_of_a_stream_gives_the_bytes_of_the_stream(
    copy, twins, stream_row, fs, evidence_db, case_context, tmp_path,
):
    add_listed_rows(evidence_db, case_context.evidence_id, fs, [stream_row, "notes.txt"])

    copies = copy(fs, evidence_db, case_context.evidence_id, tmp_path / "output")

    assert set(copies) == {stream_row, "notes.txt"}
    assert_copied(*copies[stream_row], stream_row, "metadata_address")
    assert copies[stream_row][1] != FILES["notes.txt"]
    assert_copied(*copies["notes.txt"], "notes.txt", "metadata_address")


@pytest.mark.parametrize("copy, twins, stream_row", COPIES)
def test_two_names_that_differ_only_in_case_give_two_contents(
    copy, twins, stream_row, fs, evidence_db, case_context, tmp_path,
):
    add_listed_rows(evidence_db, case_context.evidence_id, fs, twins)

    copies = copy(fs, evidence_db, case_context.evidence_id, tmp_path / "output")

    assert set(copies) == set(twins)
    for name in twins:
        assert_copied(*copies[name], name, "metadata_address")
    assert copies[twins[0]][1] != copies[twins[1]][1]


@pytest.mark.parametrize("copy, twins, stream_row", COPIES)
def test_a_row_without_a_usable_address_is_read_by_its_path(
    copy, twins, stream_row, fs, evidence_db, case_context, tmp_path,
):
    """Rows of a CSV import of an older case: the ``inode`` may be the
    number of another tool, so the files are read by their path, as before."""
    add_listed_rows(
        evidence_db, case_context.evidence_id, fs, [*twins, stream_row, "SYSTEM"], import_source="ftk",
    )

    copies = copy(fs, evidence_db, case_context.evidence_id, tmp_path / "output")

    assert {name: entry["read_by"] for name, (entry, _) in copies.items()} == dict.fromkeys(copies, "path")
    assert_copied(*copies["SYSTEM"], "SYSTEM", "path")
    # The path of a stream is still read as the stream
    assert_copied(*copies[stream_row], stream_row, "path")
    # By path the two names are one file, as before
    assert copies[twins[0]][1] == copies[twins[1]][1]
    assert copies[twins[0]][1] in (FILES[twins[0]], FILES[twins[1]])
