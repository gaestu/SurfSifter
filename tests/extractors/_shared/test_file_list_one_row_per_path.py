"""One row per path for extractors that read deleted file list rows by path (#159).

The file list keeps a live file and a deleted entry with the same path as two
rows, and deleted entries of one path with different metadata addresses as
several rows. An extractor that reads a file by its path gets the live file
for each of them; ``one_row_per_path`` keeps one row per path and notes the
deleted rows it leaves out.
"""
from __future__ import annotations

import json

import pytest

from extractors._shared.file_list_discovery import (
    FileListDiscoveryResult,
    FileListMatch,
    one_row_per_path,
)
from extractors.browser.ie_legacy.classic_history import IEClassicHistoryExtractor
from extractors.browser.ie_legacy.dom_storage import IEDOMStorageExtractor
from extractors.browser.ie_legacy.inetcookies import IEINetCookiesExtractor
from extractors.browser.ie_legacy.tab_recovery import IETabRecoveryExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    mock_callbacks,
    write_file,
)


def _match(path, deleted, inode, partition=1, size=10):
    return FileListMatch(
        file_path=path, file_name=path.rsplit("/", 1)[-1],
        partition_index=partition, inode=inode, deleted=deleted, size_bytes=size,
    )


def _result(*matches, notes=()):
    by_partition = {}
    for m in matches:
        by_partition.setdefault(m.partition_index, []).append(m)
    return FileListDiscoveryResult(
        matches_by_partition=by_partition,
        total_matches=len(matches),
        partitions_with_matches=sorted(by_partition),
        notes=list(notes),
    )


def _kept(result):
    return [(m.file_path, m.deleted, m.inode, m.partition_index) for m in result.get_all_matches()]


def test_live_row_is_kept_also_when_the_deleted_row_comes_first():
    result = _result(_match("/a/index.dat", True, 5), _match("/a/index.dat", False, 7))

    kept = one_row_per_path(result)

    assert _kept(kept) == [("/a/index.dat", False, 7, 1)]
    assert kept.total_matches == 1
    assert kept.notes == [
        "Deleted file not read: /a/index.dat (partition 1, metadata address 5): "
        "a file that is not deleted has the same path, and this extractor reads "
        "files by their path"
    ]


def test_deleted_rows_without_data_of_their_own_get_no_note():
    """Same record as the live file (it was read), no metadata address, or
    size 0 (nothing to read): left out without a note, so the run stays ok."""
    result = _result(
        _match("/a/index.dat", False, 7),
        _match("/a/index.dat", True, 7),
        _match("/a/index.dat", True, None),
        _match("/a/index.dat", True, 0),
        _match("/a/index.dat", True, 8, size=0),
    )

    kept = one_row_per_path(result)

    assert _kept(kept) == [("/a/index.dat", False, 7, 1)]
    assert kept.notes == []


def test_one_deleted_row_is_kept_when_the_path_has_no_live_row():
    rows = [
        _match("/b/x.dat", True, None),
        _match("/b/x.dat", True, 12),
        _match("/b/x.dat", True, 9),
    ]

    # The same choice and notes in every order of the query
    for order in (rows, rows[::-1], [rows[1], rows[0], rows[2]]):
        kept = one_row_per_path(_result(*order))
        assert _kept(kept) == [("/b/x.dat", True, 9, 1)]
        assert kept.notes == [
            "Deleted entry not read separately: /b/x.dat (partition 1, metadata address 12): "
            "the path has several deleted entries, and this extractor reads files "
            "by their path: one of them is read (SleuthKit chooses which)"
        ]


def test_paths_are_compared_without_case_and_live_rows_all_stay():
    """A deleted INDEX.DAT is read by path as the live index.dat on NTFS; two
    live names that differ in case are two files on a file system that tells
    case apart."""
    result = _result(
        _match("/a/INDEX.DAT", True, 5),
        _match("/a/index.dat", False, 7),
        _match("/c/History", False, 1),
        _match("/c/history", False, 2),
    )

    kept = one_row_per_path(result)

    assert _kept(kept) == [
        ("/a/index.dat", False, 7, 1),
        ("/c/History", False, 1, 1),
        ("/c/history", False, 2, 1),
    ]
    assert len(kept.notes) == 1 and "/a/INDEX.DAT" in kept.notes[0]


def test_partitions_are_kept_apart_and_the_given_result_is_unchanged():
    result = _result(
        _match("/a/index.dat", True, 5, partition=2),
        _match("/a/index.dat", False, 7, partition=3),
        notes=["earlier note"],
    )

    kept = one_row_per_path(result)

    assert _kept(kept) == [("/a/index.dat", True, 5, 2), ("/a/index.dat", False, 7, 3)]
    assert kept.partitions_with_matches == [2, 3]
    assert kept.notes == ["earlier note"]
    assert result.total_matches == 2 and result.notes == ["earlier note"]


def test_rows_the_extractor_does_not_want_are_dropped_without_a_note():
    result = _result(
        _match("/Recovery/Active/a.dat", False, 1),
        _match("/Recovery/Active/notes.txt", False, 2),
        _match("/Recovery/Active/notes.txt", True, 3),
    )

    kept = one_row_per_path(result, wanted=lambda m: m.file_name.endswith(".dat"))

    assert _kept(kept) == [("/Recovery/Active/a.dat", False, 1, 1)]
    assert kept.notes == []


def test_empty_result_stays_empty():
    assert one_row_per_path(_result()).is_empty


# ---------------------------------------------------------------------------
# IE / Edge Legacy extractors that include deleted rows
# ---------------------------------------------------------------------------

MS_LOCAL = "Users/alice/AppData/Local/Microsoft"

CASES = [
    pytest.param(IEClassicHistoryExtractor, f"{MS_LOCAL}/Windows/History/History.IE5/index.dat",
                 id="ie_classic_history"),
    pytest.param(IEDOMStorageExtractor,
                 f"{MS_LOCAL}/Internet Explorer/DOMStore/ABCDEFGH/example[1].xml",
                 id="ie_dom_storage"),
    pytest.param(IEINetCookiesExtractor, f"{MS_LOCAL}/Windows/INetCookies/ABCDEFGH.cookie",
                 id="ie_inetcookies"),
    pytest.param(IETabRecoveryExtractor,
                 f"{MS_LOCAL}/Internet Explorer/Recovery/Active/"
                 "{11111111-2222-3333-4444-555555555555}.dat",
                 id="ie_tab_recovery"),
]


def _add_row(conn, evidence_id, path, deleted, inode):
    file_name = path.rsplit("/", 1)[-1]
    conn.execute(
        "INSERT INTO file_list (evidence_id, file_path, file_name, extension, deleted, "
        "import_source, import_timestamp, partition_index, inode) "
        "VALUES (?, ?, ?, ?, ?, 'fls', '2026-01-01T00:00:00+00:00', 1, ?)",
        (evidence_id, "/" + path, file_name, "." + file_name.rsplit(".", 1)[-1], deleted, inode),
    )
    conn.commit()


@pytest.mark.parametrize("extractor_class, path", CASES)
def test_deleted_row_of_a_live_path_is_not_read_again(
    extractor_class, path, case_context, evidence_db, tmp_path,
):
    # The deleted entry comes first, as fls can list it
    _add_row(evidence_db, case_context.evidence_id, path, 1, "200-128-1")
    _add_row(evidence_db, case_context.evidence_id, path, 0, "100-128-1")
    root = tmp_path / "partition1"
    write_file(root, path, b"content")
    fs = PartitionFS(root, 1, EWF_PATHS)
    output_dir = tmp_path / "output"
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
        "include_deleted": True,
    }

    extractor_class().run_extraction(fs, output_dir, config, callbacks)

    manifest = json.loads((output_dir / "manifest.json").read_text())
    # The file is read once, as the live file
    assert [p for p in fs.read_paths if p.lstrip("/") == path] == ["/" + path]
    assert manifest["status"] == "partial"
    (note,) = [n for n in manifest["notes"] if n.startswith("Deleted file not read")]
    assert f"/{path} (partition 1, metadata address 200)" in note
    assert "a file that is not deleted has the same path" in note
