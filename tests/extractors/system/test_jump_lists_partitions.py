"""Jump Lists finds its files through the file list on every partition (issue #110).

Its file name patterns were SQL ``LIKE`` patterns (``%.lnk``), which
``discover_from_file_list`` compares as exact names, so no search matched and
the open partition was searched in their place. Files on other partitions were
not extracted.

Directories stand for partitions 1 and 2 of an EWF image; partition 1 is the
open one. The tests cover the cases of the issue (files on both partitions,
files only on partition 2), the same path on both partitions (output files and
``jump_list_entries`` rows must not replace each other), and the rules of the
other extractors: a partition that cannot be opened is skipped (#90), a
numbered row on directory evidence is skipped (#79), and a failed copy makes
the run ``partial``.
"""
from __future__ import annotations

import hashlib
import json
import re
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    NO_EWF_PATHS_REASON,
    discover_from_file_list,
)
from extractors.system.jump_lists.extractor import (
    JUMPLIST_PATTERNS,
    SystemJumpListsExtractor,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    logged_texts,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

RECENT = "Users/alice/AppData/Roaming/Microsoft/Windows/Recent"
AUTOMATIC = f"{RECENT}/AutomaticDestinations/5f7b5f1e01b83767.automaticDestinations-ms"
RECENT_LNK = f"{RECENT}/report.lnk"

# Texts that announce a search of a filesystem in place of the file list
_SEARCH_ANNOUNCEMENT = re.compile(
    r"fall(ing|s)? ?back|fallback|filesystem (scan|discovery|search)|using filesystem",
    re.IGNORECASE,
)


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def roots(tmp_path):
    return make_partition_roots(tmp_path, 2)


@pytest.fixture
def opened(monkeypatch, roots):
    """Partitions opened by the run, by index."""
    return patch_open_ewf_partition(monkeypatch, roots)


def _content(partition: int, path: str) -> bytes:
    return f"partition {partition}: {path}".encode()


def _inode(partition: int, path: str) -> str:
    return f"{partition}{len(path)}-128-1"


def _place(evidence_db, evidence_id, roots, partition: int, path: str, *, listed=True, on_disk=True):
    if on_disk:
        write_file(roots[partition], path, _content(partition, path))
    if listed:
        add_to_file_list(
            evidence_db, evidence_id, "/" + path, partition,
            inode=_inode(partition, path), import_source="fls",
        )


def _run(fs, evidence_db, case_context, tmp_path):
    output_dir = tmp_path / "output"
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }
    ok = SystemJumpListsExtractor().run_extraction(fs, output_dir, config, callbacks)
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return ok, manifest, callbacks, output_dir


def _copied(manifest):
    return sorted(
        (entry["partition_index"], entry["logical_path"])
        for entry in manifest["files"]
        if entry.get("copy_status") == "ok"
    )


def _assert_no_filesystem_search(fs, callbacks, manifest):
    assert fs.scanned_patterns == []
    announced = [text for text in logged_texts(callbacks) if _SEARCH_ANNOUNCEMENT.search(text)]
    assert not announced, announced
    assert not [n for n in manifest["notes"] if _SEARCH_ANNOUNCEMENT.search(str(n))]


@pytest.mark.parametrize("source_type, path_pattern, filename_pattern", JUMPLIST_PATTERNS)
def test_every_file_name_pattern_is_searched_with_like(
    source_type, path_pattern, filename_pattern, evidence_db, case_context,
):
    """Each search of the extractor matches a file of its source type."""
    paths = {
        "jump_list_automatic": AUTOMATIC,
        "jump_list_custom": f"{RECENT}/CustomDestinations/5f7b5f1e01b83767.customDestinations-ms",
        "recent_item": RECENT_LNK,
        "desktop": "Users/alice/Desktop/Example.lnk",
        "taskbar_pinned": "Users/alice/AppData/Roaming/Microsoft/Internet Explorer/Quick Launch/User Pinned/TaskBar/Edge.lnk",
        "start_menu_pinned": "Users/alice/AppData/Roaming/Microsoft/Internet Explorer/Quick Launch/User Pinned/StartMenu/Word.lnk",
        "quick_launch": "Users/alice/AppData/Roaming/Microsoft/Internet Explorer/Quick Launch/Shows Desktop.lnk",
    }
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + paths[source_type], 1)

    result = discover_from_file_list(
        evidence_db, case_context.evidence_id,
        filename_patterns=[filename_pattern], path_patterns=[path_pattern],
    )

    assert [m.file_path for m in result.get_all_matches()] == ["/" + paths[source_type]]
    assert SystemJumpListsExtractor()._matches_source_type("/" + paths[source_type], source_type)


def test_files_on_both_partitions_are_read_from_their_partition(
    evidence_db, case_context, tmp_path, roots, opened, collector,
):
    """Case A of the issue: the same two paths on partitions 1 and 2."""
    for partition in (1, 2):
        for path in (AUTOMATIC, RECENT_LNK):
            _place(evidence_db, case_context.evidence_id, roots, partition, path)
    fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, manifest, callbacks, output_dir = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "ok"
    assert _copied(manifest) == [
        (1, "/" + AUTOMATIC), (1, "/" + RECENT_LNK),
        (2, "/" + AUTOMATIC), (2, "/" + RECENT_LNK),
    ]

    # Partition 1 is read from the open filesystem, partition 2 from its own
    assert sorted(fs.read_paths) == sorted(["/" + AUTOMATIC, "/" + RECENT_LNK])
    assert list(opened) == [2]
    assert sorted(opened[2].read_paths) == sorted(["/" + AUTOMATIC, "/" + RECENT_LNK])
    assert opened[2].closed

    # Every file has its own copy with the content of its partition
    names = [entry["extracted_path"] for entry in manifest["files"]]
    assert len(set(names)) == 4
    for entry in manifest["files"]:
        expected = _content(entry["partition_index"], entry["logical_path"].lstrip("/"))
        assert (output_dir / entry["extracted_path"]).read_bytes() == expected
        assert entry["sha256"] == hashlib.sha256(expected).hexdigest()
        assert entry["extracted_path"].startswith(f"p{entry['partition_index']}_alice_")
        assert entry["filename"] == entry["logical_path"].rsplit("/", 1)[-1]
        # The file list helper gives the MFT entry number of the inode
        expected_inode = _inode(entry["partition_index"], entry["logical_path"].lstrip("/"))
        assert entry["inode"] == int(expected_inode.split("-")[0])

    _assert_no_filesystem_search(fs, callbacks, manifest)
    callbacks.on_error.assert_not_called()
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "system_jump_lists", "success",
    )


def test_files_only_on_another_partition_are_found(
    evidence_db, case_context, tmp_path, roots, opened, collector,
):
    """Case B of the issue: the files are only on partition 2."""
    for path in (AUTOMATIC, RECENT_LNK):
        _place(evidence_db, case_context.evidence_id, roots, 2, path)
    fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, manifest, callbacks, _ = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "ok"
    assert _copied(manifest) == [(2, "/" + AUTOMATIC), (2, "/" + RECENT_LNK)]
    assert fs.read_paths == []
    _assert_no_filesystem_search(fs, callbacks, manifest)


def test_files_on_the_open_partition_are_found_through_the_file_list(
    evidence_db, case_context, tmp_path, roots, opened, collector,
):
    _place(evidence_db, case_context.evidence_id, roots, 1, AUTOMATIC)
    fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, manifest, callbacks, _ = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert _copied(manifest) == [(1, "/" + AUTOMATIC)]
    assert opened == {}
    _assert_no_filesystem_search(fs, callbacks, manifest)


def test_file_list_without_a_match_finds_nothing(
    evidence_db, case_context, tmp_path, roots, opened, collector,
):
    """Files on disk that are not in the file list are not found by a search."""
    _place(evidence_db, case_context.evidence_id, roots, 1, AUTOMATIC, listed=False)
    add_to_file_list(evidence_db, case_context.evidence_id, "/Data/readme.txt", 1, import_source="fls")
    fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, manifest, callbacks, _ = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "skipped"
    assert manifest["files"] == []
    assert fs.read_paths == []
    _assert_no_filesystem_search(fs, callbacks, manifest)


def test_partition_that_cannot_be_opened_is_skipped_and_the_run_is_partial(
    evidence_db, case_context, tmp_path, roots, monkeypatch, collector,
):
    for partition in (1, 2):
        _place(evidence_db, case_context.evidence_id, roots, partition, AUTOMATIC)

    def fail_to_open(ewf_paths, partition_index=-1):
        raise OSError("bad sector")

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fail_to_open)
    fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, manifest, callbacks, _ = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "partial"
    assert _copied(manifest) == [(1, "/" + AUTOMATIC)]
    assert manifest["skipped_files"] == [{
        "logical_path": "/" + AUTOMATIC,
        "partition_index": 2,
        "reason": "the partition could not be opened (OSError: bad sector)",
    }]
    assert any("Skipped 1 Jump List file(s) on partition 2" in n for n in manifest["notes"])
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "system_jump_lists", "partial",
    )


def test_directory_evidence_skips_rows_of_a_numbered_partition(
    evidence_db, case_context, tmp_path, roots, opened, collector,
):
    """#79: on evidence without EWF paths a row with a partition number is not read."""
    lnk = "Users/alice/Desktop/Example.lnk"
    _place(evidence_db, case_context.evidence_id, roots, 1, AUTOMATIC)
    write_file(roots[1], lnk, b"lnk")
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + lnk, -1)
    fs = PartitionFS(roots[1], 0, None)

    ok, manifest, callbacks, _ = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "partial"
    assert _copied(manifest) == [(-1, "/" + lnk)]
    assert manifest["skipped_files"] == [{
        "logical_path": "/" + AUTOMATIC,
        "partition_index": 1,
        "reason": NO_EWF_PATHS_REASON,
    }]
    assert "/" + AUTOMATIC not in fs.read_paths
    assert opened == {}


def test_failed_copy_makes_the_run_partial(
    evidence_db, case_context, tmp_path, roots, opened, collector,
):
    """A file in the file list that cannot be read is named, and the run is not ok."""
    _place(evidence_db, case_context.evidence_id, roots, 1, AUTOMATIC)
    add_to_file_list(
        evidence_db, case_context.evidence_id, "/" + RECENT_LNK, 1, inode="102-128-1", import_source="fls",
    )
    fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, manifest, callbacks, output_dir = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "partial"
    assert _copied(manifest) == [(1, "/" + AUTOMATIC)]
    failed = [e for e in manifest["files"] if e.get("copy_status") == "error"]
    assert [(e["logical_path"], e["partition_index"], e["inode"]) for e in failed] == [
        ("/" + RECENT_LNK, 1, 102),
    ]
    assert failed[0]["local_filename"].startswith("p1_alice_")
    assert not (output_dir / failed[0]["local_filename"]).exists()
    assert any(n.startswith(f"Failed to copy /{RECENT_LNK} (partition 1)") for n in manifest["notes"])
    collector.report_failed.assert_called_once_with(
        case_context.evidence_id, "system_jump_lists", files=1,
    )


def test_ingestion_keeps_the_entries_of_both_partitions(
    evidence_db, case_context, tmp_path, roots, opened, collector, monkeypatch,
):
    """The same Jump List path on two partitions gives the rows of both (#110)."""
    for partition in (1, 2):
        _place(evidence_db, case_context.evidence_id, roots, partition, AUTOMATIC)
    fs = PartitionFS(roots[1], 1, EWF_PATHS)
    _, manifest, _, output_dir = _run(fs, evidence_db, case_context, tmp_path)

    def parse(file_path):
        # The copy of each partition holds its own content
        text = file_path.read_bytes().decode()
        return [{"entry_id": "1", "target_path": f"C:\\{text}"}]

    monkeypatch.setattr("extractors.system.jump_lists.extractor.parse_jumplist_file", parse)

    result = SystemJumpListsExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, mock_callbacks(),
    ).counts

    assert result["jump_list_entries"] == 2
    rows = evidence_db.execute(
        "SELECT partition_index, jumplist_path, entry_id, target_path FROM jump_list_entries "
        "WHERE evidence_id = ? ORDER BY partition_index",
        (case_context.evidence_id,),
    ).fetchall()
    assert [tuple(row) for row in rows] == [
        (1, "/" + AUTOMATIC, "1", f"C:\\partition 1: {AUTOMATIC}"),
        (2, "/" + AUTOMATIC, "1", f"C:\\partition 2: {AUTOMATIC}"),
    ]


def test_failed_copies_of_one_path_on_two_partitions_are_two_audit_rows(
    evidence_db, case_context, tmp_path, roots, opened, collector,
):
    """The extracted_files audit keeps one row per partition for a path that failed on both."""
    for partition in (1, 2):
        _place(evidence_db, case_context.evidence_id, roots, partition, RECENT_LNK, on_disk=False)
    fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, manifest, _, _ = _run(fs, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "partial"
    rows = evidence_db.execute(
        "SELECT partition_index, status FROM extracted_files "
        "WHERE extractor_name = 'system_jump_lists' AND run_id = ? ORDER BY partition_index",
        (manifest["run_id"],),
    ).fetchall()
    assert [tuple(row) for row in rows] == [(1, "error"), (2, "error")]
