"""A failed file list query ends a Jump Lists run with an error (issue #97).

The extractor used to swallow a database error in two places:

- the availability check: the error was logged at debug level and the open
  partition was scanned instead;
- the search, which runs once per pattern: a failed query dropped that source
  type. The run went on with the files of the other source types, or with a
  scan of the open partition when no search had found a file.

Both must end the run with an error: no filesystem scan, no files of the
other source types, no exception out of ``run_extraction``, and the statistics
run finished once.

The controls at the end keep what must not change: an empty file list is
still followed by the filesystem scan, and any other exception is still
recorded and re-raised.
"""
from __future__ import annotations

import json
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_ERROR_TITLE,
    FileListDiscoveryResult,
    FileListMatch,
    FileListQueryError,
)
from extractors.system.jump_lists.extractor import SystemJumpListsExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    QueryRecorder,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

RECENT = "Users/alice/AppData/Roaming/Microsoft/Windows/Recent"
AUTOMATIC = f"{RECENT}/AutomaticDestinations/5d696d521de238c3.automaticDestinations-ms"
CUSTOM = f"{RECENT}/CustomDestinations/5d696d521de238c3.customDestinations-ms"

MESSAGE = "File list discovery for Jump List files failed (database error): database is locked"


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def record_browser_files(monkeypatch):
    """Stand-in for the audit record of the extracted files."""
    recorder = Mock()
    monkeypatch.setattr(
        "extractors._shared.extracted_files_audit.record_browser_files", recorder,
    )
    return recorder


@pytest.fixture
def partition(tmp_path):
    """Open partition with one Jump List file of two source types."""
    root = tmp_path / "partition1"
    write_file(root, AUTOMATIC, b"automatic")
    write_file(root, CUSTOM, b"custom")
    return PartitionFS(root, 1, EWF_PATHS)


def _run(extractor, conn, case_context, tmp_path, fs):
    output_dir = tmp_path / "output"
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
    }
    ok = extractor.run_extraction(fs, output_dir, config, callbacks)
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return ok, manifest, callbacks


def _logged(callbacks) -> list[str]:
    return [str(call.args[0]) for call in callbacks.on_log.call_args_list]


def _assert_ended_with_file_list_error(
    ok, manifest, callbacks, fs, collector, record_browser_files, evidence_id,
):
    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["notes"] == [MESSAGE]
    assert manifest["files"] == []
    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, MESSAGE)

    # The statistics run is finished once, with error
    collector.finish_run.assert_called_once_with(
        evidence_id, "system_jump_lists", status="error",
    )
    collector.report_discovered.assert_not_called()
    record_browser_files.assert_not_called()

    # The open partition is not scanned, and nothing is copied
    assert fs.scanned_patterns == []
    assert fs.read_paths == []
    assert "Using filesystem scan for discovery" not in _logged(callbacks)


def test_failed_check_ends_the_run_without_a_filesystem_scan(
    case_context, evidence_db, tmp_path, partition, collector, record_browser_files,
):
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + AUTOMATIC, 1)
    conn = QueryRecorder(evidence_db, fail_on_query=1)

    ok, manifest, callbacks = _run(
        SystemJumpListsExtractor(), conn, case_context, tmp_path, partition,
    )

    assert len(conn.queries) == 1
    _assert_ended_with_file_list_error(
        ok, manifest, callbacks, partition, collector, record_browser_files,
        case_context.evidence_id,
    )


def test_failed_search_ends_the_run_without_a_filesystem_scan(
    case_context, evidence_db, tmp_path, partition, collector, record_browser_files,
):
    """The check finds a file list; one of the searches (one per pattern) then fails."""
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + AUTOMATIC, 1)
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + CUSTOM, 1)
    # Query 1 is the check, queries 2 and 3 search AutomaticDestinations
    # (two patterns), query 4 is the first search for CustomDestinations.
    conn = QueryRecorder(evidence_db, fail_on_query=4)

    ok, manifest, callbacks = _run(
        SystemJumpListsExtractor(), conn, case_context, tmp_path, partition,
    )

    assert len(conn.queries) == 4
    assert "COUNT(*)" in conn.queries[0]
    _assert_ended_with_file_list_error(
        ok, manifest, callbacks, partition, collector, record_browser_files,
        case_context.evidence_id,
    )


def test_failed_search_for_one_source_type_is_not_a_missing_source_type(
    case_context, evidence_db, tmp_path, partition, collector, record_browser_files, monkeypatch,
):
    """The search for AutomaticDestinations matches, the one for CustomDestinations fails.

    The run used to continue with the files of the other source types and end
    with ``ok``. The searches are replaced here, so that one of them matches:
    with a real file list none does at present, because the file name
    patterns of the extractor ("%.lnk") are SQL LIKE patterns, which
    ``discover_from_file_list`` compares as exact names.
    """
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + AUTOMATIC, 1)

    def search(conn, evidence_id, filename_patterns=None, path_patterns=None, **kwargs):
        if "CustomDestinations" in path_patterns[0]:
            raise FileListQueryError("database is locked")
        if "AutomaticDestinations" in path_patterns[0]:
            match = FileListMatch(
                file_path="/" + AUTOMATIC,
                file_name=AUTOMATIC.rsplit("/", 1)[-1],
                partition_index=1,
            )
            return FileListDiscoveryResult(
                matches_by_partition={1: [match]}, total_matches=1, partitions_with_matches=[1],
            )
        return FileListDiscoveryResult()

    monkeypatch.setattr("extractors.system.jump_lists.extractor.discover_from_file_list", search)

    ok, manifest, callbacks = _run(
        SystemJumpListsExtractor(), evidence_db, case_context, tmp_path, partition,
    )

    assert any(text.startswith("Found jump_list_automatic") for text in _logged(callbacks))
    _assert_ended_with_file_list_error(
        ok, manifest, callbacks, partition, collector, record_browser_files,
        case_context.evidence_id,
    )


def test_empty_file_list_is_still_followed_by_the_filesystem_scan(
    case_context, evidence_db, tmp_path, partition, collector,
):
    ok, manifest, callbacks = _run(
        SystemJumpListsExtractor(), evidence_db, case_context, tmp_path, partition,
    )

    assert ok is True
    assert manifest["status"] == "ok"
    assert "file_list empty, using filesystem scan" in _logged(callbacks)
    assert partition.scanned_patterns
    assert sorted(entry["logical_path"] for entry in manifest["files"]) == [AUTOMATIC, CUSTOM]
    callbacks.on_error.assert_not_called()
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "system_jump_lists", "success",
    )


def test_other_exception_is_still_recorded_and_raised(
    case_context, evidence_db, tmp_path, partition, collector, record_browser_files, monkeypatch,
):
    """An exception that is not a file list error takes the unchanged path."""
    extractor = SystemJumpListsExtractor()
    monkeypatch.setattr(
        extractor, "_discover_jumplist_files", Mock(side_effect=RuntimeError("boom")),
    )
    output_dir = tmp_path / "output"
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }

    with pytest.raises(RuntimeError, match="boom"):
        extractor.run_extraction(partition, output_dir, config, callbacks)

    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "error"
    assert manifest["notes"] == ["Extraction failed: boom"]
    callbacks.on_error.assert_not_called()
    record_browser_files.assert_called_once()
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "system_jump_lists", "failed",
    )
