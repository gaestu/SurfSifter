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

An empty file list ends the run with "File list required" and no
filesystem scan (#91, #110). Any other exception of the discovery ends the
run with an error too (#153); an exception after the discovery is still
recorded and re-raised.
"""
from __future__ import annotations

import json
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_ERROR_TITLE,
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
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
    """The check finds a file list; one of the searches (one per source type) then fails.

    The search for AutomaticDestinations has found its file already. The run
    must not go on with the files of the other source types.
    """
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + AUTOMATIC, 1)
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + CUSTOM, 1)
    # Query 1 is the check, query 2 searches AutomaticDestinations, query 3
    # CustomDestinations.
    conn = QueryRecorder(evidence_db, fail_on_query=3)

    ok, manifest, callbacks = _run(
        SystemJumpListsExtractor(), conn, case_context, tmp_path, partition,
    )

    assert len(conn.queries) == 3
    assert "COUNT(*)" in conn.queries[0]
    assert any(text.startswith("Found jump_list_automatic") for text in _logged(callbacks))
    _assert_ended_with_file_list_error(
        ok, manifest, callbacks, partition, collector, record_browser_files,
        case_context.evidence_id,
    )


def test_empty_file_list_ends_the_run_without_a_filesystem_scan(
    case_context, evidence_db, tmp_path, partition, collector, record_browser_files,
):
    """Without a file list the run ends with "File list required" (#91, #110)."""
    ok, manifest, callbacks = _run(
        SystemJumpListsExtractor(), evidence_db, case_context, tmp_path, partition,
    )

    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["notes"] == [FILE_LIST_REQUIRED_MESSAGE]
    assert manifest["files"] == []
    callbacks.on_error.assert_called_once_with(FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE)
    assert partition.scanned_patterns == []
    assert partition.read_paths == []
    record_browser_files.assert_not_called()
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "system_jump_lists", status="error",
    )


def test_other_exception_in_discovery_ends_the_run_with_error(
    case_context, evidence_db, tmp_path, partition, collector, record_browser_files, monkeypatch,
):
    """An exception of the discovery that is not a file list error (#153).

    It ends the run as a file list error does, with its type and text as the
    reason. It used to be recorded in the manifest and raised.
    """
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

    ok = extractor.run_extraction(partition, output_dir, config, callbacks)

    message = "File list discovery for Jump List files failed (RuntimeError): boom"
    assert ok is False
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "error"
    assert manifest["notes"] == [message]
    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
    record_browser_files.assert_not_called()
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "system_jump_lists", status="error",
    )


def test_other_exception_after_discovery_is_still_recorded_and_raised(
    case_context, evidence_db, tmp_path, partition, collector, record_browser_files, monkeypatch,
):
    """An exception after the discovery takes the unchanged path."""
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + AUTOMATIC, 1)
    monkeypatch.setattr(
        "extractors.system.jump_lists.extractor.load_browser_appids",
        Mock(side_effect=RuntimeError("boom")),
    )
    extractor = SystemJumpListsExtractor()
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
