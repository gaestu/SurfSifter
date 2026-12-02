"""A database error in a file list query ends the run with an error (issue #97).

Every registered extractor that uses the file list helpers is run against an
evidence database whose file list cannot be queried. The run must end with
status ``error`` and name the database error. It must not report a missing
file list, and it must not search the open partition instead.

The extractors are found by their source, so a new extractor that uses the
helpers is covered without a change here.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    OWN_CONNECTION,
    FileListFailure,
    PartitionFS,
    add_to_file_list,
    file_list_extractor_names,
    logged_texts,
    mock_callbacks,
)

LOCKED = "database is locked"
MISSING_TABLE = "no such table: file_list"

# Extractors known to use the file list helpers. The source scan must find at
# least these; it may find more.
KNOWN_FILE_LIST_EXTRACTORS = {
    # Chromium
    "chromium_autofill", "chromium_bookmarks", "cache_simple", "chromium_config",
    "chromium_cookies", "chromium_downloads", "chromium_embedded_artifacts",
    "chromium_extensions", "chromium_favicons", "chromium_history", "media_history",
    "chromium_permissions", "chromium_sessions", "chromium_site_engagement",
    "chromium_browser_storage", "chromium_sync_data", "chromium_transport_security",
    # Firefox and Tor
    "firefox_autofill", "firefox_bookmarks", "cache_firefox", "firefox_config",
    "firefox_cookies", "firefox_downloads", "firefox_extensions", "firefox_favicons",
    "firefox_history", "firefox_permissions", "firefox_sessions", "firefox_browser_storage",
    "firefox_sync_data", "tor_state", "firefox_transport_security",
    # IE / Edge Legacy
    "ie_classic_history", "ie_dom_storage", "edge_legacy_container", "ie_favorites",
    "ie_inetcookies", "edge_reading_list", "ie_tab_recovery", "ie_typed_urls",
    "ie_webcache",
    # Safari
    "safari_bookmarks", "safari_cache", "safari_cookies", "safari_downloads",
    "safari_extensions", "safari_favicons", "safari_history", "safari_reading_list",
    "safari_sessions", "safari_storage", "safari_top_sites",
    # System
    "system_jump_lists", "system_registry", "system_dpapi_decrypt", "system_macos_plist",
}

# Texts with which an extractor reports a missing file list or announces a
# search of the open partition. None of them may appear for a database error.
_MISSING_FILE_LIST_TEXT = re.compile(
    r"file[_ ]list[^.]*\b(empty|not available|unavailable|not populated)\b"
    r"|no file list"
    r"|falling back"
    r"|filesystem (scan|discovery)"
    r"|single[- ]partition"
    r"|run (the )?'?file[_ ]list",
    re.IGNORECASE,
)

_COUNT_QUERY = re.compile(r"\bCOUNT\s*\(", re.IGNORECASE)

FILE_LIST_EXTRACTORS = list(file_list_extractor_names())


def _every_query_fails(conn, evidence_id):  # noqa: ARG001
    """A locked database: no query of the file list succeeds."""
    return FileListFailure(conn, fail=lambda sql: True), LOCKED


def _search_fails(conn, evidence_id):
    """The check finds a file list, the search for the artifacts then fails."""
    add_to_file_list(conn, evidence_id, "/Data/readme.txt", 2)
    return FileListFailure(conn, fail=lambda sql: not _COUNT_QUERY.search(sql)), LOCKED


def _table_is_missing(conn, evidence_id):  # noqa: ARG001
    """A database without the file_list table; SQLite itself reports the error."""
    conn.execute("DROP TABLE file_list")
    conn.commit()
    return FileListFailure(conn), MISSING_TABLE


SCENARIOS = {
    "locked": _every_query_fails,
    "search-fails": _search_fails,
    "missing-table": _table_is_missing,
}


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def test_known_extractors_are_covered(extractor_registry_names):
    """The source scan finds every extractor known to use the file list."""
    assert KNOWN_FILE_LIST_EXTRACTORS <= set(extractor_registry_names)
    assert KNOWN_FILE_LIST_EXTRACTORS <= set(FILE_LIST_EXTRACTORS)
    assert set(OWN_CONNECTION) <= set(FILE_LIST_EXTRACTORS)
    for test_file in OWN_CONNECTION.values():
        assert (Path(__file__).resolve().parents[2] / test_file).exists()


@pytest.mark.parametrize("scenario", SCENARIOS)
@pytest.mark.parametrize("name", [n for n in FILE_LIST_EXTRACTORS if n not in OWN_CONNECTION])
def test_database_error_ends_the_run_with_error(
    name, scenario, extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    conn, error_text = SCENARIOS[scenario](evidence_db, case_context.evidence_id)
    root = tmp_path / "partition1"
    root.mkdir()
    fs = PartitionFS(root, 1, EWF_PATHS)
    output_dir = tmp_path / "output" / name
    output_dir.mkdir(parents=True)
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
    }

    ok = extractor_registry.get(name).run_extraction(fs, output_dir, config, callbacks)

    assert conn.file_list_queries, f"{name} did not query the file list"
    assert ok is False

    # The manifest says error and names the database error
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    manifest = json.loads(manifests[0].read_text())
    assert manifest["status"] == "error"
    failure_notes = [note for note in manifest["notes"] if error_text in note]
    assert len(failure_notes) == 1, manifest["notes"]
    assert "File list discovery" in failure_notes[0]
    assert "database error" in failure_notes[0]

    # The run log has the same text, once
    callbacks.on_error.assert_called_once()
    assert callbacks.on_error.call_args.args[1] == failure_notes[0]

    # It is not reported as a missing file list
    misleading = [text for text in logged_texts(callbacks) if _MISSING_FILE_LIST_TEXT.search(text)]
    assert not misleading, misleading
    assert not [note for note in manifest["notes"] if _MISSING_FILE_LIST_TEXT.search(note)]

    # The open partition is not searched in place of the file list
    assert fs.scanned_patterns == []
    assert fs.read_paths == []
    assert fs.walked_paths == []

    # A statistics run that was started is finished with error
    if collector.start_run.called:
        collector.finish_run.assert_called_once()
        finish = collector.finish_run.call_args
        status = finish.kwargs.get("status", finish.args[2] if len(finish.args) > 2 else None)
        assert status == "error"
