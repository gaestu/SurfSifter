"""A failed file list query ends an IE / Edge Legacy run with an error (issue #97).

The search for the artifacts used to return an empty result when the query
failed, and the extractors did not look at its error: the run ended with
"nothing found" and returned True. Covered for one extractor that queries the
file list in ``run_extraction`` (File Cookies) and one that does so in
``_discover_files_multi_partition`` (Typed URLs).

A file list without rows for the evidence still ends the run with the
"run file_list extraction first" error, unchanged.
"""
from __future__ import annotations

import json
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import FILE_LIST_ERROR_TITLE
from extractors.browser.ie_legacy.inetcookies import IEINetCookiesExtractor
from extractors.browser.ie_legacy.typed_urls import IETypedURLsExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    QueryRecorder,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

COOKIE = "Users/alice/AppData/Local/Microsoft/Windows/INetCookies/ABC123.cookie"
HIVE = "Users/alice/NTUSER.DAT"

# extractor class, a file its discovery finds, artifact text of the error,
# name in the "file list is empty" message
CASES = [
    pytest.param(IEINetCookiesExtractor, COOKIE, "cookie files", "INetCookies", id="ie_inetcookies"),
    pytest.param(IETypedURLsExtractor, HIVE, "NTUSER.DAT files", "Typed URLs", id="ie_typed_urls"),
]


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def _run(extractor, conn, case_context, tmp_path, path):
    """Run the extraction on a partition that holds the file."""
    root = tmp_path / "partition1"
    write_file(root, path, b"content")
    fs = PartitionFS(root, 1, EWF_PATHS)
    output_dir = tmp_path / "output"
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
    }
    ok = extractor.run_extraction(fs, output_dir, config, callbacks)
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return ok, manifest, callbacks, fs


@pytest.mark.parametrize("extractor_class, path, artifact, label", CASES)
def test_failed_search_ends_the_run_with_error(
    extractor_class, path, artifact, label, case_context, evidence_db, tmp_path, collector,
):
    """The check finds a file list, the search then fails: error, not "nothing found"."""
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + path, 1)
    conn = QueryRecorder(evidence_db, fail_on_query=2)
    extractor = extractor_class()

    ok, manifest, callbacks, fs = _run(extractor, conn, case_context, tmp_path, path)

    # The first query is the check, the second the search that fails
    assert len(conn.queries) == 2
    assert "COUNT(*)" in conn.queries[0]
    assert "COUNT(*)" not in conn.queries[1]

    message = f"File list discovery for {artifact} failed (database error): database is locked"
    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["notes"] == [message]
    assert manifest["files"] == []
    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, extractor.metadata.name, status="error",
    )
    assert fs.scanned_patterns == []
    assert fs.read_paths == []


@pytest.mark.parametrize("extractor_class, path, artifact, label", CASES)
def test_empty_file_list_is_still_reported_as_missing(
    extractor_class, path, artifact, label, case_context, evidence_db, tmp_path, collector,
):
    """No rows for the evidence: the unchanged "run file_list extraction first" error."""
    extractor = extractor_class()

    ok, manifest, callbacks, fs = _run(extractor, evidence_db, case_context, tmp_path, path)

    message = (
        f"file_list is empty/unavailable for this evidence; cannot run {label} "
        "extraction without file_list data. Run file_list extraction first."
    )
    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["notes"] == [message]
    callbacks.on_error.assert_called_once_with(message, "")
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, extractor.metadata.name, status="error",
    )
    assert fs.scanned_patterns == []
    assert fs.read_paths == []
