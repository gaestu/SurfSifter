"""A failed file list query ends a Safari run with an error (issue #97).

A database error must not look like "no file list" or "no match": the run
ends with an error that names the database error, and the open partition is
not searched.

Covered for one extractor that writes its manifest into the output folder
(History) and one that writes it into a run folder (Top Sites), and for the
second file list search of the Extensions extractor (app extensions).

A file list without rows for the evidence ends the run with the request to
run the File List extractor; the open partition is not searched either
(issue #91). A file that the file list has is copied.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_ERROR_TITLE,
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
)
from extractors.browser.safari.extensions import SafariExtensionsExtractor
from extractors.browser.safari.history import SafariHistoryExtractor
from extractors.browser.safari.top_sites import SafariTopSitesExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    QueryRecorder,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

SAFARI = "Users/alice/Library/Safari"

# extractor class, a file its discovery finds, artifact text of the error,
# whether the manifest is written into a run folder
CASES = [
    pytest.param(
        SafariHistoryExtractor, f"{SAFARI}/History.db", "Safari history databases", False,
        id="safari_history",
    ),
    pytest.param(
        SafariTopSitesExtractor, f"{SAFARI}/TopSites.plist", "Safari top sites artifacts", True,
        id="safari_top_sites",
    ),
]

# Which query fails: the first is the availability check, the second the search
FAILING_QUERY = pytest.mark.parametrize("failing_query", [1, 2], ids=["check", "search"])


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
    return ok, output_dir, callbacks, fs


def _only_manifest(output_dir: Path, in_run_folder: bool) -> dict:
    """Read the one manifest of the run and check where it was written."""
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, manifests
    manifest = json.loads(manifests[0].read_text())
    if in_run_folder:
        assert manifests[0].parent == output_dir / manifest["run_id"]
    else:
        assert manifests[0].parent == output_dir
    return manifest


def _logged(callbacks) -> list[str]:
    return [str(call.args[0]) for call in callbacks.on_log.call_args_list]


@FAILING_QUERY
@pytest.mark.parametrize("extractor_class, path, artifact, in_run_folder", CASES)
def test_database_error_ends_the_run_without_a_search(
    extractor_class, path, artifact, in_run_folder, failing_query,
    case_context, evidence_db, tmp_path, collector,
):
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + path, 1)
    conn = QueryRecorder(evidence_db, fail_on_query=failing_query)
    extractor = extractor_class()

    ok, output_dir, callbacks, fs = _run(extractor, conn, case_context, tmp_path, path)

    assert len(conn.queries) == failing_query
    message = f"File list discovery for {artifact} failed (database error): database is locked"
    manifest = _only_manifest(output_dir, in_run_folder)
    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["notes"][-1] == message
    assert manifest["files"] == []
    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, extractor.metadata.name, status="error",
    )

    # The open partition is not searched in place of the file list
    assert fs.scanned_patterns == []
    assert fs.read_paths == []
    assert FILE_LIST_REQUIRED_MESSAGE not in manifest["notes"]


@pytest.mark.parametrize("extractor_class, path, artifact, in_run_folder", CASES)
def test_empty_file_list_ends_the_run_without_a_search(
    extractor_class, path, artifact, in_run_folder,
    case_context, evidence_db, tmp_path, collector,
):
    """The file is on the open partition, but the evidence has no file list."""
    extractor = extractor_class()

    ok, output_dir, callbacks, fs = _run(extractor, evidence_db, case_context, tmp_path, path)

    manifest = _only_manifest(output_dir, in_run_folder)
    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["notes"][-1] == FILE_LIST_REQUIRED_MESSAGE
    assert manifest["files"] == []
    callbacks.on_error.assert_called_once_with(
        FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE
    )
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, extractor.metadata.name, status="error",
    )
    assert fs.scanned_patterns == []
    assert fs.read_paths == []
    assert _logged(callbacks) == []


@pytest.mark.parametrize("extractor_class, path, artifact, in_run_folder", CASES)
def test_file_in_the_file_list_is_copied_without_a_search(
    extractor_class, path, artifact, in_run_folder,
    case_context, evidence_db, tmp_path, collector,
):
    """Control: the same file is copied when the file list has it."""
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + path, 1)
    extractor = extractor_class()

    ok, output_dir, callbacks, fs = _run(extractor, evidence_db, case_context, tmp_path, path)

    manifest = _only_manifest(output_dir, in_run_folder)
    assert ok is True
    assert manifest["status"] == "ok"
    assert [entry["source_path"] for entry in manifest["files"]] == ["/" + path]
    assert fs.scanned_patterns == []
    # The -wal, -journal and -shm of a database are read by their path beside it (#151)
    companions = (
        ["/" + path + suffix for suffix in ("-wal", "-journal", "-shm")]
        if path.endswith("History.db") else []
    )
    assert fs.read_paths == ["/" + path, *companions]
    callbacks.on_error.assert_not_called()


@pytest.mark.parametrize("failing_query", [3, 4], ids=["check", "search"])
def test_failed_app_extension_search_ends_the_extensions_run(
    failing_query, case_context, evidence_db, tmp_path, collector,
):
    """The Extensions extractor searches the file list twice; the second search fails.

    The first search finds Extensions.plist, so the open partition is not
    searched. Queries 3 and 4 are the check and the search for app extensions.
    """
    path = f"{SAFARI}/Extensions/Extensions.plist"
    add_to_file_list(evidence_db, case_context.evidence_id, "/" + path, 1)
    conn = QueryRecorder(evidence_db, fail_on_query=failing_query)
    extractor = SafariExtensionsExtractor()

    ok, output_dir, callbacks, fs = _run(extractor, conn, case_context, tmp_path, path)

    assert len(conn.queries) == failing_query
    message = (
        "File list discovery for Safari app extensions failed (database error): "
        "database is locked"
    )
    manifest = _only_manifest(output_dir, in_run_folder=True)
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
