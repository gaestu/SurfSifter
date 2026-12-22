"""Extractors that use the file list never search a filesystem (issue #91).

The file list is the only source for discovery. Every registered extractor
that uses the file list helpers is run

- without a file list (empty file list, no database connection, directory
  evidence): the run must end with status ``error`` and the request to run
  the File List extractor, the same text for every extractor;
- with a file list that has no match for it: nothing is found.

In both cases the open filesystem must not be searched, although the
artifacts are there, and nothing may announce a search.

The extractors are found by their source (see
``tests/fixtures/file_list_discovery.py``), so a new extractor that uses the
helpers is covered without a change here.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import (
    NOTHING_FOUND_STATUSES,
    SUCCESS_STATUSES,
    StatisticsCollector,
)
from extractors._shared.file_list_discovery import (
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    OWN_CONNECTION,
    FileListFailure,
    ARTIFACT_PATHS,
    PartitionFS,
    add_to_file_list,
    file_list_extractor_names,
    finished_statuses,
    logged_texts,
    mock_callbacks,
    write_file,
)

FILE_LIST_EXTRACTORS = list(file_list_extractor_names())

# Extractors that still search the open filesystem, with the issue that
# changes them. Empty since #110 (Jump Lists).
NOT_REQUIRED_YET: dict[str, str] = {}

# Extractors with their own database connection (OWN_CONNECTION) have their
# own tests for a missing file list.
REQUIRING_EXTRACTORS = [
    name for name in FILE_LIST_EXTRACTORS
    if name not in NOT_REQUIRED_YET and name not in OWN_CONNECTION
]

# Texts that announce a search of a filesystem in place of the file list
_SEARCH_ANNOUNCEMENT = re.compile(
    r"fall(ing|s)? ?back|fallback"
    r"|single[- ]partition"
    r"|filesystem (scan|discovery|search)"
    r"|using filesystem"
    r"|(active|open|current|main) partition (discovery|scan|search)"
    r"|scanning (the )?(filesystem|partition)",
    re.IGNORECASE,
)

def _empty_file_list(tmp_path, evidence_db, evidence_id):  # noqa: ARG001
    """An E01 image whose file list has no rows (File List did not run)."""
    return PartitionFS(tmp_path / "partition1", 1, EWF_PATHS), FileListFailure(evidence_db)


def _no_connection(tmp_path, evidence_db, evidence_id):  # noqa: ARG001
    """A run without a database connection in its config."""
    return PartitionFS(tmp_path / "partition1", 1, EWF_PATHS), None


def _directory_evidence(tmp_path, evidence_db, evidence_id):  # noqa: ARG001
    """Directory evidence: one filesystem without EWF paths, and no file list."""
    return PartitionFS(tmp_path / "partition1", 0, None), FileListFailure(evidence_db)


WITHOUT_FILE_LIST = {
    "empty-file-list": _empty_file_list,
    "no-connection": _no_connection,
    "directory-evidence": _directory_evidence,
}


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def open_partition(tmp_path):
    """Folder of the open partition, with artifacts of every browser family."""
    root = tmp_path / "partition1"
    root.mkdir()
    # Artifacts of every family on the open partition: a search would find them
    for rel_path in ARTIFACT_PATHS:
        write_file(root, rel_path, b"")
    return root


def _run(name, fs, conn, extractor_registry, case_context, tmp_path):
    output_dir = tmp_path / "output" / name
    output_dir.mkdir(parents=True)
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
    }
    if conn is not None:
        config["evidence_conn"] = conn
    ok = extractor_registry.get(name).run_extraction(fs, output_dir, config, callbacks)
    return ok, output_dir, callbacks


def _assert_filesystem_not_searched(fs) -> None:
    assert fs.scanned_patterns == []
    assert fs.walked_paths == []
    assert fs.read_paths == []


def _assert_no_search_announced(callbacks, manifest) -> None:
    announced = [text for text in logged_texts(callbacks) if _SEARCH_ANNOUNCEMENT.search(text)]
    assert not announced, announced
    notes = [str(note) for note in manifest.get("notes") or []]
    assert not [note for note in notes if _SEARCH_ANNOUNCEMENT.search(note)], notes


def test_exceptions_are_registered_file_list_extractors(extractor_registry_names):
    """The exceptions name extractors that exist and use the file list."""
    assert set(NOT_REQUIRED_YET) <= set(FILE_LIST_EXTRACTORS)
    assert set(OWN_CONNECTION) <= set(FILE_LIST_EXTRACTORS)
    assert set(FILE_LIST_EXTRACTORS) <= set(extractor_registry_names)
    for test_file in OWN_CONNECTION.values():
        assert (Path(__file__).resolve().parents[2] / test_file).exists()


def test_required_message_does_not_announce_a_search():
    """The message itself is not taken for the announcement of a search."""
    assert not _SEARCH_ANNOUNCEMENT.search(FILE_LIST_REQUIRED_MESSAGE)
    assert not _SEARCH_ANNOUNCEMENT.search(FILE_LIST_REQUIRED_TITLE)


@pytest.mark.parametrize("scenario", WITHOUT_FILE_LIST)
@pytest.mark.parametrize("name", REQUIRING_EXTRACTORS)
def test_without_file_list_the_run_ends_with_error(
    name, scenario, extractor_registry, case_context, evidence_db, tmp_path,
    open_partition, collector,
):
    fs, conn = WITHOUT_FILE_LIST[scenario](tmp_path, evidence_db, case_context.evidence_id)

    ok, output_dir, callbacks = _run(name, fs, conn, extractor_registry, case_context, tmp_path)

    assert ok is False

    # One manifest: status error and the request to run File List, once
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    manifest = json.loads(manifests[0].read_text())
    assert manifest["status"] == "error"
    assert manifest["notes"].count(FILE_LIST_REQUIRED_MESSAGE) == 1, manifest["notes"]

    # The run log has the same text, once
    callbacks.on_error.assert_called_once_with(
        FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE
    )

    # Nothing was extracted, and nothing was searched in place of the file list
    assert not manifest.get("files")
    _assert_filesystem_not_searched(fs)
    _assert_no_search_announced(callbacks, manifest)

    # A statistics run that was started is finished with error
    if collector.start_run.called:
        assert finished_statuses(collector) == ["error"]


@pytest.mark.parametrize("name", REQUIRING_EXTRACTORS)
def test_file_list_without_a_match_is_not_replaced_by_a_search(
    name, extractor_registry, case_context, evidence_db, tmp_path, open_partition, collector,
):
    """The file list exists and has no row for the extractor: nothing is found."""
    add_to_file_list(evidence_db, case_context.evidence_id, "/Data/readme.txt", 1, import_source="fls")
    fs = PartitionFS(open_partition, 1, EWF_PATHS)
    conn = FileListFailure(evidence_db)

    ok, output_dir, callbacks = _run(name, fs, conn, extractor_registry, case_context, tmp_path)

    assert conn.file_list_queries, f"{name} did not query the file list"

    # Not an error, and not the request for a file list: there is one
    assert ok is not False
    callbacks.on_error.assert_not_called()
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    manifest = json.loads(manifests[0].read_text())
    assert manifest["status"] != "error"
    assert FILE_LIST_REQUIRED_MESSAGE not in (manifest.get("notes") or [])

    # The artifacts on the open partition are not found by a search
    assert not manifest.get("files")
    _assert_filesystem_not_searched(fs)
    _assert_no_search_announced(callbacks, manifest)

    # The statistics are finished once, and do not say that something is
    # missing (#249): a second call counts as an ingestion
    if collector.start_run.called:
        (status,) = finished_statuses(collector)
        assert status in SUCCESS_STATUSES | NOTHING_FOUND_STATUSES
