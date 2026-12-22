"""Firefox Cache: an error in the discovery ends the run with manifest.json (issue #229).

After an error in its discovery Firefox Cache wrote only
``manifest.partial.json`` in the folder of the run. Every other extractor
writes a ``manifest.json`` with status ``error`` since #153. The folder of
an earlier run with a manifest.json then stayed the last run for Ingest
Results, which ingested it as if it were the output of the run that failed
(Run All did not reuse it, because the run folder that sorts last had no
manifest.json). Run Extraction asks before it overwrites a finished run and
Run All reuses one, so a run beside a finished run is made only by calling
the extractor directly, as this test does. Such a run now ends as the
others do:

- ``manifest.json`` of the run, with status ``error`` and the reason as a
  note, written by the writer of the final manifest; no
  ``manifest.partial.json``;
- statistics ``error``; the error reported through ``on_error``; as in
  ``abort_extraction`` (#153), also when the manifest cannot be written,
  and the error of that write passes on to the worker;
- the run is the last run of the output folder: it is not reused, Ingest
  Results refuses it, and the next run extracts again.

Firefox Cache does not continue an earlier run: each run writes into a
folder of its own, named by its run id. The folders of earlier runs, also
one that ended with ``manifest.partial.json`` and the files it copied, stay
as they were.

A cancelled discovery and a discovery that finds nothing end as before (the
latter: ``tests/extractors/browser/firefox/test_cache_file_list_errors.py``).
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import FILE_LIST_ERROR_TITLE
from extractors._shared.output_reuse import (
    has_reusable_output,
    last_run_manifest,
    unusable_run_status,
)
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache.ingestion import CacheIngestionHandler
from extractors.browser.firefox.cache.manifest import ManifestWriter
from tests.fixtures.file_list_discovery import EWF_PATHS, PartitionFS, mock_callbacks

RUN_ID = "20260101_000000"
# Earlier runs: one that ended (manifest.json) and one that was cancelled
# while it copied (manifest.partial.json and the files copied before)
FINISHED_RUN_ID = "20251101_000000"
CANCELLED_RUN_ID = "20251201_000000"
REASON = "File list discovery for cache files failed (KeyError): 'browser'"


@pytest.fixture
def collector():
    """The statistics collector of the application, without a database."""
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=None)
    yield collector
    StatisticsCollector.reset()


@pytest.fixture
def partition(tmp_path):
    root = tmp_path / "partition1"
    root.mkdir()
    return PartitionFS(root, 1, EWF_PATHS)


@pytest.fixture
def output_dir(case_context):
    evidence_dir = case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent
    return evidence_dir / "cache_firefox"


@pytest.fixture
def discovery_raises(monkeypatch):
    def discover(self, evidence_fs, output_dir, config, callbacks, label_notes):  # noqa: ARG001
        raise KeyError("browser")

    monkeypatch.setattr(CacheFirefoxExtractor, "_discover_cache_files", discover)


def run(partition, output_dir, case_context):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
    }
    callbacks = mock_callbacks()
    ok = CacheFirefoxExtractor().run_extraction(partition, output_dir, config, callbacks)
    return ok, callbacks


def earlier_runs(output_dir: Path) -> dict[str, bytes]:
    """A finished run and a cancelled run; returns their files and contents."""
    finished = output_dir / FINISHED_RUN_ID
    finished.mkdir(parents=True)
    (finished / "0123456789ABCDEF").write_bytes(b"cache entry 1")
    (finished / "manifest.json").write_text(json.dumps({
        "extractor": "cache_firefox", "run_id": FINISHED_RUN_ID, "status": "ok",
        "files": [{"extracted_path": "0123456789ABCDEF", "success": True}],
    }))
    cancelled = output_dir / CANCELLED_RUN_ID
    cancelled.mkdir()
    (cancelled / "FEDCBA9876543210").write_bytes(b"cache entry 2")
    (cancelled / "manifest.part-0001.jsonl").write_text(
        json.dumps({"extracted_path": "FEDCBA9876543210", "success": True}) + "\n"
    )
    (cancelled / "manifest.partial.json").write_text(json.dumps({
        "extractor": "cache_firefox", "run_id": CANCELLED_RUN_ID, "status": "cancelled",
        "partial": True, "files": [{"extracted_path": "FEDCBA9876543210", "success": True}],
    }))
    return folder_snapshot(output_dir, (FINISHED_RUN_ID, CANCELLED_RUN_ID))


def folder_snapshot(output_dir: Path, run_folders) -> dict[str, bytes]:
    return {
        str(path.relative_to(output_dir)): path.read_bytes()
        for name in run_folders
        for path in sorted((output_dir / name).rglob("*"))
        if path.is_file()
    }


def test_discovery_that_raises_writes_manifest_json_with_error(
    partition, output_dir, case_context, collector, discovery_raises,
):
    ok, callbacks = run(partition, output_dir, case_context)

    assert ok is False
    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, REASON)
    run_dir = output_dir / RUN_ID
    # The final manifest only: no manifest.partial.json, no part file
    assert sorted(path.name for path in run_dir.iterdir()) == ["manifest.json"]
    manifest = json.loads((run_dir / "manifest.json").read_text())
    assert manifest["extractor"] == "cache_firefox"
    assert manifest["run_id"] == RUN_ID
    assert manifest["status"] == "error"
    assert manifest["notes"] == [REASON]
    # No file was copied; how many exist is not known, so nothing says so
    assert manifest["files"] == [] and manifest["entry_count"] == 0
    assert "total_discovered" not in manifest
    assert "partial" not in manifest

    statistics = collector.get_stats(case_context.evidence_id, "cache_firefox")
    assert statistics.status == "error"
    assert statistics.finished_at is not None


def test_earlier_runs_stay_and_the_failed_run_is_the_last(
    partition, output_dir, case_context, collector, discovery_raises,
):
    before = earlier_runs(output_dir)

    ok, _callbacks = run(partition, output_dir, case_context)

    assert ok is False
    # The folders of the earlier runs, with their records and copied files,
    # are as they were
    assert folder_snapshot(output_dir, (FINISHED_RUN_ID, CANCELLED_RUN_ID)) == before
    # The failed run is the last run: neither reused nor ingested, and not
    # taken for a finished run with nothing in it
    new_manifest = output_dir / RUN_ID / "manifest.json"
    assert last_run_manifest(output_dir) == new_manifest
    assert unusable_run_status(output_dir) == "error"
    extractor = CacheFirefoxExtractor()
    assert has_reusable_output(extractor, output_dir) is False
    assert extractor.can_run_ingestion(output_dir) == (
        False, "Extraction status is 'error', not 'ok'. Re-run extraction."
    )
    assert CacheIngestionHandler(
        extractor_name="cache_firefox", extractor_version="test",
    )._find_latest_manifest(output_dir) == new_manifest


def test_discovery_that_raises_ends_also_when_the_manifest_cannot_be_written(
    partition, output_dir, case_context, collector, discovery_raises, monkeypatch,
):
    """As abort_extraction (#153): the error is reported, the statistics end
    with error, and the error of the write passes on to the worker."""
    denied = PermissionError(13, "Permission denied")

    def refuse(self, *args, **kwargs):  # noqa: ARG001
        raise denied

    monkeypatch.setattr(ManifestWriter, "finalize", refuse)
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
    }

    with pytest.raises(PermissionError) as raised:
        CacheFirefoxExtractor().run_extraction(partition, output_dir, config, callbacks)

    assert raised.value is denied
    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, REASON)
    statistics = collector.get_stats(case_context.evidence_id, "cache_firefox")
    assert statistics.status == "error"
    assert statistics.finished_at is not None


def test_cancelled_discovery_ends_as_before(partition, output_dir, case_context, collector, monkeypatch):
    """Only manifest.partial.json; the earlier finished run stays the last run."""
    monkeypatch.setattr(
        CacheFirefoxExtractor, "_discover_cache_files",
        lambda self, evidence_fs, output_dir, config, callbacks, label_notes: ([], True),
    )
    before = earlier_runs(output_dir)

    ok, callbacks = run(partition, output_dir, case_context)

    assert ok is False
    callbacks.on_error.assert_not_called()
    run_dir = output_dir / RUN_ID
    assert sorted(path.name for path in run_dir.iterdir()) == [
        "manifest.part-0001.jsonl", "manifest.partial.json",
    ]
    partial = json.loads((run_dir / "manifest.partial.json").read_text())
    assert partial["status"] == "cancelled"
    assert partial["partial"] is True
    assert "notes" not in partial
    assert collector.get_stats(case_context.evidence_id, "cache_firefox").status == "cancelled"
    assert folder_snapshot(output_dir, (FINISHED_RUN_ID, CANCELLED_RUN_ID)) == before
    assert last_run_manifest(output_dir) == output_dir / FINISHED_RUN_ID / "manifest.json"
