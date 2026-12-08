"""Run All and the case-wide run report a partial run as partial (issue #107).

``ExtractAndIngestWorker`` reads the status of the last run's manifest after
a successful extraction. An extractor whose run ended ``partial`` is reported
in the ``partial`` list of ``batch_finished``, not under succeeded, for every
way the batch can end it successfully. ``CaseWideExtractAndIngestWorker``
groups an evidence without failed but with partial extractors as partial.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.workers import CaseWideExtractAndIngestWorker, ExtractAndIngestWorker

NAME = "fake_partial_extractor"


class _FakeExtractor:
    """Writes a manifest with the given status when it runs."""

    def __init__(self, output_dir: Path, status="partial", *, can_ingest=True, ingest_result=True):
        self.metadata = SimpleNamespace(
            name=NAME, display_name="Fake Extractor", can_extract=True, can_ingest=can_ingest
        )
        self._output_dir = output_dir
        self._status = status
        self._ingest_result = ingest_result
        self.extracted = 0
        self.ingested = 0

    def can_run_extraction(self, evidence_fs):  # noqa: ARG002
        return True, ""

    def can_run_ingestion(self, output_dir):  # noqa: ARG002
        return True, ""

    def get_output_dir(self, case_root, evidence_label, config=None):  # noqa: ARG002
        return self._output_dir

    def has_existing_output(self, output_dir):
        return (output_dir / "manifest.json").exists()

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.extracted += 1
        manifest = {"files": []}
        if self._status is not None:
            manifest["status"] = self._status
        (output_dir / "manifest.json").write_text(json.dumps(manifest))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        self.ingested += 1
        return self._ingest_result


def run_batch(case_context, tmp_path, extractor) -> tuple:
    worker = ExtractAndIngestWorker(
        extractors=[extractor],
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
    )
    finished: list[tuple] = []
    log: list[str] = []
    worker.batch_finished.connect(lambda *args: finished.append(args))
    worker.log_message.connect(log.append)
    worker.run()
    assert len(finished) == 1
    return finished[0], log


def test_partial_run_is_reported_as_partial(case_context, tmp_path, qtbot):
    extractor = _FakeExtractor(tmp_path / "output", "partial")

    (succeeded, partial, skipped, failed, cancelled, cancelled_extractors), log = run_batch(case_context, tmp_path, extractor)

    assert extractor.ingested == 1
    assert succeeded == [] and skipped == [] and failed == [] and cancelled is False
    assert cancelled_extractors == []
    assert partial == ["Fake Extractor"]
    assert any("Completed Fake Extractor with status 'partial'" in line for line in log), log


@pytest.mark.parametrize("status", ["ok", "success", "skipped", None])
def test_other_runs_stay_succeeded(case_context, tmp_path, qtbot, status):
    extractor = _FakeExtractor(tmp_path / "output", status)

    (succeeded, partial, skipped, failed, _, _), log = run_batch(case_context, tmp_path, extractor)

    assert succeeded == ["Fake Extractor"]
    assert partial == [] and skipped == [] and failed == []
    assert "✅ Completed Fake Extractor" in log


def test_reused_partial_output_is_reported_as_partial(case_context, tmp_path, qtbot):
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "manifest.json").write_text(json.dumps({"status": "partial", "files": []}))
    extractor = _FakeExtractor(output_dir, "ok")

    (succeeded, partial, *_), _ = run_batch(case_context, tmp_path, extractor)

    assert extractor.extracted == 0  # reused, not extracted again
    assert extractor.ingested == 1
    assert succeeded == [] and partial == ["Fake Extractor"]


def test_partial_run_in_a_run_folder_is_reported_as_partial(case_context, tmp_path, qtbot):
    """Safari, Chromium Cache and Firefox Cache keep one folder per run."""
    output_dir = tmp_path / "output"
    extractor = _FakeExtractor(output_dir, None)

    def run_in_folder(evidence_fs, output_dir, config, callbacks):  # noqa: ARG001
        for run_id, status in (("20261201T090000_a", "ok"), ("20261202T090000_b", "partial")):
            folder = output_dir / run_id
            folder.mkdir()
            (folder / "manifest.json").write_text(json.dumps({"status": status}))
        return True

    extractor.run_extraction = run_in_folder

    (succeeded, partial, *_), _ = run_batch(case_context, tmp_path, extractor)

    assert succeeded == [] and partial == ["Fake Extractor"]


def test_partial_run_without_ingestion_is_reported_as_partial(case_context, tmp_path, qtbot):
    extractor = _FakeExtractor(tmp_path / "output", "partial", can_ingest=False)

    (succeeded, partial, *_), _ = run_batch(case_context, tmp_path, extractor)

    assert extractor.ingested == 0
    assert succeeded == [] and partial == ["Fake Extractor"]


def test_partial_run_with_data_written_during_extraction_is_partial(
    case_context, tmp_path, qtbot, monkeypatch
):
    extractor = _FakeExtractor(tmp_path / "output", "partial")
    monkeypatch.setattr(
        ExtractAndIngestWorker,
        "_run_single_ingestion",
        lambda self, *args: (None, "Data already in database"),
    )

    (succeeded, partial, skipped, *_), _ = run_batch(case_context, tmp_path, extractor)

    assert succeeded == [] and skipped == [] and partial == ["Fake Extractor"]


def test_partial_run_whose_ingestion_fails_is_failed(case_context, tmp_path, qtbot, monkeypatch):
    extractor = _FakeExtractor(tmp_path / "output", "partial")
    monkeypatch.setattr(
        ExtractAndIngestWorker,
        "_run_single_ingestion",
        lambda self, *args: (False, "boom"),
    )

    (succeeded, partial, skipped, failed, _, _), _ = run_batch(case_context, tmp_path, extractor)

    assert succeeded == [] and partial == [] and skipped == []
    assert failed == [("Fake Extractor", "Ingestion failed: boom")]


def test_unreadable_output_dir_counts_as_not_partial(case_context, tmp_path, qtbot):
    extractor = _FakeExtractor(tmp_path / "output", "partial")
    worker = ExtractAndIngestWorker(
        extractors=[extractor],
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
    )

    def broken(*args, **kwargs):
        raise OSError("gone")

    extractor.get_output_dir = broken
    log: list[str] = []
    worker.log_message.connect(log.append)

    assert worker._last_run_ended_partial(extractor, "evid") is False
    # The run log says so: the summary lists the run as succeeded
    assert log == [
        "⚠️ Could not read the run status of Fake Extractor: "
        "a partial run is not shown as partial in the summary"
    ]


# ---------------------------------------------------------------------------
# Case-wide run: grouping of an evidence
# ---------------------------------------------------------------------------


@pytest.fixture
def case_wide(qtbot):  # noqa: ARG001
    worker = CaseWideExtractAndIngestWorker(
        evidence_ids=[],
        extractor_names=[],
        extractor_configs=None,
        case_data=None,
        case_path=Path("."),
        db_manager=None,
    )
    finished: list[tuple] = []
    worker.evidence_finished.connect(lambda *args: finished.append(args))
    results = {"succeeded": [], "partial": [], "failed": [], "skipped": [], "run_id": "r"}
    return SimpleNamespace(worker=worker, finished=finished, results=results)


def sub(succeeded=(), partial=(), skipped=(), failed=()):
    return {
        "succeeded": list(succeeded),
        "partial": list(partial),
        "skipped": list(skipped),
        "failed": list(failed),
        "cancelled": False,
    }


def test_evidence_with_partial_runs_is_partial(case_wide):
    case_wide.worker._add_evidence_result(
        case_wide.results, 1, "Laptop", sub(succeeded=["A"], partial=["File List"])
    )

    assert case_wide.results["succeeded"] == []
    assert case_wide.results["partial"] == [{
        "evidence_id": 1,
        "label": "Laptop",
        "succeeded": ["A"],
        "partial": ["File List"],
        "skipped": [],
    }]
    assert case_wide.finished == [(1, "Laptop", True, "2 extractor(s) completed, 1 partial")]


def test_evidence_with_only_partial_runs_is_not_skipped(case_wide):
    case_wide.worker._add_evidence_result(case_wide.results, 1, "Laptop", sub(partial=["File List"]))

    assert case_wide.results["skipped"] == []
    assert [e["evidence_id"] for e in case_wide.results["partial"]] == [1]


def test_failed_evidence_keeps_its_partial_runs(case_wide):
    case_wide.worker._add_evidence_result(
        case_wide.results, 1, "Laptop", sub(partial=["File List"], failed=[("X", "e")])
    )

    assert case_wide.results["partial"] == []
    assert case_wide.results["failed"][0]["partial"] == ["File List"]
    assert case_wide.finished == [(1, "Laptop", False, "1 extractor(s) failed")]


def test_evidence_without_partial_runs_is_grouped_as_before(case_wide):
    case_wide.worker._add_evidence_result(case_wide.results, 1, "A", sub(succeeded=["X"]))
    case_wide.worker._add_evidence_result(case_wide.results, 2, "B", sub(skipped=[("Y", "r")]))

    assert case_wide.results["succeeded"] == [{
        "evidence_id": 1, "label": "A", "succeeded": ["X"], "skipped": [],
    }]
    assert case_wide.results["skipped"] == [{
        "evidence_id": 2, "label": "B", "reason": "All extractors skipped",
    }]
    assert case_wide.results["partial"] == []
    assert case_wide.finished == [
        (1, "A", True, "1 extractor(s) completed"),
        (2, "B", False, "All extractors skipped"),
    ]
