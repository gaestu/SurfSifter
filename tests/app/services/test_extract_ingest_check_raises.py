"""An exception in one extractor's check or phase does not end Run All (issue #220).

``ExtractAndIngestWorker`` counts an extractor whose ``can_run_extraction``
or ``can_run_ingestion`` raises, or whose phase raises outside the
extractor's own error handling, as failed, with the error in the run log
and the evidence log, and goes on with the next extractor. ``run()`` reports
an error that nothing else caught with ``run_error`` instead of
``batch_finished``. ``CaseWideExtractAndIngestWorker`` counts an evidence
whose run ended on such an error as failed and goes on with the next one.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import extractors
from app.services.workers import CaseWideExtractAndIngestWorker, ExtractAndIngestWorker
from extractors._shared.run_check import check_failed_reason, error_text

# A text from an evidence can hold markup and line breaks
ERROR = "no <b>manifest</b>\nin folder"
ERROR_TEXT = "ValueError: no <b>manifest</b> in folder"
CHECK_FAILED = f"The check whether it can run failed: {ERROR_TEXT}"


class _Extractor:
    """Writes a manifest that says ``ok``; its check raises if told to."""

    def __init__(self, name: str, output_dir: Path, raise_in: str | None = None):
        self.metadata = SimpleNamespace(
            name=name, display_name=name.upper(), can_extract=True, can_ingest=True
        )
        self._output_dir = output_dir
        self._raise_in = raise_in
        self.extracted = 0
        self.ingested = 0

    def can_run_extraction(self, evidence_fs):  # noqa: ARG002
        if self._raise_in == "extraction":
            raise ValueError(ERROR)
        return True, ""

    def can_run_ingestion(self, output_dir):  # noqa: ARG002
        if self._raise_in == "ingestion":
            raise ValueError(ERROR)
        return True, ""

    def get_output_dir(self, case_root, evidence_label, config=None):  # noqa: ARG002
        return self._output_dir

    def has_existing_output(self, output_dir):
        return (output_dir / "manifest.json").exists()

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.extracted += 1
        (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": []}))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        self.ingested += 1
        return True


@pytest.fixture
def evidence_logger(case_context):
    from core.audit_logging import EvidenceLogger

    logger = EvidenceLogger(
        case_context.case_dir,
        case_context.evidence_id,
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
    )
    yield logger
    logger.close()


def evidence_log_lines(evidence_logger) -> list[str]:
    for handler in evidence_logger._logger.logger.handlers:
        handler.flush()
    return evidence_logger.log_path.read_text(encoding="utf-8").splitlines()


def make_worker(case_context, tmp_path, extractor_list, evidence_logger) -> SimpleNamespace:
    worker = ExtractAndIngestWorker(
        extractors=extractor_list,
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
        evidence_logger=evidence_logger,
    )
    run = SimpleNamespace(worker=worker, log=[], finished=[], errors=[])
    worker.log_message.connect(run.log.append)
    worker.batch_finished.connect(lambda *args: run.finished.append(args))
    worker.run_error.connect(run.errors.append)
    return run


def two_extractors(tmp_path, raise_in) -> tuple[_Extractor, _Extractor]:
    return (
        _Extractor("bad", tmp_path / "bad", raise_in),
        _Extractor("good", tmp_path / "good"),
    )


# --- the reason ------------------------------------------------------------


def test_the_reason_names_the_error_on_one_line():
    assert check_failed_reason(ValueError(ERROR)) == CHECK_FAILED
    assert error_text(RuntimeError()) == "RuntimeError"
    assert check_failed_reason(RuntimeError("")) == (
        "The check whether it can run failed: RuntimeError"
    )


# --- one extractor's check raises ------------------------------------------


@pytest.mark.parametrize("phase", ["extraction", "ingestion"])
def test_a_check_that_raises_fails_that_extractor_and_the_batch_goes_on(
    case_context, tmp_path, qtbot, evidence_logger, phase  # noqa: ARG001
):
    bad, good = two_extractors(tmp_path, phase)
    run = make_worker(case_context, tmp_path, [bad, good], evidence_logger)

    run.worker.run()

    assert run.errors == []
    assert len(run.finished) == 1
    succeeded, partial, skipped, failed, cancelled, cancelled_extractors = run.finished[0]
    assert failed == [("BAD", f"{phase.capitalize()} failed: {CHECK_FAILED}")]
    assert succeeded == ["GOOD"]
    assert partial == [] and skipped == [] and cancelled is False and cancelled_extractors == []
    assert good.extracted == 1 and good.ingested == 1
    assert bad.ingested == 0
    assert f"❌ {phase.capitalize()} failed for BAD - {CHECK_FAILED}" in run.log
    assert "✅ Completed GOOD" in run.log
    lines = [line for line in evidence_log_lines(evidence_logger) if CHECK_FAILED in line]
    assert len(lines) == 1, evidence_log_lines(evidence_logger)
    assert "ERROR" in lines[0] and "bad" in lines[0]
    assert f"{phase.capitalize()} failed: {CHECK_FAILED}" in lines[0]


def test_an_exception_outside_the_extractors_error_handling_fails_that_extractor(
    case_context, tmp_path, qtbot, evidence_logger  # noqa: ARG001
):
    bad, good = two_extractors(tmp_path, None)

    def no_output_dir(case_root, evidence_label, config=None):  # noqa: ARG001
        raise OSError("disk gone")

    bad.get_output_dir = no_output_dir
    run = make_worker(case_context, tmp_path, [bad, good], evidence_logger)

    run.worker.run()

    assert len(run.finished) == 1
    succeeded, _, _, failed, _, _ = run.finished[0]
    assert failed == [("BAD", "Extraction failed: OSError: disk gone")]
    assert succeeded == ["GOOD"]
    assert "❌ Extraction failed for BAD - OSError: disk gone" in run.log
    assert any(
        "Extraction failed: OSError: disk gone" in line for line in evidence_log_lines(evidence_logger)
    )


def test_a_batch_without_an_error_keeps_its_summary_and_log_lines(
    case_context, tmp_path, qtbot, evidence_logger  # noqa: ARG001
):
    first = _Extractor("first", tmp_path / "first")
    second = _Extractor("second", tmp_path / "second")
    run = make_worker(case_context, tmp_path, [first, second], evidence_logger)

    run.worker.run()

    assert run.errors == []
    assert run.finished == [(["FIRST", "SECOND"], [], [], [], False, [])]
    batch_id = run.worker.batch_id
    assert run.log == [
        f"🔄 Extract & Ingest batch started (batch id: {batch_id})",
        "🔄 Extracting FIRST (1/2)",
        "✅ Extraction completed for FIRST",
        "🔄 Extracting SECOND (2/2)",
        "✅ Extraction completed for SECOND",
        f"📥 Starting ingestion phase (batch id: {batch_id})",
        "📥 Ingesting FIRST (1/2)",
        "✅ Completed FIRST",
        "📥 Ingesting SECOND (2/2)",
        "✅ Completed SECOND",
    ]


# --- run() ends on an error ------------------------------------------------


def test_an_error_that_nothing_caught_is_reported_with_run_error(
    case_context, tmp_path, qtbot, evidence_logger, monkeypatch  # noqa: ARG001
):
    run = make_worker(case_context, tmp_path, [_Extractor("good", tmp_path / "good")], evidence_logger)

    def broken(self):
        raise RuntimeError(ERROR)

    monkeypatch.setattr(ExtractAndIngestWorker, "_run_batch", broken)

    run.worker.run()

    assert run.finished == []
    assert run.errors == ["RuntimeError: no <b>manifest</b> in folder"]
    assert run.log == ["❌ Extract & Ingest ended on an error: RuntimeError: no <b>manifest</b> in folder"]
    assert any(
        "Extract & Ingest ended on an error: RuntimeError" in line
        for line in evidence_log_lines(evidence_logger)
    )


# --- the case-wide run -----------------------------------------------------


def make_case_wide(monkeypatch, tmp_path) -> SimpleNamespace:
    good = _Extractor("good", tmp_path / "good")
    monkeypatch.setattr(
        extractors, "ExtractorRegistry", lambda: SimpleNamespace(get={"good": good}.get)
    )
    case_data = SimpleNamespace(
        get_evidence=lambda eid: {"id": eid, "label": f"EV{eid}", "source_path": ""}
    )
    worker = CaseWideExtractAndIngestWorker(
        evidence_ids=[1, 2],
        extractor_names=["good"],
        extractor_configs=None,
        case_data=case_data,
        case_path=tmp_path,
        db_manager=None,
    )
    run = SimpleNamespace(worker=worker, finished=[], errors=[], evidences=[], log=[])
    worker.batch_finished.connect(run.finished.append)
    worker.run_error.connect(run.errors.append)
    worker.evidence_finished.connect(lambda *args: run.evidences.append(args))
    worker.log_message.connect(lambda eid, msg: run.log.append((eid, msg)))
    return run


def test_case_wide_an_evidence_whose_run_ended_on_an_error_fails_and_the_next_runs(
    monkeypatch, tmp_path, qtbot  # noqa: ARG001
):
    run = make_case_wide(monkeypatch, tmp_path)
    started: list[int] = []

    def batch(self):
        started.append(self.evidence_id)
        if self.evidence_id == 1:
            raise RuntimeError(ERROR)
        self.batch_finished.emit(["GOOD"], [], [], [], False, [])

    monkeypatch.setattr(ExtractAndIngestWorker, "_run_batch", batch)

    run.worker.run()

    assert started == [1, 2]
    assert run.errors == []
    assert len(run.finished) == 1
    results = run.finished[0]
    error = "RuntimeError: no <b>manifest</b> in folder"
    assert [(entry["evidence_id"], entry["error"]) for entry in results["failed"]] == [(1, error)]
    assert [entry["evidence_id"] for entry in results["succeeded"]] == [2]
    assert run.evidences[0] == (1, "EV1", False, f"The run ended on an error: {error}")
    assert run.evidences[1] == (2, "EV2", True, "1 extractor(s) completed")
    assert (1, f"❌ Extract & Ingest ended on an error: {error}") in run.log


def test_case_wide_an_error_that_nothing_caught_is_reported_with_run_error(
    monkeypatch, tmp_path, qtbot  # noqa: ARG001
):
    run = make_case_wide(monkeypatch, tmp_path)

    def broken(self):
        raise RuntimeError(ERROR)

    monkeypatch.setattr(CaseWideExtractAndIngestWorker, "_run_evidences", broken)

    run.worker.run()

    assert run.finished == []
    assert run.errors == ["RuntimeError: no <b>manifest</b> in folder"]
    assert run.log == [
        (0, "❌ Case-wide processing ended on an error: RuntimeError: no <b>manifest</b> in folder")
    ]
