"""Run All wires the callbacks of an ingestion as those of an extraction (issue #154).

``ExtractAndIngestWorker`` runs **Run All** and, per evidence, the case-wide
run. An error that an ingestion reports with ``on_error`` reaches the evidence
log and the log box of the run, and a failed ingestion names it in the message
of the run. A message of an ingestion (``on_log``) reaches the log box and the
evidence log, each once. Extraction and ingestion build their callbacks with
one function.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.workers import ExtractAndIngestWorker
from extractors.workers import WorkerCallbacks

NAME = "fake_callbacks_extractor"


class _FakeExtractor:
    """Extracts a manifest; its ingestion is given by the test."""

    def __init__(self, output_dir: Path, ingestion):
        self.metadata = SimpleNamespace(
            name=NAME, display_name="Fake Extractor", can_extract=True, can_ingest=True
        )
        self._output_dir = output_dir
        self._ingestion = ingestion

    def can_run_extraction(self, evidence_fs):  # noqa: ARG002
        return True, ""

    def can_run_ingestion(self, output_dir):  # noqa: ARG002
        return True, ""

    def get_output_dir(self, case_root, evidence_label, config=None):  # noqa: ARG002
        return self._output_dir

    def has_existing_output(self, output_dir):
        return (output_dir / "manifest.json").exists()

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": []}))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        return self._ingestion(callbacks)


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


def make_worker(case_context, tmp_path, extractor, evidence_logger) -> tuple:
    worker = ExtractAndIngestWorker(
        extractors=[extractor],
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
        evidence_logger=evidence_logger,
    )
    log: list[str] = []
    worker.log_message.connect(log.append)
    return worker, log


def run_batch(case_context, tmp_path, extractor, evidence_logger) -> tuple:
    worker, log = make_worker(case_context, tmp_path, extractor, evidence_logger)
    finished: list[tuple] = []
    worker.batch_finished.connect(lambda *args: finished.append(args))
    worker.run()
    assert len(finished) == 1
    return finished[0], log


def failing_ingestion(callbacks):
    callbacks.on_error("Image ingestion failed", "disk I/O error")
    return False


# --- an error of an ingestion -----------------------------------------------


def test_failed_ingestion_names_its_reason(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    extractor = _FakeExtractor(tmp_path / "output", failing_ingestion)

    (succeeded, partial, skipped, failed, cancelled, cancelled_extractors), log = run_batch(
        case_context, tmp_path, extractor, evidence_logger
    )

    assert succeeded == [] and partial == [] and skipped == [] and cancelled is False
    assert cancelled_extractors == []
    assert failed == [("Fake Extractor", "Ingestion failed: Image ingestion failed: disk I/O error")]
    # Log box: the error as reported, and the run's line with the reason after the dash
    assert log.count(f"[{NAME}] ❌ Image ingestion failed: disk I/O error") == 1, log
    assert log.count(
        "❌ Ingestion failed for Fake Extractor - Image ingestion failed: disk I/O error"
    ) == 1, log
    # Evidence log: the error once, under the name of the extractor
    errors = [line for line in evidence_log_lines(evidence_logger) if "disk I/O error" in line]
    assert len(errors) == 1, errors
    assert " ERROR " in errors[0]
    assert errors[0].endswith(f"[evidence.{case_context.evidence_id}.{NAME}] Image ingestion failed: disk I/O error")


def test_failed_ingestion_names_the_last_of_several_errors(case_context, tmp_path, evidence_logger):
    def ingestion(callbacks):
        callbacks.on_error("Could not read a.sqlite")
        callbacks.on_error("Could not read b.sqlite")
        callbacks.on_error("Nothing could be ingested")
        return False

    extractor = _FakeExtractor(tmp_path / "output", ingestion)
    worker, log = make_worker(case_context, tmp_path, extractor, evidence_logger)
    (tmp_path / "output").mkdir()

    result = worker._run_single_ingestion(extractor, "evid", "run-1")

    assert result == (False, "Nothing could be ingested (last of 3 errors)")
    # Every error is in the log box and in the evidence log
    for error in ("a.sqlite", "b.sqlite", "Nothing could be ingested"):
        assert sum(error in line for line in log) == 1, log
        assert sum(error in line for line in evidence_log_lines(evidence_logger)) == 1


def test_ingestion_that_raises_keeps_the_text_of_its_exception(case_context, tmp_path, evidence_logger):
    def ingestion(callbacks):
        callbacks.on_error("Sync data ingestion failed", "no such table: sync_devices")
        raise RuntimeError("no such table: sync_devices")

    extractor = _FakeExtractor(tmp_path / "output", ingestion)
    worker, log = make_worker(case_context, tmp_path, extractor, evidence_logger)
    (tmp_path / "output").mkdir()

    result = worker._run_single_ingestion(extractor, "evid", "run-1")

    assert result == (False, "no such table: sync_devices")
    # Reported by the ingestion: not reported a second time for the exception
    assert log == [f"[{NAME}] ❌ Sync data ingestion failed: no such table: sync_devices"]
    lines = [line for line in evidence_log_lines(evidence_logger) if "no such table" in line]
    assert len(lines) == 1, lines


def test_ingestion_that_raises_without_a_report_has_its_reason_in_both_logs(
    case_context, tmp_path, qtbot, evidence_logger  # noqa: ARG001
):
    def ingestion(callbacks):  # noqa: ARG001
        raise RuntimeError("database disk image is malformed: History")

    extractor = _FakeExtractor(tmp_path / "output", ingestion)

    (_, _, _, failed, _, _), log = run_batch(case_context, tmp_path, extractor, evidence_logger)

    assert failed == [("Fake Extractor", "Ingestion failed: database disk image is malformed: History")]
    own = f"[{NAME}] ❌ Ingestion failed: RuntimeError: database disk image is malformed: History"
    run_line = "❌ Ingestion failed for Fake Extractor - database disk image is malformed: History"
    assert log.count(own) == 1 and log.count(run_line) == 1, log
    assert log.index(own) < log.index(run_line)
    lines = [line for line in evidence_log_lines(evidence_logger) if "malformed" in line]
    assert len(lines) == 1, lines
    assert " ERROR " in lines[0]
    assert lines[0].endswith(
        f"[evidence.{case_context.evidence_id}.{NAME}] Ingestion failed: RuntimeError: "
        "database disk image is malformed: History"
    )


def test_a_failing_report_of_the_exception_keeps_the_result(
    case_context, tmp_path, evidence_logger, monkeypatch
):
    def ingestion(callbacks):  # noqa: ARG001
        raise RuntimeError("database disk image is malformed")

    def broken(*args, **kwargs):
        raise OSError("log file not writable")

    monkeypatch.setattr(evidence_logger, "log_error", broken)
    extractor = _FakeExtractor(tmp_path / "output", ingestion)
    worker, _ = make_worker(case_context, tmp_path, extractor, evidence_logger)
    (tmp_path / "output").mkdir()

    assert worker._run_single_ingestion(extractor, "evid", "run-1") == (
        False, "database disk image is malformed"
    )


def test_ingestion_that_raises_without_a_text_names_the_reported_error(
    case_context, tmp_path, evidence_logger
):
    def ingestion(callbacks):
        callbacks.on_error("Manifest not readable")
        raise RuntimeError()

    extractor = _FakeExtractor(tmp_path / "output", ingestion)
    worker, log = make_worker(case_context, tmp_path, extractor, evidence_logger)
    (tmp_path / "output").mkdir()

    assert worker._run_single_ingestion(extractor, "evid", "run-1") == (False, "Manifest not readable")
    assert log == [f"[{NAME}] ❌ Manifest not readable"]


def test_ingestion_that_raises_without_any_text_names_the_exception(case_context, tmp_path):
    def ingestion(callbacks):  # noqa: ARG001
        raise RuntimeError()

    extractor = _FakeExtractor(tmp_path / "output", ingestion)
    worker, log = make_worker(case_context, tmp_path, extractor, None)
    (tmp_path / "output").mkdir()

    assert worker._run_single_ingestion(extractor, "evid", "run-1") == (False, "RuntimeError")
    assert log == [f"[{NAME}] ❌ Ingestion failed: RuntimeError"]


def test_skipped_ingestion_does_not_take_a_reported_error_as_its_reason(
    case_context, tmp_path, evidence_logger
):
    """run() reads None as skipped, and a skip reason with "already exists" as success."""
    def ingestion(callbacks):
        callbacks.on_error("Insert failed", "table urls already exists")
        return None

    extractor = _FakeExtractor(tmp_path / "output", ingestion)
    worker, log = make_worker(case_context, tmp_path, extractor, evidence_logger)
    (tmp_path / "output").mkdir()

    assert worker._run_single_ingestion(extractor, "evid", "run-1") == (None, "")
    assert log == [f"[{NAME}] ❌ Insert failed: table urls already exists"]


# --- a message of an ingestion ----------------------------------------------


def test_message_of_an_ingestion_reaches_the_log_box_and_the_evidence_log_once(
    case_context, tmp_path, qtbot, evidence_logger  # noqa: ARG001
):
    def ingestion(callbacks):
        callbacks.on_log("Inserted 12 rows from History\nforged line", "info")
        return {"urls": 12}

    extractor = _FakeExtractor(tmp_path / "output", ingestion)

    (succeeded, *_), log = run_batch(case_context, tmp_path, extractor, evidence_logger)

    assert succeeded == ["Fake Extractor"]
    # One line in the log box: the message of an extractor is one line there
    assert log.count(f"[{NAME}] Inserted 12 rows from History\\nforged line") == 1, log
    lines = [line for line in evidence_log_lines(evidence_logger) if "Inserted 12 rows" in line]
    assert len(lines) == 1, lines
    assert lines[0].endswith(f"[evidence.{case_context.evidence_id}.{NAME}] Inserted 12 rows from History\\nforged line")


# --- one function builds the callbacks --------------------------------------


def test_extraction_and_ingestion_build_their_callbacks_with_one_function(
    case_context, tmp_path, qtbot, evidence_logger, monkeypatch  # noqa: ARG001
):
    built: list[tuple[str, WorkerCallbacks]] = []
    real = ExtractAndIngestWorker._make_callbacks

    def spy(self, extractor_name):
        callbacks = real(self, extractor_name)
        built.append((extractor_name, callbacks))
        return callbacks

    monkeypatch.setattr(ExtractAndIngestWorker, "_make_callbacks", spy)
    handed: list[WorkerCallbacks] = []

    def ingestion(callbacks):
        handed.append(callbacks)
        return {"urls": 0}

    extractor = _FakeExtractor(tmp_path / "output", ingestion)
    real_extraction = extractor.run_extraction

    def extraction(evidence_fs, output_dir, config, callbacks):
        handed.append(callbacks)
        return real_extraction(evidence_fs, output_dir, config, callbacks)

    extractor.run_extraction = extraction

    run_batch(case_context, tmp_path, extractor, evidence_logger)

    assert [name for name, _ in built] == [NAME, NAME]
    assert handed == [callbacks for _, callbacks in built]


# --- WorkerCallbacks.reported_error -------------------------------------------


def test_reported_error(qtbot):  # noqa: ARG001
    callbacks = WorkerCallbacks(extractor_name=NAME)
    assert callbacks.reported_error() == ""

    callbacks.on_error("Manifest not found", "No manifest at /x/manifest.json")
    assert callbacks.reported_error() == "Manifest not found: No manifest at /x/manifest.json"

    callbacks.on_error("ESE library not available")
    assert callbacks.reported_error() == "ESE library not available (last of 2 errors)"
    assert callbacks.has_reported("library not available")
    assert not callbacks.has_reported("Manifest not found")  # not the last one
    assert not callbacks.has_reported("")
