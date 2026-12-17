"""Cancel in the run from an extractor's own button (issue #190).

``ExtractionWorker`` records a run that Cancel reached as **Run All** does
since #177, whatever the extractor returned: the process_log row says
``cancelled`` (exit code 1), the manifest says ``cancelled``, a statistics
run the extractor started is ``cancelled``, the output is not reused, and
the card does not show the run as the last successful extraction.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from core.process_log_service import get_last_successful_extraction
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import has_reusable_output, unusable_run_status
from extractors._shared.run_id import run_id_for
from extractors.workers import ExtractionWorker

NAME = "single_cancel"


class _Extractor:
    """Returns True after a cancel, as an extractor that does not ask does."""

    def __init__(self, *, manifest_status: str | None = "ok", cancel: bool = True, raises: bool = False):
        self.metadata = SimpleNamespace(name=NAME, display_name="Single Cancel")
        self.manifest_status = manifest_status
        self.cancel = cancel
        self.raises = raises
        self.started = False

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.started = True
        run_id = run_id_for(config)
        stats = StatisticsCollector.instance()
        stats.start_run(config["evidence_id"], config["evidence_label"], NAME, run_id)
        stats.report_discovered(config["evidence_id"], NAME, files=2)
        stats.finish_run(config["evidence_id"], NAME, status="success")
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "data.txt").write_text("half")
        if self.manifest_status is not None:
            (output_dir / "manifest.json").write_text(
                json.dumps({"run_id": run_id, "status": self.manifest_status, "files": [{}, {}]})
            )
        if self.cancel:
            callbacks.cancel()
        if self.raises:
            raise OSError("source closed")
        return True

    def has_existing_output(self, output_dir):
        return (output_dir / "data.txt").exists()


@pytest.fixture
def evidence_logger(case_context):
    from core.audit_logging import EvidenceLogger

    case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label).close()
    logger = EvidenceLogger(
        case_context.case_dir,
        case_context.evidence_id,
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
    )
    yield logger
    logger.close()


@pytest.fixture(autouse=True)
def statistics(case_context):
    StatisticsCollector.reset()
    yield StatisticsCollector.install(case_context.manager)
    StatisticsCollector.reset()


def _worker(case_context, tmp_path: Path, extractor, evidence_logger) -> ExtractionWorker:
    return ExtractionWorker(
        extractor,
        None,
        tmp_path / "output",
        {},
        db_manager=case_context.manager,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        evidence_logger=evidence_logger,
    )


def _run(worker: ExtractionWorker) -> tuple[list, list]:
    finished: list = []
    errors: list = []
    worker.finished.connect(finished.append)
    worker.error.connect(errors.append)
    worker.run()
    return finished, errors


def _row(case_context) -> dict:
    path = case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        [row] = conn.execute(
            "SELECT run_id, exit_code, status, stderr FROM process_log WHERE task = ?",
            (f"extract:{NAME}",),
        ).fetchall()
        return dict(row)
    finally:
        conn.close()


def _manifest(tmp_path: Path) -> dict:
    return json.loads((tmp_path / "output" / "manifest.json").read_text())


def test_a_run_that_returns_true_after_a_cancel_is_cancelled(
    case_context, tmp_path, qtbot, evidence_logger, statistics  # noqa: ARG001
):
    extractor = _Extractor()
    worker = _worker(case_context, tmp_path, extractor, evidence_logger)

    finished, errors = _run(worker)

    assert finished == [False] and errors == []
    assert (worker.ended_cancelled, worker.output_unmarked) == (True, False)
    row = _row(case_context)
    assert (row["status"], row["exit_code"]) == ("cancelled", 1)
    assert row["stderr"] == "The extraction was cancelled"

    manifest = _manifest(tmp_path)
    assert manifest["status"] == "cancelled"
    assert manifest["status_written_by_extractor"] == "ok"
    assert manifest["run_id"] == row["run_id"]

    stats = statistics.get_stats(case_context.evidence_id, NAME)
    assert (stats.status, stats.extraction_status) == ("cancelled", "cancelled")

    # The card shows no last successful extraction
    db_path = case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    assert get_last_successful_extraction(db_path, NAME, case_context.evidence_id) is None

    # The output is not reused and not ingested
    output_dir = tmp_path / "output"
    assert unusable_run_status(output_dir) == "cancelled"
    assert has_reusable_output(extractor, output_dir) is False


def test_a_cancelled_run_without_a_manifest_gets_one(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    worker = _worker(case_context, tmp_path, _Extractor(manifest_status=None), evidence_logger)

    finished, _errors = _run(worker)

    assert finished == [False]
    manifest = _manifest(tmp_path)
    assert (manifest["status"], manifest["extractor"]) == ("cancelled", NAME)
    assert manifest["run_id"] == _row(case_context)["run_id"]


def test_an_error_after_the_cancel_is_still_cancelled_and_kept(
    case_context, tmp_path, qtbot, evidence_logger  # noqa: ARG001
):
    worker = _worker(case_context, tmp_path, _Extractor(raises=True), evidence_logger)

    finished, errors = _run(worker)

    # No "Extraction Failed": the run was cancelled
    assert finished == [False] and errors == []
    assert worker.ended_cancelled is True
    row = _row(case_context)
    assert (row["status"], row["exit_code"]) == ("cancelled", 1)
    assert "source closed" in row["stderr"]
    manifest = _manifest(tmp_path)
    assert manifest["status"] == "cancelled"
    assert any("source closed" in note for note in manifest["notes"])


def test_the_manifest_of_an_earlier_run_is_not_taken_for_the_cancelled_one(
    case_context, tmp_path, qtbot, evidence_logger  # noqa: ARG001
):
    """The tab does not always empty the folder: a cancelled run that wrote
    no manifest leaves the manifest of the earlier run as it is (#190)."""
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    earlier = {"run_id": "20261201T090000_0a1b2c3e", "status": "ok", "files": []}
    (output_dir / "manifest.json").write_text(json.dumps(earlier))
    worker = _worker(case_context, tmp_path, _Extractor(manifest_status=None), evidence_logger)

    finished, _errors = _run(worker)

    assert finished == [False]
    assert (worker.ended_cancelled, worker.output_unmarked) == (True, True)
    assert json.loads((output_dir / "manifest.json").read_text()) == earlier
    assert _row(case_context)["status"] == "cancelled"


def test_a_run_without_a_cancel_is_unchanged(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    worker = _worker(case_context, tmp_path, _Extractor(cancel=False), evidence_logger)

    finished, _errors = _run(worker)

    assert finished == [True] and worker.ended_cancelled is False
    assert (_row(case_context)["status"]) == "success"
    assert _manifest(tmp_path)["status"] == "ok"
