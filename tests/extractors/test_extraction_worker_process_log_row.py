"""The process_log row of a single extraction (issue #168).

``ExtractionWorker`` makes the run id of the run and passes it in the
config; its row carries it, as do the manifest and the statistics. The
count is the ``discovered`` total of the statistics of this run, the status
that of the run (``partial`` when its manifest says so), and an extraction
that failed has its reason in ``stderr``.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.run_id import is_run_id, run_id_for
from extractors.workers import ExtractionWorker


class _Extractor:
    def __init__(self, *, status: str = "ok", success: bool = True, report: bool = True):
        self.metadata = SimpleNamespace(name="single", display_name="Single")
        self.status = status
        self.success = success
        self.report = report
        self.config = None

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.config = config
        run_id = run_id_for(config)
        if self.report:
            stats = StatisticsCollector.instance()
            stats.start_run(config["evidence_id"], config["evidence_label"], "single", run_id)
            stats.report_discovered(config["evidence_id"], "single", files=4, urls=1)
            stats.finish_run(config["evidence_id"], "single", status="success")
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "manifest.json").write_text(json.dumps({"run_id": run_id, "status": self.status}))
        return self.success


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


def _extract(case_context, tmp_path: Path, extractor, evidence_logger) -> dict:
    worker = ExtractionWorker(
        extractor,
        None,
        tmp_path / "output",
        {"run_id": "20000101T000000_00000000"},
        db_manager=case_context.manager,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        evidence_logger=evidence_logger,
    )
    worker.run()
    path = case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        [row] = conn.execute(
            "SELECT run_id, exit_code, status, stderr, records_extracted, records_ingested, "
            "finished_at_utc FROM process_log WHERE task = 'extract:single'"
        ).fetchall()
        return dict(row)
    finally:
        conn.close()


def test_the_row_has_the_run_id_count_and_status_of_the_run(case_context, tmp_path, qtbot, evidence_logger, statistics):  # noqa: ARG001
    extractor = _Extractor()
    row = _extract(case_context, tmp_path, extractor, evidence_logger)

    manifest = json.loads((tmp_path / "output" / "manifest.json").read_text())
    # The worker's own run id, not one that came in with the config
    assert is_run_id(row["run_id"]) and row["run_id"] != "20000101T000000_00000000"
    assert row["run_id"] == extractor.config["run_id"] == manifest["run_id"]
    assert statistics.get_stats(case_context.evidence_id, "single").run_id == row["run_id"]
    assert (row["status"], row["exit_code"]) == ("success", 0)
    # ``files`` when the run reported it, as in the statistics (#168)
    assert (row["records_extracted"], row["records_ingested"]) == (4, None)
    assert row["finished_at_utc"] is not None


def test_a_partial_run_is_partial(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    row = _extract(case_context, tmp_path, _Extractor(status="partial"), evidence_logger)
    assert (row["status"], row["exit_code"]) == ("partial", 0)


def test_a_run_that_reports_no_statistics_has_no_count(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    row = _extract(case_context, tmp_path, _Extractor(report=False), evidence_logger)
    assert row["records_extracted"] is None
    assert row["status"] == "success"


def test_a_failed_run_is_an_error_with_its_reason(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    row = _extract(case_context, tmp_path, _Extractor(success=False), evidence_logger)
    assert (row["status"], row["exit_code"]) == ("error", 1)
    assert row["stderr"] == "The extraction returned failure"


def test_a_raised_run_is_an_error_with_its_reason(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    extractor = _Extractor()

    def boom(*args):  # noqa: ARG001
        raise OSError("disk gone")

    extractor.run_extraction = boom
    row = _extract(case_context, tmp_path, extractor, evidence_logger)
    assert (row["status"], row["exit_code"]) == ("error", 1)
    assert "disk gone" in row["stderr"]


@pytest.mark.parametrize("manifest_status, success, status, reason", [
    # Some extractors write a cancelled manifest and return True
    ("cancelled", True, "cancelled", "The extraction was cancelled"),
    ("error", True, "error", "The manifest of the run says error"),
    ("partial", False, "error", "The extraction returned failure"),
])
def test_the_status_follows_the_manifest_of_the_run(
    case_context, tmp_path, qtbot, evidence_logger, manifest_status, success, status, reason  # noqa: ARG001
):
    row = _extract(case_context, tmp_path, _Extractor(status=manifest_status, success=success), evidence_logger)
    assert (row["status"], row["exit_code"], row["stderr"]) == (status, 1, reason)


def test_a_cancelled_run_is_cancelled(case_context, tmp_path, qtbot, evidence_logger):  # noqa: ARG001
    extractor = _Extractor()
    run_extraction = extractor.run_extraction

    def cancelled_while_running(evidence_fs, output_dir, config, callbacks):
        callbacks.cancel()
        return run_extraction(evidence_fs, output_dir, config, callbacks)

    extractor.run_extraction = cancelled_while_running
    row = _extract(case_context, tmp_path, extractor, evidence_logger)
    assert (row["status"], row["exit_code"], row["stderr"]) == ("cancelled", 1, "The extraction was cancelled")
