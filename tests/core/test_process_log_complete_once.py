"""A process_log row is completed once, by its own step (issue #168).

Audit records are append-only: once ``finished_at_utc`` is set, neither
``finalize_process_log`` nor ``finalize_process_log_enhanced`` changes the
row. The ``EvidenceLogger`` completes only the row whose id it is given, and
``log_not_run`` writes the row of a step that did not run, whole.
"""
from __future__ import annotations

import sqlite3

import pytest

from core.audit_logging import EvidenceLogger, finalize_process_log_enhanced
from core.database import create_process_log, finalize_process_log

_COLUMNS = (
    "task, command, run_id, exit_code, status, stdout, stderr, records_extracted, "
    "records_ingested, started_at_utc, finished_at_utc"
)


@pytest.fixture
def evidence(case_context):
    case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label).close()
    path = case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    logger = EvidenceLogger(case_context.case_dir, case_context.evidence_id, path)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    yield logger, conn, case_context.evidence_id
    conn.close()
    logger.close()


def _row(conn, log_id) -> dict:
    return dict(conn.execute(f"SELECT {_COLUMNS} FROM process_log WHERE id = ?", (log_id,)).fetchone())


def _log_text(logger) -> str:
    for handler in logger._logger.logger.handlers:
        handler.flush()
    return logger.log_path.read_text(encoding="utf-8")


def test_finalize_process_log_completes_a_row_once(evidence):
    _, conn, evidence_id = evidence
    log_id = create_process_log(conn, evidence_id, "hash_check", "lists=[]", run_id="20261211T080000_aa")

    assert finalize_process_log(
        conn, log_id, exit_code=0, stdout="matches=2", stderr="", status="success", records_ingested=2
    ) is True
    first = _row(conn, log_id)
    assert first["run_id"] == "20261211T080000_aa"
    assert (first["exit_code"], first["status"], first["records_ingested"]) == (0, "success", 2)

    assert finalize_process_log(
        conn, log_id, exit_code=1, stdout="", stderr="later", status="error", records_ingested=0
    ) is False
    assert _row(conn, log_id) == first
    assert finalize_process_log(conn, 999_999, exit_code=0, stdout="", stderr="") is False


def test_finalize_process_log_leaves_status_and_count_when_not_given(evidence):
    _, conn, evidence_id = evidence
    log_id = create_process_log(conn, evidence_id, "task", None)
    assert finalize_process_log(conn, log_id, exit_code=0, stdout="x", stderr=None) is True
    row = _row(conn, log_id)
    assert (row["status"], row["records_ingested"], row["run_id"]) == (None, None, None)


def test_finalize_process_log_enhanced_completes_a_row_once(evidence):
    _, conn, evidence_id = evidence
    log_id = create_process_log(conn, evidence_id, "extract:x", None)
    assert finalize_process_log_enhanced(conn, log_id, exit_code=0, records_extracted=4, status="success")
    first = _row(conn, log_id)
    assert not finalize_process_log_enhanced(
        conn, log_id, exit_code=1, records_extracted=9, records_ingested=9, status="error"
    )
    assert _row(conn, log_id) == first


def test_the_logger_completes_only_the_row_it_is_given(evidence):
    logger, conn, _ = evidence
    first = logger.log_extraction_start("first", "20261211T080000_aaaaaaaa", command="batch_id=b")
    second = logger.log_extraction_start("second", "20261211T080001_bbbbbbbb", command="batch_id=b")

    logger.log_extraction_result("second", "20261211T080001_bbbbbbbb", 5, 0, 1.0, second, status="partial")
    # Without its row id nothing is completed: not the last row, not the first
    logger.log_extraction_result("first", "20261211T080000_aaaaaaaa", 7, 0, 1.0)
    logger.log_ingestion_complete("first:ingest", "20261211T080000_aaaaaaaa", 7, 0, 1.0)

    assert _row(conn, first)["finished_at_utc"] is None
    row = _row(conn, second)
    assert (row["exit_code"], row["status"], row["records_extracted"], row["records_ingested"]) == (
        0, "partial", 5, None
    )
    # A second result for the same row changes nothing
    logger.log_extraction_result("second", "20261211T080001_bbbbbbbb", 9, 1, 2.0, second, status="error")
    assert _row(conn, second) == row


def test_an_extraction_without_a_count_has_none(evidence):
    logger, conn, _ = evidence
    log_id = logger.log_extraction_start("x", "20261211T080000_aaaaaaaa")
    logger.log_extraction_result("x", "20261211T080000_aaaaaaaa", None, 0, 0.5, log_id, status="success")
    assert _row(conn, log_id)["records_extracted"] is None
    assert "no count of records" in _log_text(logger)


def test_a_refused_step_is_one_row_with_its_reason(evidence):
    logger, conn, _ = evidence
    reason = "No <b>files</b>\nfound"
    log_id = logger.log_not_run("chromium_history", "20261211T080000_aaaaaaaa", reason, command="batch_id=b")
    row = _row(conn, log_id)
    assert row["task"] == "extract:chromium_history"
    assert row["command"] == "batch_id=b"
    assert row["run_id"] == "20261211T080000_aaaaaaaa"
    assert (row["status"], row["exit_code"]) == ("skipped", None)
    assert row["stderr"] == reason
    assert row["started_at_utc"] is not None and row["finished_at_utc"] is not None
    assert (row["records_extracted"], row["records_ingested"]) == (None, None)
    assert "Not run (skipped)" in _log_text(logger)


def test_a_failed_check_is_an_error_row_and_may_leave_the_log_to_the_caller(evidence):
    logger, conn, _ = evidence
    log_id = logger.log_not_run("x:ingest", "20261211T080000_aaaaaaaa", "check broke", status="error", log=False)
    row = _row(conn, log_id)
    assert (row["status"], row["exit_code"], row["stderr"]) == ("error", 1, "check broke")
    assert "check broke" not in _log_text(logger)
