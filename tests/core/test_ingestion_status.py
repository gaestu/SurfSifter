"""One set of words for how an ingestion ended (issue #189).

The ingestion frame and ``process_log`` say ``error``, the statistics stored
``failed`` for the same up to v0.5.1-beta. New rows of the statistics say
``error``; the rows of existing cases are read as they are.
"""
from __future__ import annotations

import json
import sqlite3

import pytest

from core.ingestion_status import IngestionStatus
from core.statistics_collector import StatisticsCollector, combine_run_status


@pytest.mark.parametrize("status", list(IngestionStatus))
def test_a_status_is_the_text_it_stands_for(status):
    assert status == status.value and str(status) == status.value
    assert f"{status}" == "%s" % status == status.value
    assert json.dumps({"status": status}) == json.dumps({"status": status.value})
    assert {status.value: 1}[status] == 1
    conn = sqlite3.connect(":memory:")
    try:
        stored, kind = conn.execute("SELECT ?, typeof(?)", (status, status)).fetchone()
    finally:
        conn.close()
    assert (stored, kind, type(stored)) == (status.value, "text", str)


def test_success_and_partial_are_kept():
    assert [status.value for status in IngestionStatus if status.kept] == ["success", "partial"]


@pytest.mark.parametrize("value, status", [
    ("success", IngestionStatus.SUCCESS), ("partial", IngestionStatus.PARTIAL), ("error", IngestionStatus.ERROR),
    ("cancelled", IngestionStatus.CANCELLED), ("failed", IngestionStatus.ERROR),
    ("running", None), ("skipped", None), ("", None), (None, None), (7, None), ([], None),
])
def test_read_knows_the_word_of_earlier_versions(value, status):
    assert IngestionStatus.read(value) is status


@pytest.fixture
def collector(case_context, monkeypatch):
    monkeypatch.setattr(StatisticsCollector, "_instance", None)
    monkeypatch.setattr(StatisticsCollector, "_initialized", False)
    yield StatisticsCollector.install(case_context.manager)
    StatisticsCollector.reset()


def _stored(case_context, extractor: str) -> tuple:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    return tuple(conn.execute(
        "SELECT status, extraction_status, ingestion_status FROM extractor_statistics WHERE extractor_name = ?",
        (extractor,),
    ).fetchone())


@pytest.mark.parametrize("reported", ["failed", "error", IngestionStatus.ERROR])
def test_a_failed_ingestion_is_stored_as_error(collector, case_context, reported):
    evidence = (case_context.evidence_id, case_context.evidence_label)
    collector.start_run(*evidence, "chromium_history", "run-1")
    collector.finish_run(evidence[0], "chromium_history", "success")
    collector.continue_run(*evidence, "chromium_history", "run-1")

    collector.finish_run(evidence[0], "chromium_history", reported)

    assert _stored(case_context, "chromium_history") == ("error", "success", "error")


def test_a_failed_extraction_keeps_its_word(collector, case_context):
    """Extractors report ``failed`` for an extraction; that is not an ingestion status."""
    collector.start_run(case_context.evidence_id, case_context.evidence_label, "bulk_extractor", "run-1")

    collector.finish_run(case_context.evidence_id, "bulk_extractor", "failed")

    assert _stored(case_context, "bulk_extractor")[0] == "failed"


@pytest.mark.parametrize("word", ["failed", "error"])
def test_a_stored_row_is_read_as_it_is(collector, case_context, word):
    """``failed`` is of an earlier version; neither word is rewritten."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    conn.execute(
        "INSERT INTO extractor_statistics (evidence_id, extractor_name, run_id, started_at, status, "
        "extraction_status, ingestion_status) VALUES (?, 'ie_history', 'run-0', '2026-12-01T00:00:00+00:00', "
        "?, 'success', ?)", (case_context.evidence_id, word, word),
    )
    conn.commit()

    collector.load_evidence_stats(case_context.evidence_id, case_context.evidence_label)
    (stats,) = collector.get_all_stats_for_evidence(case_context.evidence_id)

    assert (stats.status, stats.ingestion_status) == (word, word)
    assert _stored(case_context, "ie_history") == (word, "success", word)


@pytest.mark.parametrize("extraction", ["success", "partial", "failed", None])
def test_an_ingestion_that_failed_is_the_outcome_of_the_run(extraction):
    assert combine_run_status(extraction, IngestionStatus.ERROR) == "error"
