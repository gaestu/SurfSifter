"""Extractor statistics keep the outcome of extraction and ingestion (issue #102).

An ingestion must not turn a run whose extraction ended ``partial`` into
``success``: the collector combines the outcome of both phases.
"""
from __future__ import annotations

import pytest

from core.database import get_extractor_statistics_by_name
from core.statistics_collector import StatisticsCollector, combine_run_status

EXTRACTOR = "firefox_transport_security"


@pytest.fixture
def collector(case_context):
    return StatisticsCollector(db_manager=case_context.manager)


def _extract(collector, case_context, status, run_id="run-1"):
    collector.start_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, run_id)
    collector.report_discovered(case_context.evidence_id, EXTRACTOR, files=2)
    collector.finish_run(case_context.evidence_id, EXTRACTOR, status=status)


def _ingest(collector, case_context, status, run_id="run-1"):
    collector.continue_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, run_id)
    collector.report_ingested(case_context.evidence_id, EXTRACTOR, records=1)
    collector.finish_run(case_context.evidence_id, EXTRACTOR, status=status)


def _row(case_context):
    return get_extractor_statistics_by_name(
        case_context.manager, case_context.evidence_id, case_context.evidence_label, EXTRACTOR
    )


class TestCombineRunStatus:
    @pytest.mark.parametrize(
        "extraction, ingestion, expected",
        [
            # extraction fine or unknown: ingestion decides, as before
            ("success", "success", "success"),
            ("ok", "success", "success"),
            ("success", "partial", "partial"),
            ("ok", "failed", "failed"),
            ("skipped", "success", "success"),
            ("success", "skipped", "skipped"),
            (None, "success", "success"),
            ("running", "success", "success"),
            # extraction degraded, ingestion successful: partial
            ("partial", "success", "partial"),
            ("partial", "ok", "partial"),
            ("partial", "completed", "partial"),
            ("cancelled", "success", "partial"),
            ("error", "success", "partial"),
            ("failed", "success", "partial"),
            # extraction degraded, nothing ingested: the extraction's outcome
            ("partial", "skipped", "partial"),
            ("cancelled", "skipped", "cancelled"),
            ("error", "no_artifacts", "error"),
            # ingestion itself degraded: its own outcome
            ("partial", "partial", "partial"),
            ("partial", "failed", "failed"),
            ("partial", "error", "error"),
            ("error", "cancelled", "cancelled"),
        ],
    )
    def test_rule(self, extraction, ingestion, expected):
        assert combine_run_status(extraction, ingestion) == expected


class TestCollector:
    def test_partial_extraction_stays_partial_after_successful_ingestion(self, collector, case_context):
        _extract(collector, case_context, "partial")
        assert _row(case_context)["status"] == "partial"

        _ingest(collector, case_context, "success")

        stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
        assert (stats.status, stats.extraction_status, stats.ingestion_status) == (
            "partial", "partial", "success"
        )
        row = _row(case_context)
        assert (row["status"], row["extraction_status"], row["ingestion_status"]) == (
            "partial", "partial", "success"
        )
        # Counts of both phases are kept
        assert stats.discovered == {"files": 2}
        assert stats.ingested == {"records": 1}

    def test_successful_extraction_with_partial_ingestion_is_partial(self, collector, case_context):
        _extract(collector, case_context, "success")
        _ingest(collector, case_context, "partial")

        assert _row(case_context)["status"] == "partial"

    def test_successful_run_is_success(self, collector, case_context):
        _extract(collector, case_context, "success")
        _ingest(collector, case_context, "success")

        row = _row(case_context)
        assert (row["status"], row["extraction_status"], row["ingestion_status"]) == (
            "success", "success", "success"
        )

    def test_status_is_running_during_ingestion(self, collector, case_context):
        _extract(collector, case_context, "partial")
        collector.continue_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")

        row = _row(case_context)
        assert (row["status"], row["extraction_status"], row["ingestion_status"]) == (
            "running", "partial", "running"
        )

    def test_ingesting_again_after_a_failed_ingestion(self, collector, case_context):
        """The previous ingestion's outcome is not mistaken for the extraction's."""
        _extract(collector, case_context, "success")
        _ingest(collector, case_context, "failed")
        assert _row(case_context)["status"] == "failed"

        _ingest(collector, case_context, "success")

        row = _row(case_context)
        assert (row["status"], row["extraction_status"]) == ("success", "success")

    def test_ingesting_a_partial_extraction_twice(self, collector, case_context):
        _extract(collector, case_context, "partial")
        _ingest(collector, case_context, "success")
        _ingest(collector, case_context, "success")

        assert _row(case_context)["status"] == "partial"

    def test_extraction_outcome_survives_a_restart(self, collector, case_context):
        _extract(collector, case_context, "partial")

        restarted = StatisticsCollector(db_manager=case_context.manager)
        _ingest(restarted, case_context, "success")

        assert _row(case_context)["status"] == "partial"

    def test_cache_reload_during_ingestion(self, collector, case_context):
        """The phase is read from the stored row, not from an in-memory flag."""
        _extract(collector, case_context, "partial")
        collector.continue_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")

        collector.load_evidence_stats(case_context.evidence_id, case_context.evidence_label)
        collector.finish_run(case_context.evidence_id, EXTRACTOR, status="success")

        row = _row(case_context)
        assert (row["status"], row["ingestion_status"]) == ("partial", "success")

    def test_new_extraction_starts_over(self, collector, case_context):
        _extract(collector, case_context, "partial")
        _ingest(collector, case_context, "success")

        _extract(collector, case_context, "success", run_id="run-2")
        row = _row(case_context)
        assert (row["status"], row["extraction_status"], row["ingestion_status"]) == (
            "success", "success", None
        )

        _ingest(collector, case_context, "success", run_id="run-2")
        assert _row(case_context)["status"] == "success"

    def test_ingestion_without_extraction_row(self, collector, case_context):
        _ingest(collector, case_context, "success")

        row = _row(case_context)
        assert (row["status"], row["extraction_status"], row["ingestion_status"]) == (
            "success", None, "success"
        )

    def test_row_from_before_the_change_behaves_as_before(self, collector, case_context):
        """Rows without an extraction outcome (written before migration 0007)."""
        _extract(collector, case_context, "partial")
        conn = case_context.manager.get_evidence_conn(
            case_context.evidence_id, case_context.evidence_label
        )
        with conn:
            conn.execute("UPDATE extractor_statistics SET extraction_status = NULL")

        restarted = StatisticsCollector(db_manager=case_context.manager)
        _ingest(restarted, case_context, "success")

        assert _row(case_context)["status"] == "success"

    def test_ingestion_ending_before_continue_run_keeps_extraction_outcome(self, collector, case_context):
        """Registry, DPAPI, macOS Plist and Browser Carver finish without continue_run()
        when manifest.json is missing."""
        _extract(collector, case_context, "ok")

        restarted = StatisticsCollector(db_manager=case_context.manager)
        restarted.load_evidence_stats(case_context.evidence_id, case_context.evidence_label)
        restarted.finish_run(case_context.evidence_id, EXTRACTOR, status="error")

        row = _row(case_context)
        assert (row["status"], row["extraction_status"], row["ingestion_status"]) == (
            "error", "ok", "error"
        )

    def test_extraction_stuck_running_is_closed_as_extraction(self, collector, case_context):
        """Browser Carver closes a crashed extraction from its ingestion."""
        collector.start_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")

        collector.finish_run(case_context.evidence_id, EXTRACTOR, status="failed")

        row = _row(case_context)
        assert (row["status"], row["extraction_status"], row["ingestion_status"]) == (
            "failed", "failed", None
        )

    def test_complete_run_uses_the_same_rule(self, collector, case_context):
        _extract(collector, case_context, "partial")
        collector.continue_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")

        collector.complete_run(EXTRACTOR, case_context.evidence_id, "success", records=3)

        assert _row(case_context)["status"] == "partial"


class TestCancelExtraction:
    """The extraction of a run that Cancel reached is recorded as cancelled (issue #177)."""

    def test_a_run_the_extractor_finished_itself_becomes_cancelled(self, collector, case_context):
        _extract(collector, case_context, "success")
        finished_at = collector.get_stats(case_context.evidence_id, EXTRACTOR).finished_at

        previous = collector.cancel_extraction(case_context.evidence_id, EXTRACTOR)

        assert previous == "success"
        stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
        assert (stats.status, stats.extraction_status) == ("cancelled", "cancelled")
        # The time the extractor finished it is kept
        assert stats.finished_at == finished_at
        row = _row(case_context)
        assert (row["status"], row["extraction_status"]) == ("cancelled", "cancelled")

    def test_a_running_run_is_finished_as_cancelled(self, collector, case_context):
        collector.start_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")

        assert collector.cancel_extraction(case_context.evidence_id, EXTRACTOR) == "running"

        stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
        assert (stats.status, stats.extraction_status) == ("cancelled", "cancelled")
        assert stats.finished_at is not None
        assert _row(case_context)["status"] == "cancelled"

    def test_a_cancelled_or_ingested_or_unknown_run_is_left_as_it_is(self, collector, case_context):
        assert collector.cancel_extraction(case_context.evidence_id, EXTRACTOR) is None

        _extract(collector, case_context, "cancelled")
        assert collector.cancel_extraction(case_context.evidence_id, EXTRACTOR) is None

        _extract(collector, case_context, "success")
        _ingest(collector, case_context, "success")
        assert collector.cancel_extraction(case_context.evidence_id, EXTRACTOR) is None
        assert _row(case_context)["status"] == "success"
