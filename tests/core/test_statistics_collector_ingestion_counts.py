"""Statistics show the counts of the last ingestion of a run (issue #141).

Each ingestion of a run replaces its rows (#132). The statistics used to add
the counts of every ingestion: a run of 4 records showed 8 after a second
ingestion. An ingestion now starts from the counts of the extraction.
"""
from __future__ import annotations

import json

import pytest

from core.database import get_extractor_statistics_by_name
from core.statistics_collector import StatisticsCollector

EXTRACTOR = "firefox_sync_data"


@pytest.fixture
def collector(case_context):
    return StatisticsCollector(db_manager=case_context.manager)


def _extract(collector, ctx, *, failed=0, run_id="run-1", status="partial"):
    collector.start_run(ctx.evidence_id, ctx.evidence_label, EXTRACTOR, run_id)
    collector.report_discovered(ctx.evidence_id, EXTRACTOR, files=3)
    if failed:
        collector.report_failed(ctx.evidence_id, EXTRACTOR, files=failed)
    collector.finish_run(ctx.evidence_id, EXTRACTOR, status=status)


def _ingest(collector, ctx, *, records=4, failed=0, status="success", run_id="run-1"):
    collector.continue_run(ctx.evidence_id, ctx.evidence_label, EXTRACTOR, run_id)
    collector.report_ingested(ctx.evidence_id, EXTRACTOR, records=records, urls=records)
    if failed:
        collector.report_failed(ctx.evidence_id, EXTRACTOR, files=failed)
    collector.finish_run(ctx.evidence_id, EXTRACTOR, status=status)


def _row(ctx):
    row = get_extractor_statistics_by_name(ctx.manager, ctx.evidence_id, ctx.evidence_label, EXTRACTOR)
    return {key: json.loads(row[key]) if key in ("discovered", "ingested", "failed", "skipped") else row[key]
            for key in row}


def _process_log_records_ingested(ctx):
    conn = ctx.manager.get_evidence_conn(ctx.evidence_id, ctx.evidence_label)
    return conn.execute(
        "SELECT records_ingested FROM process_log WHERE run_id = ?", ("run-1",)
    ).fetchone()[0]


class TestIngestedCounts:
    def test_three_ingestions_show_the_last(self, collector, case_context):
        """The reproduction of the issue: 4, 8, 12 before the fix."""
        _extract(collector, case_context, status="success")
        for _ in range(3):
            _ingest(collector, case_context, records=4)
            assert _row(case_context)["ingested"] == {"records": 4, "urls": 4}

        stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
        assert stats.ingested == {"records": 4, "urls": 4}
        assert stats.discovered == {"files": 3}

    def test_second_ingestion_with_fewer_records(self, collector, case_context):
        _extract(collector, case_context, status="success")
        _ingest(collector, case_context, records=4)
        _ingest(collector, case_context, records=2)

        assert _row(case_context)["ingested"] == {"records": 2, "urls": 2}

    def test_failed_ingestion_after_successful_one_shows_zero(self, collector, case_context):
        """Sync Data reports 0 records after a failed ingestion (#134)."""
        _extract(collector, case_context, status="success")
        _ingest(collector, case_context, records=4)
        _ingest(collector, case_context, records=0, status="error")

        row = _row(case_context)
        assert row["ingested"] == {"records": 0, "urls": 0}
        assert (row["status"], row["ingestion_status"]) == ("error", "error")

    def test_cancelled_ingestion_reporting_nothing_shows_no_counts(self, collector, case_context):
        _extract(collector, case_context, status="success")
        _ingest(collector, case_context, records=4)

        collector.continue_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")
        collector.finish_run(case_context.evidence_id, EXTRACTOR, status="cancelled")

        row = _row(case_context)
        assert row["ingested"] == {}
        assert row["status"] == "cancelled"

    def test_ingestion_ending_before_continue_run_shows_no_counts(self, collector, case_context):
        """Registry, DPAPI, macOS Plist and Browser Carver call finish_run()
        without continue_run() when manifest.json is missing."""
        _extract(collector, case_context, failed=1)
        _ingest(collector, case_context, records=4, failed=2)

        collector.finish_run(case_context.evidence_id, EXTRACTOR, status="error")

        row = _row(case_context)
        assert row["ingested"] == {}
        assert row["failed"] == {"files": 1}
        assert row["discovered"] == {"files": 3}
        assert (row["status"], row["extraction_status"]) == ("error", "partial")

    def test_counts_survive_a_restart_between_ingestions(self, collector, case_context):
        _extract(collector, case_context, failed=1)
        _ingest(collector, case_context, records=4, failed=2)

        restarted = StatisticsCollector(db_manager=case_context.manager)
        _ingest(restarted, case_context, records=4, failed=2)

        row = _row(case_context)
        assert row["ingested"] == {"records": 4, "urls": 4}
        assert row["failed"] == {"files": 3}

    def test_the_statistics_do_not_change_a_process_log_row(self, collector, case_context):
        """A process_log row is written by its own step only (#168): the
        statistics of the run do not copy their counts into it."""
        conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
        with conn:
            conn.execute(
                "INSERT INTO process_log (evidence_id, task, command, started_at_utc, run_id, extractor_name) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (case_context.evidence_id, f"extract:{EXTRACTOR}", "test", "2026-01-01T00:00:00Z",
                 "run-1", EXTRACTOR),
            )
        _extract(collector, case_context, status="success")
        _ingest(collector, case_context, records=4)
        _ingest(collector, case_context, records=4)

        assert _process_log_records_ingested(case_context) is None

    def test_discovered_total_is_that_of_the_run(self, collector, case_context):
        """The count of an extraction's process_log row (#168)."""
        _extract(collector, case_context, status="success")
        assert collector.discovered_total(case_context.evidence_id, EXTRACTOR, "run-1") == 3
        assert collector.discovered_total(case_context.evidence_id, EXTRACTOR, "run-2") is None
        assert collector.discovered_total(case_context.evidence_id, "other", "run-1") is None


class TestFailedAndSkippedCounts:
    def test_extraction_counts_are_kept(self, collector, case_context):
        _extract(collector, case_context, failed=1)
        collector.report_skipped(case_context.evidence_id, EXTRACTOR, files=5)
        _ingest(collector, case_context, records=4)
        _ingest(collector, case_context, records=4)

        row = _row(case_context)
        assert row["discovered"] == {"files": 3}
        assert row["failed"] == {"files": 1}
        assert row["skipped"] == {"files": 5}
        assert json.loads(row["extraction_failed"]) == {"files": 1}
        assert json.loads(row["extraction_skipped"]) == {"files": 5}

    def test_ingestion_failures_are_not_added_up(self, collector, case_context):
        """Failed files of the extraction plus those of the last ingestion."""
        _extract(collector, case_context, failed=1)
        _ingest(collector, case_context, records=3, failed=2, status="partial")
        assert _row(case_context)["failed"] == {"files": 3}

        _ingest(collector, case_context, records=3, failed=2, status="partial")
        assert _row(case_context)["failed"] == {"files": 3}

        _ingest(collector, case_context, records=5, status="success")
        assert _row(case_context)["failed"] == {"files": 1}

    def test_new_extraction_starts_over(self, collector, case_context):
        _extract(collector, case_context, failed=1)
        _ingest(collector, case_context, records=4, failed=2)

        _extract(collector, case_context, failed=0, run_id="run-2", status="success")
        row = _row(case_context)
        assert (row["ingested"], row["failed"]) == ({}, {})
        assert row["extraction_failed"] is None

        _ingest(collector, case_context, records=4, run_id="run-2")
        _ingest(collector, case_context, records=4, run_id="run-2")
        row = _row(case_context)
        assert (row["ingested"], row["failed"]) == ({"records": 4, "urls": 4}, {})

    def test_ingestion_without_extraction_row(self, collector, case_context):
        _ingest(collector, case_context, records=4, failed=1, status="partial")
        _ingest(collector, case_context, records=4, failed=1, status="partial")

        row = _row(case_context)
        assert row["ingested"] == {"records": 4, "urls": 4}
        assert row["failed"] == {"files": 1}


class TestRowsFromBeforeMigration0014:
    def _forget_extraction_counts(self, ctx):
        conn = ctx.manager.get_evidence_conn(ctx.evidence_id, ctx.evidence_label)
        with conn:
            conn.execute("UPDATE extractor_statistics SET extraction_failed = NULL, extraction_skipped = NULL")

    def test_ingested_row_keeps_failed_but_ingested_is_set_back(self, collector, case_context):
        """A stored sum is corrected at the next ingestion; failed counts of
        an earlier ingestion cannot be told apart and are kept."""
        _extract(collector, case_context, failed=1)
        _ingest(collector, case_context, records=4, failed=2)
        self._forget_extraction_counts(case_context)
        # What two ingestions left before the fix: sums of both
        conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
        with conn:
            conn.execute(
                "UPDATE extractor_statistics SET ingested = '{\"records\": 8, \"urls\": 8}', "
                "failed = '{\"files\": 5}'"
            )

        restarted = StatisticsCollector(db_manager=case_context.manager)
        _ingest(restarted, case_context, records=4)

        row = _row(case_context)
        assert row["ingested"] == {"records": 4, "urls": 4}
        assert row["failed"] == {"files": 5}
        assert row["extraction_failed"] is None

    def test_row_not_yet_ingested_gets_extraction_counts(self, collector, case_context):
        _extract(collector, case_context, failed=1)
        self._forget_extraction_counts(case_context)

        restarted = StatisticsCollector(db_manager=case_context.manager)
        _ingest(restarted, case_context, records=4, failed=2)
        _ingest(restarted, case_context, records=4, failed=2)

        row = _row(case_context)
        assert row["failed"] == {"files": 3}
        assert json.loads(row["extraction_failed"]) == {"files": 1}
