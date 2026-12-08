"""The statistics take the outcome of an ingestion from its frame (issue #155).

``StatisticsCollector.end_ingestion`` is called by the ingestion frame after
it committed or rolled back. A rolled back ingestion changed nothing, so
its counts are taken back and the run ends ``failed`` or ``cancelled``,
whatever the extractor wrote into the statistics before.
"""
from __future__ import annotations

import pytest

from core.database import get_extractor_statistics_by_name
from core.statistics_collector import StatisticsCollector

EXTRACTOR = "chromium_cookies"


@pytest.fixture
def collector(case_context):
    return StatisticsCollector(db_manager=case_context.manager)


def _extract(collector, case_context, status="success"):
    collector.start_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")
    collector.report_discovered(case_context.evidence_id, EXTRACTOR, files=2)
    collector.report_failed(case_context.evidence_id, EXTRACTOR, files=1)
    collector.finish_run(case_context.evidence_id, EXTRACTOR, status=status)


def _start_ingestion(collector, case_context, finish=None):
    collector.continue_run(case_context.evidence_id, case_context.evidence_label, EXTRACTOR, "run-1")
    collector.report_ingested(case_context.evidence_id, EXTRACTOR, cookies=40)
    collector.report_failed(case_context.evidence_id, EXTRACTOR, cookies=3)
    if finish:
        collector.finish_run(case_context.evidence_id, EXTRACTOR, status=finish)


def _row(case_context) -> dict:
    return get_extractor_statistics_by_name(
        case_context.manager, case_context.evidence_id, case_context.evidence_label, EXTRACTOR
    )


@pytest.mark.parametrize("status", ["failed", "cancelled"])
@pytest.mark.parametrize("finished_by_extractor", [None, "success"])
def test_a_rolled_back_ingestion_takes_its_counts_back(collector, case_context, status, finished_by_extractor):
    """Also when the extractor itself ended the run as ``success`` before the rollback."""
    _extract(collector, case_context)
    _start_ingestion(collector, case_context, finish=finished_by_extractor)

    collector.end_ingestion(case_context.evidence_id, EXTRACTOR, status, rolled_back=True)

    stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
    assert stats.ingestion_status == status
    assert stats.status == status
    assert stats.ingested == {}
    assert stats.failed == {"files": 1}  # the extraction's count stays
    assert stats.discovered == {"files": 2}
    row = _row(case_context)
    assert row["status"] == status


def test_a_kept_ingestion_the_extractor_did_not_finish_gets_the_frames_status(collector, case_context):
    _extract(collector, case_context)
    _start_ingestion(collector, case_context)

    collector.end_ingestion(case_context.evidence_id, EXTRACTOR, "success", rolled_back=False)

    stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
    assert stats.ingestion_status == "success" and stats.status == "success"
    assert stats.ingested == {"cookies": 40}
    assert stats.finished_at is not None


def test_a_kept_ingestion_keeps_the_status_the_extractor_gave_it(collector, case_context):
    """The extractor knows more (``partial`` for a table it could not read)."""
    _extract(collector, case_context)
    _start_ingestion(collector, case_context, finish="partial")

    collector.end_ingestion(case_context.evidence_id, EXTRACTOR, "success", rolled_back=False)

    stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
    assert stats.ingestion_status == "partial" and stats.status == "partial"
    assert stats.ingested == {"cookies": 40}


def test_partial_from_the_frame_overrides_a_success_of_the_extractor(collector, case_context):
    _extract(collector, case_context)
    _start_ingestion(collector, case_context, finish="success")

    collector.end_ingestion(case_context.evidence_id, EXTRACTOR, "partial", rolled_back=False)

    stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
    assert stats.ingestion_status == "partial" and stats.status == "partial"
    assert stats.ingested == {"cookies": 40}
    assert _row(case_context)["status"] == "partial"


def test_the_outcome_of_the_extraction_is_still_combined(collector, case_context):
    """A partial extraction and a successful ingestion: the run is partial (#102)."""
    _extract(collector, case_context, status="partial")
    _start_ingestion(collector, case_context)

    collector.end_ingestion(case_context.evidence_id, EXTRACTOR, "success", rolled_back=False)

    stats = collector.get_stats(case_context.evidence_id, EXTRACTOR)
    assert stats.ingestion_status == "success" and stats.status == "partial"


def test_a_run_no_ingestion_continued_is_left_alone(collector, case_context):
    """An extractor that does not report statistics for its ingestion."""
    _extract(collector, case_context)
    before = dict(_row(case_context))

    collector.end_ingestion(case_context.evidence_id, EXTRACTOR, "failed", rolled_back=True)

    assert _row(case_context) == before
    assert collector.get_stats(case_context.evidence_id, EXTRACTOR).ingestion_status is None


def test_an_unknown_run_is_ignored(collector, case_context):
    collector.end_ingestion(case_context.evidence_id, "never_ran", "failed", rolled_back=True)

    assert collector.get_stats(case_context.evidence_id, "never_ran") is None
