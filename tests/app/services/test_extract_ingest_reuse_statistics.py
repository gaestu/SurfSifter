"""Reused extraction output keeps its outcome in the statistics (issue #102).

When Extract & Ingest reuses an existing output folder, the statistics record
the status of the manifest that is reused, so the ingestion afterwards cannot
show ``success`` for a partial extraction.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.workers import ExtractAndIngestWorker
from core.database import get_extractor_statistics_by_name
from core.statistics_collector import StatisticsCollector

NAME = "fake_reuse_extractor"


class _ReusedOutputExtractor:
    metadata = SimpleNamespace(name=NAME)

    def __init__(self, output_dir: Path):
        self._output_dir = output_dir
        self.extracted = False

    def can_run_extraction(self, evidence_fs):
        return True, ""

    def get_output_dir(self, case_root, evidence_label, config=None):
        return self._output_dir

    def has_existing_output(self, output_dir):
        return True

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        self.extracted = True
        return True


@pytest.fixture
def collector(case_context):
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=case_context.manager)
    yield collector
    StatisticsCollector.reset()


@pytest.mark.parametrize(
    "manifest_status, recorded",
    [("partial", "partial"), ("ok", "ok"), ("skipped", "ok"), (None, "ok")],
)
def test_reused_output_records_manifest_status(case_context, collector, tmp_path, manifest_status, recorded):
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    manifest = {"run_id": "r1", "files": [{"copy_status": "ok"}, {"copy_status": "error"}]}
    if manifest_status is not None:
        manifest["status"] = manifest_status
    (output_dir / "manifest.json").write_text(json.dumps(manifest))
    extractor = _ReusedOutputExtractor(output_dir)
    worker = ExtractAndIngestWorker(
        extractors=[extractor],
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
    )

    result = worker._run_single_extraction(extractor, "evid", "run-1")

    assert result == (True, "")
    assert extractor.extracted is False
    row = get_extractor_statistics_by_name(
        case_context.manager, case_context.evidence_id, case_context.evidence_label, NAME
    )
    assert (row["status"], row["extraction_status"]) == (recorded, recorded)

    # An ingestion that succeeds does not hide a partial extraction
    collector.continue_run(case_context.evidence_id, case_context.evidence_label, NAME, "r1")
    collector.finish_run(case_context.evidence_id, NAME, status="success")
    row = get_extractor_statistics_by_name(
        case_context.manager, case_context.evidence_id, case_context.evidence_label, NAME
    )
    assert row["status"] == ("partial" if recorded == "partial" else "success")
