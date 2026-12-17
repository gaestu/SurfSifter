"""Run All names the reason of a failed extraction (issue #190).

The extraction side of ``ExtractAndIngestWorker`` said only "Extraction
returned failure". It now names the reason, as the ingestion side does since
#155: the error the extractor reported with ``on_error``, else "The
extraction returned failure". A run whose manifest says
``error`` is failed, also when the extractor returned success.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.services.workers import ExtractAndIngestWorker
from extractors.base import BaseExtractor, ExtractorMetadata

NAME = "failure_reason_extractor"
DISPLAY = "Failure Reason"


class _Extractor(BaseExtractor):
    """An extraction that fails, with or without reporting an error."""

    ingestion_tables = ("urls",)

    def __init__(self, output_dir: Path, report: bool, manifest_status: str | None = None) -> None:
        self._output_dir = output_dir
        self.report = report
        self.manifest_status = manifest_status

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=NAME, display_name=DISPLAY, description="", category="browser",
            requires_tools=[], can_extract=True, can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs):
        return True, ""

    def can_run_ingestion(self, output_dir):
        return True, ""

    def get_config_widget(self, parent):
        return None

    def get_output_dir(self, case_root, evidence_label, config=None):
        return self._output_dir

    def has_existing_output(self, output_dir):
        return False

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        if self.manifest_status:
            # Returns success, but its manifest says error or cancelled
            (output_dir / "manifest.json").write_text(json.dumps({"status": self.manifest_status, "notes": ["boom"]}))
            return True
        if self.report:
            callbacks.on_error("bulk_extractor not available", "Tool not found in PATH")
        return False

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        return {}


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


def _run(case_context, tmp_path, evidence_logger, *, report: bool, manifest_status: str | None = None) -> tuple:
    worker = ExtractAndIngestWorker(
        extractors=[_Extractor(tmp_path / "output", report, manifest_status)],
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
        evidence_logger=evidence_logger,
    )
    finished: list = []
    phases: list = []
    log: list = []
    worker.batch_finished.connect(lambda *args: finished.append(args))
    worker.extractor_finished.connect(lambda *args: phases.append(args[2:]))
    worker.log_message.connect(log.append)
    worker.run()
    assert len(finished) == 1
    return finished[0], phases, log


def test_a_failed_extraction_names_the_error_the_extractor_reported(case_context, tmp_path, evidence_logger):
    (_succeeded, _partial, _skipped, failed, _cancelled, _), phases, log = _run(
        case_context, tmp_path, evidence_logger, report=True,
    )

    reason = "bulk_extractor not available: Tool not found in PATH"
    assert failed == [(DISPLAY, f"Extraction failed: {reason}")]
    assert ("extract", False, reason) in phases
    assert f"❌ Extraction failed for {DISPLAY} - {reason}" in log


def test_a_failed_extraction_without_a_reported_error_says_it_returned_failure(
    case_context, tmp_path, evidence_logger
):
    (_succeeded, _partial, _skipped, failed, _cancelled, _), _phases, _log = _run(
        case_context, tmp_path, evidence_logger, report=False,
    )

    assert failed == [(DISPLAY, "Extraction failed: The extraction returned failure")]


def test_an_extraction_whose_manifest_says_error_is_failed_although_it_returned_success(
    case_context, tmp_path, evidence_logger
):
    """A manifest that says cancelled stays under Skipped
    (test_extract_ingest_unusable_output.py)."""
    (succeeded, _partial, skipped, failed, _cancelled, _), phases, _log = _run(
        case_context, tmp_path, evidence_logger, report=False, manifest_status="error",
    )

    assert succeeded == [] and skipped == []
    assert failed == [(DISPLAY, "Extraction failed: The manifest of the run says error")]
    assert ("extract", False, "The manifest of the run says error") in phases
