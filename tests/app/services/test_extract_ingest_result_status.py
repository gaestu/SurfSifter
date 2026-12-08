"""Run All reads the outcome of an ingestion from its result (issue #155).

``ExtractAndIngestWorker`` runs **Run All** and, per evidence, the case-wide
run. Status, records and reason come from the ``IngestionResult`` of the
ingestion: not from the truth value of a dict, and not from the manifest.
``process_log`` gets the status and the records counted in the database.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.services.workers import ExtractAndIngestWorker
from extractors.base import BaseExtractor, ExtractorMetadata

NAME = "result_status_extractor"
DISPLAY = "Result Status"


class _Extractor(BaseExtractor):
    """Extracts a manifest; its ingestion is the function given to it (framed like every extractor)."""

    ingestion_tables = ("urls",)

    def __init__(self, output_dir: Path, body) -> None:
        self._output_dir = output_dir
        self.body = body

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
        return (output_dir / "manifest.json").exists()

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        # A record_count that is wrong on purpose: the manifest is not where the count comes from
        (output_dir / "manifest.json").write_text(
            json.dumps({"status": "ok", "files": [], "record_count": 999})
        )
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        return self.body(evidence_conn, evidence_id, callbacks)


def add_url(conn, evidence_id, url) -> int:
    return conn.execute(
        "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, ?, ?, 'run-new')",
        (evidence_id, url, NAME),
    ).lastrowid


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


@pytest.fixture
def earlier_row(case_context) -> int:
    """A row of an earlier ingestion of the extractor."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    row_id = conn.execute(
        "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, 'https://earlier.example/', ?, 'run-old')",
        (case_context.evidence_id, NAME),
    ).lastrowid
    conn.commit()
    return row_id


# The results the worker got from the extractor in the last run_batch
RESULTS: list = []


def run_batch(case_context, tmp_path, body, evidence_logger) -> tuple:
    extractor = _Extractor(tmp_path / "output", body)
    framed = extractor.run_ingestion
    RESULTS.clear()

    def recording(*args, **kwargs):
        result = framed(*args, **kwargs)
        RESULTS.append(result)
        return result

    extractor.run_ingestion = recording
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
    log: list = []
    finished: list = []
    phases: list = []
    worker.log_message.connect(log.append)
    worker.batch_finished.connect(lambda *args: finished.append(args))
    worker.extractor_finished.connect(lambda *args: phases.append(args[2:]))
    worker.run()
    assert len(finished) == 1
    return finished[0], log, phases


def ingest_row(case_context) -> dict:
    """The process_log row of the ingestion."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    row = conn.execute(
        "SELECT status, exit_code, records_ingested, stderr, finished_at_utc FROM process_log "
        "WHERE extractor_name = ? ORDER BY id DESC LIMIT 1",
        (f"{NAME}:ingest",),
    ).fetchone()
    return dict(zip(("status", "exit_code", "records_ingested", "stderr", "finished_at_utc"), row))


def urls(case_context) -> list:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    return [row[0] for row in conn.execute("SELECT url FROM urls ORDER BY id")]


def test_success_counts_the_rows_in_the_database(case_context, tmp_path, evidence_logger, earlier_row):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        add_url(conn, evidence_id, "https://b.example/")
        return {"urls": 2, "parsed": 50}

    (succeeded, partial, skipped, failed, cancelled, cancelled_extractors), log, phases = run_batch(
        case_context, tmp_path, body, evidence_logger
    )

    assert (succeeded, partial, skipped, failed, cancelled) == ([DISPLAY], [], [], [], False)
    assert cancelled_extractors == []
    assert phases[-1] == ("ingest", True, "")
    row = ingest_row(case_context)
    # 2 rows written: not the 52 of the extractor's own sums, not the 999 of the manifest
    assert (row["status"], row["exit_code"], row["records_ingested"], row["stderr"]) == ("success", 0, 2, None)
    assert row["finished_at_utc"]
    assert urls(case_context) == ["https://a.example/", "https://b.example/"]


def test_an_empty_dict_is_a_success(case_context, tmp_path, evidence_logger):
    """Nothing to ingest and nothing reported: not a failure because the dict is empty."""
    (succeeded, _partial, _skipped, failed, _, _), _log, _ = run_batch(
        case_context, tmp_path, lambda conn, evidence_id, callbacks: {}, evidence_logger
    )

    assert succeeded == [DISPLAY] and failed == []
    assert ingest_row(case_context)["status"] == "success"


def test_partial_is_listed_as_partial_and_names_what_is_missing(
    case_context, tmp_path, evidence_logger, earlier_row
):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        callbacks.on_error("History of profile 2 could not be read", "database disk image is malformed")
        return {"urls": 1}

    (succeeded, partial, skipped, failed, cancelled, cancelled_extractors), log, phases = run_batch(
        case_context, tmp_path, body, evidence_logger
    )

    assert (succeeded, partial, skipped, failed, cancelled) == ([], [DISPLAY], [], [], False)
    assert cancelled_extractors == []
    assert phases[-1] == ("ingest", True, "")
    missing = "History of profile 2 could not be read: database disk image is malformed"
    assert (
        f"⚠️ Completed {DISPLAY} with status 'partial' (not everything was ingested: {missing})"
    ) in log
    row = ingest_row(case_context)
    assert (row["status"], row["exit_code"], row["records_ingested"], row["stderr"]) == ("partial", 0, 1, missing)
    assert urls(case_context) == ["https://a.example/"]


def test_a_dict_with_entries_can_be_a_failure(case_context, tmp_path, evidence_logger, earlier_row):
    """Errors reported and no row written: failed, and the earlier rows stay."""
    def body(conn, evidence_id, callbacks):
        callbacks.on_error("No manifest found", "run the extraction first")
        return {"urls": 0, "records": 0}

    (succeeded, partial, skipped, failed, cancelled, cancelled_extractors), log, phases = run_batch(
        case_context, tmp_path, body, evidence_logger
    )

    reason = "No manifest found: run the extraction first"
    assert (succeeded, partial, skipped, cancelled, cancelled_extractors) == ([], [], [], False, [])
    assert failed == [(DISPLAY, f"Ingestion failed: {reason}")]
    assert phases[-1] == ("ingest", False, reason)
    row = ingest_row(case_context)
    assert (row["status"], row["exit_code"], row["records_ingested"], row["stderr"]) == ("error", 1, 0, reason)
    assert urls(case_context) == ["https://earlier.example/"]


def test_an_exception_is_a_failure_with_its_reason(case_context, tmp_path, evidence_logger, earlier_row):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        raise RuntimeError("database disk image is malformed")

    (_succeeded, _partial, _skipped, failed, _, _), log, _ = run_batch(
        case_context, tmp_path, body, evidence_logger
    )

    assert failed == [(DISPLAY, "Ingestion failed: RuntimeError: database disk image is malformed")]
    # in the log box once as the error, once in the line of the run
    assert sum("database disk image is malformed" in line for line in log) == 2, log
    row = ingest_row(case_context)
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("error", 1, 0)
    assert row["stderr"] == "RuntimeError: database disk image is malformed"
    assert urls(case_context) == ["https://earlier.example/"]


def test_a_cancelled_ingestion_is_not_a_failure_and_changes_nothing(
    case_context, tmp_path, evidence_logger, earlier_row
):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        conn.commit()
        callbacks.cancel()
        return {"urls": 1}

    (succeeded, partial, skipped, failed, cancelled, cancelled_extractors), log, phases = run_batch(
        case_context, tmp_path, body, evidence_logger
    )

    assert [result.status for result in RESULTS] == ["cancelled"]
    assert (succeeded, partial, skipped, failed) == ([], [], [], [])
    # Counted as cancelled, not failed or skipped (#177)
    assert cancelled is True
    assert cancelled_extractors == [(DISPLAY, "Ingestion cancelled; the database was not changed")]
    assert phases[-1] == ("ingest", False, "Cancelled; the database was not changed")
    assert (
        f"❌ Ingestion cancelled for {DISPLAY} - the database was not changed, the rows of an earlier ingestion stay"
    ) in log
    row = ingest_row(case_context)
    assert (row["status"], row["exit_code"], row["records_ingested"], row["stderr"]) == ("cancelled", 1, 0, None)
    assert urls(case_context) == ["https://earlier.example/"]


def test_the_log_says_what_was_replaced(case_context, tmp_path, evidence_logger, earlier_row):
    """Run All shows no box per extractor: the lines are in its log."""
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        return {"urls": 1}

    (succeeded, *_rest), log, _phases = run_batch(case_context, tmp_path, body, evidence_logger)

    assert succeeded == [DISPLAY]
    assert "    Earlier rows of this extractor replaced: 1" in log
    assert log.index("    Earlier rows of this extractor replaced: 1") > log.index(f"✅ Completed {DISPLAY}")


def test_a_first_ingestion_has_no_line_about_replaced_rows(case_context, tmp_path, evidence_logger):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        return {"urls": 1}

    _lists, log, _phases = run_batch(case_context, tmp_path, body, evidence_logger)

    assert [line for line in log if "replaced" in line or "Tags" in line] == []


def test_the_reason_kept_in_the_process_log_has_a_limit(case_context, tmp_path, evidence_logger):
    """Very many files that could not be read: the process log keeps the start."""
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        for number in range(200):
            callbacks.on_error(f"File {number} could not be read", "x" * 500)
        return {"urls": 1}

    (_succeeded, partial, *_rest), _log, _phases = run_batch(case_context, tmp_path, body, evidence_logger)

    assert partial == [DISPLAY]
    stored = ingest_row(case_context)["stderr"]
    assert stored.startswith("File 0 could not be read: xxx")
    assert len(stored) <= 4004
