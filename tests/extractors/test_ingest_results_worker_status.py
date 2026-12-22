"""Ingest Results reads the outcome of an ingestion from its result (issue #155).

``extractors.workers.IngestionWorker`` runs the ingestion of one extractor.
It took every returned dict as a success. Now ``finished`` carries the
``IngestionResult``: its status, the records counted in the database and
the reason; ``process_log`` gets them too.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from extractors._shared.ingestion_frame import IngestionResult
from extractors.base import BaseExtractor, ExtractorMetadata
from extractors.workers import IngestionWorker

NAME = "ingest_results_status_extractor"


class _Extractor(BaseExtractor):
    ingestion_tables = ("urls",)

    def __init__(self, body) -> None:
        self.body = body

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=NAME, display_name="Ingest Results Status", description="", category="browser",
            requires_tools=[], can_extract=True, can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs):
        return True, ""

    def can_run_ingestion(self, output_dir):
        return True, ""

    def get_config_widget(self, parent):
        return None

    def get_output_dir(self, case_root, evidence_label, config=None):
        return Path(case_root)

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        return self.body(evidence_conn, evidence_id, callbacks)


def add_url(conn, evidence_id, url, run_id="run-new") -> int:
    return conn.execute(
        "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, ?, ?, ?)",
        (evidence_id, url, NAME, run_id),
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
def earlier_row(case_context) -> None:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    add_url(conn, case_context.evidence_id, "https://earlier.example/", run_id="run-old")
    conn.commit()


def run_worker(case_context, tmp_path, body, evidence_logger, db_manager=None) -> tuple:
    worker = IngestionWorker(
        _Extractor(body), tmp_path, db_manager or case_context.manager,
        case_context.evidence_id, case_context.evidence_label, {}, evidence_logger=evidence_logger,
    )
    finished: list = []
    errors: list = []
    worker.finished.connect(lambda ok, result: finished.append((ok, result)))
    worker.error.connect(errors.append)
    worker.run()
    return worker, finished, errors


def ingest_row(case_context) -> tuple:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    return tuple(conn.execute(
        "SELECT status, exit_code, records_ingested, stderr FROM process_log "
        "WHERE extractor_name = ? ORDER BY id DESC LIMIT 1",
        (f"{NAME}:ingest",),
    ).fetchone())


def urls(case_context) -> list:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    return [row[0] for row in conn.execute("SELECT url FROM urls ORDER BY id")]


def test_success_carries_the_result_and_the_counted_records(case_context, tmp_path, evidence_logger, earlier_row):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        # the sum of these numbers was the record count: 1 + 7 + 2
        return {"urls": 1, "encrypted": 7, "failed_parse": 2}

    _worker, finished, errors = run_worker(case_context, tmp_path, body, evidence_logger)

    assert errors == []
    assert len(finished) == 1
    ok, result = finished[0]
    assert ok is True and isinstance(result, IngestionResult)
    assert (result.status, result.records, result.counts["encrypted"]) == ("success", 1, 7)
    assert ingest_row(case_context) == ("success", 0, 1, None)
    assert urls(case_context) == ["https://a.example/"]


def test_a_dict_is_not_a_success_by_itself(case_context, tmp_path, evidence_logger, earlier_row):
    """Chromium Cookies returned its counts after a failed insert and was shown as complete."""
    def body(conn, evidence_id, callbacks):
        callbacks.on_error("Cookies could not be written", "disk I/O error")
        return {"cookies": 0, "failed_files": 1}

    _worker, finished, errors = run_worker(case_context, tmp_path, body, evidence_logger)

    ok, result = finished[0]
    assert ok is False and result.status == "error"
    assert result.error == "Cookies could not be written: disk I/O error"
    # the worker itself did not fail: no error signal, the reason is in the result
    assert errors == []
    assert ingest_row(case_context) == ("error", 1, 0, "Cookies could not be written: disk I/O error")
    assert urls(case_context) == ["https://earlier.example/"]


def test_partial_is_kept_and_names_what_is_missing(case_context, tmp_path, evidence_logger, earlier_row):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        callbacks.on_error("Profile 2 could not be read", "file is not a database")
        return {"urls": 1}

    _worker, finished, _errors = run_worker(case_context, tmp_path, body, evidence_logger)

    ok, result = finished[0]
    assert ok is True and result.status == "partial"
    assert result.missing == ["Profile 2 could not be read: file is not a database"]
    assert ingest_row(case_context) == ("partial", 0, 1, "Profile 2 could not be read: file is not a database")


def test_cancel_ends_cancelled_and_changes_nothing(case_context, tmp_path, evidence_logger, earlier_row):
    holder = {}

    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        conn.commit()
        holder["worker"].cancel()  # the Cancel button of the progress dialog
        return {"urls": 1}

    worker = IngestionWorker(
        _Extractor(body), tmp_path, case_context.manager,
        case_context.evidence_id, case_context.evidence_label, {}, evidence_logger=evidence_logger,
    )
    holder["worker"] = worker
    finished: list = []
    worker.finished.connect(lambda ok, result: finished.append((ok, result)))
    worker.run()

    ok, result = finished[0]
    assert ok is False and result.status == "cancelled"
    assert ingest_row(case_context) == ("cancelled", 1, 0, None)
    assert urls(case_context) == ["https://earlier.example/"]


def test_an_exception_of_the_extractor_ends_in_the_result(case_context, tmp_path, evidence_logger, earlier_row):
    def body(conn, evidence_id, callbacks):
        add_url(conn, evidence_id, "https://a.example/")
        raise ValueError("unexpected manifest")

    _worker, finished, errors = run_worker(case_context, tmp_path, body, evidence_logger)

    ok, result = finished[0]
    assert ok is False and result.status == "error"
    assert result.error == "ValueError: unexpected manifest"
    assert errors == []
    assert ingest_row(case_context) == ("error", 1, 0, "ValueError: unexpected manifest")
    assert urls(case_context) == ["https://earlier.example/"]


def test_a_failure_of_the_worker_itself_is_the_error_signal(case_context, tmp_path, evidence_logger):
    """No connection: there is no result, and ``finished`` is not emitted."""
    class NoDatabase:
        def get_evidence_conn(self, evidence_id, label):
            raise OSError("evidence database not reachable")

    # the tab opens the evidence database before it starts the worker
    case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)

    _worker, finished, errors = run_worker(
        case_context, tmp_path, lambda *args: {}, evidence_logger, db_manager=NoDatabase()
    )

    assert finished == []
    assert len(errors) == 1 and "evidence database not reachable" in errors[0]
    assert ingest_row(case_context) == ("error", 1, 0, "OSError: evidence database not reachable")


@pytest.mark.parametrize("text", ["cannot read 'a  b.db'", "bad header\nin Cookies"], ids=["two-spaces", "two-lines"])
def test_an_error_reported_and_raised_is_reported_once_and_stored_as_it_is(
    case_context, tmp_path, evidence_logger, earlier_row, text
):
    """The result keeps the exact text (#235): it is compared with what was reported, and stored."""
    def body(conn, evidence_id, callbacks):
        callbacks.on_error("Cookies failed", text)
        raise ValueError(text)

    worker = IngestionWorker(
        _Extractor(body), tmp_path, case_context.manager,
        case_context.evidence_id, case_context.evidence_label, {}, evidence_logger=evidence_logger,
    )
    reported: list = []
    finished: list = []
    worker.callbacks.error.connect(lambda error, details: reported.append((error, details)))
    worker.finished.connect(lambda ok, result: finished.append(result))
    worker.run()

    assert reported == [("Cookies failed", text)]
    assert (finished[0].error, finished[0].raised) == (f"ValueError: {text}", True)
    assert ingest_row(case_context) == ("error", 1, 0, f"ValueError: {text}")
