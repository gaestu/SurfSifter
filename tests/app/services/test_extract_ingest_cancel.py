"""Cancel in Run All reaches the extractor that is running (issue #177).

``ExtractAndIngestWorker`` (Run All; per evidence the case-wide run) passes
``cancel()`` on to the callbacks of the extraction or ingestion that runs.
The extractors here run until ``callbacks.is_cancelled()`` is true. Before
the fix nothing told them, so the run did not end: every test waits for the
worker with a time limit, and the extractors stop when the test releases
them, so that no thread outlives its test.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.workers import CaseWideExtractAndIngestWorker, ExtractAndIngestWorker
from core.statistics_collector import StatisticsCollector
from extractors.base import BaseExtractor, ExtractorMetadata

# How long a test waits for the worker to end after Cancel
END_MS = 10_000
# How long a test waits for the extractor to start
START_S = 10
# An extractor gives up after this long, also if the test did not release it
GIVE_UP_S = 30

WAITING = "cancel_waiting_extractor"
WAITING_DISPLAY = "Waiting Extractor"
NEXT = "cancel_next_extractor"
NEXT_DISPLAY = "Next Extractor"


def wait_for_cancel(callbacks, release: threading.Event) -> None:
    """Ask is_cancelled() as an extractor does in its loop, until cancelled or released."""
    deadline = time.monotonic() + GIVE_UP_S
    while not callbacks.is_cancelled() and not release.is_set() and time.monotonic() < deadline:
        release.wait(0.01)


class _Extractor(BaseExtractor):
    """
    An extractor whose phase ``wait_in`` ("extract" or "ingest") runs until
    it is cancelled; ``on_cancel`` says what its extraction leaves then.
    """

    ingestion_tables = ("urls",)

    def __init__(self, name, display_name, output_dir: Path, *, wait_in=None, on_cancel="ok"):
        self._name = name
        self._display_name = display_name
        self._output_dir = output_dir
        self.wait_in = wait_in
        self.on_cancel = on_cancel
        self.started = threading.Event()
        self.release = threading.Event()
        self.extracted = 0
        self.ingested = 0

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=self._name, display_name=self._display_name, description="", category="browser",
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
        self.extracted += 1
        if self.wait_in != "extract":
            (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": []}))
            return True
        # Part of the output is written, then the extractor runs until Cancel
        (output_dir / "part_1.bin").write_bytes(b"part")
        self.started.set()
        wait_for_cancel(callbacks, self.release)
        if self.on_cancel == "raise":
            raise RuntimeError("source closed")
        if self.on_cancel == "no manifest":
            return False
        # An extractor that does not record the cancel in its manifest
        (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": [], "notes": []}))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        self.ingested += 1
        if self.wait_in == "ingest":
            evidence_conn.execute(
                "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, ?, ?, 'r')",
                (evidence_id, "https://new.example/", self._name),
            )
            self.started.set()
            wait_for_cancel(callbacks, self.release)
        return {"urls": 1}


@pytest.fixture
def evidence_logger(case_context):
    from core.audit_logging import EvidenceLogger

    # The evidence database with its tables, as the Extraction tab makes sure
    case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label).close()
    logger = EvidenceLogger(
        case_context.case_dir,
        case_context.evidence_id,
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
    )
    yield logger
    logger.close()


@pytest.fixture
def collector(case_context):
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=case_context.manager)
    yield collector
    StatisticsCollector.reset()


def cancel_while_running(qtbot, worker, waiting: _Extractor, finished: list) -> bool:
    """
    Start the worker, press Cancel once ``waiting`` runs, and wait for the end.

    Returns whether the worker ended within END_MS after Cancel. The
    extractor is released and the thread waited for in any case.
    """
    worker.start()
    try:
        assert waiting.started.wait(START_S), "the extractor did not start"
        worker.cancel()
        ended = worker.wait(END_MS)
    finally:
        waiting.release.set()
        worker.wait()
    # Deliver the signals the thread queued for this thread
    qtbot.waitUntil(lambda: len(finished) == 1, timeout=5000)
    return ended


def make_worker(case_context, tmp_path, extractors, evidence_logger=None):
    worker = ExtractAndIngestWorker(
        extractors=extractors,
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
        evidence_logger=evidence_logger,
    )
    log: list[str] = []
    finished: list[tuple] = []
    worker.log_message.connect(log.append)
    worker.batch_finished.connect(lambda *args: finished.append(args))
    return worker, log, finished


def process_log_row(case_context, extractor_name: str) -> dict:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        row = conn.execute(
            "SELECT status, exit_code, finished_at_utc, stderr FROM process_log "
            "WHERE extractor_name = ? ORDER BY id DESC LIMIT 1",
            (extractor_name,),
        ).fetchone()
    finally:
        conn.close()
    return None if row is None else dict(zip(("status", "exit_code", "finished_at_utc", "stderr"), row))


def evidence_log_lines(evidence_logger) -> list[str]:
    for handler in evidence_logger._logger.logger.handlers:
        handler.flush()
    return evidence_logger.log_path.read_text(encoding="utf-8").splitlines()


def manifest_of(output_dir: Path) -> dict:
    return json.loads((output_dir / "manifest.json").read_text(encoding="utf-8"))


# --- an extraction that is running ------------------------------------------


def test_cancel_reaches_the_extraction_that_runs(case_context, tmp_path, qtbot, evidence_logger):
    waiting = _Extractor(WAITING, WAITING_DISPLAY, tmp_path / "waiting", wait_in="extract")
    following = _Extractor(NEXT, NEXT_DISPLAY, tmp_path / "next")
    worker, log, finished = make_worker(case_context, tmp_path, [waiting, following], evidence_logger)

    ended = cancel_while_running(qtbot, worker, waiting, finished)

    assert ended, "the batch did not end after Cancel: the extraction was not told"
    succeeded, partial, skipped, failed, cancelled, cancelled_extractors = finished[0]
    assert cancelled is True
    # Counted as cancelled, not failed or skipped
    assert (succeeded, partial, skipped, failed) == ([], [], [], [])
    assert cancelled_extractors == [(WAITING_DISPLAY, "Extraction cancelled")]
    # The following extractor did not start, nothing was ingested
    assert following.extracted == 0
    assert waiting.ingested == 0
    # The log box names the extractor that was cancelled
    assert (
        f"❌ Extraction cancelled for {WAITING_DISPLAY} - its output is not reused or ingested"
    ) in log
    assert "❌ Extract & Ingest cancelled during extraction phase" in log


def test_a_cancelled_extraction_leaves_a_cancelled_manifest_and_process_log_row(
    case_context, tmp_path, qtbot, evidence_logger
):
    output_dir = tmp_path / "waiting"
    waiting = _Extractor(WAITING, WAITING_DISPLAY, output_dir, wait_in="extract")
    worker, _log, finished = make_worker(case_context, tmp_path, [waiting], evidence_logger)

    assert cancel_while_running(qtbot, worker, waiting, finished)

    # The extractor wrote "ok": the batch knows it was cancelled
    manifest = manifest_of(output_dir)
    assert manifest["status"] == "cancelled"
    assert manifest["status_written_by_extractor"] == "ok"
    assert manifest["notes"] == [
        "The run was cancelled while this extraction ran (status written by the extractor: 'ok')"
    ]
    row = process_log_row(case_context, WAITING)
    assert (row["status"], row["exit_code"]) == ("cancelled", 1)
    assert row["finished_at_utc"]
    # The evidence log says that the manifest was rewritten
    assert any(
        "The manifest of the cancelled run now says 'cancelled' "
        "(status written by the extractor: 'ok')" in line
        for line in evidence_log_lines(evidence_logger)
    )


@pytest.mark.parametrize("on_cancel", ["no manifest", "raise"])
def test_an_extraction_without_manifest_gets_one_that_says_cancelled(
    case_context, tmp_path, qtbot, on_cancel
):
    """Also an extraction that returns False or raises after the cancel is cancelled, not failed.

    Without an evidence logger: the process_log row is written by the worker itself.
    """
    output_dir = tmp_path / "waiting"
    waiting = _Extractor(WAITING, WAITING_DISPLAY, output_dir, wait_in="extract", on_cancel=on_cancel)
    worker, _log, finished = make_worker(case_context, tmp_path, [waiting])

    assert cancel_while_running(qtbot, worker, waiting, finished)

    *_lists, failed, _cancelled, cancelled_extractors = finished[0]
    assert failed == []
    assert cancelled_extractors == [(WAITING_DISPLAY, "Extraction cancelled")]
    manifest = manifest_of(output_dir)
    assert (manifest["status"], manifest["extractor"]) == ("cancelled", WAITING)
    error_notes = (
        ["The extractor ended with an error after the cancel: source closed"]
        if on_cancel == "raise" else []
    )
    assert manifest["notes"] == ["The run was cancelled while this extraction ran", *error_notes]
    row = process_log_row(case_context, WAITING)
    assert (row["status"], row["exit_code"]) == ("cancelled", 1)
    assert row["stderr"] == ("source closed" if on_cancel == "raise" else None)


def test_an_error_after_the_cancel_is_recorded_with_the_cancel(
    case_context, tmp_path, qtbot, evidence_logger, caplog
):
    """F1: the error an extraction ends with after the cancel is not lost."""
    output_dir = tmp_path / "waiting"
    waiting = _Extractor(WAITING, WAITING_DISPLAY, output_dir, wait_in="extract", on_cancel="raise")
    worker, log, finished = make_worker(case_context, tmp_path, [waiting], evidence_logger)

    with caplog.at_level(logging.WARNING, logger="surfsifter.app.services.workers"):
        assert cancel_while_running(qtbot, worker, waiting, finished)

    *_lists, failed, _cancelled, cancelled_extractors = finished[0]
    # Still cancelled, not failed
    assert failed == []
    assert cancelled_extractors == [(WAITING_DISPLAY, "Extraction cancelled")]
    # Log box
    assert (
        f"❌ Extraction cancelled for {WAITING_DISPLAY} - it ended with an error after the cancel: "
        "source closed; its output is not reused or ingested"
    ) in log
    # Evidence log
    assert any(
        f" WARNING [evidence.{case_context.evidence_id}.{WAITING}] "
        "Extraction ended with an error after the cancel: source closed" in line
        for line in evidence_log_lines(evidence_logger)
    )
    # The extractor left no manifest.json: the evidence log says where the
    # new one went and that the error is in its notes
    prefix = f" INFO  [evidence.{case_context.evidence_id}.{WAITING}] "
    lines = evidence_log_lines(evidence_logger)
    assert any(
        prefix + "The cancelled run left no manifest.json; a manifest.json that says "
        "'cancelled' was written to the output folder" in line
        for line in lines
    )
    assert any(
        prefix + "The error was added to the notes of the manifest of the cancelled run" in line
        for line in lines
    )
    # process_log row and manifest
    row = process_log_row(case_context, WAITING)
    assert (row["status"], row["stderr"]) == ("cancelled", "source closed")
    assert "The extractor ended with an error after the cancel: source closed" in manifest_of(output_dir)["notes"]
    # processing.log, with the traceback as exc_info, not in the message
    records = [
        record for record in caplog.records
        if record.getMessage() == f"Extraction of {WAITING} ended with an error after the cancel: source closed"
    ]
    assert len(records) == 1
    assert records[0].exc_info is not None
    assert records[0].levelno == logging.WARNING


def test_an_output_that_cannot_be_marked_is_said_to_be_usable_by_a_later_run(
    case_context, tmp_path, qtbot, evidence_logger, monkeypatch
):
    """F4: when the manifest cannot be made to say cancelled, no text claims that it does."""
    import extractors._shared.output_reuse as output_reuse

    def fail(*args, **kwargs):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(output_reuse, "mark_run_cancelled", fail)
    output_dir = tmp_path / "waiting"
    waiting = _Extractor(WAITING, WAITING_DISPLAY, output_dir, wait_in="extract")
    worker, log, finished = make_worker(case_context, tmp_path, [waiting], evidence_logger)

    assert cancel_while_running(qtbot, worker, waiting, finished)

    unmarked = (
        "its output could not be marked as cancelled and may be reused or ingested "
        "by a later run as if it were complete"
    )
    *_lists, cancelled_extractors = finished[0]
    assert cancelled_extractors == [(WAITING_DISPLAY, f"Extraction cancelled; {unmarked}")]
    assert f"❌ Extraction cancelled for {WAITING_DISPLAY} - {unmarked}" in log
    assert not any("its output is not reused or ingested" in line for line in log)
    said = (
        "The output of the cancelled run could not be marked as cancelled ([Errno 13] Permission "
        "denied): it may be reused or ingested by a later run as if it were complete"
    )
    assert f"[{WAITING}] ⚠️ {said}" in log
    assert any(
        f" ERROR [evidence.{case_context.evidence_id}.{WAITING}] {said}" in line
        for line in evidence_log_lines(evidence_logger)
    )
    # The output folder is kept, and the process_log row still says cancelled
    assert (output_dir / "part_1.bin").exists()
    assert manifest_of(output_dir)["status"] == "ok"
    assert process_log_row(case_context, WAITING)["status"] == "cancelled"


def test_a_statistics_run_left_running_is_finished_as_cancelled(
    case_context, tmp_path, qtbot, collector
):
    output_dir = tmp_path / "waiting"
    waiting = _Extractor(WAITING, WAITING_DISPLAY, output_dir, wait_in="extract")
    real = waiting.run_extraction

    def run_extraction(evidence_fs, output_dir, config, callbacks):
        collector.start_run(case_context.evidence_id, case_context.evidence_label, WAITING, "run-x")
        return real(evidence_fs, output_dir, config, callbacks)

    waiting.run_extraction = run_extraction
    worker, _log, finished = make_worker(case_context, tmp_path, [waiting])

    assert cancel_while_running(qtbot, worker, waiting, finished)

    assert collector.get_stats(case_context.evidence_id, WAITING).status == "cancelled"


def test_a_statistics_run_the_extractor_finished_itself_is_recorded_as_cancelled(
    case_context, tmp_path, qtbot, collector
):
    """F2: an extractor that did not see the cancel and finished its statistics run with success."""
    output_dir = tmp_path / "waiting"
    waiting = _Extractor(WAITING, WAITING_DISPLAY, output_dir, wait_in="extract")
    real = waiting.run_extraction

    def run_extraction(evidence_fs, output_dir, config, callbacks):
        collector.start_run(case_context.evidence_id, case_context.evidence_label, WAITING, "run-x")
        result = real(evidence_fs, output_dir, config, callbacks)
        collector.finish_run(case_context.evidence_id, WAITING, "success")
        return result

    waiting.run_extraction = run_extraction
    worker, _log, finished = make_worker(case_context, tmp_path, [waiting])

    assert cancel_while_running(qtbot, worker, waiting, finished)

    stats = collector.get_stats(case_context.evidence_id, WAITING)
    assert (stats.status, stats.extraction_status) == ("cancelled", "cancelled")
    assert manifest_of(output_dir)["status"] == "cancelled"


def test_a_skipped_extraction_returns_an_extraction_outcome(case_context, tmp_path):
    """D9: also the skipped path returns an _ExtractionOutcome."""
    extractor = _Extractor(WAITING, WAITING_DISPLAY, tmp_path / "waiting")
    extractor.can_run_extraction = lambda evidence_fs: (False, "nothing to do")
    worker, _log, _finished = make_worker(case_context, tmp_path, [extractor])

    outcome = worker._run_single_extraction(extractor, "slug", "run-1")

    assert tuple(outcome) == (None, "nothing to do")
    assert outcome.cancelled is False


def test_a_cancel_before_the_next_extractor_starts_still_works(case_context, tmp_path, qtbot):
    """A cancel between two extractors: the following ones do not start, as before."""
    first = _Extractor(WAITING, WAITING_DISPLAY, tmp_path / "first")
    following = _Extractor(NEXT, NEXT_DISPLAY, tmp_path / "next")
    worker, log, finished = make_worker(case_context, tmp_path, [first, following])
    worker.extractor_finished.connect(lambda *args: worker.cancel())

    worker.run()

    succeeded, partial, skipped, failed, cancelled, cancelled_extractors = finished[0]
    assert cancelled is True
    assert cancelled_extractors == []
    assert (first.extracted, following.extracted) == (1, 0)
    # Extractions that finished before Cancel are not ingested
    assert first.ingested == 0
    assert "❌ Extract & Ingest cancelled during extraction phase" in log


def test_a_cancel_while_the_run_is_prepared_does_not_start_the_extractor(case_context, tmp_path, qtbot):
    """The cancel comes after the check before the extractor and before its callbacks are kept."""
    extractor = _Extractor(WAITING, WAITING_DISPLAY, tmp_path / "waiting")
    worker, log, finished = make_worker(case_context, tmp_path, [extractor])
    real = worker._make_callbacks

    def make_callbacks(extractor_name):
        worker.cancel()
        return real(extractor_name)

    worker._make_callbacks = make_callbacks

    worker.run()

    *_lists, cancelled, cancelled_extractors = finished[0]
    assert extractor.extracted == 0
    assert cancelled is True
    assert cancelled_extractors == [(WAITING_DISPLAY, "Extraction cancelled")]
    assert f"❌ Extraction cancelled for {WAITING_DISPLAY} - it was not started" in log
    assert process_log_row(case_context, WAITING)["status"] == "cancelled"


# --- an ingestion that is running -------------------------------------------


def test_cancel_reaches_the_ingestion_that_runs(case_context, tmp_path, qtbot, evidence_logger):
    waiting = _Extractor(WAITING, WAITING_DISPLAY, tmp_path / "waiting", wait_in="ingest")
    following = _Extractor(NEXT, NEXT_DISPLAY, tmp_path / "next")
    worker, log, finished = make_worker(case_context, tmp_path, [waiting, following], evidence_logger)

    ended = cancel_while_running(qtbot, worker, waiting, finished)

    assert ended, "the batch did not end after Cancel: the ingestion was not told"
    succeeded, partial, skipped, failed, cancelled, cancelled_extractors = finished[0]
    assert cancelled is True
    assert (succeeded, partial, skipped, failed) == ([], [], [], [])
    assert cancelled_extractors == [
        (WAITING_DISPLAY, "Ingestion cancelled; the database was not changed")
    ]
    # Both were extracted before; the following one is not ingested
    assert (following.extracted, following.ingested) == (1, 0)
    assert (
        f"❌ Ingestion cancelled for {WAITING_DISPLAY} - the database was not changed, "
        "the rows of an earlier ingestion stay"
    ) in log
    # Rolled back by the ingestion frame (#155)
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        assert conn.execute("SELECT COUNT(*) FROM urls").fetchone()[0] == 0
    finally:
        conn.close()
    assert process_log_row(case_context, f"{WAITING}:ingest")["status"] == "cancelled"


# --- the case-wide run ------------------------------------------------------


def test_cancel_reaches_the_extraction_in_the_case_wide_run(case_context, tmp_path, qtbot, monkeypatch):
    import extractors

    waiting = _Extractor(WAITING, WAITING_DISPLAY, tmp_path / "waiting", wait_in="extract")
    following = _Extractor(NEXT, NEXT_DISPLAY, tmp_path / "next")
    by_name = {WAITING: waiting, NEXT: following}
    monkeypatch.setattr(
        extractors, "ExtractorRegistry", lambda: SimpleNamespace(get=by_name.get)
    )
    asked: list[int] = []
    second_evidence = case_context.evidence_id + 1000

    def get_evidence(evidence_id):
        asked.append(evidence_id)
        return {"id": evidence_id, "label": case_context.evidence_label, "source_path": ""}

    worker = CaseWideExtractAndIngestWorker(
        evidence_ids=[case_context.evidence_id, second_evidence],
        extractor_names=[WAITING, NEXT],
        extractor_configs=None,
        case_data=SimpleNamespace(get_evidence=get_evidence),
        case_path=tmp_path,
        db_manager=case_context.manager,
    )
    finished: list[dict] = []
    worker.batch_finished.connect(finished.append)

    ended = cancel_while_running(qtbot, worker, waiting, finished)

    assert ended, "the case-wide run did not end after Cancel: the extraction was not told"
    results = finished[0]
    assert results["run_cancelled"] is True
    assert results["skipped"] == [] and results["failed"] == []
    assert [entry["evidence_id"] for entry in results["cancelled"]] == [case_context.evidence_id]
    assert results["cancelled"][0]["cancelled"] == [(WAITING_DISPLAY, "Extraction cancelled")]
    # Neither the following extractor nor the following evidence started
    assert following.extracted == 0
    assert asked == [case_context.evidence_id]


def test_a_case_wide_cancel_before_the_sub_worker_is_set_reaches_it(case_context, tmp_path, qtbot, monkeypatch):
    """The cancel comes while the evidence is prepared: no extractor of it starts."""
    import extractors

    extractor = _Extractor(WAITING, WAITING_DISPLAY, tmp_path / "waiting")
    monkeypatch.setattr(
        extractors, "ExtractorRegistry", lambda: SimpleNamespace(get={WAITING: extractor}.get)
    )
    worker = CaseWideExtractAndIngestWorker(
        evidence_ids=[case_context.evidence_id],
        extractor_names=[WAITING],
        extractor_configs=None,
        case_data=None,
        case_path=tmp_path,
        db_manager=case_context.manager,
    )

    def get_evidence(evidence_id):
        worker.cancel()  # after the check at the top of the loop
        return {"id": evidence_id, "label": case_context.evidence_label, "source_path": ""}

    worker.case_data = SimpleNamespace(get_evidence=get_evidence)
    finished: list[dict] = []
    worker.batch_finished.connect(finished.append)

    worker.run()

    assert extractor.extracted == 0
    assert finished[0]["run_cancelled"] is True
    assert [entry["evidence_id"] for entry in finished[0]["cancelled"]] == [case_context.evidence_id]
