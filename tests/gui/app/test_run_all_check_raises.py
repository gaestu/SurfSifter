"""A check that raises does not leave a dialog open or a click without a message (issue #220).

**Run All** lists an extractor whose check raised as failed and shows its
summary. When the worker ends without ``batch_finished`` (an error that
ended its ``run()``), the dialog closes and a box says that the run ended on
an error; the same holds for the dialog of the case-wide run. **Ingest
Results** and **Run Extraction** answer a check that raises with their
"cannot run" box, with the error as the reason, and start nothing.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtWidgets import QMessageBox, QProgressDialog

from app.common.gui_text import plain_text
from app.common.progress_cancel import keep_open_after_cancel
from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.extraction import ExtractionTab
from app.services.workers import ExtractAndIngestWorker
from core.audit_logging import AuditLogger
from core.evidence_fs import PyEwfTskFS
from extractors.base import BaseExtractor, ExtractorMetadata

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10_000
EWF_PATHS = [Path("/evidence/image.E01")]
# A text from an evidence can hold markup
ERROR = "no <b>manifest</b>"
CHECK_FAILED = "The check whether it can run failed: ValueError: no <b>manifest</b>"


class _Extractor(BaseExtractor):
    """Writes a manifest that says ``ok``; its check raises if told to."""

    ingestion_tables = ("urls",)

    def __init__(self, name: str, output_dir: Path, raise_in: str | None = None) -> None:
        self._name = name
        self._output_dir = output_dir
        self._raise_in = raise_in
        self.extracted = 0
        self.ingested = 0

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=self._name, display_name=self._name.upper(), description="", category="browser",
            requires_tools=[], can_extract=True, can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs):
        if self._raise_in == "extraction":
            raise ValueError(ERROR)
        return True, ""

    def can_run_ingestion(self, output_dir):
        if self._raise_in == "ingestion":
            raise ValueError(ERROR)
        return True, ""

    def get_config_widget(self, parent):
        return None

    def get_output_dir(self, case_root, evidence_label, config=None):
        return self._output_dir

    def has_existing_output(self, output_dir):
        return (output_dir / "manifest.json").exists()

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        self.extracted += 1
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": []}))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        self.ingested += 1
        return {"urls": 0}


@pytest.fixture
def tab(qtbot, case_context, monkeypatch):
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)
    discard_case_stats_cache(case_context.case_db_path)
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    audit = AuditLogger()
    audit.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    fs = object.__new__(PyEwfTskFS)
    fs.ewf_paths = list(EWF_PATHS)

    tab = ExtractionTab(case_context.evidence_id, data)
    qtbot.addWidget(tab)
    tab.set_current_case(
        case=SimpleNamespace(
            workspace_dir=str(case_context.case_dir), database_path=str(case_context.case_db_path)
        ),
        evidence={
            "id": case_context.evidence_id,
            "label": case_context.evidence_label,
            "source_path": str(EWF_PATHS[0]),
        },
        evidence_fs=fs,
        db_manager=case_context.manager,
        audit_logger=audit,
    )
    yield tab
    tab.shutdown()
    audit.close()
    data.close()
    case_context.manager.close_all()
    discard_case_stats_cache(case_context.case_db_path)


@pytest.fixture
def shown(monkeypatch):
    """The message boxes shown, with exec() and with the static functions."""
    boxes: list[dict] = []

    def record(box):
        boxes.append({
            "title": box.windowTitle(),
            "icon": box.icon(),
            "text": box.text(),
            "informative": box.informativeText(),
            "details": box.detailedText(),
        })
        return 0

    def static(kind):
        def show(parent, title, text, *args, **kwargs):  # noqa: ARG001
            boxes.append({"kind": kind, "title": title, "text": text})
            return QMessageBox.Ok
        return staticmethod(show)

    monkeypatch.setattr(QMessageBox, "exec", record)
    for kind in ("warning", "critical", "information"):
        monkeypatch.setattr(QMessageBox, kind, static(kind))
    return boxes


def process_log_rows(case_context) -> int:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        return conn.execute("SELECT COUNT(*) FROM process_log").fetchone()[0]
    finally:
        conn.close()


def process_log_statuses_after(case_context, rows_before: int) -> list[tuple]:
    """Task, status and exit code of the rows written after the first ``rows_before``."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        return [tuple(row) for row in conn.execute(
            "SELECT task, status, exit_code FROM process_log ORDER BY id LIMIT -1 OFFSET ?", (rows_before,)
        )]
    finally:
        conn.close()


# --- Run All ---------------------------------------------------------------


@pytest.mark.parametrize("phase", ["extraction", "ingestion"])
def test_run_all_lists_the_extractor_whose_check_raised_as_failed(tab, shown, qtbot, tmp_path, phase):
    bad = _Extractor("bad", tmp_path / "bad", phase)
    good = _Extractor("good", tmp_path / "good")

    tab._run_all([bad, good], "overwrite")
    dialog = tab._run_all_progress
    qtbot.waitUntil(lambda: tab._run_all_worker is None, timeout=TIMEOUT_MS)

    assert not dialog.isVisible()
    assert good.extracted == 1 and good.ingested == 1
    assert len(shown) == 1
    assert shown[0]["text"] == "Run All completed with some failures."
    assert f"• BAD: {phase.capitalize()} failed: {CHECK_FAILED}" in shown[0]["details"]


def test_run_all_closes_its_dialog_when_the_worker_ends_without_batch_finished(
    tab, shown, qtbot, tmp_path, monkeypatch
):
    def broken(self):
        raise RuntimeError(ERROR)

    monkeypatch.setattr(ExtractAndIngestWorker, "_run_batch", broken)
    log: list[str] = []
    tab.log_message.connect(lambda _evidence_id, message: log.append(message))

    tab._run_all([_Extractor("good", tmp_path / "good")], "overwrite")
    worker = tab._run_all_worker
    dialog = tab._run_all_progress
    qtbot.waitUntil(lambda: tab._run_all_worker is None, timeout=TIMEOUT_MS)

    # The tab waited for the thread and deleted the worker (deleteLater)
    assert not dialog.isVisible()
    # The statistics scope of the run is closed
    assert all(scope_worker is not worker for scope_worker, _ in tab._stats_write_scopes)
    assert shown == [{
        "title": "Run All",
        "icon": QMessageBox.Critical,
        "text": "Run All ended on an error.",
        "informative": (
            "RuntimeError: no <b>manifest</b>\n\nThe extractors that ended before keep their "
            "results. The run log and the evidence log have the details."
        ),
        "details": "",
    }]
    assert "❌ Extract & Ingest ended on an error: RuntimeError: no <b>manifest</b>" in log


# --- Ingest Results and Run Extraction -------------------------------------


def test_ingest_results_shows_the_error_of_a_check_and_changes_nothing(
    tab, shown, case_context, tmp_path
):
    extractor = _Extractor("bad", tmp_path / "bad", "ingestion")
    rows_before = process_log_rows(case_context)

    tab._run_ingestion(extractor)

    assert shown == [{
        "kind": "warning",
        "title": "Cannot Run Ingestion",
        "text": plain_text(f"BAD cannot ingest:\n\n{CHECK_FAILED}"),
    }]
    assert extractor.ingested == 0
    assert tab._active_workers == {}
    # Only the row of the check that failed, an error (issue #168)
    assert process_log_statuses_after(case_context, rows_before) == [("extract:bad:ingest", "error", 1)]


def test_run_extraction_shows_the_error_of_a_check(tab, shown, case_context, tmp_path):
    extractor = _Extractor("bad", tmp_path / "bad", "extraction")
    rows_before = process_log_rows(case_context)

    tab._run_extraction(extractor)

    assert shown == [{
        "kind": "warning",
        "title": "Cannot Run Extraction",
        "text": plain_text(f"BAD cannot run:\n\n{CHECK_FAILED}"),
    }]
    assert extractor.extracted == 0
    assert tab._active_workers == {}
    # Only the row of the check that failed, an error (issue #168)
    assert process_log_statuses_after(case_context, rows_before) == [("extract:bad", "error", 1)]


@pytest.mark.parametrize("phase", ["extraction", "ingestion"])
def test_a_refused_single_run_has_a_skipped_row_with_its_reason(tab, shown, case_context, tmp_path, phase):
    """A check that says no is not an error: ``skipped``, exit code empty (issue #168)."""
    extractor = _Extractor("bad", tmp_path / "bad")
    refused = "No <b>files</b>\nin the file list"
    if phase == "extraction":
        extractor.can_run_extraction = lambda evidence_fs: (False, refused)  # noqa: ARG005
    else:
        extractor.can_run_ingestion = lambda output_dir: (False, refused)  # noqa: ARG005
    rows_before = process_log_rows(case_context)

    if phase == "extraction":
        tab._run_extraction(extractor)
    else:
        tab._run_ingestion(extractor)

    assert len(shown) == 1
    task = "extract:bad" if phase == "extraction" else "extract:bad:ingest"
    assert process_log_statuses_after(case_context, rows_before) == [(task, "skipped", None)]
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        stderr = conn.execute("SELECT stderr FROM process_log ORDER BY id DESC LIMIT 1").fetchone()[0]
    finally:
        conn.close()
    assert stderr == refused


# --- the case-wide run -----------------------------------------------------


class _Scope:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


def test_case_wide_dialog_closes_when_the_worker_ends_without_batch_finished(qtbot, shown):
    from app.main import MainWindow

    dialog = QProgressDialog("Initializing...", "Cancel", 0, 4)
    qtbot.addWidget(dialog)
    keep_open_after_cancel(dialog)
    dialog.show()
    qtbot.waitUntil(dialog.isVisible, timeout=TIMEOUT_MS)
    scope = _Scope()
    refreshed: list[bool] = []
    worker = object()
    window = SimpleNamespace(
        _case_wide_worker=worker,
        _case_wide_progress=dialog,
        _case_wide_stats_scopes=[scope],
        sender=lambda: worker,
    )
    window._close_case_wide_stats_scopes = lambda: MainWindow._close_case_wide_stats_scopes(window)
    window._refresh_after_case_wide = lambda: refreshed.append(True)

    MainWindow._on_case_wide_error(window, "RuntimeError: no <b>manifest</b>")
    MainWindow._on_case_wide_thread_ended(window)

    assert not dialog.isVisible()
    assert window._case_wide_worker is None and window._case_wide_progress is None
    assert scope.closed
    assert refreshed == [True]
    assert shown == [{
        "kind": "critical",
        "title": "Case-Wide Extract & Ingest",
        "text": plain_text(
            "Case-wide processing ended on an error.\n\n"
            "RuntimeError: no <b>manifest</b>\n\n"
            "The evidences processed before keep their results. "
            "The application log and the evidence logs have the details."
        ),
    }]


def test_case_wide_end_of_the_thread_after_batch_finished_shows_nothing(qtbot, shown):  # noqa: ARG001
    from app.main import MainWindow

    window = SimpleNamespace(_case_wide_worker=None, sender=lambda: None)

    MainWindow._on_case_wide_thread_ended(window)

    assert shown == []


def test_case_wide_end_of_the_thread_of_an_earlier_run_shows_nothing(qtbot, shown):  # noqa: ARG001
    from app.main import MainWindow

    dialog = QProgressDialog("Initializing...", "Cancel", 0, 4)
    qtbot.addWidget(dialog)
    current = object()
    window = SimpleNamespace(
        _case_wide_worker=current, _case_wide_progress=dialog, sender=lambda: object()
    )

    MainWindow._on_case_wide_thread_ended(window)

    assert shown == []
    assert window._case_wide_worker is current and window._case_wide_progress is dialog
