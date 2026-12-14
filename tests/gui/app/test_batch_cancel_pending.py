"""After Cancel, Run All and the case-wide run show that the cancel is on its way (issue #177).

The progress dialog stays open until the worker has ended, also when the
user closes its window; its button says ``Cancelling...`` and cannot be
pressed again. **Run All** is run here with
an extractor that runs until ``callbacks.is_cancelled()`` is true, so the
dialog, the log box and the summary are those of a real cancel.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtGui import QCloseEvent
from PySide6.QtWidgets import QApplication, QMessageBox, QProgressDialog, QPushButton

import app.common.progress_cancel as progress_cancel
from app.common.gui_text import plain_text
from app.common.progress_cancel import (
    CANCELLING_BUTTON_TEXT,
    keep_open_after_cancel,
    show_cancel_pending,
)
from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.extraction import ExtractionTab
from core.audit_logging import AuditLogger
from core.evidence_fs import PyEwfTskFS
from extractors.base import BaseExtractor, ExtractorMetadata

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10_000
GIVE_UP_S = 30
EWF_PATHS = [Path("/evidence/image.E01")]
NAME = "cancel_pending_extractor"
DISPLAY = "Waiting Extractor"


def cancel_button(dialog: QProgressDialog) -> QPushButton:
    button = dialog.findChild(QPushButton)
    assert button is not None
    return button


# --- the dialog -------------------------------------------------------------


def test_cancel_leaves_the_dialog_open_and_says_cancelling(qtbot):
    dialog = QProgressDialog("Working...", "Cancel All", 0, 4)
    qtbot.addWidget(dialog)
    dialog.setMinimumDuration(0)
    keep_open_after_cancel(dialog)
    requests: list[bool] = []
    dialog.canceled.connect(lambda: (requests.append(True), show_cancel_pending(dialog, "Cancelling <b>X</b>")))
    dialog.show()
    qtbot.waitUntil(dialog.isVisible, timeout=TIMEOUT_MS)

    cancel_button(dialog).click()

    assert requests == [True]
    assert dialog.isVisible()
    assert cancel_button(dialog).text() == CANCELLING_BUTTON_TEXT
    assert not cancel_button(dialog).isEnabled()
    # Shown as plain text (AGENTS.md, GUI Text)
    assert dialog.labelText() == plain_text("Cancelling <b>X</b>")
    # A value at the maximum does not close it: the caller does
    dialog.setValue(4)
    assert dialog.isVisible()


class _CloseByTheUser(QCloseEvent):
    """
    A close event as the window system sends it when the user closes the
    window (title bar button, Alt+F4): spontaneous.

    Qt offers no way to send a spontaneous event from a test (``QWindow.close()``
    and ``QWidget.close()`` send one that is not), so the flag is answered here;
    Qt hands this Python object to the event filter as it is.
    """

    def spontaneous(self) -> bool:  # noqa: D102
        return True


def _dialog_with_cancel_pending(qtbot) -> tuple[QProgressDialog, list[bool]]:
    dialog = QProgressDialog("Working...", "Cancel All", 0, 4)
    qtbot.addWidget(dialog)
    dialog.setMinimumDuration(0)
    keep_open_after_cancel(dialog)
    requests: list[bool] = []
    dialog.canceled.connect(lambda: (requests.append(True), show_cancel_pending(dialog, "Cancelling X")))
    dialog.show()
    qtbot.waitUntil(dialog.isVisible, timeout=TIMEOUT_MS)
    return dialog, requests


def test_closing_the_window_asks_for_the_cancel_and_leaves_the_dialog_open(qtbot):
    dialog, requests = _dialog_with_cancel_pending(qtbot)

    event = _CloseByTheUser()
    QApplication.sendEvent(dialog, event)

    assert not event.isAccepted()
    assert requests == [True]
    assert dialog.isVisible()
    assert cancel_button(dialog).text() == CANCELLING_BUTTON_TEXT
    assert not cancel_button(dialog).isEnabled()
    assert dialog.labelText() == "Cancelling X"


def test_the_callers_close_still_closes_the_dialog(qtbot):
    dialog, _requests = _dialog_with_cancel_pending(qtbot)

    dialog.close()

    assert not dialog.isVisible()


def test_a_connection_that_cannot_be_removed_is_logged_and_the_dialog_hides_as_before(
    qtbot, monkeypatch, caplog
):
    monkeypatch.setattr(
        progress_cancel, "QObject", SimpleNamespace(disconnect=lambda *args: False)
    )
    dialog = QProgressDialog("Working...", "Cancel All", 0, 4)
    qtbot.addWidget(dialog)
    dialog.setWindowTitle("Run All")
    dialog.setMinimumDuration(0)

    with caplog.at_level(logging.WARNING, logger="surfsifter.app.common.progress_cancel"):
        keep_open_after_cancel(dialog)

    assert [record.getMessage() for record in caplog.records] == [
        "Could not remove the connection of canceled() to cancel() of the progress "
        "dialog 'Run All': it hides on Cancel"
    ]
    dialog.show()
    qtbot.waitUntil(dialog.isVisible, timeout=TIMEOUT_MS)
    cancel_button(dialog).click()
    assert not dialog.isVisible()


# --- Run All ----------------------------------------------------------------


class _WaitingExtractor(BaseExtractor):
    """Its extraction runs until it is cancelled (or released by the test)."""

    ingestion_tables = ("urls",)

    def __init__(self, output_dir: Path) -> None:
        self._output_dir = output_dir
        self.started = threading.Event()
        self.release = threading.Event()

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
        self.started.set()
        deadline = time.monotonic() + GIVE_UP_S
        while not callbacks.is_cancelled() and not self.release.is_set() and time.monotonic() < deadline:
            self.release.wait(0.01)
        (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": []}))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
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
    """The message boxes shown with exec()."""
    boxes: list[dict] = []

    def record(box):
        boxes.append({
            "text": box.text(),
            "informative": box.informativeText(),
            "details": box.detailedText(),
        })
        return 0

    monkeypatch.setattr(QMessageBox, "exec", record)
    return boxes


def test_cancel_all_shows_cancelling_until_the_worker_has_ended(tab, shown, qtbot, tmp_path):
    extractor = _WaitingExtractor(tmp_path / "output")
    log: list[str] = []
    tab.log_message.connect(lambda _evidence_id, message: log.append(message))

    tab._run_all([extractor], "overwrite")
    worker = tab._run_all_worker
    dialog = tab._run_all_progress
    try:
        assert extractor.started.wait(TIMEOUT_MS / 1000)
        qtbot.waitUntil(
            lambda: dialog.isVisible() and f"Extracting {DISPLAY}..." in dialog.labelText(),
            timeout=TIMEOUT_MS,
        )

        cancel_button(dialog).click()

        # The click does not process events: the end of the worker has not
        # been handled yet
        assert tab._run_all_worker is worker
        assert dialog.isVisible()
        assert cancel_button(dialog).text() == "Cancelling..."
        assert not cancel_button(dialog).isEnabled()
        assert dialog.labelText() == f"Cancelling Run All...\nWaiting for {DISPLAY} to stop."
        qtbot.waitUntil(lambda: tab._run_all_worker is None, timeout=TIMEOUT_MS)
    finally:
        extractor.release.set()
        # The tab waited for it and deleted it once it ended
        if tab._run_all_worker is worker:
            worker.wait()

    assert not dialog.isVisible()
    assert len(shown) == 1
    assert shown[0]["text"] == "Run All was cancelled."
    assert shown[0]["informative"] == "Succeeded: 0 | Skipped: 0 | Failed: 0 | Cancelled: 1"
    assert shown[0]["details"] == f"⏹️ Cancelled (1):\n   • {DISPLAY}: Extraction cancelled"
    assert f"❌ Extraction cancelled for {DISPLAY} - its output is not reused or ingested" in log


# --- the case-wide run ------------------------------------------------------


class _FakeCaseWideWorker:
    def __init__(self) -> None:
        self.cancels = 0

    def cancel(self) -> None:
        self.cancels += 1


def test_case_wide_cancel_shows_cancelling_and_keeps_the_label(qtbot):
    from app.main import MainWindow

    dialog = QProgressDialog("Initializing...", "Cancel", 0, 4)
    qtbot.addWidget(dialog)
    keep_open_after_cancel(dialog)
    window = SimpleNamespace(
        _case_wide_worker=_FakeCaseWideWorker(),
        _case_wide_progress=dialog,
        _case_wide_cancel_requested=False,
    )
    dialog.canceled.connect(lambda: MainWindow._on_case_wide_cancelled(window))
    dialog.show()
    qtbot.waitUntil(dialog.isVisible, timeout=TIMEOUT_MS)

    cancel_button(dialog).click()

    assert window._case_wide_worker.cancels == 1
    assert dialog.isVisible()
    assert cancel_button(dialog).text() == "Cancelling..."
    assert not cancel_button(dialog).isEnabled()
    waiting = "Cancelling case-wide processing...\nWaiting for the run to stop."
    assert dialog.labelText() == waiting
    # A progress report of the worker after the cancel keeps the label
    MainWindow._on_case_wide_progress(window, 3, 4, "❌ EVID: Extract File List")
    assert dialog.value() == 3
    assert dialog.labelText() == waiting
