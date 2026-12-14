"""Opening a case while the "Opening Case" progress dialog is shown (issue #84).

``QProgressDialog.setValue()`` processes events when the dialog is
window-modal and shown. The load result, an error or a Cancel can therefore
be delivered inside the progress handler. The result and error handlers must
not do their work there (the whole case UI was built inside ``setValue()``),
and a load that was cancelled must not open the case afterwards.

Most tests start no thread: the dialog is shown, and the result, error or
Cancel is delivered inside ``setValue()`` by a zero timer. One test repeats
the reproduction of the issue with the real task and a delayed progress
signal.
"""
from __future__ import annotations

import gc
import shutil
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import List

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, QThread, QThreadPool, QTimer
from PySide6.QtWidgets import QMessageBox, QProgressDialog

import app.main as main_module
from app.features.file_list import FileListTab
from app.features.images import ImagesTab
from app.features.urls.tab import UrlsTab
from app.services.workers import CaseLoadTask, CaseLoadTaskConfig
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000
CODE_ROOT = Path(__file__).resolve().parents[3]
EVIDENCE_COUNT = 2
# Main tabs with the case open: the Case tab and one per evidence
TABS_WITH_CASE = 1 + EVIDENCE_COUNT


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


@pytest.fixture
def env(qtbot, tmp_path, monkeypatch):
    """A shown MainWindow without a case, a fixture case, and call records."""
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)

    # Depth of QProgressDialog.setValue() calls made from Python
    inside = {"depth": 0}
    original_set_value = QProgressDialog.setValue

    def counting_set_value(self, value):
        inside["depth"] += 1
        try:
            return original_set_value(self, value)
        finally:
            inside["depth"] -= 1

    monkeypatch.setattr(QProgressDialog, "setValue", counting_set_value)

    # setValue() depth at every call of _apply_loaded_case
    applied: List[int] = []
    original_apply = main_module.MainWindow._apply_loaded_case

    def recording_apply(self, result):
        assert QThread.currentThread() is QCoreApplication.instance().thread()
        applied.append(inside["depth"])
        return original_apply(self, result)

    monkeypatch.setattr(main_module.MainWindow, "_apply_loaded_case", recording_apply)

    # (setValue() depth, text) of every "Failed to open case" box
    boxes: List[tuple] = []

    def critical(parent, title, text, *args, **kwargs):
        boxes.append((inside["depth"], text))
        return QMessageBox.Ok

    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    monkeypatch.setattr(QMessageBox, "critical", staticmethod(critical))
    for name in ("warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))

    base_dir = tmp_path / "base_dir"
    (base_dir / "config").mkdir(parents=True)
    for name in ("config.yml", "settings.defaults.json"):
        source = CODE_ROOT / "config" / name
        if source.exists():
            shutil.copy2(source, base_dir / "config" / name)

    case = build_url_fixture_case(
        tmp_path / "case", rows_per_evidence=20, evidence_count=EVIDENCE_COUNT, domain_count=3
    )
    window = main_module.MainWindow(base_dir)
    window.show()

    e = SimpleNamespace(
        window=window, case=case, inside=inside, applied=applied, boxes=boxes,
        qtbot=qtbot, monkeypatch=monkeypatch,
    )
    yield e

    window.close()
    QThreadPool.globalInstance().waitForDone(10000)
    QCoreApplication.processEvents()
    window.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


def _open_without_thread(env) -> SimpleNamespace:
    """Start a case load whose task never runs, and show the progress dialog.

    Returns the task, the dialog and the result the task would deliver. The
    test emits the signals of the task itself; in the GUI thread they reach
    the window at once.
    """
    window = env.window
    env.monkeypatch.setattr(main_module, "start_task", lambda task, *args: None)
    window._open_case(env.case.case_folder, env.case.case_db_path)
    task = window._case_load_task
    dialog = window._case_load_progress
    assert task is not None and dialog is not None

    # The dialog appears with the first progress after its minimum duration;
    # from then on setValue() processes events.
    env.qtbot.wait(dialog.minimumDuration() + 100)
    task.signals.progress.emit(50, "Loading case metadata...")
    assert dialog.isVisible()

    result, closed = _load_result(env)
    return SimpleNamespace(task=task, dialog=dialog, result=result, closed=closed)


def _load_result(env) -> tuple:
    """What a finished load delivers, and a record of its manager being closed."""
    result = CaseLoadTask(
        CaseLoadTaskConfig(case_path=env.case.case_folder, db_path=env.case.case_db_path)
    ).run_task()
    assert result.error is None

    closed: List[bool] = []
    original_close_all = result.db_manager.close_all

    def close_all():
        closed.append(True)
        original_close_all()

    result.db_manager.close_all = close_all
    return result, closed


def test_result_inside_set_value_is_applied_from_the_event_loop(env) -> None:
    window = env.window
    load = _open_without_thread(env)
    seen: List[int] = []

    def deliver():
        seen.append(env.inside["depth"])
        load.task.signals.result.emit(load.result)

    QTimer.singleShot(0, deliver)
    load.task.signals.progress.emit(90, "Finalizing...")

    # The result was delivered inside setValue() and did nothing there
    assert seen == [1]
    assert env.applied == []
    assert window._case_load_task is load.task

    env.qtbot.waitUntil(lambda: window.main_tabs.count() == TABS_WITH_CASE, timeout=TIMEOUT_MS)
    _settle()
    assert env.applied == [0]
    assert window._case_load_progress is None
    assert window._case_load_task is None
    assert not load.dialog.isVisible()
    assert window.db_manager is load.result.db_manager
    assert load.closed == []
    assert env.boxes == []


def test_error_inside_set_value_is_reported_from_the_event_loop(env) -> None:
    window = env.window
    load = _open_without_thread(env)
    seen: List[int] = []

    def deliver():
        seen.append(env.inside["depth"])
        load.task.signals.error.emit("disk error", "traceback text")

    QTimer.singleShot(0, deliver)
    load.task.signals.progress.emit(90, "Finalizing...")

    assert seen == [1]
    assert env.boxes == []

    env.qtbot.waitUntil(lambda: len(env.boxes) == 1, timeout=TIMEOUT_MS)
    _settle()
    assert env.boxes == [(0, "Failed to open case:\ndisk error")]
    assert window._case_load_progress is None
    assert window._case_load_task is None
    assert not load.dialog.isVisible()
    assert window.main_tabs.count() == 1
    assert env.applied == []
    load.result.db_manager.close_all()


def test_result_with_error_inside_set_value_is_reported_from_the_event_loop(env) -> None:
    window = env.window
    load = _open_without_thread(env)
    load.result.db_manager.close_all()
    load.result.db_manager = None
    load.result.error = "No case database found"

    QTimer.singleShot(0, lambda: load.task.signals.result.emit(load.result))
    load.task.signals.progress.emit(90, "Finalizing...")
    assert env.boxes == []

    env.qtbot.waitUntil(lambda: len(env.boxes) == 1, timeout=TIMEOUT_MS)
    _settle()
    assert env.boxes == [(0, "Failed to open case:\nNo case database found")]
    assert env.applied == []
    assert window.main_tabs.count() == 1


def test_cancel_inside_set_value_cancels_the_load(env) -> None:
    window = env.window
    load = _open_without_thread(env)
    seen: List[int] = []

    def cancel():
        seen.append(env.inside["depth"])
        load.dialog.canceled.emit()  # what a click on Cancel emits

    QTimer.singleShot(0, cancel)
    load.task.signals.progress.emit(90, "Finalizing...")

    assert seen == [1]
    assert load.task.is_cancelled()
    assert window._case_load_task is None
    assert window._case_load_progress is None
    assert not load.dialog.isVisible()

    # A progress signal and a result that were on their way are dropped
    load.task.signals.progress.emit(100, "Done")
    load.task.signals.result.emit(load.result)
    _settle()
    assert env.applied == []
    assert load.closed == [True]
    assert window.db_manager is None
    assert window.main_tabs.count() == 1
    assert env.boxes == []


def test_error_after_cancel_shows_no_message(env) -> None:
    window = env.window
    load = _open_without_thread(env)

    load.dialog.canceled.emit()
    assert window._case_load_task is None
    load.task.signals.error.emit("disk error", "traceback text")
    _settle()

    assert env.boxes == []
    assert env.applied == []
    load.result.db_manager.close_all()


def test_cancel_after_a_deferred_result_does_not_open_the_case(env) -> None:
    """Result first, Cancel second, both inside one setValue()."""
    window = env.window
    load = _open_without_thread(env)

    QTimer.singleShot(0, lambda: load.task.signals.result.emit(load.result))
    QTimer.singleShot(0, load.dialog.canceled.emit)
    load.task.signals.progress.emit(90, "Finalizing...")

    assert load.task.is_cancelled()
    assert window._case_load_task is None

    env.qtbot.waitUntil(lambda: load.closed == [True], timeout=TIMEOUT_MS)
    _settle()
    assert env.applied == []
    assert window.db_manager is None
    assert window.main_tabs.count() == 1
    assert env.boxes == []


def test_outcome_of_a_cancelled_load_is_not_taken_for_the_next_load(env) -> None:
    """Load A is cancelled, load B starts, then A still reports."""
    window = env.window
    first = _open_without_thread(env)
    first.dialog.canceled.emit()

    second = _open_without_thread(env)
    assert second.task is not first.task
    label = second.dialog.labelText()

    first.task.signals.progress.emit(100, "Progress of the cancelled load")
    first.task.signals.error.emit("error of the cancelled load", "traceback text")
    first.task.signals.result.emit(first.result)
    _settle()

    # B is still loading; nothing of A was shown or applied
    assert window._case_load_task is second.task
    assert window._case_load_progress is second.dialog
    assert second.dialog.isVisible()
    assert second.dialog.labelText() == label
    assert env.boxes == []
    assert env.applied == []
    assert first.closed == [True]

    second.task.signals.result.emit(second.result)
    env.qtbot.waitUntil(lambda: window.main_tabs.count() == TABS_WITH_CASE, timeout=TIMEOUT_MS)
    _settle()
    assert env.applied == [0]
    assert window.db_manager is second.result.db_manager
    assert second.closed == []
    assert env.boxes == []


def test_closing_the_window_ends_a_running_load(env) -> None:
    window = env.window
    load = _open_without_thread(env)

    window.close()
    assert load.task.is_cancelled()
    assert window._case_load_task is None

    load.task.signals.progress.emit(100, "Done")
    load.task.signals.result.emit(load.result)
    _settle()
    assert env.applied == []
    assert load.closed == [True]
    assert window.db_manager is None
    assert env.boxes == []


def test_progress_signal_inside_set_value_keeps_the_result_deferred(env) -> None:
    """A second progress signal inside the first must not end the deferral."""
    window = env.window
    load = _open_without_thread(env)

    QTimer.singleShot(0, lambda: load.task.signals.progress.emit(95, "Almost done"))
    QTimer.singleShot(0, lambda: load.task.signals.result.emit(load.result))
    load.task.signals.progress.emit(90, "Finalizing...")

    assert env.applied == []
    env.qtbot.waitUntil(lambda: window.main_tabs.count() == TABS_WITH_CASE, timeout=TIMEOUT_MS)
    _settle()
    assert env.applied == [0]


def test_slow_case_load_builds_the_case_outside_the_progress_handler(env) -> None:
    """The reproduction of the issue: the 50 % signal comes 0.3 s late."""
    window = env.window
    original_report = CaseLoadTask.report_progress

    def slow_report(self, percent, message):
        if percent == 50:
            time.sleep(0.3)
        original_report(self, percent, message)

    env.monkeypatch.setattr(CaseLoadTask, "report_progress", slow_report)

    window._open_case(env.case.case_folder, env.case.case_db_path)
    env.qtbot.waitUntil(lambda: window.main_tabs.count() == TABS_WITH_CASE, timeout=TIMEOUT_MS)
    _settle()

    assert env.applied == [0]
    assert window._case_load_progress is None
    assert window._case_load_task is None
    assert env.boxes == []


def test_cancelled_running_load_is_kept_until_its_result_is_dropped(env) -> None:
    """Cancel after the last cancel check of the real task.

    The window gives up the load at once, but the task still delivers its
    result with an open database manager. The task must stay referenced
    until it has finished: without a reference its signals object is deleted
    with it and the result never arrives to be closed.
    """
    from core.database import DatabaseManager

    window = env.window
    reached = threading.Event()
    release = threading.Event()
    original_report = CaseLoadTask.report_progress

    def held_report(self, percent, message):
        if percent == 100:
            reached.set()
            release.wait(10)
        original_report(self, percent, message)

    env.monkeypatch.setattr(CaseLoadTask, "report_progress", held_report)

    closed: List[bool] = []
    original_close_all = DatabaseManager.close_all

    def close_all(self):
        closed.append(True)
        original_close_all(self)

    env.monkeypatch.setattr(DatabaseManager, "close_all", close_all)

    window._open_case(env.case.case_folder, env.case.case_db_path)
    dialog = window._case_load_progress
    env.qtbot.waitUntil(reached.is_set, timeout=TIMEOUT_MS)

    dialog.canceled.emit()
    assert window._case_load_task is None
    assert len(window._case_load_tasks) == 1
    gc.collect()
    release.set()

    env.qtbot.waitUntil(lambda: closed == [True], timeout=TIMEOUT_MS)
    env.qtbot.waitUntil(lambda: not window._case_load_tasks, timeout=TIMEOUT_MS)
    _settle()
    assert env.applied == []
    assert window.db_manager is None
    assert env.boxes == []


def test_load_cancelled_before_its_end_reports_finished_once(env) -> None:
    """Cancel while the real task is at 50 %: it ends at its next cancel check.

    The task then reports ``finished`` once. With two reports the first one
    removed the task from the window while the second was still on its way.
    """
    window = env.window
    reached = threading.Event()
    release = threading.Event()
    original_report = CaseLoadTask.report_progress

    def held_report(self, percent, message):
        if percent == 50:
            reached.set()
            release.wait(10)
        original_report(self, percent, message)

    env.monkeypatch.setattr(CaseLoadTask, "report_progress", held_report)

    window._open_case(env.case.case_folder, env.case.case_db_path)
    task = window._case_load_task
    finished: List[bool] = []
    task.signals.finished.connect(lambda: finished.append(True))
    env.qtbot.waitUntil(reached.is_set, timeout=TIMEOUT_MS)

    window._case_load_progress.canceled.emit()
    assert window._case_load_tasks == {id(task): task}
    release.set()

    env.qtbot.waitUntil(lambda: not window._case_load_tasks, timeout=TIMEOUT_MS)
    QThreadPool.globalInstance().waitForDone(TIMEOUT_MS)
    _settle()
    assert finished == [True]
    assert env.applied == []
    assert window.db_manager is None
    assert env.boxes == []


# ---------------------------------------------------------------------------
# The two similar handlers: a finish handler can run inside setValue() there
# too, so the label is set first and nothing follows setValue().
# ---------------------------------------------------------------------------


class _RecordingDialog:
    def __init__(self) -> None:
        self.calls: List[tuple] = []

    def setLabelText(self, text: str) -> None:
        self.calls.append(("label", text))

    def setValue(self, value: int) -> None:
        self.calls.append(("value", value))


@pytest.mark.parametrize(
    "handler, attribute, label",
    [
        (FileListTab._update_match_progress, "progress_dialog", "Matching... 25%"),
        (ImagesTab._on_hash_check_progress, "_hash_check_progress", "Checking images... 25%"),
    ],
    ids=["file_list_match", "images_hash_check"],
)
def test_similar_progress_handlers_set_the_label_before_the_value(handler, attribute, label) -> None:
    def tab(**attributes):
        # A direct call: no sender (issue #202)
        return SimpleNamespace(sender=lambda: None, **attributes)

    dialog = _RecordingDialog()
    handler(tab(**{attribute: dialog}), 1, 4)
    assert dialog.calls == [("label", label), ("value", 25)]

    # No total: nothing to show
    handler(tab(**{attribute: dialog}), 1, 0)
    assert len(dialog.calls) == 2

    # The dialog is gone (shutdown) or was never created
    handler(tab(**{attribute: None}), 1, 4)
    handler(tab(), 1, 4)
