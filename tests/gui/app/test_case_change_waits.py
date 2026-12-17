"""Open Case, Create Case and Import Case close the open case only when no
other thread can still use its connections (issue #185), and so does the
close of the application (issue #203). A change of case stops what can be
stopped before it waits, and shows no case once the open one is closed
(issue #204).

A download task of the thread pool holds the connection of an evidence for
the whole run: it writes its process_log row at the start and finishes it,
with the download audit, at the end. The test holds the task while it
downloads, without a statement running, so a connection closed under it
shows as a run that could not be finished ("Cannot operate on a closed
database") and not as a crash of the test process.
"""
from __future__ import annotations

import json
import shutil
import sqlite3
import threading
import time
import weakref
from pathlib import Path
from types import SimpleNamespace
from typing import List, Tuple

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, QObject, Qt, QThread, Signal
from PySide6.QtWidgets import QApplication, QDialog, QFileDialog, QMessageBox, QPushButton

import app.main as main_module
import app.services.workers as workers_module
from app.services.query_loader import wait_for_retiring_threads, wait_or_retire
from core.database import DatabaseManager, slugify_label

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000


@pytest.fixture
def case_window(qtbot, tmp_path, monkeypatch):
    """A shown MainWindow with a case of two evidences; an unexpected message box fails the test.

    ``window.warnings`` collects the plain warnings (title, text).
    """
    import core.tool_discovery as tool_discovery

    from app.features.urls.tab import UrlsTab
    from tests.fixtures.url_fixtures import build_url_fixture_case

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)

    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))
    warnings: List[Tuple[str, str]] = []
    monkeypatch.setattr(
        main_module, "_show_plain_warning", lambda parent, title, text: warnings.append((title, text))
    )

    base_dir = tmp_path / "base_dir"
    (base_dir / "config").mkdir(parents=True)
    code_root = Path(__file__).resolve().parents[3]
    for name in ("config.yml", "settings.defaults.json"):
        source = code_root / "config" / name
        if source.exists():
            shutil.copy2(source, base_dir / "config" / name)

    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=5, evidence_count=2, domain_count=2)
    other = build_url_fixture_case(tmp_path / "other", rows_per_evidence=3, evidence_count=1, domain_count=1)
    window = main_module.MainWindow(base_dir)
    window.show()
    window._open_case(case.case_folder, case.case_db_path)
    qtbot.waitUntil(lambda: window.main_tabs.count() == 3, timeout=TIMEOUT_MS)
    # The check of the case that runs after a case load
    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    window.case_fixture = case
    window.other_case = other
    window.warnings = warnings
    yield window

    window._download_task = None
    window.close()
    window.thread_pool.waitForDone(TIMEOUT_MS)
    assert wait_for_retiring_threads(TIMEOUT_MS)
    QCoreApplication.processEvents()
    window.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


class _HeldDownload:
    """A download run of the first evidence that holds its connection until ``release``."""

    def __init__(self, window, monkeypatch) -> None:
        case = window.case_fixture
        self.evidence_id = case.evidence_ids[0]
        self.label = case.labels[self.evidence_id]
        slug = slugify_label(self.label, self.evidence_id)
        self.db_file = case.case_folder / "evidences" / slug / f"evidence_{slug}.sqlite"
        self.downloading = threading.Event()
        self.release = threading.Event()

        def download_items(requests, **kwargs):
            self.downloading.set()
            self.release.wait(TIMEOUT_MS / 1000)
            return []

        monkeypatch.setattr(workers_module, "download_items", download_items)
        config = workers_module.DownloadTaskConfig(
            case_root=window.case_path,
            case_db_path=window.case_db_path,
            evidence_id=self.evidence_id,
            items=[],
            network=window.settings.network,
            db_manager=window.db_manager,
            evidence_label=self.label,
        )
        self.task = workers_module.DownloadTask(config)
        self.errors: List[str] = []
        self.task.signals.error.connect(lambda message, details: self.errors.append(message))
        # As start_download of the main window does
        window._download_task = self.task
        workers_module.start_task(self.task, window.thread_pool)
        assert self.downloading.wait(TIMEOUT_MS / 1000)

    def finished_in_database(self) -> bool:
        """True if the run finished its process_log row (it wrote through its connection)."""
        conn = sqlite3.connect(f"file:{self.db_file}?mode=ro", uri=True)
        try:
            rows = conn.execute(
                "SELECT exit_code, finished_at_utc FROM process_log WHERE task = 'download'"
            ).fetchall()
        finally:
            conn.close()
        return len(rows) == 1 and rows[0][0] == 0 and rows[0][1] is not None


@pytest.fixture
def held_download(case_window, monkeypatch):
    downloads: List[_HeldDownload] = []

    def start() -> _HeldDownload:
        download = _HeldDownload(case_window, monkeypatch)
        downloads.append(download)
        return download

    yield start
    for download in downloads:
        download.release.set()
    case_window.thread_pool.waitForDone(TIMEOUT_MS)


def _release_later(download: _HeldDownload) -> None:
    timer = threading.Timer(0.3, download.release.set)
    timer.daemon = True
    timer.start()


def _wait_opened(qtbot, window, case) -> None:
    qtbot.waitUntil(
        lambda: window.case_db_path == Path(case.case_db_path).resolve()
        and window.main_tabs.count() == 1 + len(case.evidence_ids),
        timeout=TIMEOUT_MS,
    )


def _urls_tab(window):
    return window.main_tabs.widget(1).property("urls_tab")


def _assert_case_still_open(window, manager, urls_tab) -> None:
    """The open case was not closed and nothing of it was stopped."""
    case = window.case_fixture
    assert window.db_manager is manager
    assert window.case_db_path == Path(case.case_db_path).resolve()
    assert window.main_tabs.count() == 3
    assert not urls_tab._shut_down
    evidence_id = case.evidence_ids[0]
    assert window.case_data.count_urls(evidence_id) == 5


def _patch_open_dialog(monkeypatch, db_path: Path) -> None:
    monkeypatch.setattr(QFileDialog, "getOpenFileName", staticmethod(lambda *a, **k: (str(db_path), "")))


def _patch_create_dialog(monkeypatch, case_folder: Path) -> Path:
    class _CreateCaseDialog:
        def __init__(self, *args, **kwargs):
            pass

        def exec(self):
            return QDialog.Accepted

        def get_case_data(self):
            return {
                "case_number": "NEW-1",
                "case_name": "New case",
                "investigator": "",
                "notes": "",
                "case_folder": case_folder,
                "db_filename": "NEW-1_surfsifter.sqlite",
            }

    monkeypatch.setattr(main_module, "CreateCaseDialog", _CreateCaseDialog)
    return case_folder / "NEW-1_surfsifter.sqlite"


def _patch_import_dialog(monkeypatch, imported_folder: Path) -> None:
    class _ImportDialog:
        def __init__(self, *args, **kwargs):
            self.import_result = SimpleNamespace(
                success=True, imported_path=imported_folder, imported_case_id="OTHER"
            )

        def exec(self):
            return QDialog.Accepted

    monkeypatch.setattr(main_module, "ImportDialog", _ImportDialog)
    monkeypatch.setattr(QMessageBox, "question", staticmethod(lambda *args, **kwargs: QMessageBox.Yes))


def _timeout_text(lines: List[str]) -> str:
    return (
        "Background work of the open case is still running and may still use its databases:\n\n"
        + "\n".join(lines)
        + "\n\nThe open case was not changed and stays open. Try again when the work has ended."
    )


# ---------------------------------------------------------------------------
# Open Case
# ---------------------------------------------------------------------------


def test_open_case_waits_for_a_task_that_holds_a_connection(case_window, held_download, qtbot, monkeypatch):
    window = case_window
    other = window.other_case
    _patch_open_dialog(monkeypatch, other.case_db_path)
    download = held_download()
    _release_later(download)

    window._open_case_file_dialog()

    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    # The run wrote its last rows through the connection it held
    assert download.finished_in_database()
    _wait_opened(qtbot, window, other)
    assert download.errors == []
    assert window.warnings == []


def test_open_case_is_refused_while_the_task_does_not_end(case_window, held_download, monkeypatch):
    window = case_window
    monkeypatch.setattr(main_module, "CASE_CHANGE_WAIT_MS", 200, raising=False)
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    download = held_download()
    manager, urls_tab = window.db_manager, _urls_tab(window)

    window._open_case_file_dialog()

    assert window.warnings == [(
        "Case Not Opened",
        _timeout_text([f"• The download run of evidence '{download.label}'"]),
    )]
    _assert_case_still_open(window, manager, urls_tab)
    download.release.set()
    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    assert download.finished_in_database()


def test_open_case_is_refused_at_once_while_a_write_is_open(case_window, monkeypatch):
    """An extraction or ingestion is not stopped or waited for: the change is refused before."""
    window = case_window
    case = window.case_fixture
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    manager, urls_tab = window.db_manager, _urls_tab(window)
    first, second = case.evidence_ids
    scopes = [window.case_data.stats_write_scope(evidence_id) for evidence_id in (second, first)]
    try:
        window._open_case_file_dialog()
    finally:
        for scope in scopes:
            scope.close()

    assert window.warnings == [(
        "Case Not Opened",
        "The open case cannot be closed while its databases are written to:\n\n"
        f"• Evidence '{case.labels[first]}' is being extracted or ingested.\n"
        f"• Evidence '{case.labels[second]}' is being extracted or ingested.\n\n"
        "Cancel the run or wait until it has ended, then try again. The open case was not "
        "changed and stays open.",
    )]
    _assert_case_still_open(window, manager, urls_tab)


def test_open_case_is_refused_when_a_stopped_tab_worker_does_not_end(case_window, monkeypatch):
    """The wait after the evidence tabs were shut down: the message says that they were stopped."""
    window = case_window
    monkeypatch.setattr(main_module, "CASE_CHANGE_WAIT_MS", 200, raising=False)
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    manager, urls_tab = window.db_manager, _urls_tab(window)
    release = threading.Event()

    class _EndingWorker(QThread):
        def run(self):
            release.wait(TIMEOUT_MS / 1000)

    worker = _EndingWorker()
    worker.start()
    try:
        assert not wait_or_retire(worker, 0, "EndingWorker")

        window._open_case_file_dialog()
    finally:
        release.set()
        assert wait_for_retiring_threads(TIMEOUT_MS)

    assert window.warnings == [(
        "Case Not Opened",
        "Background work of the open case is still running and may still use its databases:\n\n"
        "• Work of an evidence tab that was told to stop and has not ended yet\n\n"
        "The open case stays open, but the background work of its evidence tabs was stopped. "
        "Try again in a moment, or open the case again to go on working with it.",
    )]
    assert window.db_manager is manager
    assert urls_tab._shut_down
    assert window.case_data.count_urls(window.case_fixture.evidence_ids[0]) == 5


def test_refusal_after_the_tabs_were_stopped_does_not_list_the_overview_it_loads_again(
    case_window, monkeypatch
):
    """The Overview of the tab shown is loaded again after the text was made."""
    window = case_window
    monkeypatch.setattr(main_module, "CASE_CHANGE_WAIT_MS", 200, raising=False)
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    window.main_tabs.setCurrentIndex(1)
    # The statistics of the evidence shown are not cached: the Overview loads them
    window.case_data.invalidate_stats(window.case_fixture.evidence_ids[0])
    release = threading.Event()

    class _EndingWorker(QThread):
        def run(self):
            release.wait(TIMEOUT_MS / 1000)

    worker = _EndingWorker()
    worker.start()
    try:
        assert not wait_or_retire(worker, 0, "EndingWorker")
        window._open_case_file_dialog()
    finally:
        release.set()
        assert wait_for_retiring_threads(TIMEOUT_MS)

    assert len(window.warnings) == 1
    assert "Overview" not in window.warnings[0][1]


def _queue_images_filter_result(window) -> None:
    """A result of a filter load of the Images tab, queued while the window waits.

    Its handler handles all events (``QApplication.processEvents``).
    """
    images_tab = window.main_tabs.widget(1).property("images_tab")

    class _Emitter(QObject):
        loaded = Signal(dict)

    emitter = _Emitter(window)
    emitter.loaded.connect(images_tab._on_filters_loaded)

    class _Sender(QThread):
        def run(self):
            emitter.loaded.emit(
                {"sources": [], "extensions": [], "hash_matches": [], "tags": [], "total_images": 0}
            )

    sender = _Sender()
    sender.start()
    assert sender.wait(TIMEOUT_MS)


def test_a_close_of_the_window_that_gets_in_while_the_case_is_closed_is_not_done(
    case_window, qtbot, monkeypatch
):
    """A handler run in the wait handles a close of the window that waited in
    the queue: the window is not closed under the change of case."""
    from PySide6.QtGui import QCloseEvent

    window = case_window
    other = window.other_case
    _patch_open_dialog(monkeypatch, other.case_db_path)
    events: List[str] = []
    real_stop = main_module.MainWindow._stop_open_case_work
    real_close_event = main_module.MainWindow.closeEvent

    def stop(self):
        events.append("stop-begin")
        try:
            return real_stop(self)
        finally:
            events.append("stop-end")

    def close_event(self, event):
        events.append("closeEvent")
        real_close_event(self, event)
        events.append("accepted" if event.isAccepted() else "ignored")

    monkeypatch.setattr(main_module.MainWindow, "_stop_open_case_work", stop)
    monkeypatch.setattr(main_module.MainWindow, "closeEvent", close_event)
    _queue_images_filter_result(window)
    # As a click on the close button of the window while it did not respond
    QCoreApplication.postEvent(window, QCloseEvent())

    window._open_case_file_dialog()

    # The close was not done: nothing of the window was shut down under the change
    assert events == ["stop-begin", "closeEvent", "ignored", "stop-end"]
    assert window.statusBar().currentMessage() == "The open case is being closed; try again when that has ended."
    _wait_opened(qtbot, window, other)
    assert window.warnings == []


def test_a_write_opened_by_a_handler_in_the_wait_refuses_the_change(case_window, monkeypatch):
    window = case_window
    case = window.case_fixture
    evidence_id = case.evidence_ids[0]
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    manager, urls_tab = window.db_manager, _urls_tab(window)
    scopes = []

    class _Emitter(QObject):
        ended = Signal()

    emitter = _Emitter(window)
    # As a run of the Extractors tab started from a handler
    emitter.ended.connect(lambda: scopes.append(window.case_data.stats_write_scope(evidence_id)))

    class _Sender(QThread):
        def run(self):
            emitter.ended.emit()

    sender = _Sender()
    sender.start()
    assert sender.wait(TIMEOUT_MS)
    try:
        window._open_case_file_dialog()
    finally:
        for scope in scopes:
            scope.close()

    assert len(scopes) == 1
    assert window.warnings == [(
        "Case Not Opened",
        "The open case cannot be closed while its databases are written to:\n\n"
        f"• Evidence '{case.labels[evidence_id]}' is being extracted or ingested.\n\n"
        "Cancel the run or wait until it has ended, then try again. The open case was not "
        "changed and stays open.",
    )]
    _assert_case_still_open(window, manager, urls_tab)


def test_a_write_found_after_the_tabs_were_stopped_refuses_the_change(case_window, monkeypatch):
    """The check directly before the connections are closed."""
    window = case_window
    case = window.case_fixture
    evidence_id = case.evidence_ids[0]
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    manager, urls_tab = window.db_manager, _urls_tab(window)
    scopes = []
    real_shutdown = window._shutdown_all_evidence_tabs

    def shutdown_and_write():
        real_shutdown()
        # A run that got in and was not stopped with the tabs
        scopes.append(window.case_data.stats_write_scope(evidence_id))

    monkeypatch.setattr(window, "_shutdown_all_evidence_tabs", shutdown_and_write)
    try:
        window._open_case_file_dialog()
    finally:
        for scope in scopes:
            scope.close()

    assert window.warnings == [(
        "Case Not Opened",
        "The open case cannot be closed while its databases are written to:\n\n"
        f"• Evidence '{case.labels[evidence_id]}' is being extracted or ingested.\n\n"
        "The open case stays open, but the background work of its evidence tabs was stopped. "
        "Cancel the run or wait until it has ended, then try again, or open the case again "
        "to go on working with it.",
    )]
    assert window.db_manager is manager
    assert urls_tab._shut_down
    assert window.case_data.count_urls(evidence_id) == 5


def test_the_wait_ends_at_its_time_when_handlers_keep_starting_tasks(case_window, monkeypatch):
    """The pool is idle at each wait and busy at each check after the handlers.

    The wait reads a stand-in clock that only the stand-in pool's
    ``waitForDone`` moves on, by 1 ms at each of its calls: its 100 ms are
    over after 100 calls on a fast machine and on a slow one. The wait ends at
    the 100th call, the first at which its 100 ms are over, and hands the pool
    the time that is left (100, 98, …, 2). A wait that makes more than 1000
    calls fails the test as a wait that does not end.
    """
    window = case_window
    calls = []

    class _Time:
        """Stands in for the ``time`` module in ``app.main``: ``monotonic`` is
        the stand-in clock, every other name is that of ``time``."""

        def monotonic(self):
            return len(calls) / 1000

        def __getattr__(self, name):
            return getattr(time, name)

    class _Pool:
        def waitForDone(self, timeout_ms):
            calls.append(timeout_ms)
            if len(calls) > 1000:
                raise AssertionError("the wait does not end")
            return len(calls) % 2 == 1

    pool, window.thread_pool = window.thread_pool, _Pool()
    try:
        with monkeypatch.context() as patch:
            patch.setattr(main_module, "time", _Time())
            assert window._settle_thread_pool(100) is False
    finally:
        window.thread_pool = pool
    assert len(calls) == 100
    assert calls[::2] == list(range(100, 0, -2))


@pytest.mark.parametrize("action", ["_open_case_file_dialog", "_create_case_dialog", "_import_case", "_remove_evidence_dialog"])
def test_case_actions_are_not_done_while_the_case_is_being_closed(case_window, monkeypatch, action):
    window = case_window

    def no_dialog(*args, **kwargs):
        raise AssertionError("a dialog was opened")

    monkeypatch.setattr(QFileDialog, "getOpenFileName", staticmethod(no_dialog))
    monkeypatch.setattr(main_module, "CreateCaseDialog", no_dialog)
    monkeypatch.setattr(main_module, "ImportDialog", no_dialog)
    monkeypatch.setattr(main_module, "RemoveEvidenceDialog", no_dialog, raising=False)
    window._closing_open_case = True
    try:
        getattr(window, action)()
    finally:
        window._closing_open_case = False

    assert window.statusBar().currentMessage() == "The open case is being closed; try again when that has ended."


# ---------------------------------------------------------------------------
# Create Case
# ---------------------------------------------------------------------------


def test_create_case_waits_for_a_task_that_holds_a_connection(
    case_window, held_download, qtbot, monkeypatch, tmp_path
):
    window = case_window
    new_db = _patch_create_dialog(monkeypatch, tmp_path / "new_case")
    download = held_download()
    _release_later(download)

    window._create_case_dialog()

    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    assert download.finished_in_database()
    qtbot.waitUntil(lambda: window.case_db_path == new_db.resolve(), timeout=TIMEOUT_MS)
    assert window.main_tabs.count() == 1
    assert download.errors == []
    assert window.warnings == []


def test_create_case_makes_nothing_while_a_write_is_open(case_window, monkeypatch, tmp_path):
    window = case_window
    case = window.case_fixture
    new_folder = tmp_path / "new_case"
    _patch_create_dialog(monkeypatch, new_folder)
    manager, urls_tab = window.db_manager, _urls_tab(window)
    evidence_id = case.evidence_ids[0]
    scope = window.case_data.stats_write_scope(evidence_id)
    try:
        window._create_case_dialog()
    finally:
        scope.close()

    assert window.warnings == [(
        "Case Not Created",
        "The open case cannot be closed while its databases are written to:\n\n"
        f"• Evidence '{case.labels[evidence_id]}' is being extracted or ingested.\n\n"
        "Cancel the run or wait until it has ended, then try again. The open case was not "
        "changed and stays open.",
    )]
    assert not new_folder.exists()
    _assert_case_still_open(window, manager, urls_tab)


def test_create_case_refused_while_the_task_does_not_end_names_the_new_case(
    case_window, held_download, monkeypatch, tmp_path
):
    """The new case is made before the wait: the message says where it is."""
    window = case_window
    monkeypatch.setattr(main_module, "CASE_CHANGE_WAIT_MS", 200, raising=False)
    new_db = _patch_create_dialog(monkeypatch, tmp_path / "new_case")
    download = held_download()
    manager, urls_tab = window.db_manager, _urls_tab(window)

    window._create_case_dialog()

    assert window.warnings == [(
        "Case Not Opened",
        _timeout_text([f"• The download run of evidence '{download.label}'"])
        + f"\n\nThe new case was created but not opened. Its database is:\n{new_db}\n"
        "Open it with Open Case later.",
    )]
    assert new_db.is_file()
    _assert_case_still_open(window, manager, urls_tab)
    download.release.set()
    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    assert download.finished_in_database()


# ---------------------------------------------------------------------------
# Import Case
# ---------------------------------------------------------------------------


def test_import_case_waits_for_a_task_that_holds_a_connection(case_window, held_download, qtbot, monkeypatch):
    window = case_window
    other = window.other_case
    _patch_import_dialog(monkeypatch, other.case_folder)
    download = held_download()
    _release_later(download)

    window._import_case()

    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    assert download.finished_in_database()
    _wait_opened(qtbot, window, other)
    assert download.errors == []
    assert window.warnings == []


def test_import_case_refused_while_the_task_does_not_end_keeps_the_import(
    case_window, held_download, monkeypatch
):
    window = case_window
    monkeypatch.setattr(main_module, "CASE_CHANGE_WAIT_MS", 200, raising=False)
    other = window.other_case
    _patch_import_dialog(monkeypatch, other.case_folder)
    download = held_download()
    manager, urls_tab = window.db_manager, _urls_tab(window)

    window._import_case()

    assert window.warnings == [(
        "Case Not Opened",
        _timeout_text([f"• The download run of evidence '{download.label}'"])
        + f"\n\nThe case was imported but not opened. Its database is:\n{other.case_db_path}\n"
        "Open it with Open Case later.",
    )]
    _assert_case_still_open(window, manager, urls_tab)
    download.release.set()
    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    assert download.finished_in_database()


# ---------------------------------------------------------------------------
# What a task that ended during the wait still has to do
# ---------------------------------------------------------------------------


class _DownloadDialog(QObject):
    """The download dialog: Start is clicked, and the dialog is closed while the run is still going."""

    finished = Signal(int)

    def __init__(self, *args, **kwargs) -> None:
        super().__init__()
        self.start_button = QPushButton()
        self.cancel_button = QPushButton()
        self.pause_button = QPushButton()
        self.verify_tls = True

    def exec(self) -> int:
        self.start_button.click()
        return 0

    def tr(self, text: str) -> str:
        return text

    def __getattr__(self, name):  # set_queue, update_item, set_info, ...
        return lambda *args, **kwargs: None


def test_a_download_run_that_ends_during_the_wait_is_finished_before_the_case_is_closed(
    case_window, qtbot, monkeypatch
):
    """Its rows of the downloads table are written and the processing of its
    image is done while the case is still open, not after its connections
    were closed (with new connections nobody closes) or on the next case."""
    from PIL import Image

    from app.services.net_download import DownloadResult

    window = case_window
    case, other = window.case_fixture, window.other_case
    evidence_id = case.evidence_ids[0]
    label = case.labels[evidence_id]
    slug = slugify_label(label, evidence_id)
    db_file = case.case_folder / "evidences" / slug / f"evidence_{slug}.sqlite"
    downloading, release = threading.Event(), threading.Event()

    def download_items(requests, **kwargs):
        downloading.set()
        release.wait(TIMEOUT_MS / 1000)
        request = requests[0]
        request.dest_path.parent.mkdir(parents=True, exist_ok=True)
        Image.new("RGB", (32, 32), (200, 40, 40)).save(request.dest_path)
        size = request.dest_path.stat().st_size
        return [DownloadResult(
            item_id=request.item_id, url=request.url, dest_path=request.dest_path, ok=True,
            status_code=200, bytes_written=size, sha256="0" * 64, md5="0" * 32, error=None,
            duration_s=0.1, attempts=1, content_type="image/png",
        )]

    monkeypatch.setattr(workers_module, "download_items", download_items)
    monkeypatch.setattr(main_module, "DownloadManagerDialog", _DownloadDialog)

    def download_row():
        conn = sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)
        try:
            return conn.execute(
                "SELECT status, phash FROM downloads WHERE evidence_id = ?", (evidence_id,)
            ).fetchall()
        finally:
            conn.close()

    manager = window.db_manager
    at_close = []
    real_close_all = DatabaseManager.close_all

    def close_all():
        at_close.append((download_row(), dict(window._post_process_tasks)))
        real_close_all(manager)

    monkeypatch.setattr(manager, "close_all", close_all)

    window.main_tabs.setCurrentIndex(1)
    window._on_download_started_from_tab([{"id": None, "url": "https://example.test/a/pic.png"}])
    assert downloading.wait(TIMEOUT_MS / 1000)
    timer = threading.Timer(0.3, release.set)
    timer.daemon = True
    timer.start()
    _patch_open_dialog(monkeypatch, other.case_db_path)

    window._open_case_file_dialog()

    _wait_opened(qtbot, window, other)
    assert window.warnings == []
    rows, post_processing = at_close[0]
    assert len(rows) == 1 and rows[0][0] == "completed" and rows[0][1]  # status, phash
    assert post_processing == {}
    # Nothing of the closed case opened a connection again after it was closed
    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
    assert manager._conn_cache == {}


# ---------------------------------------------------------------------------
# Closing the application
# ---------------------------------------------------------------------------


def test_closing_leaves_the_connections_of_a_worker_that_still_runs(case_window, monkeypatch):
    """A tab worker that is still ending keeps its connections open until the process ends."""
    window = case_window
    manager = window.db_manager
    closed = []
    monkeypatch.setattr(manager, "close_all", lambda: closed.append(True))
    monkeypatch.setattr(main_module, "wait_for_retiring_threads", lambda timeout_ms: wait_for_retiring_threads(100))
    release = threading.Event()

    class _EndingWorker(QThread):
        def run(self):
            release.wait(TIMEOUT_MS / 1000)

    worker = _EndingWorker()
    worker.start()
    try:
        assert not wait_or_retire(worker, 0, "EndingWorker")
        window.close()
    finally:
        release.set()
        assert wait_for_retiring_threads(TIMEOUT_MS)

    assert closed == []
    assert window.conn is None
    DatabaseManager.close_all(manager)


def test_closing_is_refused_while_a_write_is_open(case_window):
    """Issue #203: the window stays, the message names the evidence, and the case works as before."""
    window = case_window
    case = window.case_fixture
    manager, urls_tab = window.db_manager, _urls_tab(window)
    first, second = case.evidence_ids
    scope = window.case_data.stats_write_scope(second)
    try:
        closed = window.close()
    finally:
        scope.close()

    assert closed is False
    assert window.isVisible()
    assert window.warnings == [(
        "Application Not Closed",
        "The open case cannot be closed while its databases are written to:\n\n"
        f"• Evidence '{case.labels[second]}' is being extracted or ingested.\n\n"
        "Cancel the run or wait until it has ended, then try again. The open case was not "
        "changed and stays open.",
    )]
    # Nothing was stopped and no connection was closed
    _assert_case_still_open(window, manager, urls_tab)
    assert window.case_data.count_urls(second) == 5
    assert window._overview_loader is not None


def test_closing_leaves_the_connections_of_a_pool_task_that_still_runs(case_window, held_download, monkeypatch):
    """Issue #203: a task of the thread pool that outlasts the wait keeps its
    connection, and writes its last rows through it after the window was closed.
    The case is recorded as closed after those writes, not before."""
    window = case_window
    case = window.case_fixture
    manager = window.db_manager
    closed = []
    monkeypatch.setattr(manager, "close_all", lambda: closed.append(True))
    monkeypatch.setattr(main_module, "APPLICATION_CLOSE_WAIT_MS", 100)
    download = held_download()

    assert window.close() is True

    assert closed == []
    # The audit logs are still open: the task still writes to the case
    assert window.audit_logger.case_logger is not None
    assert _case_closed_lines(case) == []
    download.release.set()
    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    assert download.finished_in_database()
    assert download.errors == []

    # What _end_process calls when the pool is idle
    window.finish_close()

    assert window.audit_logger.case_logger is None
    assert len(_case_closed_lines(case)) == 1
    assert closed == [True]
    window.finish_close()  # nothing left to do
    assert len(_case_closed_lines(case)) == 1 and closed == [True]
    DatabaseManager.close_all(manager)


def test_closing_closes_the_connections_when_nothing_uses_them(case_window, monkeypatch):
    """The other side of the two tests above: an idle pool and no kept worker."""
    window = case_window
    manager = window.db_manager
    closed = []
    monkeypatch.setattr(manager, "close_all", lambda: closed.append(True))

    assert window.close() is True

    assert closed == [True]
    assert window.audit_logger.case_logger is None
    assert len(_case_closed_lines(window.case_fixture)) == 1
    window.finish_close()  # the close left nothing undone
    assert closed == [True]
    DatabaseManager.close_all(manager)


# ---------------------------------------------------------------------------
# Tab workers that do not end in the wait of their tab
# ---------------------------------------------------------------------------


class _HeldWorker(QThread):
    """A worker whose thread runs until ``release`` is set."""

    finished = Signal(dict)
    error = Signal(str)
    progress = Signal(int, int)
    terminated_calls: List[str] = []

    def __init__(self) -> None:
        super().__init__()
        self.release = threading.Event()

    def run(self) -> None:
        self.release.wait(TIMEOUT_MS / 1000)

    def terminate(self) -> None:  # recorded, not done
        _HeldWorker.terminated_calls.append(type(self).__name__)


@pytest.fixture
def held_worker():
    """Start a held worker; at the end every one is released and waited for."""
    started: List[QThread] = []
    _HeldWorker.terminated_calls = []

    def start(cls=_HeldWorker):
        worker = cls()
        worker.start()
        started.append(worker)
        return worker

    yield start
    for worker in started:
        worker.release.set()
    for worker in started:
        assert worker.wait(TIMEOUT_MS)
    assert wait_for_retiring_threads(TIMEOUT_MS)


def _short_waits(monkeypatch, module) -> None:
    """The waits of the tab, 50 ms instead of 1 or 2 s."""
    monkeypatch.setattr(
        module, "wait_or_retire", lambda worker, timeout_ms, name: wait_or_retire(worker, 50, name), raising=False
    )


def _record(signals) -> List[str]:
    """Connect a recorder to each signal (as the tab connects its handlers)."""
    calls: List[str] = []
    for name, signal in signals:
        signal.connect(lambda *args, name=name: calls.append(name))
    return calls


def _assert_kept_then_released(worker) -> None:
    from app.services import query_loader

    assert _HeldWorker.terminated_calls == []
    assert worker.isRunning()
    assert worker in query_loader._retiring_threads
    worker.release.set()
    assert wait_for_retiring_threads(TIMEOUT_MS)
    # Let go of when its thread has ended (the native finished(), queued)
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
    assert worker not in query_loader._retiring_threads


def test_urls_shutdown_keeps_a_filter_load_that_does_not_end(case_window, held_worker, monkeypatch):
    import app.features.urls.tab as urls_module

    _short_waits(monkeypatch, urls_module)
    urls_tab = _urls_tab(case_window)
    worker = held_worker()
    calls = _record([("finished", worker.finished), ("error", worker.error), ("progress", worker.progress)])
    urls_tab._filter_worker = worker

    urls_tab.shutdown()

    assert urls_tab._filter_worker is None
    worker.finished.emit({})
    worker.error.emit("late")
    worker.progress.emit(1, 2)
    assert calls == []  # disconnected
    _assert_kept_then_released(worker)


def test_download_tab_shutdown_keeps_a_counts_load_that_does_not_end(case_window, held_worker, monkeypatch):
    import app.features.downloads.tab as downloads_module

    _short_waits(monkeypatch, downloads_module)
    download_tab = case_window.main_tabs.widget(1).property("download_tab")
    worker = held_worker()
    calls = _record([("finished", worker.finished), ("error", worker.error)])
    download_tab._counts_worker = worker

    download_tab.shutdown()

    assert download_tab._counts_worker is None
    worker.finished.emit({})
    worker.error.emit("late")
    assert calls == []
    _assert_kept_then_released(worker)


def test_images_shutdown_keeps_a_hash_check_that_does_not_end(case_window, held_worker, monkeypatch):
    """``progress`` is disconnected; a result sent after shutdown() is ignored (issue #202)."""
    import app.features.images.tab as images_module

    _short_waits(monkeypatch, images_module)
    images_tab = case_window.main_tabs.widget(1).property("images_tab")
    boxes = _record_boxes(monkeypatch)
    populated: List[bool] = []
    monkeypatch.setattr(images_tab, "_populate_filters", lambda: populated.append(True))
    worker = held_worker()
    # As _start_hash_check connects them
    worker.finished.connect(images_tab._on_hash_check_finished)
    worker.error.connect(images_tab._on_hash_check_error)
    calls = _record([("progress", worker.progress)])
    images_tab._hash_check_worker = worker

    images_tab.shutdown()

    assert images_tab._hash_check_worker is None
    worker.finished.emit({})
    worker.error.emit("late")
    worker.progress.emit(1, 2)
    assert calls == []
    assert boxes == []
    assert populated == []
    _assert_kept_then_released(worker)


class _HeldRunAll(_HeldWorker):
    """Run All of the Extractors tab, held in its thread."""

    extractor_started = Signal(int, str, str)
    extractor_finished = Signal(int, str, str, bool, str)
    batch_finished = Signal(list, list, list, list, bool, list)
    log_message = Signal(str)
    run_error = Signal(str)

    def cancel(self) -> None:
        pass


def test_extractors_shutdown_keeps_a_run_all_that_does_not_end(case_window, held_worker, qtbot, monkeypatch):
    """Its write scope stays open until its thread ends: a change of case refuses meanwhile."""
    import app.features.extraction.tab as extraction_module

    _short_waits(monkeypatch, extraction_module)
    window = case_window
    extraction_tab = window.main_tabs.widget(1).property("extraction_tab")
    worker = held_worker(_HeldRunAll)
    calls = _record([
        ("started", worker.extractor_started),
        ("finished", worker.extractor_finished),
        ("batch", worker.batch_finished),
        ("error", worker.run_error),
    ])
    extraction_tab._run_all_worker = worker
    # As Run All opens it when it starts its worker
    extraction_tab._open_stats_write_scope(worker, close_on_thread_end=True)
    assert window._open_writes_refusal() is not None

    extraction_tab.shutdown()

    assert extraction_tab._run_all_worker is None
    worker.extractor_started.emit(0, "x", "extract")
    worker.extractor_finished.emit(0, "x", "extract", True, "")
    worker.batch_finished.emit([], [], [], [], False, [])
    worker.run_error.emit("RuntimeError")
    assert calls == []
    # The write scope is still open
    assert window._open_writes_refusal() is not None
    _assert_kept_then_released(worker)
    qtbot.waitUntil(lambda: window._open_writes_refusal() is None, timeout=TIMEOUT_MS)


class _HeldExtraction(_HeldWorker):
    """An extraction or ingestion of the Extractors tab, held in its thread after its cancel."""

    def __init__(self) -> None:
        super().__init__()
        self.cancelled = False

    def cancel(self) -> None:
        self.cancelled = True


def test_extractors_shutdown_keeps_a_cancelled_extraction_that_does_not_end(
    case_window, held_worker, qtbot, monkeypatch
):
    """Issue #203: it is a kept worker, so the close of the application leaves the
    connections open and the end of the process does not destroy its thread; its
    write scope stays open until its thread ends."""
    import app.features.extraction.tab as extraction_module

    _short_waits(monkeypatch, extraction_module)
    window = case_window
    manager = window.db_manager
    extraction_tab = window.main_tabs.widget(1).property("extraction_tab")
    worker = held_worker(_HeldExtraction)
    # As a run of one extractor registers and starts its worker
    extraction_tab._active_workers["held_extractor"] = worker
    extraction_tab._open_stats_write_scope(worker, close_on_thread_end=True)

    extraction_tab.shutdown()

    assert worker.cancelled
    assert _HeldWorker.terminated_calls == []
    assert worker.isRunning()
    assert not wait_for_retiring_threads(0)  # what _end_process asks
    assert window._open_writes_refusal() is not None
    # A close that gets past the refusal (no write scope, as on a tab without
    # case data) leaves the connections to the end of the process
    closed = []
    monkeypatch.setattr(manager, "close_all", lambda: closed.append(True))
    monkeypatch.setattr(main_module, "APPLICATION_CLOSE_WAIT_MS", 100)
    with monkeypatch.context() as patch:
        patch.setattr(window, "_open_writes_refusal", lambda **kwargs: None)
        assert window.close() is True
    assert closed == []
    # No task of the pool runs: the case is recorded as closed at once
    assert window.audit_logger.case_logger is None

    _assert_kept_then_released(worker)
    qtbot.waitUntil(lambda: window._open_writes_refusal() is None, timeout=TIMEOUT_MS)
    extraction_tab._active_workers.clear()
    DatabaseManager.close_all(manager)


def _file_list_tab(window, monkeypatch):
    import app.features.file_list.tab as file_list_module

    _short_waits(monkeypatch, file_list_module)
    tab = window.main_tabs.widget(1).property("file_list_tab")
    boxes: List[str] = []
    for name in ("information", "critical", "warning"):
        monkeypatch.setattr(
            file_list_module.QMessageBox, name, staticmethod(lambda *args, name=name: boxes.append(name))
        )
    return tab, boxes


@pytest.mark.parametrize("outcome", ["finished", "error"])
def test_file_list_match_whose_thread_runs_on_after_its_result_is_kept(
    case_window, held_worker, monkeypatch, outcome
):
    """Closing the progress dialog after the result does not cancel the worker by force."""
    from PySide6.QtWidgets import QProgressDialog

    tab, boxes = _file_list_tab(case_window, monkeypatch)
    monkeypatch.setattr(tab, "_refresh_after_match", lambda: None)
    worker = held_worker()
    tab.match_worker = worker
    # As _run_matching sets them up
    tab.progress_dialog = QProgressDialog("Matching against reference lists...", "Cancel", 0, 100, tab)
    tab.progress_dialog.canceled.connect(tab._cancel_match_worker)

    if outcome == "finished":
        tab._match_finished({"list": 1})
    else:
        tab._match_error("failed")

    assert tab.match_worker is None
    assert boxes == ["information" if outcome == "finished" else "critical"]
    _assert_kept_then_released(worker)


@pytest.mark.parametrize("outcome", ["finished", "error"])
def test_file_list_refresh_whose_thread_runs_on_after_its_result_is_kept(
    case_window, held_worker, monkeypatch, outcome
):
    from PySide6.QtWidgets import QProgressDialog

    tab, boxes = _file_list_tab(case_window, monkeypatch)
    for name in ("_update_summary", "_update_pagination_controls", "_load_data"):
        monkeypatch.setattr(tab, name, lambda: None)
    monkeypatch.setattr(tab.model, "set_data", lambda rows, total: None)
    worker = held_worker()
    tab._refresh_worker = worker
    tab._refresh_progress = QProgressDialog("Refreshing file list...", None, 0, 0, tab)

    if outcome == "finished":
        tab._on_refresh_finished([], 0)
    else:
        tab._on_refresh_error("failed")

    assert tab._refresh_worker is None
    assert boxes == ([] if outcome == "finished" else ["warning"])
    _assert_kept_then_released(worker)


# ---------------------------------------------------------------------------
# Cancel of a hash check, of a list matching and closing Deduplicate URLs
# keep a worker that does not stop in time (issue #202)
# ---------------------------------------------------------------------------


def _evidence_db_file(window, evidence_id: int) -> Path:
    case = window.case_fixture
    slug = slugify_label(case.labels[evidence_id], evidence_id)
    return case.case_folder / "evidences" / slug / f"evidence_{slug}.sqlite"


def _read(db_file: Path, sql: str) -> list:
    conn = sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def _write(db_file: Path, sql: str, rows: list) -> None:
    conn = sqlite3.connect(db_file)
    try:
        with conn:
            conn.executemany(sql, rows)
    finally:
        conn.close()


def _reference_lists(monkeypatch, tmp_path: Path, kind: str, lists: dict) -> None:
    """Write the lists into the reference list folder of a home of the test."""
    home = tmp_path / "home"
    folder = home / ".config" / "surfsifter" / "reference_lists" / kind
    folder.mkdir(parents=True, exist_ok=True)
    for name, lines in lists.items():
        (folder / f"{name}.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    monkeypatch.setenv("HOME", str(home))


def _forbid_terminate(monkeypatch, cls) -> List[str]:
    """Record a ``terminate()`` of the worker class instead of doing it."""
    calls: List[str] = []
    monkeypatch.setattr(cls, "terminate", lambda self: calls.append(type(self).__name__))
    return calls


class _Kept:
    """A real worker held in its thread at a point of its work until ``release`` is set."""

    def __init__(self, worker, release, terminated, check_database) -> None:
        self.worker = worker
        self.release = release
        self.terminated = terminated
        self.check_database = check_database


@pytest.fixture
def kept_workers():
    """Collects the held workers; at the end every one is released and waited for."""
    kept: List[_Kept] = []
    yield kept
    for item in kept:
        item.release.set()
    assert wait_for_retiring_threads(TIMEOUT_MS)
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)


def _assert_kept(kept: _Kept) -> None:
    from app.services import query_loader

    assert kept.terminated == []
    assert kept.worker.isRunning()
    assert kept.worker in query_loader._retiring_threads


def _release_and_wait(kept: _Kept) -> None:
    from app.services import query_loader

    kept.release.set()
    assert wait_for_retiring_threads(TIMEOUT_MS)
    # Let go of when its thread has ended (the native finished(), queued)
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
    assert kept.worker not in query_loader._retiring_threads
    assert kept.terminated == []


def _record_boxes(monkeypatch) -> List[Tuple[str, str]]:
    """Record the message boxes (kind, title) instead of showing them."""
    boxes: List[Tuple[str, str]] = []
    for name in ("information", "warning", "critical"):
        monkeypatch.setattr(
            QMessageBox,
            name,
            staticmethod(lambda parent, title, *args, name=name, **kwargs: boxes.append((name, title))),
        )
    return boxes


_IMAGE_A = "a" * 32
_IMAGE_B = "b" * 32


def _hash_check_cancelled_while_held(window, qtbot, monkeypatch, tmp_path, kept_workers) -> _Kept:
    """Cancel a hash check of the lists ``first`` and ``second`` while it loads ``second``.

    The matches of ``first`` are committed then (``insert_hash_matches``
    commits each list); ``second`` has none yet.
    """
    import app.features.images.tab as images_module
    from app.services.matching_workers import HashCheckWorker
    from core.matching import ReferenceListManager

    _short_waits(monkeypatch, images_module)
    images_tab = window.main_tabs.widget(1).property("images_tab")
    evidence_id = int(images_tab.evidence_id)
    db_file = _evidence_db_file(window, evidence_id)
    _write(
        db_file,
        "INSERT INTO images(evidence_id, rel_path, filename, md5, first_discovered_by) VALUES (?, ?, ?, ?, ?)",
        [(evidence_id, "a.jpg", "a.jpg", _IMAGE_A, "test"), (evidence_id, "b.jpg", "b.jpg", _IMAGE_B, "test")],
    )
    _reference_lists(monkeypatch, tmp_path, "hashlists", {"first": [_IMAGE_A], "second": [_IMAGE_B]})
    reached, release = threading.Event(), threading.Event()
    load = ReferenceListManager.load_hashlist_with_version

    def held_load(self, name):
        if name == "second":
            reached.set()
            release.wait(TIMEOUT_MS / 1000)
        return load(self, name)

    monkeypatch.setattr(ReferenceListManager, "load_hashlist_with_version", held_load)
    terminated = _forbid_terminate(monkeypatch, HashCheckWorker)
    case_data = images_tab.case_data
    invalidate = case_data.invalidate_stats
    invalidated: List[int] = []

    def recorded_invalidate(evidence_id, categories=None):
        invalidated.append(evidence_id)
        invalidate(evidence_id, categories)

    monkeypatch.setattr(case_data, "invalidate_stats", recorded_invalidate)

    def check_database() -> None:
        # At the cancel, and again when the kept worker has ended
        assert invalidated == [evidence_id, evidence_id]
        # The matches of the list done before the cancel stay (issue #63);
        # the list in work has none
        assert _read(db_file, "SELECT list_name FROM hash_matches") == [("first",)]
        # A cancel that kept matches is partial (issue #168)
        assert _read(db_file, "SELECT exit_code, status, stdout, stderr FROM process_log WHERE task = 'hash_check'") == [
            (0, "partial", "matches=1",
             '{"error": "cancelled after 1 of 2 lists; the matches of those lists are kept"}')
        ]

    images_tab._start_hash_check(["first", "second"])
    kept = _Kept(images_tab._hash_check_worker, release, terminated, check_database)
    kept_workers.append(kept)
    assert reached.wait(TIMEOUT_MS / 1000)
    assert _read(db_file, "SELECT list_name FROM hash_matches") == [("first",)]

    images_tab._hash_check_progress.findChild(QPushButton).click()

    assert images_tab._hash_check_worker is None
    return kept


_FILE_COUNT = 250
_HELD_AT_FILE = 150


def _file_list_match_cancelled_while_held(window, qtbot, monkeypatch, tmp_path, kept_workers) -> _Kept:
    """Cancel a matching of the lists ``first`` and ``second`` in the middle of ``second``.

    ``first`` is committed then; 150 matches of ``second`` are written and not
    committed yet.
    """
    import app.features.file_list.tab as file_list_module
    from app.services.matching_workers import FileListMatchWorker
    from core.matching import ReferenceListManager, ReferenceListMatcher

    _short_waits(monkeypatch, file_list_module)
    tab = window.main_tabs.widget(1).property("file_list_tab")
    evidence_id = int(tab.evidence_id)
    db_file = _evidence_db_file(window, evidence_id)
    _write(
        db_file,
        "INSERT INTO file_list(evidence_id, file_path, file_name, import_timestamp) VALUES (?, ?, ?, ?)",
        [
            (evidence_id, f"/files/f{index:04d}.jpg", f"f{index:04d}.jpg", "2025-01-01T00:00:00Z")
            for index in range(_FILE_COUNT)
        ],
    )
    _reference_lists(monkeypatch, tmp_path, "filelists", {"first": ["*.jpg"], "second": ["f*"]})
    monkeypatch.setattr(tab, "ref_manager", ReferenceListManager(create_dirs=False))
    tab.refresh()
    qtbot.waitUntil(lambda: tab.model.rowCount() > 0, timeout=TIMEOUT_MS)

    class _Selector:
        def __init__(self, *args, **kwargs):
            pass

        def exec(self):
            return QDialog.Accepted

        def get_selected_lists(self):
            return ["first", "second"]

    monkeypatch.setattr(file_list_module, "ReferenceListSelectorDialog", _Selector)
    reached, release = threading.Event(), threading.Event()
    match = ReferenceListMatcher._match_wildcard

    def held_match(self, filename, pattern):
        if pattern == "f*" and filename == f"f{_HELD_AT_FILE:04d}.jpg":
            reached.set()
            release.wait(TIMEOUT_MS / 1000)
        return match(self, filename, pattern)

    monkeypatch.setattr(ReferenceListMatcher, "_match_wildcard", held_match)
    terminated = _forbid_terminate(monkeypatch, FileListMatchWorker)

    def check_database() -> None:
        assert _read(
            db_file, "SELECT reference_list_name, COUNT(*) FROM file_list_matches GROUP BY reference_list_name"
        ) == [("first", _FILE_COUNT)]

    tab.match_reference_lists()
    kept = _Kept(tab.match_worker, release, terminated, check_database)
    kept_workers.append(kept)
    assert reached.wait(TIMEOUT_MS / 1000)
    check_database()  # the matches of "second" so far are not committed

    tab.progress_dialog.findChild(QPushButton).click()

    assert tab.match_worker is None
    return kept


_DUPLICATE_GROUPS = 3


def _deduplication_closed_while_held(window, qtbot, monkeypatch, tmp_path, kept_workers, close="reject") -> _Kept:
    """Close Deduplicate URLs while it runs, after it merged its first group of duplicates.

    That merge is written and not committed yet.
    """
    import app.common.dialogs.deduplicate_urls as dedupe_module
    from app.common.dialogs.deduplicate_urls import DeduplicateUrlsDialog, DeduplicationExecuteWorker

    _short_waits(monkeypatch, dedupe_module)
    urls_tab = _urls_tab(window)
    evidence_id = int(urls_tab.evidence_id)
    db_file = _evidence_db_file(window, evidence_id)
    _write(
        db_file,
        "INSERT INTO urls(evidence_id, url, domain, discovered_by, source_path) VALUES (?, ?, ?, ?, ?)",
        [
            (evidence_id, f"https://dup.example/{group}", "dup.example", "dup_test", f"/source/{group}/{copy}")
            for group in range(_DUPLICATE_GROUPS)
            for copy in range(2)
        ],
    )
    before = _read(db_file, "SELECT id, url, source_path, occurrence_count FROM urls ORDER BY id")
    reached, release = threading.Event(), threading.Event()
    report = DeduplicationExecuteWorker._report_progress

    def held_report(self, current, total):
        if current == 2:
            reached.set()
            release.wait(TIMEOUT_MS / 1000)
        return report(self, current, total)

    monkeypatch.setattr(DeduplicationExecuteWorker, "_report_progress", held_report)
    terminated = _forbid_terminate(monkeypatch, DeduplicationExecuteWorker)
    monkeypatch.setattr(QMessageBox, "warning", staticmethod(lambda *args, **kwargs: QMessageBox.Yes))

    def check_database() -> None:
        assert _read(db_file, "SELECT id, url, source_path, occurrence_count FROM urls ORDER BY id") == before
        assert _read(
            db_file, "SELECT exit_code, stdout, stderr FROM process_log WHERE task = 'url_deduplication'"
        ) == [(1, None, "Cancelled; no URL was changed")]

    dialog = DeduplicateUrlsDialog(urls_tab.case_data, evidence_id, urls_tab)
    dialog.show()
    items = [dialog.sources_list.item(row) for row in range(dialog.sources_list.count())]
    [item for item in items if item.text() == "dup_test"][0].setSelected(True)
    # As the analysis leaves it
    dialog._analysis_result = {"duplicates": _DUPLICATE_GROUPS}
    dialog._analysis_config = dialog._get_config()
    dialog._execute_deduplication()
    kept = _Kept(dialog._execute_worker, release, terminated, check_database)
    kept_workers.append(kept)
    assert reached.wait(TIMEOUT_MS / 1000)
    assert _read(db_file, "SELECT COUNT(*) FROM urls WHERE discovered_by = 'dup_test'") == [(2 * _DUPLICATE_GROUPS,)]

    if close == "reject":
        dialog.reject()  # Escape
    else:
        dialog.close()  # the close button of the window

    assert dialog._execute_worker is None
    assert not dialog.isVisible()
    return kept


_CANCELLED_WHILE_HELD = {
    "hash_check": _hash_check_cancelled_while_held,
    "file_list_match": _file_list_match_cancelled_while_held,
    "deduplication": _deduplication_closed_while_held,
}


@pytest.mark.parametrize("place", sorted(_CANCELLED_WHILE_HELD))
def test_a_cancelled_worker_that_does_not_stop_in_time_is_kept_and_does_not_write_what_it_had_not_committed(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place
):
    """Kept, not ended by force; it ends by itself as cancelled and shows nothing."""
    with qtbot.capture_exceptions() as exceptions:
        kept = _CANCELLED_WHILE_HELD[place](case_window, qtbot, monkeypatch, tmp_path, kept_workers)
        boxes = _record_boxes(monkeypatch)

        _assert_kept(kept)
        _release_and_wait(kept)
        QCoreApplication.processEvents()

    assert exceptions == []
    assert boxes == []
    kept.check_database()


def test_closing_deduplicate_urls_with_the_window_button_keeps_its_worker(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers
):
    with qtbot.capture_exceptions() as exceptions:
        kept = _deduplication_closed_while_held(
            case_window, qtbot, monkeypatch, tmp_path, kept_workers, close="close"
        )
        boxes = _record_boxes(monkeypatch)

        _assert_kept(kept)
        _release_and_wait(kept)
        QCoreApplication.processEvents()

    assert exceptions == []
    assert boxes == []
    kept.check_database()


def test_a_cancelled_deduplication_whose_process_log_row_cannot_be_finished(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, caplog
):
    """The URLs stay unchanged, a warning says what is known, and no error is reported."""
    import logging

    import core.database.helpers as helpers_module

    def failing_finalize(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    # The run takes the function when it starts; only the end calls it
    monkeypatch.setattr(helpers_module, "finalize_process_log", failing_finalize)
    db_file = _evidence_db_file(case_window, int(_urls_tab(case_window).evidence_id))
    with qtbot.capture_exceptions() as exceptions, caplog.at_level(logging.WARNING):
        kept = _deduplication_closed_while_held(case_window, qtbot, monkeypatch, tmp_path, kept_workers)
        before = _read(db_file, "SELECT id, url, source_path, occurrence_count FROM urls ORDER BY id")
        boxes = _record_boxes(monkeypatch)

        _assert_kept(kept)
        _release_and_wait(kept)
        QCoreApplication.processEvents()

    assert exceptions == []
    assert boxes == []  # no error box: the worker emitted no error
    assert _read(db_file, "SELECT id, url, source_path, occurrence_count FROM urls ORDER BY id") == before
    assert _read(db_file, "SELECT exit_code, finished_at_utc FROM process_log WHERE task = 'url_deduplication'") == [
        (None, None)
    ]
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any(
        "cancelled; no URL was changed; its process log row could not be finished: database is locked" in message
        for message in warnings
    ), warnings


def test_closing_deduplicate_urls_keeps_an_analysis_that_does_not_end_and_drops_its_result(
    case_window, monkeypatch, kept_workers
):
    import app.common.dialogs.deduplicate_urls as dedupe_module
    from app.common.dialogs.deduplicate_urls import DeduplicateUrlsDialog, DeduplicationAnalyzeWorker

    _short_waits(monkeypatch, dedupe_module)
    urls_tab = _urls_tab(case_window)
    case_data = urls_tab.case_data
    reached, release = threading.Event(), threading.Event()
    analyze = case_data.analyze_url_duplicates

    def held_analyze(*args, **kwargs):
        reached.set()
        release.wait(TIMEOUT_MS / 1000)
        return analyze(*args, **kwargs)

    monkeypatch.setattr(case_data, "analyze_url_duplicates", held_analyze)
    terminated = _forbid_terminate(monkeypatch, DeduplicationAnalyzeWorker)
    dialog = DeduplicateUrlsDialog(case_data, int(urls_tab.evidence_id), urls_tab)
    dialog.show()
    dialog.sources_list.selectAll()
    dialog._analyze()
    kept = _Kept(dialog._analyze_worker, release, terminated, lambda: None)
    kept_workers.append(kept)
    assert reached.wait(TIMEOUT_MS / 1000)

    dialog.reject()

    assert dialog._analyze_worker is None
    _assert_kept(kept)
    _release_and_wait(kept)
    assert dialog._analysis_result is None
    assert not dialog.deduplicate_button.isEnabled()


class _HeldRecordingInterruption(_HeldWorker):
    """A held worker that records ``requestInterruption()``."""

    def __init__(self) -> None:
        super().__init__()
        self.interruptions: List[bool] = []

    def requestInterruption(self) -> None:
        self.interruptions.append(True)
        super().requestInterruption()


def test_hash_check_that_ends_normally_does_not_run_the_cancel_path(case_window, qtbot, monkeypatch, tmp_path):
    import shiboken6

    import app.features.images.tab as images_module
    from app.services.matching_workers import HashCheckWorker

    window = case_window
    images_tab = window.main_tabs.widget(1).property("images_tab")
    evidence_id = int(images_tab.evidence_id)
    db_file = _evidence_db_file(window, evidence_id)
    _write(
        db_file,
        "INSERT INTO images(evidence_id, rel_path, filename, md5, first_discovered_by) VALUES (?, ?, ?, ?, ?)",
        [(evidence_id, "a.jpg", "a.jpg", _IMAGE_A, "test"), (evidence_id, "b.jpg", "b.jpg", _IMAGE_B, "test")],
    )
    _reference_lists(monkeypatch, tmp_path, "hashlists", {"first": [_IMAGE_A], "second": [_IMAGE_B]})
    cancels: List[bool] = []
    monkeypatch.setattr(images_module.ImagesTab, "_cancel_hash_check_worker", lambda self: cancels.append(True))
    interruptions: List[bool] = []
    monkeypatch.setattr(HashCheckWorker, "requestInterruption", lambda self: interruptions.append(True))
    terminated = _forbid_terminate(monkeypatch, HashCheckWorker)
    boxes: List[str] = []
    monkeypatch.setattr(QMessageBox, "information", staticmethod(lambda *args: boxes.append(args[1])))

    images_tab._start_hash_check(["first", "second"])
    worker = images_tab._hash_check_worker
    qtbot.waitUntil(lambda: boxes == ["Hash Check Complete"], timeout=TIMEOUT_MS)

    assert cancels == []
    assert interruptions == []
    assert terminated == []
    assert images_tab._hash_check_worker is None
    assert not shiboken6.isValid(worker) or worker.wait(TIMEOUT_MS)
    assert _read(db_file, "SELECT list_name FROM hash_matches ORDER BY list_name") == [("first",), ("second",)]
    assert _read(db_file, "SELECT exit_code, stdout FROM process_log WHERE task = 'hash_check'") == [
        (0, "matches=2")
    ]


@pytest.mark.parametrize("outcome", ["finished", "error"])
def test_hash_check_whose_thread_runs_on_after_its_result_is_kept(case_window, held_worker, monkeypatch, outcome):
    """Closing the progress dialog after the result is not a cancel; the thread is kept until it ends."""
    from PySide6.QtWidgets import QProgressDialog

    import app.features.images.tab as images_module

    _short_waits(monkeypatch, images_module)
    images_tab = case_window.main_tabs.widget(1).property("images_tab")
    boxes: List[str] = []
    for name in ("information", "critical"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(lambda *args, name=name: boxes.append(name)))
    monkeypatch.setattr(images_tab, "_populate_filters", lambda: None)
    worker = held_worker(_HeldRecordingInterruption)
    images_tab._hash_check_worker = worker
    # As _start_hash_check sets them up
    images_tab._hash_check_progress = QProgressDialog(
        "Checking images against hash lists...", "Cancel", 0, 100, images_tab
    )
    images_tab._hash_check_progress.canceled.connect(images_tab._cancel_hash_check_worker)

    if outcome == "finished":
        images_tab._on_hash_check_finished({"first": 1})
    else:
        images_tab._on_hash_check_error("failed")

    assert images_tab._hash_check_worker is None
    assert boxes == ["information" if outcome == "finished" else "critical"]
    assert worker.interruptions == []
    _assert_kept_then_released(worker)


@pytest.mark.parametrize("place", sorted(_CANCELLED_WHILE_HELD))
def test_open_case_is_refused_while_a_cancelled_worker_still_ends(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place
):
    window = case_window
    monkeypatch.setattr(main_module, "CASE_CHANGE_WAIT_MS", 200, raising=False)
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    manager = window.db_manager
    kept = _CANCELLED_WHILE_HELD[place](window, qtbot, monkeypatch, tmp_path, kept_workers)
    boxes = _record_boxes(monkeypatch)

    window._open_case_file_dialog()

    assert window.warnings == [(
        "Case Not Opened",
        "Background work of the open case is still running and may still use its databases:\n\n"
        "• Work of an evidence tab that was told to stop and has not ended yet\n\n"
        "The open case stays open, but the background work of its evidence tabs was stopped. "
        "Try again in a moment, or open the case again to go on working with it.",
    )]
    assert window.db_manager is manager
    assert window.case_db_path == Path(window.case_fixture.case_db_path).resolve()
    _assert_kept(kept)
    _release_and_wait(kept)
    QCoreApplication.processEvents()
    assert boxes == []
    kept.check_database()


@pytest.mark.parametrize("place", sorted(_CANCELLED_WHILE_HELD))
def test_open_case_waits_for_a_cancelled_worker_that_still_ends(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place
):
    window = case_window
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    kept = _CANCELLED_WHILE_HELD[place](window, qtbot, monkeypatch, tmp_path, kept_workers)
    boxes = _record_boxes(monkeypatch)
    _assert_kept(kept)
    waits: List[bool] = []

    def released_then_waited(timeout_ms: int) -> bool:
        # The worker ends during the wait of the change of case
        waits.append(kept.worker.isRunning())
        kept.release.set()
        return wait_for_retiring_threads(timeout_ms)

    monkeypatch.setattr(main_module, "wait_for_retiring_threads", released_then_waited)

    window._open_case_file_dialog()

    _wait_opened(qtbot, window, window.other_case)
    assert waits[0] is True
    assert window.warnings == []
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
    from app.services import query_loader

    assert kept.worker not in query_loader._retiring_threads
    assert kept.terminated == []
    assert boxes == []
    kept.check_database()


# A Cancel or close that comes after the last stop point does not stop the
# run: it ends normally and its result or its error is shown (issue #202)


class _HeldAtItsEnd(_Kept):
    """A real worker held after its last stop point until ``release`` is set."""

    def __init__(self, worker, release, terminated, check_database, *, module, stop, refreshed, result_box, error_box):
        super().__init__(worker, release, terminated, check_database)
        self.module = module
        self.stop = stop
        self.refreshed = refreshed
        self.result_box = result_box
        self.error_box = error_box


_FAILURE = "disk I/O error"


def _hash_check_held_at_its_end(window, qtbot, monkeypatch, tmp_path, kept_workers, fail) -> _HeldAtItsEnd:
    """A hash check of ``first`` and ``second`` held in the end of its process_log row, after both lists."""
    import app.features.images.tab as images_module
    import app.services.matching_workers as workers_module
    from app.services.matching_workers import HashCheckWorker

    images_tab = window.main_tabs.widget(1).property("images_tab")
    evidence_id = int(images_tab.evidence_id)
    db_file = _evidence_db_file(window, evidence_id)
    _write(
        db_file,
        "INSERT INTO images(evidence_id, rel_path, filename, md5, first_discovered_by) VALUES (?, ?, ?, ?, ?)",
        [(evidence_id, "a.jpg", "a.jpg", _IMAGE_A, "test"), (evidence_id, "b.jpg", "b.jpg", _IMAGE_B, "test")],
    )
    _reference_lists(monkeypatch, tmp_path, "hashlists", {"first": [_IMAGE_A], "second": [_IMAGE_B]})
    reached, release = threading.Event(), threading.Event()
    finalize = workers_module.finalize_process_log
    calls: List[int] = []

    def held_finalize(conn, log_id, **kwargs):
        calls.append(kwargs["exit_code"])
        if len(calls) == 1:
            reached.set()
            release.wait(TIMEOUT_MS / 1000)
            if fail:
                raise sqlite3.OperationalError(_FAILURE)
        return finalize(conn, log_id, **kwargs)

    monkeypatch.setattr(workers_module, "finalize_process_log", held_finalize)
    terminated = _forbid_terminate(monkeypatch, HashCheckWorker)
    populated: List[bool] = []
    monkeypatch.setattr(images_tab, "_populate_filters", lambda: populated.append(True))
    lookups: List[bool] = []
    images_tab.hashLookupFinished.connect(lambda: lookups.append(True))

    def check_database() -> None:
        assert _read(db_file, "SELECT list_name FROM hash_matches ORDER BY list_name") == [("first",), ("second",)]
        # An error after the matches were kept is partial (issue #168)
        expected = (
            (0, "partial", "matches=2", json.dumps({"error": _FAILURE})) if fail
            else (0, "success", "matches=2", "")
        )
        assert _read(db_file, "SELECT exit_code, status, stdout, stderr FROM process_log WHERE task = 'hash_check'") == [
            expected
        ]

    images_tab._start_hash_check(["first", "second"])
    held = _HeldAtItsEnd(
        images_tab._hash_check_worker,
        release,
        terminated,
        check_database,
        module=images_module,
        stop=lambda: images_tab._hash_check_progress.findChild(QPushButton).click(),
        refreshed=lambda: populated == [True] and lookups == [True],
        result_box=("information", "Hash Check Complete"),
        error_box=("critical", "Hash Check Error"),
    )
    kept_workers.append(held)
    assert reached.wait(TIMEOUT_MS / 1000)
    return held


def _file_list_match_held_at_its_end(window, qtbot, monkeypatch, tmp_path, kept_workers, fail) -> _HeldAtItsEnd:
    """A matching of ``first`` held after the commit of that list, its last."""
    import app.features.file_list.tab as file_list_module
    from app.services.matching_workers import FileListMatchWorker
    from core.matching import ReferenceListManager, ReferenceListMatcher

    tab = window.main_tabs.widget(1).property("file_list_tab")
    evidence_id = int(tab.evidence_id)
    db_file = _evidence_db_file(window, evidence_id)
    _write(
        db_file,
        "INSERT INTO file_list(evidence_id, file_path, file_name, import_timestamp) VALUES (?, ?, ?, ?)",
        [
            (evidence_id, f"/files/f{index:04d}.jpg", f"f{index:04d}.jpg", "2025-01-01T00:00:00Z")
            for index in range(_FILE_COUNT)
        ],
    )
    _reference_lists(monkeypatch, tmp_path, "filelists", {"first": ["*.jpg"]})
    monkeypatch.setattr(tab, "ref_manager", ReferenceListManager(create_dirs=False))
    tab.refresh()
    qtbot.waitUntil(lambda: tab.model.rowCount() > 0, timeout=TIMEOUT_MS)

    class _Selector:
        def __init__(self, *args, **kwargs):
            pass

        def exec(self):
            return QDialog.Accepted

        def get_selected_lists(self):
            return ["first"]

    monkeypatch.setattr(file_list_module, "ReferenceListSelectorDialog", _Selector)
    reached, release = threading.Event(), threading.Event()
    rebuild = ReferenceListMatcher._rebuild_filter_cache

    def held_rebuild(self):
        reached.set()
        release.wait(TIMEOUT_MS / 1000)
        if fail:
            raise sqlite3.OperationalError(_FAILURE)
        return rebuild(self)

    monkeypatch.setattr(ReferenceListMatcher, "_rebuild_filter_cache", held_rebuild)
    terminated = _forbid_terminate(monkeypatch, FileListMatchWorker)
    refreshes: List[bool] = []
    monkeypatch.setattr(tab, "_refresh_after_match", lambda: refreshes.append(True))

    def check_database() -> None:
        assert _read(
            db_file, "SELECT reference_list_name, COUNT(*) FROM file_list_matches GROUP BY reference_list_name"
        ) == [("first", _FILE_COUNT)]

    tab.match_reference_lists()
    held = _HeldAtItsEnd(
        tab.match_worker,
        release,
        terminated,
        check_database,
        module=file_list_module,
        stop=lambda: tab.progress_dialog.findChild(QPushButton).click(),
        refreshed=lambda: refreshes == [True],
        result_box=("information", "Matching Complete"),
        error_box=("critical", "Match Error"),
    )
    kept_workers.append(held)
    assert reached.wait(TIMEOUT_MS / 1000)
    return held


def _deduplication_held_at_its_end(
    window, qtbot, monkeypatch, tmp_path, kept_workers, fail, call_through=False
) -> _HeldAtItsEnd:
    """A deduplication held after the helper committed its merges, its REINDEX statements and its count.

    With ``fail`` it is held where the helper starts instead, and the helper
    raises then without changing anything: an error comes before the one
    commit of the helper (issue #211). With ``call_through`` the URLs tab
    really refreshes (and the refresh is recorded).
    """
    import app.common.dialogs.deduplicate_urls as dedupe_module
    import core.database.helpers as helpers_module
    from app.common.dialogs.deduplicate_urls import DeduplicateUrlsDialog, DeduplicationExecuteWorker

    urls_tab = _urls_tab(window)
    evidence_id = int(urls_tab.evidence_id)
    db_file = _evidence_db_file(window, evidence_id)
    _write(
        db_file,
        "INSERT INTO urls(evidence_id, url, domain, discovered_by, source_path) VALUES (?, ?, ?, ?, ?)",
        [
            (evidence_id, f"https://dup.example/{group}", "dup.example", "dup_test", f"/source/{group}/{copy}")
            for group in range(_DUPLICATE_GROUPS)
            for copy in range(2)
        ],
    )
    reached, release = threading.Event(), threading.Event()
    dedupe = helpers_module.deduplicate_urls

    def held_dedupe(*args, **kwargs):
        if fail:
            reached.set()
            release.wait(TIMEOUT_MS / 1000)
            raise sqlite3.OperationalError(_FAILURE)
        result = dedupe(*args, **kwargs)
        reached.set()
        release.wait(TIMEOUT_MS / 1000)
        return result

    monkeypatch.setattr(helpers_module, "deduplicate_urls", held_dedupe)
    terminated = _forbid_terminate(monkeypatch, DeduplicationExecuteWorker)
    monkeypatch.setattr(QMessageBox, "warning", staticmethod(lambda *args, **kwargs: QMessageBox.Yes))
    url_refreshes: List[bool] = []
    refresh = urls_tab.refresh

    def recorded_refresh():
        url_refreshes.append(True)
        if call_through:
            refresh()

    monkeypatch.setattr(urls_tab, "refresh", recorded_refresh)
    completed: List[bool] = []

    def check_database() -> None:
        # The merges were committed by the helper; an error is rolled back (issue #211)
        expected_rows = 2 * _DUPLICATE_GROUPS if fail else _DUPLICATE_GROUPS
        assert _read(db_file, "SELECT COUNT(*) FROM urls WHERE discovered_by = 'dup_test'") == [(expected_rows,)]
        expected = (1, f"{_FAILURE}; no URL was changed") if fail else (0, None)
        assert _read(db_file, "SELECT exit_code, stderr FROM process_log WHERE task = 'url_deduplication'") == [
            expected
        ]

    dialog = DeduplicateUrlsDialog(urls_tab.case_data, evidence_id, urls_tab)
    # As the URLs tab connects it
    dialog.deduplication_complete.connect(urls_tab._on_deduplication_complete)
    dialog.deduplication_complete.connect(lambda: completed.append(True))
    dialog.show()
    items = [dialog.sources_list.item(row) for row in range(dialog.sources_list.count())]
    [item for item in items if item.text() == "dup_test"][0].setSelected(True)
    dialog._analysis_result = {"duplicates": _DUPLICATE_GROUPS}
    dialog._analysis_config = dialog._get_config()
    dialog._execute_deduplication()
    held = _HeldAtItsEnd(
        dialog._execute_worker,
        release,
        terminated,
        check_database,
        module=dedupe_module,
        stop=dialog.reject,
        refreshed=lambda: completed == [True] and url_refreshes == [True],
        result_box=("information", "Deduplication Complete"),
        error_box=("critical", "Deduplication Failed"),
    )
    held.completed = completed
    held.url_refreshes = url_refreshes
    kept_workers.append(held)
    assert reached.wait(TIMEOUT_MS / 1000)
    return held


_HELD_AT_ITS_END = {
    "hash_check": _hash_check_held_at_its_end,
    "file_list_match": _file_list_match_held_at_its_end,
    "deduplication": _deduplication_held_at_its_end,
}


def _stop_held_at_its_end(held: _HeldAtItsEnd, monkeypatch, ending: str) -> None:
    """Ask the held worker to stop; it ends within the wait of the stop, or it is kept and ends later."""
    from app.services import query_loader

    if ending == "within_the_wait":

        def released_then_waited(worker, timeout_ms, name):
            held.release.set()
            return wait_or_retire(worker, TIMEOUT_MS, name)

        monkeypatch.setattr(held.module, "wait_or_retire", released_then_waited)
        held.stop()
        assert not held.worker.isRunning()
        assert held.worker not in query_loader._retiring_threads
        assert held.terminated == []
    else:
        _short_waits(monkeypatch, held.module)
        held.stop()
        _assert_kept(held)
        _release_and_wait(held)


@pytest.mark.parametrize("ending", ["within_the_wait", "kept"])
@pytest.mark.parametrize("place", sorted(_HELD_AT_ITS_END))
def test_a_run_past_its_last_stop_point_ends_normally_and_shows_its_result(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place, ending
):
    with qtbot.capture_exceptions() as exceptions:
        held = _HELD_AT_ITS_END[place](case_window, qtbot, monkeypatch, tmp_path, kept_workers, fail=False)
        boxes = _record_boxes(monkeypatch)

        _stop_held_at_its_end(held, monkeypatch, ending)
        qtbot.waitUntil(held.refreshed, timeout=TIMEOUT_MS)
        QCoreApplication.processEvents()

    assert exceptions == []
    assert boxes == [held.result_box]
    assert held.refreshed()
    held.check_database()


@pytest.mark.parametrize("ending", ["within_the_wait", "kept"])
@pytest.mark.parametrize("place", sorted(_HELD_AT_ITS_END))
def test_a_real_error_after_the_stop_is_shown(case_window, qtbot, monkeypatch, tmp_path, kept_workers, place, ending):
    with qtbot.capture_exceptions() as exceptions:
        held = _HELD_AT_ITS_END[place](case_window, qtbot, monkeypatch, tmp_path, kept_workers, fail=True)
        boxes = _record_boxes(monkeypatch)

        _stop_held_at_its_end(held, monkeypatch, ending)
        qtbot.waitUntil(lambda: boxes != [], timeout=TIMEOUT_MS)
        QCoreApplication.processEvents()

    assert exceptions == []
    assert boxes == [held.error_box]
    held.check_database()


# A result belongs to the run that sent it: one of a run stopped by Cancel
# does not touch the run of the tab, and none is shown after shutdown()
# (issue #202)


class _Gate:
    """Holds one call in its thread until ``release`` is set; with ``fail`` it raises then."""

    def __init__(self, fail: bool = False) -> None:
        self.reached = threading.Event()
        self.release = threading.Event()
        self.fail = fail

    def hold(self) -> None:
        self.reached.set()
        self.release.wait(TIMEOUT_MS / 1000)
        if self.fail:
            raise sqlite3.OperationalError(_FAILURE)


class _GatedRuns:
    """Runs of one kind on a tab; the n-th run is held at ``gates[n]`` (where: see the set-up functions)."""

    def __init__(self, **fields) -> None:
        self.__dict__.update(fields)

    def cancel(self) -> None:
        self.dialog().findChild(QPushButton).click()


def _gated_hash_checks(window, qtbot, monkeypatch, tmp_path, kept_workers, gates, call_through) -> _GatedRuns:
    """Hash checks of ``first`` and ``second``, held in the end of their process_log row."""
    import app.features.images.tab as images_module
    import app.services.matching_workers as matching_module
    from app.services.matching_workers import HashCheckWorker

    images_tab = window.main_tabs.widget(1).property("images_tab")
    evidence_id = int(images_tab.evidence_id)
    _write(
        _evidence_db_file(window, evidence_id),
        "INSERT INTO images(evidence_id, rel_path, filename, md5, first_discovered_by) VALUES (?, ?, ?, ?, ?)",
        [(evidence_id, "a.jpg", "a.jpg", _IMAGE_A, "test"), (evidence_id, "b.jpg", "b.jpg", _IMAGE_B, "test")],
    )
    _reference_lists(monkeypatch, tmp_path, "hashlists", {"first": [_IMAGE_A], "second": [_IMAGE_B]})
    kept_workers.extend(gates)
    finalize = matching_module.finalize_process_log
    normal_ends: List[int] = []

    def gated_finalize(conn, log_id, **kwargs):
        # The normal end writes exit code 0; the row of an error (exit code 1) is not held
        if kwargs["exit_code"] == 0:
            index = len(normal_ends)
            normal_ends.append(index)
            if index < len(gates):
                gates[index].hold()
        return finalize(conn, log_id, **kwargs)

    monkeypatch.setattr(matching_module, "finalize_process_log", gated_finalize)
    terminated = _forbid_terminate(monkeypatch, HashCheckWorker)
    refreshes: List[str] = []
    populate = images_tab._populate_filters

    def recorded_populate():
        refreshes.append("populate")
        if call_through:
            populate()

    monkeypatch.setattr(images_tab, "_populate_filters", recorded_populate)
    images_tab.hashLookupFinished.connect(lambda: refreshes.append("lookup"))

    def start():
        images_tab._start_hash_check(["first", "second"])
        return images_tab._hash_check_worker

    return _GatedRuns(
        tab=images_tab,
        module=images_module,
        gates=gates,
        start=start,
        worker=lambda: images_tab._hash_check_worker,
        dialog=lambda: images_tab._hash_check_progress,
        stopped=lambda: images_tab._stopped_hash_check_workers,
        unheard=lambda: images_tab._unheard_hash_check_workers,
        refreshes=refreshes,
        one_refresh=["populate", "lookup"],
        started_workers=lambda: [w for w in (images_tab._filter_worker,) if w is not None],
        terminated=terminated,
        result_box=("information", "Hash Check Complete"),
        error_box=("critical", "Hash Check Error"),
    )


def _gated_file_list_matches(window, qtbot, monkeypatch, tmp_path, kept_workers, gates, call_through) -> _GatedRuns:
    """Matchings of ``first``: the first is held after the commit of that list, its last; a later
    one before the list, as its progress dialog closes itself at 100 % (``setAutoClose``) and a
    write of it would make the first one wait."""
    import app.features.file_list.tab as file_list_module
    from app.services.matching_workers import FileListMatchWorker
    from core.matching import ReferenceListManager, ReferenceListMatcher

    tab = window.main_tabs.widget(1).property("file_list_tab")
    evidence_id = int(tab.evidence_id)
    _write(
        _evidence_db_file(window, evidence_id),
        "INSERT INTO file_list(evidence_id, file_path, file_name, import_timestamp) VALUES (?, ?, ?, ?)",
        [
            (evidence_id, f"/files/f{index:04d}.jpg", f"f{index:04d}.jpg", "2025-01-01T00:00:00Z")
            for index in range(_FILE_COUNT)
        ],
    )
    _reference_lists(monkeypatch, tmp_path, "filelists", {"first": ["*.jpg"]})
    monkeypatch.setattr(tab, "ref_manager", ReferenceListManager(create_dirs=False))
    tab.refresh()
    qtbot.waitUntil(lambda: tab.model.rowCount() > 0, timeout=TIMEOUT_MS)

    class _Selector:
        def __init__(self, *args, **kwargs):
            pass

        def exec(self):
            return QDialog.Accepted

        def get_selected_lists(self):
            return ["first"]

    monkeypatch.setattr(file_list_module, "ReferenceListSelectorDialog", _Selector)
    kept_workers.extend(gates)
    rebuild = ReferenceListMatcher._rebuild_filter_cache
    rebuilds: List[int] = []

    def gated_rebuild(self):
        index = len(rebuilds)
        rebuilds.append(index)
        if index == 0 and gates:
            gates[0].hold()
        return rebuild(self)

    load = ReferenceListManager.load_filelist
    loads: List[int] = []

    def gated_load(self, name):
        index = len(loads)
        loads.append(index)
        if 0 < index < len(gates):
            gates[index].hold()
        return load(self, name)

    monkeypatch.setattr(ReferenceListMatcher, "_rebuild_filter_cache", gated_rebuild)
    monkeypatch.setattr(ReferenceListManager, "load_filelist", gated_load)
    terminated = _forbid_terminate(monkeypatch, FileListMatchWorker)
    refreshes: List[str] = []
    refresh = tab._refresh_after_match

    def recorded_refresh():
        refreshes.append("refresh")
        if call_through:
            refresh()

    monkeypatch.setattr(tab, "_refresh_after_match", recorded_refresh)

    def start():
        tab.match_reference_lists()
        return tab.match_worker

    return _GatedRuns(
        tab=tab,
        module=file_list_module,
        gates=gates,
        start=start,
        worker=lambda: tab.match_worker,
        dialog=lambda: tab.progress_dialog,
        stopped=lambda: tab._stopped_match_workers,
        unheard=lambda: tab._unheard_match_workers,
        refreshes=refreshes,
        one_refresh=["refresh"],
        started_workers=lambda: [
            w for w in (getattr(tab, "_refresh_worker", None), tab._filter_worker) if w is not None
        ],
        terminated=terminated,
        result_box=("information", "Matching Complete"),
        error_box=("critical", "Match Error"),
    )


_GATED_RUNS = {
    "hash_check": _gated_hash_checks,
    "file_list_match": _gated_file_list_matches,
}


def _gated_runs(place, window, qtbot, monkeypatch, tmp_path, kept_workers, gates, call_through=False) -> _GatedRuns:
    return _GATED_RUNS[place](window, qtbot, monkeypatch, tmp_path, kept_workers, gates, call_through)


def _end_the_run_of_the_tab(runs: _GatedRuns, qtbot, boxes, new_dialog, earlier_boxes: int) -> None:
    """Release the held run of the tab: it ends normally with its own box and refresh."""
    runs.gates[-1].release.set()
    qtbot.waitUntil(lambda: len(boxes) == earlier_boxes + 1, timeout=TIMEOUT_MS)
    qtbot.waitUntil(lambda: len(runs.refreshes) == len(runs.one_refresh) * (earlier_boxes + 1), timeout=TIMEOUT_MS)
    assert boxes[-1] == runs.result_box
    assert runs.worker() is None
    assert not new_dialog.isVisible()


@pytest.mark.parametrize("place", sorted(_GATED_RUNS))
def test_the_result_of_a_stopped_run_does_not_touch_the_next_run_of_the_tab(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place
):
    """It arrives while the next run is in progress: its box is shown, the next run goes on."""
    with qtbot.capture_exceptions() as exceptions:
        runs = _gated_runs(place, case_window, qtbot, monkeypatch, tmp_path, kept_workers, [_Gate(), _Gate()])
        boxes = _record_boxes(monkeypatch)
        _short_waits(monkeypatch, runs.module)
        stopped = weakref.ref(runs.start())
        assert runs.gates[0].reached.wait(TIMEOUT_MS / 1000)
        runs.cancel()
        assert runs.worker() is None
        assert stopped() in runs.stopped()
        new_worker = runs.start()
        new_dialog = runs.dialog()
        assert runs.gates[1].reached.wait(TIMEOUT_MS / 1000)

        runs.gates[0].release.set()
        qtbot.waitUntil(lambda: boxes == [runs.result_box], timeout=TIMEOUT_MS)
        qtbot.waitUntil(lambda: runs.refreshes == runs.one_refresh, timeout=TIMEOUT_MS)

        assert runs.worker() is new_worker
        assert runs.dialog() is new_dialog
        assert new_dialog.isVisible()
        assert new_worker.isRunning()
        assert runs.stopped() == []

        _end_the_run_of_the_tab(runs, qtbot, boxes, new_dialog, earlier_boxes=1)

    assert exceptions == []
    assert boxes == [runs.result_box, runs.result_box]
    assert runs.terminated == []


@pytest.mark.parametrize("place", sorted(_GATED_RUNS))
def test_a_stopped_run_that_ended_in_the_wait_of_the_cancel_is_told_apart_from_the_next_run(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place
):
    """Its result is still queued when the next run starts: no list of the tab lets go of it."""
    with qtbot.capture_exceptions() as exceptions:
        runs = _gated_runs(place, case_window, qtbot, monkeypatch, tmp_path, kept_workers, [_Gate(), _Gate()])
        boxes = _record_boxes(monkeypatch)
        stopped = weakref.ref(runs.start())
        assert runs.gates[0].reached.wait(TIMEOUT_MS / 1000)

        def released_then_waited(worker, timeout_ms, name):
            runs.gates[0].release.set()
            return wait_or_retire(worker, TIMEOUT_MS, name)

        monkeypatch.setattr(runs.module, "wait_or_retire", released_then_waited)
        runs.cancel()
        assert not stopped().isRunning()
        _short_waits(monkeypatch, runs.module)
        new_worker = runs.start()
        new_dialog = runs.dialog()

        # No event was handled since the stopped run ended
        assert boxes == []
        assert stopped() in runs.stopped()
        assert runs.gates[1].reached.wait(TIMEOUT_MS / 1000)
        qtbot.waitUntil(lambda: boxes == [runs.result_box], timeout=TIMEOUT_MS)
        qtbot.waitUntil(lambda: runs.refreshes == runs.one_refresh, timeout=TIMEOUT_MS)

        assert runs.worker() is new_worker
        assert runs.dialog() is new_dialog
        assert new_dialog.isVisible()
        assert runs.stopped() == []

        _end_the_run_of_the_tab(runs, qtbot, boxes, new_dialog, earlier_boxes=1)

    assert exceptions == []
    assert boxes == [runs.result_box, runs.result_box]
    assert runs.terminated == []


@pytest.mark.parametrize("outcome", ["finished", "error"])
@pytest.mark.parametrize("run", ["of_the_tab", "stopped"])
@pytest.mark.parametrize("place", sorted(_GATED_RUNS))
def test_a_result_queued_before_shutdown_is_ignored(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place, run, outcome
):
    """No box, no refresh and no worker started after shutdown()."""
    with qtbot.capture_exceptions() as exceptions:
        runs = _gated_runs(
            place, case_window, qtbot, monkeypatch, tmp_path, kept_workers,
            [_Gate(fail=outcome == "error")], call_through=True,
        )
        boxes = _record_boxes(monkeypatch)
        _short_waits(monkeypatch, runs.module)
        worker = weakref.ref(runs.start())
        assert runs.gates[0].reached.wait(TIMEOUT_MS / 1000)
        if run == "stopped":
            runs.cancel()
            assert worker() in runs.stopped()
        runs.gates[0].release.set()
        assert worker().wait(TIMEOUT_MS)
        assert boxes == []  # queued, not handled yet

        runs.tab.shutdown()

        assert worker() in runs.unheard()
        assert runs.stopped() == []
        assert runs.started_workers() == []
        QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
        qtbot.wait(100)

    assert exceptions == []
    assert boxes == []
    assert runs.refreshes == []
    assert runs.started_workers() == []
    assert runs.terminated == []


@pytest.mark.parametrize("place", sorted(_GATED_RUNS))
def test_a_tab_used_again_after_shutdown_shows_the_result_of_its_new_run(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, place
):
    """A refused change of case leaves the shut-down tabs standing; a new run on one ends normally."""
    with qtbot.capture_exceptions() as exceptions:
        runs = _gated_runs(place, case_window, qtbot, monkeypatch, tmp_path, kept_workers, [_Gate()])
        boxes = _record_boxes(monkeypatch)
        _short_waits(monkeypatch, runs.module)
        unheard = weakref.ref(runs.start())
        assert runs.gates[0].reached.wait(TIMEOUT_MS / 1000)
        runs.tab.shutdown()
        assert unheard() in runs.unheard()
        runs.gates[0].release.set()
        assert unheard().wait(TIMEOUT_MS)

        runs.start()  # not held: only the first run has a gate
        new_dialog = runs.dialog()
        qtbot.waitUntil(lambda: boxes == [runs.result_box], timeout=TIMEOUT_MS)
        qtbot.waitUntil(lambda: runs.refreshes == runs.one_refresh, timeout=TIMEOUT_MS)
        qtbot.wait(100)

    assert exceptions == []
    assert boxes == [runs.result_box]
    assert runs.refreshes == runs.one_refresh
    assert runs.worker() is None
    assert not new_dialog.isVisible()
    assert runs.terminated == []


# The same for a deduplication: its result is not shown after shutdown() of
# its URLs tab (issue #202)


def _load_urls_tab(qtbot, urls_tab) -> None:
    """Load the URLs tab as when it is first shown, so that a refresh loads again."""
    urls_tab._perform_deferred_load()
    qtbot.waitUntil(
        lambda: not urls_tab._load_pending
        and not urls_tab._data_loading
        and not urls_tab._filters_loading
        and urls_tab._filter_worker is None,
        timeout=TIMEOUT_MS,
    )


def _urls_tab_workers(urls_tab) -> list:
    """The workers a refresh of the URLs tab starts."""
    return [
        worker
        for worker in (
            urls_tab._filter_worker,
            urls_tab._url_loader,
            urls_tab._count_loader,
            urls_tab._group_loader,
            urls_tab._child_loader,
        )
        if worker is not None
    ]


@pytest.mark.parametrize("outcome", ["finished", "error"])
def test_a_deduplication_result_after_the_urls_tab_was_shut_down_is_ignored(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, outcome
):
    """No box, no ``deduplication_complete``, no refresh and no worker of the tab started."""
    import app.common.dialogs.deduplicate_urls as dedupe_module

    urls_tab = _urls_tab(case_window)
    with qtbot.capture_exceptions() as exceptions:
        held = _deduplication_held_at_its_end(
            case_window, qtbot, monkeypatch, tmp_path, kept_workers, fail=outcome == "error", call_through=True
        )
        _load_urls_tab(qtbot, urls_tab)
        boxes = _record_boxes(monkeypatch)
        _short_waits(monkeypatch, dedupe_module)
        held.stop()
        _assert_kept(held)

        urls_tab.shutdown()

        assert _urls_tab_workers(urls_tab) == []
        held.release.set()
        assert held.worker.wait(TIMEOUT_MS)
        QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
        qtbot.wait(100)

    assert exceptions == []
    assert boxes == []
    assert held.completed == []
    assert held.url_refreshes == []
    assert _urls_tab_workers(urls_tab) == []
    assert held.terminated == []


@pytest.mark.parametrize("outcome", ["finished", "error"])
def test_a_deduplication_that_ends_in_the_wait_of_a_change_of_case_shows_nothing(
    case_window, qtbot, monkeypatch, tmp_path, kept_workers, outcome
):
    """The kept worker ends while Open Case waits for it: the new case opens, nothing is shown."""
    import app.common.dialogs.deduplicate_urls as dedupe_module

    window = case_window
    urls_tab = _urls_tab(window)
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    with qtbot.capture_exceptions() as exceptions:
        held = _deduplication_held_at_its_end(
            window, qtbot, monkeypatch, tmp_path, kept_workers, fail=outcome == "error", call_through=True
        )
        _load_urls_tab(qtbot, urls_tab)
        boxes = _record_boxes(monkeypatch)
        _short_waits(monkeypatch, dedupe_module)
        held.stop()
        _assert_kept(held)
        waits: List[bool] = []

        def released_then_waited(timeout_ms: int) -> bool:
            # The worker ends during the wait of the change of case
            waits.append(held.worker.isRunning())
            held.release.set()
            return wait_for_retiring_threads(timeout_ms)

        monkeypatch.setattr(main_module, "wait_for_retiring_threads", released_then_waited)

        window._open_case_file_dialog()

        _wait_opened(qtbot, window, window.other_case)
        QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
        qtbot.wait(100)

    assert waits[0] is True
    assert window.warnings == []
    assert exceptions == []
    assert boxes == []
    assert held.completed == []
    assert held.url_refreshes == []
    assert _urls_tab_workers(urls_tab) == []
    assert held.terminated == []


# ---------------------------------------------------------------------------
# What a change of case stops before it waits (issue #204)
# ---------------------------------------------------------------------------


class _HeldTimelineBuild:
    """A timeline build of the first evidence that runs until it is told to stop."""

    def __init__(self, window, monkeypatch) -> None:
        import app.features.timeline.engine as timeline_engine

        case = window.case_fixture
        self.evidence_id = case.evidence_ids[0]
        self.label = case.labels[self.evidence_id]
        self.db_file = _evidence_db_file(window, self.evidence_id)
        self.tab = window.main_tabs.widget(1).property("timeline_tab")
        self.building = threading.Event()
        self.persisted: List[int] = []
        # The timeline of an earlier build
        _write(
            self.db_file,
            "INSERT INTO timeline(evidence_id, ts_utc, kind, ref_table, ref_id, confidence, note) "
            "VALUES (?, '2024-01-01T00:00:00+00:00', 'url_seen', 'urls', 1, 'high', 'earlier build')",
            [(self.evidence_id,)],
        )

        def build_timeline(conn, evidence_id, config, progress_cb=None):
            self.building.set()
            end = time.monotonic() + TIMEOUT_MS / 1000
            while time.monotonic() < end:
                # As before each source: raises once the build was told to stop
                progress_cb(0.5, "Processing...")
                time.sleep(0.01)
            raise AssertionError("the build was not told to stop")

        def persist_timeline(conn, events, evidence_id=None):
            self.persisted.append(evidence_id)
            return 0

        monkeypatch.setattr(timeline_engine, "build_timeline", build_timeline)
        monkeypatch.setattr(timeline_engine, "persist_timeline", persist_timeline)
        self.tab._on_build_timeline()
        self.task = self.tab._build_task
        assert self.building.wait(TIMEOUT_MS / 1000)

    def timeline_notes(self) -> list:
        return _read(self.db_file, "SELECT note FROM timeline")


def test_open_case_stops_a_running_timeline_build(case_window, qtbot, monkeypatch):
    """It is not waited for until the change is refused: it is told to stop, and the other case opens."""
    window = case_window
    other = window.other_case
    _patch_open_dialog(monkeypatch, other.case_db_path)
    build = _HeldTimelineBuild(window, monkeypatch)
    started = time.monotonic()

    window._open_case_file_dialog()

    # Well inside the 10 seconds of the wait
    assert time.monotonic() - started < main_module.CASE_CHANGE_WAIT_MS / 1000 / 2
    assert build.task.is_cancelled() and build.task.run_ended()
    _wait_opened(qtbot, window, other)
    assert window.warnings == []
    # The build wrote nothing: the timeline is as it was
    assert build.persisted == []
    assert build.timeline_notes() == [("earlier build",)]


def test_a_refused_change_names_the_build_it_told_to_stop(case_window, held_download, qtbot, monkeypatch):
    """A download run is still waited for; the message says that the build was stopped, and the tab can build again."""
    window = case_window
    monkeypatch.setattr(main_module, "CASE_CHANGE_WAIT_MS", 500, raising=False)
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    manager, urls_tab = window.db_manager, _urls_tab(window)
    download = held_download()
    build = _HeldTimelineBuild(window, monkeypatch)

    window._open_case_file_dialog()

    assert window.warnings == [(
        "Case Not Opened",
        "Background work of the open case is still running and may still use its databases:\n\n"
        f"• The download run of evidence '{download.label}'\n\n"
        "The open case stays open. Try again when the work has ended.\n\n"
        "These were told to stop before the wait; start them again when you go on working with the case:\n"
        f"• The timeline build of evidence '{build.label}'",
    )]
    _assert_case_still_open(window, manager, urls_tab)
    assert build.task.run_ended()
    qtbot.waitUntil(lambda: build.tab._build_task is None, timeout=TIMEOUT_MS)
    assert build.tab.build_button.isEnabled()
    assert build.tab.build_button.text() == "Build Timeline"
    assert build.timeline_notes() == [("earlier build",)]
    download.release.set()
    assert window.thread_pool.waitForDone(TIMEOUT_MS)


def test_closing_the_window_stops_a_running_timeline_build(case_window, monkeypatch):
    """Issue #203: nothing stopped it, so the connections were closed under it after the wait."""
    window = case_window
    manager = window.db_manager
    closed = []
    monkeypatch.setattr(manager, "close_all", lambda: closed.append(window.thread_pool.activeThreadCount()))
    build = _HeldTimelineBuild(window, monkeypatch)

    assert window.close() is True

    assert build.task.is_cancelled() and build.task.run_ended()
    assert closed == [0]  # closed when the pool was idle
    assert build.persisted == []
    DatabaseManager.close_all(manager)


# ---------------------------------------------------------------------------
# The window while and after the open case is closed (issue #204)
# ---------------------------------------------------------------------------


def test_the_window_says_that_it_waits_while_the_open_case_is_closed(case_window, qtbot, monkeypatch):
    window = case_window
    other = window.other_case
    _patch_open_dialog(monkeypatch, other.case_db_path)
    seen = []
    real_stop = main_module.MainWindow._stop_open_case_work

    def stop(self):
        cursor = QApplication.overrideCursor()
        seen.append((cursor.shape() if cursor is not None else None, self.statusBar().currentMessage()))
        return real_stop(self)

    monkeypatch.setattr(main_module.MainWindow, "_stop_open_case_work", stop)

    window._open_case_file_dialog()

    assert seen == [(Qt.WaitCursor, "Closing the open case: waiting for its background work to end…")]
    assert QApplication.overrideCursor() is None
    assert window.statusBar().currentMessage() == ""
    _wait_opened(qtbot, window, other)


def test_a_refused_change_sets_the_cursor_and_the_status_bar_back(case_window, monkeypatch):
    window = case_window
    _patch_open_dialog(monkeypatch, window.other_case.case_db_path)
    scope = window.case_data.stats_write_scope(window.case_fixture.evidence_ids[0])
    try:
        window._open_case_file_dialog()
    finally:
        scope.close()

    assert len(window.warnings) == 1
    assert QApplication.overrideCursor() is None
    assert window.statusBar().currentMessage() == ""


def _assert_no_case_shown(window, closed_manager) -> None:
    """The state after a start without a case; nothing of the closed case is left."""
    assert window.main_tabs.count() == 1  # the Case tab
    assert window._evidence_tabs == {}
    assert window.case_data is None and window.db_manager is None and window.conn is None
    assert window.case_path is None and window.case_db_path is None
    assert window._overview_loader is None
    assert window.case_label.text() == "No case open."
    for control in (
        window.add_evidence_button,
        window.add_folder_button,
        window.remove_evidence_button,
        window.relink_image_button,
        window.validate_case_action,
        window.export_case_action,
    ):
        assert not control.isEnabled()
    assert window.case_info_tab.get_case_data() == {
        "case_number": None, "case_name": None, "investigator": None, "notes": None,
    }
    assert window.audit_logger.case_logger is None
    assert closed_manager._conn_cache == {}


def _case_closed_lines(case) -> list:
    """The ``Case closed`` entries of the audit log of a case."""
    return _read(
        Path(case.case_db_path),
        "SELECT action FROM case_audit_log WHERE category = 'case' AND action = 'closed'",
    )


@pytest.mark.parametrize("failure", ["error", "result_error"])
def test_after_a_failed_case_load_the_window_shows_no_case_and_open_case_works(
    case_window, qtbot, monkeypatch, failure
):
    """The tabs of the closed case, whose connections are closed, do not stay."""
    window = case_window
    case, other = window.case_fixture, window.other_case
    manager = window.db_manager
    boxes: List[Tuple[str, str]] = []
    monkeypatch.setattr(
        QMessageBox, "critical", staticmethod(lambda parent, title, text, *a, **k: boxes.append((title, text)))
    )

    def failing_load(self):
        if failure == "error":
            raise RuntimeError("the case cannot be read")
        return workers_module.CaseLoadResult(
            case_path=self.config.case_path, db_path=Path(), db_manager=None,
            case_metadata={}, evidences=[], error="the case cannot be read",
        )

    with monkeypatch.context() as patch:
        patch.setattr(workers_module.CaseLoadTask, "run_task", failing_load)
        _patch_open_dialog(monkeypatch, other.case_db_path)
        window._open_case_file_dialog()
        qtbot.waitUntil(lambda: len(boxes) == 1, timeout=TIMEOUT_MS)
        assert window.thread_pool.waitForDone(TIMEOUT_MS)

    assert boxes == [("Error", "Failed to open case:\nthe case cannot be read")]
    assert window.warnings == []
    _assert_no_case_shown(window, manager)
    # The closed case got its line when it was closed
    assert len(_case_closed_lines(case)) == 1

    # Open Case works, with no open case to close and nothing to refuse
    window._open_case_file_dialog()
    _wait_opened(qtbot, window, other)
    assert window.warnings == []
    assert window.add_evidence_button.isEnabled()
    assert window.case_data.count_urls(other.evidence_ids[0]) == 3
    # And the closed case can be opened again
    assert window.thread_pool.waitForDone(TIMEOUT_MS)
    _patch_open_dialog(monkeypatch, case.case_db_path)
    window._open_case_file_dialog()
    _wait_opened(qtbot, window, case)
    assert window.warnings == []
    assert window.case_data.count_urls(case.evidence_ids[0]) == 5


def test_after_a_cancelled_case_load_the_window_shows_no_case_and_open_case_works(
    case_window, qtbot, monkeypatch
):
    window = case_window
    other = window.other_case
    manager = window.db_manager
    loading, release = threading.Event(), threading.Event()
    real_run_task = workers_module.CaseLoadTask.run_task

    def held_load(self):
        loading.set()
        release.wait(TIMEOUT_MS / 1000)
        return real_run_task(self)

    _patch_open_dialog(monkeypatch, other.case_db_path)
    with monkeypatch.context() as patch:
        patch.setattr(workers_module.CaseLoadTask, "run_task", held_load)
        window._open_case_file_dialog()
        assert loading.wait(TIMEOUT_MS / 1000)
        # Cancel in the dialog Opening Case (what its button emits)
        window._case_load_progress.canceled.emit()
        release.set()
        assert window.thread_pool.waitForDone(TIMEOUT_MS)
        # What the cancelled load still reports is dropped
        QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)

    assert window._case_load_task is None
    _assert_no_case_shown(window, manager)
    assert window.warnings == []

    window._open_case_file_dialog()
    _wait_opened(qtbot, window, other)
    assert window.warnings == []
