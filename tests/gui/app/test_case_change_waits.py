"""Open Case, Create Case and Import Case close the open case only when no
other thread can still use its connections (issue #185).

A download task of the thread pool holds the connection of an evidence for
the whole run: it writes its process_log row at the start and finishes it,
with the download audit, at the end. The test holds the task while it
downloads, without a statement running, so a connection closed under it
shows as a run that could not be finished ("Cannot operate on a closed
database") and not as a crash of the test process.
"""
from __future__ import annotations

import shutil
import sqlite3
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import List, Tuple

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, QObject, QThread, Signal
from PySide6.QtWidgets import QDialog, QFileDialog, QMessageBox, QPushButton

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
        "• A load or check of an evidence tab, which was told to stop\n\n"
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
    import app.features.images.tab as images_module

    _short_waits(monkeypatch, images_module)
    images_tab = case_window.main_tabs.widget(1).property("images_tab")
    worker = held_worker()
    calls = _record([("finished", worker.finished), ("error", worker.error), ("progress", worker.progress)])
    images_tab._hash_check_worker = worker

    images_tab.shutdown()

    assert images_tab._hash_check_worker is None
    worker.finished.emit({})
    worker.error.emit("late")
    worker.progress.emit(1, 2)
    assert calls == []
    _assert_kept_then_released(worker)


class _HeldRunAll(_HeldWorker):
    """Run All of the Extractors tab, held in its thread."""

    extractor_started = Signal(int, str, str)
    extractor_finished = Signal(int, str, str, bool, str)
    batch_finished = Signal(list, list, list, list, bool, list)
    log_message = Signal(str)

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
    assert calls == []
    # The write scope is still open
    assert window._open_writes_refusal() is not None
    _assert_kept_then_released(worker)
    qtbot.waitUntil(lambda: window._open_writes_refusal() is None, timeout=TIMEOUT_MS)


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
