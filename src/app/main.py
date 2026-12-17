from __future__ import annotations

import sys

if __name__ == "__main__" and not getattr(sys.flags, "safe_path", False):
    # "python -m app.main" puts the folder it is started from first on the
    # module search path, before the packages of the application. The other
    # ways to start do not: the "surfsifter" command, "python src/run.py", a
    # build, and Python with -P. Refused here, before any package of the
    # application or of its dependencies is imported. (It cannot help when
    # the start folder holds a module with the name of one that Python
    # itself imports first; that is why this way to start is not offered.)
    raise SystemExit(
        "SurfSifter is not started with 'python -m app.main': that command loads "
        "Python modules from the folder it is started in.\n"
        "Start it with 'surfsifter' (from the source tree: 'poetry run surfsifter')."
    )

import logging
import html
import os
import sqlite3
import time
import weakref
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlparse
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

from PySide6.QtCore import Qt, QThreadPool, QCoreApplication, QEvent, QMargins, QRect, QUrl, Signal, QObject, QTimer
from PySide6.QtWidgets import (
    QApplication,
    QFileDialog,
    QFormLayout,
    QGroupBox,
    QHBoxLayout,
    QListWidget,
    QListWidgetItem,
    QMainWindow,
    QDialog,
    QMessageBox,
    QProgressDialog,
    QPushButton,
    QRadioButton,
    QTabWidget,
    QTabBar,
    QTextBrowser,
    QTextEdit,
    QVBoxLayout,
    QWidget,
)
from PySide6.QtGui import QAction, QDesktopServices, QIcon, QPixmap, QColor
from app.common.gui_text import PlainLabel, PlainMessageBox, install_stored_text_copy, plain_text, shown_text
from app.common.log_box import append_log_record
from app.common.progress_cancel import keep_open_after_cancel, show_cancel_pending

from core.app_paths import app_root
from core.config import AppConfig, load_app_config
from core.validation import validate_case_full, ValidationReport
from core.audit_logging import AuditLogger
from core.database import create_process_log, finalize_process_log, init_db
from core.database import (
    DatabaseManager,
    evidence_label_slug,
    evidence_with_same_slug,
    find_case_database,
    free_evidence_label,
    insert_evidence,
    relink_evidence_source,
    slugify_label,
)
from core.database.manager import clear_refused_evidences
from core.evidence_fs import MountedFS, PyEwfTskFS, find_ewf_segments, list_ewf_partitions
from core.ewf_identity import RelinkCheck, identity_json, read_ewf_identity
from core.logging import configure_logging, get_logger, log_traceback_text

from .data import STATS_PROCESS_LOG, OverviewStats, discard_case_stats_cache
from .data.case_data import CaseDataAccess, EvidenceCounts
from .features.urls import UrlsTab
from .services.batch_summary import case_wide_summary
from .services.overview_stats import OverviewStatsLoader
from .services.query_loader import wait_for_retiring_threads
from .services.url_search_index_worker import wait_for_url_search_index_builds
from .features.images import ImagesTab
from .features.os_artifacts import OSArtifactsTab
from .features.timeline import TimelineTab
from .features.tags import TagsTab
from .features.settings import PreferencesDialog
from .common.dialogs import show_error_dialog, CreateCaseDialog, ValidationDialog, ExportDialog, ImportDialog, RemoveEvidenceDialog, AddFolderEvidenceDialog, EvidenceNameDialog
from .common.dialogs import RelinkImageDialog
from .common.dialogs.relink_image import relink_result_text
from .services.evidence_access import is_first_segment
from .services.relink_image_worker import RelinkCheckConfig, RelinkImageCheckTask
from .common.dialogs.add_folder_evidence import MAX_LABEL_LENGTH
from .common.dialogs.evidence_name import is_same_image
from .services.workers import (
    ExecutorTask,
    ExecutorTaskConfig,
    start_task,
    DownloadTask,
    DownloadTaskConfig,
    DownloadPostProcessTask,
    DownloadPostProcessConfig,
    CaseLoadTask,
    CaseLoadTaskConfig,
    CaseLoadResult,
    ValidationWorker,
)
from .config.settings import AppSettings, settings_path
from .features.downloads.legacy import DownloadManagerDialog, DownloadQueueItem
from .common.screen_fit import ASSUMED_FRAME_MARGINS, find_screen, fit_rect, keep_on_screen
from .common.widgets import DiskLayoutWidget, CaseInfoWidget, DiskTabWidget, add_scroll_body

LOGGER = get_logger("app.main")

_MAX_COORDINATE = 2**20  # far larger than any desktop

FILE_LIST_GENERATION_FAILED_TITLE = "File list generation failed"
FILE_LIST_INCOMPLETE_TITLE = "File list incomplete"

# How long Remove Evidence waits for background work that may still read the
# evidence before it stops without deleting anything (issue #175)
REMOVAL_WAIT_MS = 10000


class EvidenceRemovalRefused(Exception):
    """Remove Evidence did not delete anything; the text says why (issue #175)."""


# How long a change of case (Open Case, Create Case, Import Case) waits for the
# background work of the open case, once before and once after its evidence
# tabs are stopped, before it is refused (issue #185)
CASE_CHANGE_WAIT_MS = 10000


class CaseChangeRefused(Exception):
    """The open case was not closed; the text says why and what is still running (issue #185)."""


# The status bar line while the open case is being closed (issue #204)
CLOSING_CASE_STATUS = "Closing the open case: waiting for its background work to end…"

# How long the close of the application waits for the tasks of the thread
# pool, and then for the tab workers that were told to stop (issue #203)
APPLICATION_CLOSE_WAIT_MS = 5000


def _show_plain_warning(parent, title: str, text: str) -> None:
    """
    Show a warning whose text is plain text.

    For texts that hold tool output or other data from an evidence: a
    message box renders text that looks like HTML as rich text otherwise.
    """
    box = PlainMessageBox(QMessageBox.Warning, title, text, QMessageBox.Ok, parent)
    box.exec()



class MainWindow(QMainWindow):
    def __init__(self, base_dir: Path) -> None:
        super().__init__()
        self.base_dir = base_dir
        # User-facing browse directory: when running from a frozen PyInstaller
        # bundle, base_dir points to the ephemeral _MEIPASS temp directory which
        # is not meaningful to the user.  Use the home directory instead.
        self.browse_dir: Path = Path.home() if getattr(sys, 'frozen', False) else base_dir
        self.app_config: AppConfig = load_app_config(base_dir)
        self.case_path: Optional[Path] = None
        self.case_db_path: Optional[Path] = None  # Track the actual database file path
        self.db_manager: Optional[DatabaseManager] = None
        self.case_db_id: Optional[int] = None
        self.conn: Optional[sqlite3.Connection] = None
        self.case_data: Optional[CaseDataAccess] = None
        self._current_counts: Optional[EvidenceCounts] = None
        # Loads the evidence Overview statistics off the GUI thread; one per
        # open case (issue #63).
        self._overview_loader: Optional[OverviewStatsLoader] = None

        self.setWindowTitle("SurfSifter")
        icon_path = base_dir / "config" / "branding" / "surfsifter.png"
        if icon_path.exists():
            self.setWindowIcon(QIcon(str(icon_path)))
        settings_file = settings_path(base_dir)
        self.settings = AppSettings.load(settings_file)
        self.settings_file = settings_file
        self._restore_window_geometry()

        # Apply logging config (level, size at which a new log file is started)
        log_level = getattr(logging, self.app_config.logging.level.upper(), logging.INFO)
        configure_logging(
            self.app_config.logs_dir,
            level=log_level,
            max_bytes=self.app_config.logging.app_log_max_mb * 1024 * 1024,
        )
        self.logger = get_logger("app.gui")

        # Initialize tool registry and discover tools
        from core.tool_registry import ToolRegistry
        self.tool_registry = ToolRegistry()
        self.tool_registry.discover_all_tools()

        # Removed global log widget - using per-evidence logs instead
        # Keeping minimal log_widget for backward compatibility with other code
        # Child of the window, so it is deleted with it and not left to
        # Python's garbage collector (issue #124)
        self.log_widget = QTextEdit(self)
        self.log_widget.setVisible(False)  # Not displayed anywhere
        self.log_widget.setReadOnly(True)
        self._evidence_tabs = {}  # Map evidence_id -> tab_index

        self.thread_pool = QThreadPool.globalInstance()
        self.progress_dialog: Optional[QProgressDialog] = None
        self._download_task: Optional[DownloadTask] = None
        self._download_dialog: Optional[DownloadManagerDialog] = None
        # TODO: Refactor report task
        self._report_task: Optional[Any] = None
        self._report_progress: Optional[QProgressDialog] = None
        self._current_reports_tab = None  # Reference to the reports tab being used
        self._report_success = False
        self._report_failed = False
        self._report_canceled = False

        # Validation support
        self._validation_report: Optional[ValidationReport] = None
        self._validation_worker: Optional[ValidationWorker] = None

        # Per-evidence log widgets
        self._evidence_log_widgets: Dict[int, QTextEdit] = {}

        # Forensic audit logging
        logging_config = {
            "case_log_max_mb": self.app_config.logging.case_log_max_mb,
            "evidence_log_max_mb": self.app_config.logging.evidence_log_max_mb,
        }
        self.audit_logger = AuditLogger(logging_config)

        # Image post-processing tasks that are running (see
        # _start_image_post_processing)
        self._post_process_tasks: Dict[int, DownloadPostProcessTask] = {}

        # Background case loading (Phase 2)
        self._case_load_task: Optional[CaseLoadTask] = None
        # Every started case load until it has finished. A cancelled load is
        # no longer in _case_load_task, but without a reference its signals
        # object is deleted with it and its result (with an open database
        # manager) never arrives to be closed.
        self._case_load_tasks: Dict[int, CaseLoadTask] = {}
        self._case_load_progress: Optional[QProgressDialog] = None
        # Number of the case load in progress. Every signal of a load carries
        # the number it was started with; Cancel and a new load change it, so
        # what a cancelled or replaced load still reports is ignored.
        self._case_load_generation = 0
        # > 0 while _on_case_load_progress is inside QProgressDialog.setValue()
        self._case_load_set_value_depth = 0
        # Result or error handler calls that arrived inside setValue()
        self._case_load_deferred: List[Callable[[], None]] = []
        # True while _close_open_case runs (issue #185): handlers of finished
        # work run inside it and may handle input (processEvents)
        self._closing_open_case = False
        # True when closeEvent left the audit logs and the connections of
        # the case open for a task of the thread pool that still ran
        # (issue #203); finish_close closes them at the end of the process
        self._close_unfinished = False

        self._setup_ui()
        self.main_tabs.currentChanged.connect(self._on_main_tab_changed)

        # Track active tasks for cleanup
        self._active_tasks = []

    def closeEvent(self, event):
        """
        Close the application: stop the background work and close the
        database connections that no other thread can still use.

        The close is refused, and the window stays, while a write to a
        database of the case is open (issue #203), as a change of case is
        (issue #185): such a run is not stopped from here, and closing a
        connection that another thread uses ends the process.

        The connections of the case are closed only when the thread pool is
        idle and no tab worker that was told to stop still runs. Otherwise
        they are left open until the process ends (``_end_process``).

        While a task of the thread pool still runs, the audit logs stay open
        too: the task still writes to the case, and the line ``Case closed``
        must not come before its writes. ``finish_close`` closes them when
        the task has ended.
        """
        if self._case_change_busy():
            event.ignore()
            return
        refusal = self._open_writes_refusal()
        if refusal is not None:
            self.logger.info("Application not closed: %s", refusal)
            _show_plain_warning(self, "Application Not Closed", refusal)
            event.ignore()
            return
        LOGGER.info("Application closing - shutting down workers...")
        self._persist_window_geometry()

        # Shutdown all tab workers in evidence tabs
        if hasattr(self, 'main_tabs'):
            self._shutdown_all_evidence_tabs()
        self._shutdown_overview_loader()
        if self.case_data is not None:
            discard_case_stats_cache(self.case_data.db_path)

        # A case load that is still running: cancel it and ignore what it
        # still reports (its signals stay connected after the window is gone)
        if self._case_load_task is not None:
            self._case_load_task.cancel()
            self._case_load_task = None
        self._case_load_generation += 1

        # A Relink Image check reads the whole image: it is cancelled, and
        # its end no longer shows a message (issue #41)
        for task in list(self._active_tasks):
            if isinstance(task, RelinkImageCheckTask):
                try:
                    task.signals.finished.disconnect()
                except (RuntimeError, TypeError):
                    pass
                task.cancel()

        # Wait for the tasks of the thread pool. The connections of a task
        # that is still running are left open, as closing a connection that
        # another thread uses ends the process (issue #203); main() waits
        # for the task before the process ends (_end_process)
        LOGGER.info("Waiting for background tasks to complete...")
        self.thread_pool.waitForDone(APPLICATION_CLOSE_WAIT_MS)
        # Tab workers that were told to stop are no longer ended by force
        # (issue #185): wait for them too. A cancelled extraction or
        # ingestion that still runs is one of them (issue #203). The
        # connections of a worker that is still running are left open too;
        # main() then ends the process without waiting for the worker
        tab_workers_ended = wait_for_retiring_threads(APPLICATION_CLOSE_WAIT_MS)
        if not tab_workers_ended:
            LOGGER.warning(
                "Some tab workers did not end in time; their database connections are left open "
                "until the process ends"
            )
        # Asked again: a task may have ended while the tab workers were waited for
        pool_idle = self.thread_pool.waitForDone(0)
        if not pool_idle:
            LOGGER.warning(
                "Some background tasks did not end in time; their database connections are left "
                "open, and the process ends when they have ended"
            )

        # The audit logs and the connections of the case, now or, while a
        # task of the pool still writes to the case, when it has ended
        self._close_unfinished = not pool_idle
        if pool_idle:
            self._close_case_records(connections=tab_workers_ended)
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

        LOGGER.info("Application shutdown complete")
        event.accept()

    def _close_case_records(self, *, connections: bool) -> None:
        """
        Close the audit logs (the case log gets its line ``Case closed``)
        and, with ``connections``, the database connections of all threads.

        The end of a close of the application. ``connections`` is False
        while a thread may still use one: closing it would end the process.
        """
        if hasattr(self, 'audit_logger') and self.audit_logger:
            self.audit_logger.close()
        if self.db_manager is not None and connections:
            self.db_manager.close_all()

    def finish_close(self) -> None:
        """
        Do what ``closeEvent`` left undone because a task of the thread
        pool still ran (issue #203): close the audit logs, and the database
        connections unless a tab worker still runs.

        Called by ``_end_process`` when the thread pool is idle, so the
        line ``Case closed`` comes after the last write of that task.
        Does nothing after a close that left nothing undone.
        """
        if not self._close_unfinished:
            return
        self._close_unfinished = False
        self._close_case_records(connections=wait_for_retiring_threads(0))

    def _default_window_geometry(self) -> Tuple[int, int, int, int]:
        screen = QApplication.primaryScreen()
        if not screen:
            return 80, 60, 1500, 960

        available = screen.availableGeometry()
        width = min(1800, max(1200, int(available.width() * 0.9)))
        height = min(1100, max(820, int(available.height() * 0.9)))
        width = min(width, available.width())
        height = min(height, available.height())
        x = available.left() + max(0, (available.width() - width) // 2)
        y = available.top() + max(0, (available.height() - height) // 2)
        return x, y, width, height

    def _restore_window_geometry(self) -> None:
        default_x, default_y, default_width, default_height = self._default_window_geometry()
        window_settings = self.settings.window

        width = window_settings.width or default_width
        height = window_settings.height or default_height
        x = window_settings.x if window_settings.x is not None else default_x
        y = window_settings.y if window_settings.y is not None else default_y

        # Qt accepts only 32-bit values; settings.json may contain others.
        geometry = QRect(*(int(max(-_MAX_COORDINATE, min(_MAX_COORDINATE, v))) for v in (x, y, width, height)))
        # The screen where the window was saved, if it still exists.
        screen = find_screen(geometry, QApplication.screens()) or QApplication.primaryScreen()
        if screen:
            # The frame of a normal window is known, and taken into account,
            # only once the window is shown (keep_on_screen).
            margins = ASSUMED_FRAME_MARGINS if window_settings.maximized else QMargins()
            geometry = fit_rect(geometry, screen.availableGeometry(), margins)

        self.setGeometry(geometry)
        keep_on_screen(self)
        if window_settings.maximized:
            self.setWindowState(self.windowState() | Qt.WindowMaximized)

    def _persist_window_geometry(self) -> None:
        geometry = self.normalGeometry() if self.isMaximized() else self.geometry()
        if not geometry.isValid():
            return

        self.settings.window.x = geometry.x()
        self.settings.window.y = geometry.y()
        self.settings.window.width = geometry.width()
        self.settings.window.height = geometry.height()
        self.settings.window.maximized = self.isMaximized()

        try:
            self.settings.save(self.settings_file)
        except Exception as exc:  # pragma: no cover - file system error path
            LOGGER.warning("Failed to persist window geometry: %s", exc)

    # UI construction -----------------------------------------------------

    def _setup_ui(self) -> None:
        central = QWidget()
        layout = QVBoxLayout()

        # Header with buttons and settings
        header_layout = QHBoxLayout()
        self.case_label = PlainLabel("No case open.")
        self.case_label.setAlignment(Qt.AlignLeft | Qt.AlignVCenter)

        self.open_case_button = QPushButton("Open Case")
        self.open_case_button.clicked.connect(self._open_case_file_dialog)

        self.create_case_button = QPushButton("Create Case")
        self.create_case_button.clicked.connect(self._create_case_dialog)

        self.add_evidence_button = QPushButton("Add Evidence")
        self.add_evidence_button.setEnabled(False)
        self.add_evidence_button.clicked.connect(self._add_evidence_dialog)

        # A folder (mounted image, logical copy) has its own form (issue #146)
        self.add_folder_button = QPushButton("Add Folder")
        self.add_folder_button.setToolTip(
            "Add a folder as evidence, for example a mounted image or a logical copy"
        )
        self.add_folder_button.setEnabled(False)
        self.add_folder_button.clicked.connect(self._add_folder_evidence_dialog)

        self.remove_evidence_button = QPushButton("Remove Evidence")
        self.remove_evidence_button.setEnabled(False)
        self.remove_evidence_button.clicked.connect(self._remove_evidence_dialog)

        # Point an evidence at its moved image, after a hash check (issue #41)
        self.relink_image_button = QPushButton("Relink Image")
        self.relink_image_button.setToolTip(
            "Point an evidence at its image after the image or the case was moved"
        )
        self.relink_image_button.setEnabled(False)
        self.relink_image_button.clicked.connect(self._relink_image_dialog)

        header_layout.addWidget(self.open_case_button)
        header_layout.addWidget(self.create_case_button)
        header_layout.addWidget(self.add_evidence_button)
        header_layout.addWidget(self.add_folder_button)
        header_layout.addWidget(self.remove_evidence_button)
        header_layout.addWidget(self.relink_image_button)
        header_layout.addStretch()
        header_layout.addWidget(self.case_label)

        layout.addLayout(header_layout)

        # Main tab widget: Case | Evidence1 | Evidence2 | ...
        self.main_tabs = QTabWidget()
        self.main_tabs.setTabsClosable(True)
        self.main_tabs.tabCloseRequested.connect(self._on_close_evidence_tab)

        # Case tab (always first)
        self.case_info_tab = CaseInfoWidget()
        self.case_info_tab.field_changed.connect(self._on_case_field_changed)
        self.case_info_tab.extract_all_requested.connect(self._on_case_wide_extract_requested)
        self.main_tabs.addTab(self.case_info_tab, "Case")
        self.main_tabs.tabBar().setTabButton(0, QTabBar.RightSide, None)  # Disable close on Case tab

        layout.addWidget(self.main_tabs)
        central.setLayout(layout)
        self.setCentralWidget(central)

        # Menu bar
        self.settings_menu = self.menuBar().addMenu("Settings")
        self.preferences_action = QAction("Preferences…", self)
        self.preferences_action.setShortcut("Ctrl+,")
        self.preferences_action.triggered.connect(self._open_preferences_dialog)
        self.settings_menu.addAction(self.preferences_action)

        # Tools menu with validation, export, import
        self.tools_menu = self.menuBar().addMenu("Tools")
        self.validate_case_action = QAction("Validate Case", self)
        self.validate_case_action.setShortcut("Ctrl+Shift+V")
        self.validate_case_action.triggered.connect(self._validate_case_manual)
        self.validate_case_action.setEnabled(False)  # Enabled when case is open
        self.tools_menu.addAction(self.validate_case_action)

        self.tools_menu.addSeparator()

        self.export_case_action = QAction("Export Case...", self)
        self.export_case_action.setShortcut("Ctrl+Shift+E")
        self.export_case_action.triggered.connect(self._export_case)
        self.export_case_action.setEnabled(False)  # Enabled when case is open
        self.tools_menu.addAction(self.export_case_action)

        self.import_case_action = QAction("Import Case...", self)
        self.import_case_action.setShortcut("Ctrl+Shift+I")
        self.import_case_action.triggered.connect(self._import_case)
        self.tools_menu.addAction(self.import_case_action)

        # Status bar with validation warning icon
        status_bar = self.statusBar()
        self.validation_warning_label = PlainLabel()
        self.validation_warning_label.setVisible(False)
        self.validation_warning_label.setStyleSheet("QLabel { color: #d97000; }")  # Orange text
        self.validation_warning_label.setText("⚠ Validation issues")
        self.validation_warning_label.setCursor(Qt.PointingHandCursor)
        self.validation_warning_label.mousePressEvent = lambda _: self._show_validation_dialog()
        status_bar.addPermanentWidget(self.validation_warning_label)

        # Set window title
        self.setWindowTitle("SurfSifter")

    def _build_overview_tab(self) -> QWidget:
        """
        Build Overview tab - Summary display + disk/partition selection.
        Disk selection moved from Extraction tab (UI refinements phase).
        """
        widget = QWidget()
        outer = QVBoxLayout(widget)
        outer.setContentsMargins(0, 0, 0, 0)
        layout = add_scroll_body(outer)

        # Info label explaining workflow
        info_label = PlainLabel(
            "All partitions are processed automatically. Review them below before running extractors."
        )
        info_label.setWordWrap(True)
        info_label.setStyleSheet("color: gray; font-style: italic; padding: 8px;")
        layout.addWidget(info_label)

        # Evidence summary statistics (read-only)
        stats_group = QGroupBox("Evidence Summary")
        stats_form = QFormLayout()
        urls_count_label = PlainLabel("—")
        images_count_label = PlainLabel("—")
        indicators_count_label = PlainLabel("—")
        last_run_label = PlainLabel("—")
        coverage_label = PlainLabel("Full Image (all partitions)")
        coverage_label.setStyleSheet("color: green; font-weight: bold;")
        stats_form.addRow(PlainLabel("Partition Coverage"), coverage_label)
        stats_form.addRow(PlainLabel("URLs"), urls_count_label)
        stats_form.addRow(PlainLabel("Images"), images_count_label)
        stats_form.addRow(PlainLabel("Indicators"), indicators_count_label)
        stats_form.addRow(PlainLabel("Last Extraction (UTC)"), last_run_label)
        stats_group.setLayout(stats_form)
        layout.addWidget(stats_group)

        # Store stat labels as properties for refresh
        widget.setProperty("urls_count_label", urls_count_label)
        widget.setProperty("images_count_label", images_count_label)
        widget.setProperty("indicators_count_label", indicators_count_label)
        widget.setProperty("last_run_label", last_run_label)

        # Tag summary statistics
        tag_group = QGroupBox("Tag Summary")
        tag_form = QFormLayout()
        tags_count_label = PlainLabel("—")
        tagged_artifacts_label = PlainLabel("—")
        tag_form.addRow(PlainLabel("Total Tags"), tags_count_label)
        tag_form.addRow(PlainLabel("Tagged Artifacts"), tagged_artifacts_label)
        tag_group.setLayout(tag_form)
        layout.addWidget(tag_group)

        widget.setProperty("tags_count_label", tags_count_label)
        widget.setProperty("tagged_artifacts_label", tagged_artifacts_label)

        # Disk/Partition overview (view-only)
        disk_group = QGroupBox("Disk & Partitions")
        disk_layout = QVBoxLayout()

        disk_info_label = PlainLabel(
            "Partitions are detected for reference. The analyzer processes the entire E01 image."
        )
        disk_info_label.setWordWrap(True)
        disk_info_label.setStyleSheet("color: gray;")
        disk_layout.addWidget(disk_info_label)

        # DiskTabWidget for partition visualization (no selection UI)
        disk_tab_widget = DiskTabWidget()
        disk_tab_widget.set_selection_enabled(False)
        disk_tab_widget.rescan_requested.connect(self._on_partition_rescan_requested)
        disk_layout.addWidget(disk_tab_widget)

        disk_group.setLayout(disk_layout)
        layout.addWidget(disk_group)

        # Overview text browser (read-only)
        overview_text = QTextBrowser()
        overview_text.setReadOnly(True)
        overview_text.setOpenLinks(True)
        layout.addWidget(overview_text)

        layout.addStretch()

        # Store references as properties for later access
        widget.setProperty("disk_tab_widget", disk_tab_widget)

        return widget

    def _build_evidence_tab(self, evidence_id: int, evidence_label: str, defer_load: bool = False) -> QTabWidget:
        """
        Create a tab widget with sub-tabs for a specific evidence.

        Args:
            evidence_id: Evidence ID
            evidence_label: Label for the evidence tab
            defer_load: If True, defer data loading until tabs are visible (Phase 3)

        UI refinements - disk selection in Overview, "Extractors" tab renamed.
        Added defer_load for lazy loading (Phase 3).

        If building fails, the background work that the sub-tabs built so
        far started is stopped and the widget is discarded before the error
        is raised again: it is never added to the window, so closing the
        window would not stop that work (issue #106). The sub-tab whose
        setup failed is not yet a page of it; ``_fill_evidence_tab`` shuts
        it down and deletes it itself (issue #124).
        """
        # Guard: case must be open before building evidence tabs
        assert self.case_path is not None, "case_path must be set before building evidence tabs"
        assert self.case_db_path is not None, "case_db_path must be set before building evidence tabs"
        assert self.db_manager is not None, "db_manager must be set before building evidence tabs"

        evidence_tabs = QTabWidget()
        try:
            self._fill_evidence_tab(
                evidence_tabs,
                evidence_id,
                evidence_label,
                defer_load,
                case_path=self.case_path,
                case_db_path=self.case_db_path,
                db_manager=self.db_manager,
            )
        except Exception:
            try:
                log_widget = self._evidence_log_widgets.get(evidence_id)
                if log_widget is not None and evidence_tabs.isAncestorOf(log_widget):
                    del self._evidence_log_widgets[evidence_id]
                self._discard_evidence_tab(evidence_tabs)
            except Exception:
                self.logger.exception(
                    "Could not discard the partly built tab of evidence id=%s", evidence_id
                )
            raise
        return evidence_tabs

    def _discard_evidence_tab(self, evidence_tabs: QWidget) -> None:
        """Stop the background work of an evidence tab that is not shown and delete it."""
        self._shutdown_evidence_tab(evidence_tabs)
        evidence_tabs.deleteLater()

    @contextmanager
    def _discard_sub_tab_on_failure(self, sub_tab: QWidget) -> Iterator[None]:
        """Shut down and delete ``sub_tab`` if its setup in the block raises.

        A sub-tab is created without a parent and added to the evidence tab
        only after its setup, so discarding the partly built evidence tab
        reaches neither it nor the work its setup started. Left without a
        parent, it would be destroyed by Python's garbage collector at a
        random moment and in any thread, which can crash the application
        (issue #124). The error is raised again unchanged.
        """
        try:
            yield
        except Exception:
            try:
                self._shutdown_sub_tab(sub_tab)
                sub_tab.deleteLater()
            except Exception:
                self.logger.exception(
                    "Could not discard the %s whose setup failed", type(sub_tab).__name__
                )
            raise

    def _fill_evidence_tab(
        self,
        evidence_tabs: QTabWidget,
        evidence_id: int,
        evidence_label: str,
        defer_load: bool,
        *,
        case_path: Path,
        case_db_path: Path,
        db_manager: DatabaseManager,
    ) -> None:
        """Add the sub-tabs of one evidence to ``evidence_tabs`` (see ``_build_evidence_tab``)."""
        # 1. Overview (includes disk/partition selection)
        overview_widget = self._build_overview_tab()
        evidence_tabs.addTab(overview_widget, "Overview")

        # 2. Extractors (renamed from "Extraction", disk section moved to Overview)
        from app.features.extraction import ExtractionTab
        extraction_tab = ExtractionTab(
            evidence_id,
            self.case_data,
            self.tool_registry,  # Pass tool registry for tool availability checking
        )
        # Each setup runs in _discard_sub_tab_on_failure: a sub-tab is added
        # only after it, and one whose setup fails is deleted there (#124)
        with self._discard_sub_tab_on_failure(extraction_tab):
            extraction_tab.extraction_started.connect(self._on_extraction_started)
            extraction_tab.extraction_finished.connect(
                lambda name, success, message, tabs=evidence_tabs: self._on_extraction_finished(
                    tabs, name, success, message
                )
            )
            extraction_tab.log_message.connect(self._on_extraction_log_message)  # (evidence_id, message)
            extraction_tab.data_changed.connect(lambda: self._on_data_changed(evidence_tabs))
        evidence_tabs.addTab(extraction_tab, "Extractors")

        # 3. File List (NEW in, moved after Extractors)
        # Added defer_load for Phase 3 lazy loading
        from app.features.file_list import FileListTab
        file_list_tab = FileListTab(
            case_path, evidence_id, case_db_path,
            defer_load=defer_load
        )
        with self._discard_sub_tab_on_failure(file_list_tab):
            if self.case_data:
                file_list_tab.set_case_data(self.case_data)
        evidence_tabs.addTab(file_list_tab, "File List")

        # 4. Browser/Cache Inventory (NEW)
        from app.features.browser_inventory import BrowserInventoryTab
        browser_inventory_tab = BrowserInventoryTab(
            case_path,
            evidence_id,
            case_db_path,
            case_data=self.case_data,
            defer_load=defer_load,
        )
        # Re-Ingest feature retired - extraction is the supported workflow
        # browser_inventory_tab.reingest_requested.connect(self._on_reingest_requested)
        evidence_tabs.addTab(browser_inventory_tab, "Browser Inventory")

        # 5. URLs - supports lazy loading
        from app.features.urls import UrlsTab
        urls_tab = UrlsTab()
        with self._discard_sub_tab_on_failure(urls_tab):
            urls_tab.set_page_size(self.settings.general.url_page_size)
            urls_tab.page_size_changed.connect(self._on_url_page_size_changed)
            # downloadRequested signal removed - downloads now handled in Download tab
            if self.case_data:
                urls_tab.set_case_data(self.case_data, defer_load=defer_load)
            urls_tab.set_evidence(evidence_id, defer_load=defer_load, evidence_label=evidence_label)  # pass label
        evidence_tabs.addTab(urls_tab, "URLs")

        # 6. Images - supports lazy loading
        from app.features.images import ImagesTab
        images_tab = ImagesTab()
        with self._discard_sub_tab_on_failure(images_tab):
            images_tab.set_thumbnail_size(self.settings.general.thumbnail_size)
            # For the line of Compute Missing Hashes in the evidence log (#164)
            images_tab.set_audit_logger(self.audit_logger)
            images_tab.hashLookupFinished.connect(
                lambda tabs=evidence_tabs: self._on_hash_lookup_finished(tabs)
            )
            if self.case_data:
                images_tab.set_case_data(self.case_data, case_folder=self.case_path, defer_load=defer_load)
            images_tab.set_evidence(evidence_id, defer_load=defer_load)
        evidence_tabs.addTab(images_tab, "Images")

        # 7. OS Artifacts - supports lazy loading
        from app.features.os_artifacts import OSArtifactsTab
        os_tab = OSArtifactsTab()
        with self._discard_sub_tab_on_failure(os_tab):
            if self.case_data:
                os_tab.set_case_data(self.case_data, defer_load=defer_load)
            os_tab.set_evidence(evidence_id, defer_load=defer_load)
            os_tab.set_db_manager(db_manager, evidence_label)
            # Embed DPAPI Decrypt as a subtab inside OS Artifacts (a child of
            # os_tab from the start, so it is deleted with it)
            from app.features.dpapi import DPAPITab
            dpapi_tab = DPAPITab(parent=os_tab)
            dpapi_tab.set_db_manager(db_manager)
            if self.case_data:
                dpapi_tab.set_case_data(self.case_data, defer_load=True)
            dpapi_tab.set_evidence(evidence_id, evidence_label, defer_load=True)
            os_tab.add_subtab(dpapi_tab, "🔐 DPAPI")
        evidence_tabs.addTab(os_tab, "OS Artifacts")

        # 8. Timeline - supports lazy loading
        from app.features.timeline import TimelineTab
        timeline_tab = TimelineTab()
        with self._discard_sub_tab_on_failure(timeline_tab):
            if self.case_data:
                timeline_tab.set_case_data(self.case_data, defer_load=defer_load)
            timeline_tab.set_evidence(evidence_id, defer_load=defer_load)
        evidence_tabs.addTab(timeline_tab, "Timeline")

        # 9. Download (Refactored with 3 subtabs)
        from app.features.downloads import DownloadTab
        download_tab = DownloadTab(evidence_id, self.case_data, case_path)
        with self._discard_sub_tab_on_failure(download_tab):
            download_tab.download_started.connect(self._on_download_started_from_tab)
            download_tab.download_paused.connect(self._on_download_paused)
            download_tab.download_cancelled.connect(self._on_download_cancelled)
        evidence_tabs.addTab(download_tab, "Download")

        # 10. Reports
        from app.features.reports import ReportsTab
        reports_tab = ReportsTab()
        with self._discard_sub_tab_on_failure(reports_tab):
            reports_tab.manage_text_blocks_requested.connect(
                lambda: self._open_preferences_dialog(initial_tab="Text Blocks")
            )
            # Set global default branding settings from preferences
            reports_tab.set_default_settings(self.settings.reports, self.settings_file.parent)
            # Set database manager for section persistence, then case data and evidence
            reports_tab.set_database_manager(db_manager)
            if self.case_data:
                reports_tab.set_case_data(self.case_data)
            reports_tab.set_evidence(evidence_id, evidence_label)
        evidence_tabs.addTab(reports_tab, "Reports")

        # 11. Screenshots
        from app.features.screenshots import ScreenshotsTab
        screenshots_tab = ScreenshotsTab(self.case_data, case_path, db_manager)
        with self._discard_sub_tab_on_failure(screenshots_tab):
            screenshots_tab.set_evidence(evidence_id, evidence_label)
        evidence_tabs.addTab(screenshots_tab, "Screenshots")

        # 12. Tags
        tags_tab = TagsTab()
        with self._discard_sub_tab_on_failure(tags_tab):
            # IMPORTANT: Set case_data BEFORE evidence_id to ensure reload() has data access
            if self.case_data:
                tags_tab.set_case_data(self.case_data)
            tags_tab.set_evidence(evidence_id, evidence_label)
        evidence_tabs.addTab(tags_tab, "Tags")

        # 13. Audit - includes Statistics, Warnings, and Logs subtabs
        from app.features.audit import AuditTab
        audit_tab = AuditTab(
            db_manager,
            evidence_id,
            evidence_label,
            case_path=case_path,
            audit_logger=self.audit_logger,
        )
        evidence_tabs.addTab(audit_tab, "📋 Audit")

        # Store log widget reference for log message routing (now in audit tab)
        if not hasattr(self, '_evidence_log_widgets'):
            self._evidence_log_widgets = {}
        self._evidence_log_widgets[evidence_id] = audit_tab.log_widget

        # Store references for updates
        evidence_tabs.setProperty("evidence_id", evidence_id)
        evidence_tabs.setProperty("extraction_tab", extraction_tab)
        evidence_tabs.setProperty("file_list_tab", file_list_tab)
        evidence_tabs.setProperty("browser_inventory_tab", browser_inventory_tab)
        evidence_tabs.setProperty("urls_tab", urls_tab)
        evidence_tabs.setProperty("images_tab", images_tab)
        evidence_tabs.setProperty("os_tab", os_tab)
        evidence_tabs.setProperty("timeline_tab", timeline_tab)
        evidence_tabs.setProperty("download_tab", download_tab)
        evidence_tabs.setProperty("reports_tab", reports_tab)
        evidence_tabs.setProperty("tags_tab", tags_tab)
        evidence_tabs.setProperty("audit_tab", audit_tab)
        # Statistics tab is now inside audit_tab - access via audit_tab.statistics_tab
        evidence_tabs.setProperty("statistics_tab", audit_tab.statistics_tab)
        evidence_tabs.setProperty("overview_widget", overview_widget)

        # The Overview statistics load only while this evidence's Overview is
        # shown (issue #63): on main tab / sub-tab changes and after data
        # changes, never for hidden evidences. Sub-tab changes also trigger
        # deferred loads (Phase 3); harmless for tabs loaded immediately.
        evidence_tabs.currentChanged.connect(
            lambda idx, tabs=evidence_tabs: self._on_evidence_subtab_changed(tabs, idx)
        )

    def _update_case_label(self, case_path: Optional[Path]) -> None:
        if not case_path:
            self.case_label.setText("No case open.")
        else:
            self.case_label.setText(f"Case: {case_path}")

    def _collect_recent_logs(self, limit: int = 50) -> list[str]:
        lines = self.log_widget.toPlainText().splitlines()
        if limit <= 0:
            return lines
        return lines[-limit:]

    def _build_placeholder_tab(self, label: str) -> QWidget:
        widget = QWidget()
        layout = QVBoxLayout()
        layout.addWidget(PlainLabel(f"{label} tab placeholder – functionality coming soon."))
        layout.addStretch()
        widget.setLayout(layout)
        return widget

    # Validation ------------------------------------------------

    def _run_quick_validation(self) -> None:
        """Run quick validation in background after case open."""
        if not self.case_path:
            return

        # Cancel any existing validation
        if self._validation_worker is not None:
            self._validation_worker = None

        # Start background validation
        worker = ValidationWorker(self.case_path, quick=True)
        worker.signals.finished.connect(self._on_validation_finished)
        worker.signals.error.connect(self._on_validation_error)
        self._validation_worker = worker
        self.thread_pool.start(worker)
        LOGGER.debug("Started quick validation in background")

    def _on_validation_finished(self, report: ValidationReport) -> None:
        """Handle validation completion."""
        self._validation_report = report
        self._validation_worker = None

        # Count warnings and errors
        warning_count = report.warning_count
        error_count = report.error_count

        # Update status bar warning icon
        has_warnings_or_errors = warning_count > 0 or error_count > 0
        self.validation_warning_label.setVisible(has_warnings_or_errors)

        if error_count > 0:
            self.validation_warning_label.setText(f"⚠ {error_count} validation error(s)")
            self.validation_warning_label.setStyleSheet("QLabel { color: #cc0000; }")  # Red
        elif warning_count > 0:
            self.validation_warning_label.setText(f"⚠ {warning_count} validation warning(s)")
            self.validation_warning_label.setStyleSheet("QLabel { color: #d97000; }")  # Orange

        LOGGER.info("Quick validation completed: %d pass, %d warning, %d error",
                    report.pass_count, warning_count, error_count)

    def _on_validation_error(self, error_msg: str) -> None:
        """Handle validation error."""
        self._validation_worker = None
        LOGGER.error("Validation failed: %s", error_msg)
        # Don't show error dialog for background validation - just log it

    def _validate_case_manual(self) -> None:
        """Run full validation and show results dialog (triggered by menu)."""
        if not self.case_path:
            QMessageBox.warning(
                self,
                "No Case Open",
                "Please open a case before running validation."
            )
            return

        # Run full validation (synchronous, with progress feedback)
        progress = QProgressDialog(
            "Running validation checks…",
            "Cancel",
            0, 0,
            self
        )
        progress.setWindowModality(Qt.WindowModal)
        progress.setWindowTitle("Validation")
        progress.setCancelButton(None)  # No cancel for now
        progress.show()
        QCoreApplication.processEvents()

        try:
            report = validate_case_full(self.case_path)
            self._validation_report = report
            progress.close()

            # Show validation dialog
            dialog = ValidationDialog(report, parent=self)
            dialog.exec()

            # Update status bar based on latest report
            self._on_validation_finished(report)

        except Exception as exc:
            progress.close()
            LOGGER.exception("Full validation failed")
            QMessageBox.critical(
                self,
                "Validation Error",
                plain_text(f"Validation failed:\n{exc}")
            )

    def _show_validation_dialog(self) -> None:
        """Show validation dialog for cached report (triggered by status bar click)."""
        if self._validation_report is None:
            # No cached report - run full validation
            self._validate_case_manual()
            return

        dialog = ValidationDialog(self._validation_report, parent=self)
        dialog.exec()

    # Case handling -------------------------------------------------------

    def _open_case_file_dialog(self) -> None:
        """Open an existing case by selecting its SQLite database file."""
        if self._case_change_busy():
            return
        db_file, _ = QFileDialog.getOpenFileName(
            self,
            "Select Case Database",
            str(self.browse_dir),
            "SQLite Database Files (*.sqlite *.db);;All Files (*)"
        )
        if not db_file:
            return

        db_path = Path(db_file)

        # Validate that it's a valid case database
        if not self._validate_case_database(db_path):
            QMessageBox.critical(
                self,
                "Invalid Case Database",
                "The selected file is not a valid forensic case database.\n\n"
                "Expected tables: cases, evidences"
            )
            return

        # Open the case (case_path is the database's parent folder)
        case_folder = db_path.parent
        self._open_case(case_folder, db_path)

    def _create_case_dialog(self) -> None:
        """Show dialog to create a new case with metadata."""
        if self._case_change_busy():
            return
        dialog = CreateCaseDialog(self, self.browse_dir)
        if dialog.exec() != QDialog.Accepted:
            return

        case_data = dialog.get_case_data()
        case_folder = case_data['case_folder']
        db_filename = case_data['db_filename']

        # A write to the open case refuses the change before anything is made
        # (issue #185); the rest of the check comes in _open_case
        refusal = self._open_writes_refusal()
        if refusal is not None:
            self.logger.info("Case not created: %s", refusal)
            _show_plain_warning(self, "Case Not Created", refusal)
            return

        # Check if folder already exists (user chose to open it)
        if case_folder.exists():
            db_path = case_folder / db_filename
            if db_path.exists():
                # Open existing case
                self._open_case(case_folder, db_path)
                return
            else:
                # Folder exists but no database - error
                QMessageBox.critical(
                    self,
                    "Error",
                    plain_text(f"Case folder exists but database file not found:\n{str(db_path)}")
                )
                return

        # Create new case folder and database
        try:
            case_folder.mkdir(parents=True, exist_ok=False)
            self.logger.info("Created case folder: %s", case_folder)
        except Exception as exc:
            QMessageBox.critical(
                self,
                "Error",
                plain_text(f"Failed to create case folder:\n{exc}")
            )
            self.logger.exception("Failed to create case folder")
            return

        # Initialize database
        db_path = case_folder / db_filename
        try:
            conn = init_db(case_folder, db_path)

            # Insert case metadata
            utc_now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            with conn:
                conn.execute(
                    """
                    INSERT INTO cases(case_id, title, investigator, notes, created_at_utc, case_number, case_name)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        case_data['case_number'],  # case_id (legacy)
                        case_data['case_name'],    # title (legacy)
                        case_data['investigator'],
                        case_data['notes'],
                        utc_now,
                        case_data['case_number'],  # case_number (new)
                        case_data['case_name'],    # case_name (new)
                    ),
                )
            conn.close()
            self.logger.info("Initialized case database: %s", db_path)
        except Exception as exc:
            QMessageBox.critical(
                self,
                "Error",
                plain_text(f"Failed to initialize case database:\n{exc}")
            )
            self.logger.exception("Failed to initialize database")
            # Clean up failed folder
            try:
                case_folder.rmdir()
            except OSError:
                pass
            return

        # Open the newly created case
        self._open_case(
            case_folder, db_path,
            refused_note=f"The new case was created but not opened. Its database is:\n{db_path}\n"
            "Open it with Open Case later.",
        )

    def _validate_case_database(self, db_path: Path) -> bool:
        """
        Validate that a SQLite file is a forensic case database.
        Returns True if valid, False otherwise.
        """
        if not db_path.exists() or not db_path.is_file():
            return False

        try:
            conn = sqlite3.connect(str(db_path))
            cursor = conn.cursor()

            # Check for required tables
            cursor.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('cases', 'evidences')"
            )
            tables = {row[0] for row in cursor.fetchall()}
            conn.close()

            # Must have both cases and evidences tables
            return 'cases' in tables and 'evidences' in tables
        except Exception as exc:
            self.logger.warning("Failed to validate database %s: %s", db_path, exc)
            return False

    def _open_case(self, case_path: Path, db_path: Optional[Path] = None, *, refused_note: str = "") -> bool:
        """
        Open a case folder with background loading (Phase 2).

        Shows a progress dialog while loading case data in a background thread,
        keeping the UI responsive.

        The case that is open is closed first (``_close_open_case``). When
        that is refused, a message says why, with ``refused_note`` added
        below, and nothing is loaded.

        Returns:
            False if the change of case was refused, True if the load started.
        """
        if not self._close_open_case(refused_note):
            return False

        # Store for use after loading
        self._pending_case_path = case_path
        self._pending_db_path = db_path

        # Create and configure the background task
        config = CaseLoadTaskConfig(case_path=case_path, db_path=db_path)
        self._case_load_task = CaseLoadTask(config)
        # The key, not the task, goes into the lambda: no reference cycle
        task_key = id(self._case_load_task)
        self._case_load_tasks[task_key] = self._case_load_task
        self._case_load_task.signals.finished.connect(
            lambda key=task_key: self._case_load_tasks.pop(key, None)
        )

        # Create progress dialog
        self._case_load_progress = QProgressDialog(
            "Opening case...",
            "Cancel",
            0, 100,
            self
        )
        self._case_load_progress.setWindowTitle("Opening Case")
        self._case_load_progress.setWindowModality(Qt.WindowModal)
        self._case_load_progress.setAutoClose(True)
        self._case_load_progress.setAutoReset(False)
        self._case_load_progress.setMinimumDuration(200)  # Show after 200ms
        self._case_load_progress.canceled.connect(self._on_case_load_cancelled)

        # Connect signals, each with the number of this load
        self._case_load_generation += 1
        generation = self._case_load_generation
        signals = self._case_load_task.signals
        signals.progress.connect(
            lambda percent, message, gen=generation: self._on_case_load_progress(percent, message, gen)
        )
        signals.result.connect(
            lambda result, gen=generation: self._on_case_load_result(result, gen)
        )
        signals.error.connect(
            lambda error, traceback_str, gen=generation: self._on_case_load_error(error, traceback_str, gen)
        )

        # Start the background task
        self.logger.info("Starting background case load for %s", case_path)
        start_task(self._case_load_task)
        return True

    def _close_open_case(self, refused_note: str = "") -> bool:
        """
        Stop the work of the open case and close its database connections,
        before another case is opened (issue #185).

        Closing a connection while another thread runs a statement on it ends
        the process, so the case is closed only once no other thread can use
        its connections (``_stop_open_case_work``). Otherwise a message says
        what is still running, with ``refused_note`` added below; the
        connections stay open and False is returned.

        While it runs, ``_closing_open_case`` is set: the handlers that run
        inside it may handle input, and a close of the window, another change
        of case and Remove Evidence are then not done (``_case_change_busy``).
        The window does not respond while the work is waited for: a wait
        cursor and a line in the status bar say so meanwhile (issue #204).

        When the case has been closed, the window shows no case
        (``_show_no_case``), so a load of the other case that fails or is
        cancelled leaves no tab of the closed one (issue #204).
        """
        if self.case_data is None and self.db_manager is None:
            return True  # no case open
        refusal: Optional[CaseChangeRefused] = None
        self._closing_open_case = True
        QApplication.setOverrideCursor(Qt.WaitCursor)
        status_bar = self.statusBar()
        status_bar.showMessage(CLOSING_CASE_STATUS)
        # Painted now: no event is handled before the wait starts
        status_bar.repaint()
        try:
            self._stop_open_case_work()
            if self.db_manager is not None:
                self.db_manager.close_all()
                self.db_manager = None
            if self.conn is not None:
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None
            self._show_no_case()
        except CaseChangeRefused as exc:
            refusal = exc
        finally:
            QApplication.restoreOverrideCursor()
            # A line that _case_change_busy showed meanwhile stays
            if status_bar.currentMessage() == CLOSING_CASE_STATUS:
                status_bar.clearMessage()
            self._closing_open_case = False
        if refusal is not None:
            self.logger.info("Open case not closed: %s", refusal)
            text = f"{refusal}\n\n{refused_note}" if refused_note else str(refusal)
            _show_plain_warning(self, "Case Not Opened", text)
            return False
        return True

    def _show_no_case(self) -> None:
        """
        Put the window into the state after a start without a case
        (issue #204).

        Called when the open case has been closed: its evidence tabs were
        shut down and its database connections are closed, so nothing of it
        can be used any more. A failure of one step is logged and does not
        stop the others, as the case is closed in any outcome.
        """
        steps: List[Tuple[str, Callable[[], None]]] = [
            ("remove the evidence tabs", self._remove_evidence_tabs),
            ("stop the Overview loader", self._shutdown_overview_loader),
            ("forget the case", self._forget_case),
            ("close the audit logs of the case", self.audit_logger.close),
            ("empty the Case tab", self._empty_case_tab),
        ]
        for what, step in steps:
            try:
                step()
            except Exception:
                self.logger.exception("Closed case: could not %s", what)

    def _remove_evidence_tabs(self) -> None:
        """
        Shut down and remove every evidence tab; the Case tab stays.

        The Case tab is shown first, so that no evidence tab becomes the
        current one, and loads its Overview, while the others are removed.
        """
        self._shutdown_all_evidence_tabs()
        self.main_tabs.setCurrentIndex(0)
        while self.main_tabs.count() > 1:
            self.main_tabs.removeTab(self.main_tabs.count() - 1)
        self._evidence_tabs.clear()
        self._evidence_log_widgets.clear()

    def _forget_case(self) -> None:
        """Drop what the window holds of the case that was closed."""
        from core.statistics_collector import StatisticsCollector

        if self.case_data is not None:
            discard_case_stats_cache(self.case_data.db_path)
        self.case_data = None
        self._current_counts = None
        self.case_path = None
        self.case_db_path = None
        self.case_db_id = None
        self._validation_report = None
        self._validation_worker = None
        # The collector held the database manager of the closed case
        if StatisticsCollector.get_instance() is not None:
            StatisticsCollector.install(db_manager=None)

    def _empty_case_tab(self) -> None:
        """Show no case: the label, the Case tab and what needs an open case."""
        self._update_case_label(None)
        self.validation_warning_label.setVisible(False)
        self._set_case_controls_enabled(False)
        self.case_info_tab.load_case_data({})
        self.case_info_tab.load_evidences([])

    def _set_case_controls_enabled(self, enabled: bool) -> None:
        """Enable or disable the buttons and menu actions that need an open case."""
        for control in (
            self.add_evidence_button,
            self.add_folder_button,
            self.remove_evidence_button,
            self.relink_image_button,
            self.validate_case_action,
            self.export_case_action,
        ):
            control.setEnabled(enabled)

    def _case_change_busy(self) -> bool:
        """
        True while the open case is being closed (``_close_open_case``); a
        status bar line then says that the action was not done (issue #185).

        For a close of the window, Open Case, Create Case, Import Case and
        Remove Evidence, which can get in through a handler that handles
        events while the change of case waits.
        """
        if not self._closing_open_case:
            return False
        self.logger.info("Action not done: the open case is being closed")
        self.statusBar().showMessage(
            "The open case is being closed; try again when that has ended.", 10000
        )
        return True

    def _stop_open_case_work(self) -> None:
        """
        Make sure that no other thread uses a connection of the open case
        any more (issue #185).

        1. A write to a database of the case (an extraction, an ingestion,
           Run All, a case-wide run) refuses the change; nothing is stopped.
        2. The tasks of the thread pool that can be stopped without a loss
           (a timeline build, Compute Missing Hashes) are told to stop
           (``_cancel_stoppable_tasks``, issue #204). Then the tasks of the
           thread pool are waited for before the evidence tabs are stopped,
           and the signals they sent before they ended are handled while
           the case is still open; what those handlers start (such as the
           processing of downloaded images) is waited for in the same time.
           If it does not end in time, nothing else is stopped, and the
           message names what was told to stop.
           A write opened meanwhile refuses the change as in step 1.
        3. The evidence tabs are shut down as when the application closes,
           and the Overview loader, the URL search index builds, the tab
           workers that are still ending and the thread pool are waited for.
        4. A write opened meanwhile refuses the change; the evidence tabs
           were stopped.

        Called with a case open (``_close_open_case``).

        Raises:
            CaseChangeRefused: The text says what is still running and what
                the user can do
        """
        refusal = self._open_writes_refusal()
        if refusal is not None:
            raise CaseChangeRefused(refusal)

        stopped = self._cancel_stoppable_tasks()
        if not self._settle_thread_pool(CASE_CHANGE_WAIT_MS):
            outcome = "The open case stays open." if stopped else "The open case was not changed and stays open."
            raise CaseChangeRefused(
                "Background work of the open case is still running and may still use its databases:\n\n"
                + "\n".join(self._case_work_still_running(threads=False))
                + f"\n\n{outcome} Try again when the work has ended."
                + self._stopped_tasks_note(stopped)
            )
        # A handler that ran in the wait may have started a run that writes
        refusal = self._open_writes_refusal()
        if refusal is not None:
            raise CaseChangeRefused(refusal + self._stopped_tasks_note(stopped))

        if hasattr(self, 'main_tabs'):
            self._shutdown_all_evidence_tabs()
        if not self._wait_for_background_work(None, CASE_CHANGE_WAIT_MS, any_evidence=True):
            text = (
                "Background work of the open case is still running and may still use its databases:\n\n"
                + "\n".join(self._case_work_still_running(threads=True))
                + "\n\nThe open case stays open, but the background work of its evidence tabs was "
                "stopped. Try again in a moment, or open the case again to go on working with it."
            )
            self._refresh_overview_after_stop()
            raise CaseChangeRefused(text)

        # Directly before the connections are closed
        refusal = self._open_writes_refusal(tabs_stopped=True)
        if refusal is not None:
            self._refresh_overview_after_stop()
            raise CaseChangeRefused(refusal)

    def _refresh_overview_after_stop(self) -> None:
        """
        Load the Overview of the tab shown again after a refused change of
        case: the wait cancelled its load (as in ``_remove_evidence``).
        """
        try:
            self._refresh_counts()
        except Exception as exc:
            self.logger.warning("Could not refresh the Overview: %s", exc)

    def _cancel_stoppable_tasks(self) -> List[str]:
        """
        Tell the tasks of the thread pool to stop that a change of case can
        stop without a loss, before it waits for the pool (issue #204).

        Each sub-tab of each evidence tab says through ``cancel_tasks()``
        which of its tasks it told to stop: a timeline build leaves the
        timeline as it was, and Compute Missing Hashes keeps the hashes it
        wrote. A task that writes results the case needs (a download run,
        the processing of downloaded images, an export from the File List)
        has no such method and is waited for. The tabs stay in use.

        Returns:
            One line per task that was told to stop, for a message
        """
        stopped: List[str] = []
        labels: Optional[Dict[int, str]] = None
        for index in range(1, self.main_tabs.count()):
            evidence_tabs = self.main_tabs.widget(index)
            if evidence_tabs is None or not hasattr(evidence_tabs, 'count'):
                continue
            for sub_index in range(evidence_tabs.count()):
                tab = evidence_tabs.widget(sub_index)
                cancel_tasks = getattr(tab, 'cancel_tasks', None)
                if cancel_tasks is None:
                    continue
                try:
                    names = cancel_tasks() or []
                except Exception as exc:
                    self.logger.warning("Error during cancel_tasks of %s: %s", type(tab).__name__, exc)
                    continue
                if not names:
                    continue
                if labels is None:
                    labels = self._evidence_labels()
                evidence_id = evidence_tabs.property("evidence_id")
                where = f" of {self._evidence_name(labels, evidence_id)}" if evidence_id is not None else ""
                stopped.extend(f"• {name}{where}" for name in names)
        if stopped:
            self.logger.info("Change of case: told to stop: %s", "; ".join(stopped))
        return stopped

    @staticmethod
    def _stopped_tasks_note(stopped: List[str]) -> str:
        """What a refused change of case says about the tasks it told to stop; empty if none."""
        if not stopped:
            return ""
        return (
            "\n\nThese were told to stop before the wait; start them again when you go on "
            "working with the case:\n" + "\n".join(stopped)
        )

    def _settle_thread_pool(self, timeout_ms: int) -> bool:
        """
        Wait for the tasks of the thread pool and handle the signals they
        sent, until no task runs any more (issue #185). Returns False if that
        is not reached within ``timeout_ms`` in all.

        A task's signals are queued to this thread and are handled only when
        it handles events again: a download run that ended during the wait
        still has to write its rows to the downloads table and may start the
        processing of the images it downloaded. Its handlers run here, while
        the databases of the case are still open, and what they start is
        waited for in turn.

        The posted ``QEvent.MetaCall`` events are delivered: the queued
        signal calls of all threads to this one, and the timers of
        ``QTimer.singleShot(0, ...)``, which PySide posts as such calls. The
        handlers are those of the evidence tabs too, and a handler may handle
        all events (``processEvents``, or a message box): input, also a close
        of the window, can then get in. ``_close_open_case`` refuses the
        actions that could harm (``_case_change_busy``), and
        ``_stop_open_case_work`` checks again for a write that was opened.
        """
        deadline = time.monotonic() + max(0, timeout_ms) / 1000

        def remaining_ms() -> int:
            return max(0, int((deadline - time.monotonic()) * 1000))

        while True:
            if not self.thread_pool.waitForDone(remaining_ms()):
                return False
            QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
            if self.thread_pool.waitForDone(0):
                # A task that ended while they were handled has sent its
                # signals by now
                QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
                if self.thread_pool.waitForDone(0):
                    return True
            # The handlers keep starting tasks: not past the time given
            if remaining_ms() == 0:
                return False

    def _open_writes_refusal(self, *, tabs_stopped: bool = False) -> Optional[str]:
        """
        The text that refuses a change of case while a write to a database of
        the open case is open, for any evidence (issue #185), or None.

        An open write is an open statistics write scope: the extractions,
        ingestions, Run All and Purge Data of the Extractors tab and
        Case-Wide Extract & Ingest hold one while they write. Such a run is
        not stopped from here. With ``tabs_stopped`` the text says that the
        background work of the evidence tabs was stopped (a check after
        ``_shutdown_all_evidence_tabs``).
        """
        if self.case_data is None:
            return None
        evidence_ids = self.case_data.stats_cache.evidences_with_open_writes()
        if not evidence_ids:
            return None
        labels = self._evidence_labels()
        lines = "\n".join(
            f"• {self._evidence_name(labels, evidence_id, start=True)} is being extracted or ingested."
            for evidence_id in evidence_ids
        )
        if tabs_stopped:
            return (
                "The open case cannot be closed while its databases are written to:\n\n"
                f"{lines}\n\n"
                "The open case stays open, but the background work of its evidence tabs was stopped. "
                "Cancel the run or wait until it has ended, then try again, or open the case again "
                "to go on working with it."
            )
        return (
            "The open case cannot be closed while its databases are written to:\n\n"
            f"{lines}\n\n"
            "Cancel the run or wait until it has ended, then try again. The open case was not "
            "changed and stays open."
        )

    def _case_work_still_running(self, *, threads: bool) -> List[str]:
        """
        What of the background work of the open case still runs, one line each
        for a message (issue #185). Does not wait.

        With ``threads`` also the Overview loader, the URL search index builds
        and the tab workers that were told to stop and are still ending.
        """
        lines: List[str] = []
        labels: Optional[Dict[int, str]] = None

        def name(evidence_id: int) -> str:
            nonlocal labels
            if labels is None:
                labels = self._evidence_labels()
            return self._evidence_name(labels, evidence_id)

        known_tasks = 0
        download = self._download_task
        if download is not None and not download.run_ended():
            known_tasks += 1
            lines.append(f"• The download run of {name(download.config.evidence_id)}")
        for task in list(self._post_process_tasks.values()):
            if not task.run_ended():
                known_tasks += 1
                lines.append(f"• The processing of the images downloaded for {name(task.config.evidence_id)}")
        for task in list(self._case_load_tasks.values()):
            if not task.run_ended():
                known_tasks += 1
                lines.append("• The loading of a case")
        if threads:
            loader = self._overview_loader
            if loader is not None and not loader.wait_idle(0):
                lines.append("• The loading of the Overview statistics")
            if not wait_for_url_search_index_builds(0):
                lines.append("• The build of the URL search index of an evidence")
            if not wait_for_retiring_threads(0):
                lines.append("• Work of an evidence tab that was told to stop and has not ended yet")
        if self.thread_pool.activeThreadCount() > known_tasks or not lines:
            lines.append(
                "• Another background task (for example a timeline build or an export from the File List)"
            )
        return lines

    def _evidence_labels(self) -> Dict[int, str]:
        """The names of the evidences of the open case by id; empty if they cannot be read."""
        if self.case_data is None:
            return {}
        try:
            return {int(evidence["id"]): evidence.get("label") or "" for evidence in self.case_data.list_evidences()}
        except Exception as exc:
            self.logger.warning("Could not read the evidences of the open case: %s", exc)
            return {}

    @staticmethod
    def _evidence_name(labels: Dict[int, str], evidence_id: int, *, start: bool = False) -> str:
        """``evidence 'name'`` for a message (``Evidence`` with ``start``); the id if it has no name."""
        word = "Evidence" if start else "evidence"
        label = labels.get(int(evidence_id))
        return f"{word} '{label}'" if label else f"{word} id={int(evidence_id)}"

    def _on_case_load_progress(self, percent: int, message: str, generation: int) -> None:
        """Handle progress updates from case loading task."""
        progress = self._case_load_progress
        if progress is None or self._case_load_is_stale(generation):
            return
        # setValue() of a modal dialog that is shown processes events: the
        # load result, an error or a Cancel can be delivered inside it, and
        # _case_load_progress is then None. So the label is set first, on a
        # local reference, and nothing follows setValue() that uses the
        # dialog. While the depth is not 0 the result and error handlers only
        # leave their call in _case_load_deferred; it is posted to the event
        # loop when the outermost setValue() has returned, so the case UI and
        # the message boxes are not created from in here. A counter, because
        # a second progress signal can arrive inside the first.
        progress.setLabelText(plain_text(message))
        self._case_load_set_value_depth += 1
        try:
            progress.setValue(percent)
        finally:
            self._case_load_set_value_depth -= 1
            if not self._case_load_set_value_depth and self._case_load_deferred:
                deferred, self._case_load_deferred = self._case_load_deferred, []
                for call in deferred:
                    QTimer.singleShot(0, self, call)

    def _on_case_load_cancelled(self) -> None:
        """Handle cancellation of case loading."""
        if self._case_load_task:
            self._case_load_task.cancel()
        self._case_load_progress = None
        self._case_load_task = None
        # What this load still reports is ignored from here on
        self._case_load_generation += 1
        self.logger.info("Case loading cancelled by user")

    def _case_load_is_stale(self, generation: int) -> bool:
        """Whether a signal belongs to a load that was cancelled or replaced by a newer one."""
        return generation != self._case_load_generation

    def _defer_case_load_outcome(self, handler: Callable[..., None], *args: Any) -> bool:
        """Keep ``handler(*args)`` for later when called inside ``QProgressDialog.setValue()``.

        Returns True when the call was kept and the handler must return.
        ``_on_case_load_progress`` posts it once ``setValue()`` has returned.
        The later call checks the number of the load again, so a Cancel
        before it is noticed.
        """
        if not self._case_load_set_value_depth:
            return False
        self._case_load_deferred.append(lambda: handler(*args))
        return True

    def _on_case_load_error(self, error: str, traceback_str: str, generation: int) -> None:
        """Handle error from case loading task."""
        if self._case_load_is_stale(generation):
            self.logger.info("Error of a cancelled case load dropped: %s", error)
            return
        if self._defer_case_load_outcome(self._on_case_load_error, error, traceback_str, generation):
            return
        # Disconnect and close progress dialog
        if self._case_load_progress:
            try:
                self._case_load_progress.canceled.disconnect(self._on_case_load_cancelled)
            except RuntimeError:
                pass
            self._case_load_progress.close()
            self._case_load_progress = None
        self._case_load_task = None
        QMessageBox.critical(
            self,
            "Error",
            plain_text(f"Failed to open case:\n{error}"),
        )
        # The traceback is a text here, not an exception
        log_traceback_text(
            self.logger, logging.ERROR, "Case load error: %s", error, traceback_text=traceback_str
        )

    def _on_case_load_result(self, result: CaseLoadResult, generation: int) -> None:
        """Handle successful completion of case loading."""
        if self._case_load_is_stale(generation):
            # Cancel was pressed, or another load started, before this
            # result was handled
            if result.db_manager is not None:
                result.db_manager.close_all()
            self.logger.info("Result of a cancelled case load dropped")
            return
        if self._defer_case_load_outcome(self._on_case_load_result, result, generation):
            return
        # Close and clean up progress dialog
        # Disconnect canceled signal first to prevent spurious "cancelled by user" log
        if self._case_load_progress:
            try:
                self._case_load_progress.canceled.disconnect(self._on_case_load_cancelled)
            except RuntimeError:
                pass  # Already disconnected
            self._case_load_progress.close()
            self._case_load_progress = None
        self._case_load_task = None

        if result.error:
            QMessageBox.critical(
                self,
                "Error",
                plain_text(f"Failed to open case:\n{result.error}"),
            )
            self.logger.error("Case load failed: %s", result.error)
            return

        # Apply the loaded case data to the UI
        self._apply_loaded_case(result)

    def _apply_loaded_case(self, result: CaseLoadResult) -> None:
        """Apply loaded case data to the UI (runs on main thread)."""
        # Evidences removed in an earlier session of this case are not
        # refused any more (issue #175): a new session of the case starts
        clear_refused_evidences(result.db_path)
        self.db_manager = result.db_manager
        self.conn = self.db_manager.get_case_conn() if self.db_manager else None
        self.case_path = result.case_path
        self.case_db_path = result.db_path

        # Install statistics collector (singleton)
        from core.statistics_collector import StatisticsCollector
        StatisticsCollector.install(db_manager=self.db_manager)

        # Initialize case-level audit logging
        case_number = result.case_metadata.get("case_id", result.case_path.name)
        self.audit_logger.set_case(result.case_path, case_number, result.db_path)

        self._update_case_label(result.case_path)
        self._set_case_controls_enabled(True)

        # Get case ID from metadata
        self.case_db_id = result.case_metadata.get("id")

        # The previous case's overview loader and cached statistics are
        # discarded; its evidence tabs are shut down when they are replaced.
        self._shutdown_overview_loader()
        if self.case_data is not None:
            discard_case_stats_cache(self.case_data.db_path)

        # Create CaseDataAccess with the loaded manager
        self.case_data = CaseDataAccess(result.case_path, db_manager=result.db_manager)
        self._current_counts = None
        # A reopened case never serves statistics cached before (issue #63).
        discard_case_stats_cache(self.case_data.db_path)
        self._overview_loader = OverviewStatsLoader(
            result.case_path, self.case_data.db_path, self.case_data, parent=self
        )
        self._overview_loader.stats_ready.connect(self._on_overview_stats_ready)
        self._overview_loader.stats_failed.connect(self._on_overview_stats_failed)

        # Load case metadata into Case Info tab
        self.case_info_tab.load_case_data(result.case_metadata)

        # Load evidences into Case Info tab for batch operations
        self.case_info_tab.load_evidences(result.evidences)

        # Load all evidences with lazy loading for sub-tabs (Phase 3)
        self._load_existing_evidences_lazy(result.evidences)

        # Run quick validation in background
        self._run_quick_validation()

        self.logger.info("Case loaded successfully: %s", result.case_path)

    def _ensure_case_record(self) -> None:
        assert self.conn is not None
        row = self.conn.execute("SELECT id FROM cases LIMIT 1").fetchone()
        if row:
            self.case_db_id = int(row["id"])
            return

        # For new cases, extract case number from folder name if it follows the pattern
        folder_name = self.case_path.name if self.case_path else "CASE"
        case_number = folder_name
        case_name = folder_name

        # If folder name follows pattern "{number}_browser_analyzing", extract the case number
        if folder_name.endswith("_browser_analyzing"):
            case_number = folder_name[:-len("_browser_analyzing")]
            case_name = case_number

        utc_now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn:
            cur = self.conn.execute(
                """
                INSERT INTO cases(case_id, title, created_at_utc, case_number, case_name)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    case_number,
                    case_name,
                    utc_now,
                    case_number,
                    case_name,
                ),
            )
        self.case_db_id = int(cur.lastrowid)

    def _load_existing_evidences(self) -> None:
        """Load evidences with immediate data loading (legacy behavior)."""
        # Remove all evidence tabs (keep Case tab at index 0). Their sub-tabs
        # may run background work on the previous case's databases.
        self._remove_evidence_tabs()

        if not self.case_data:
            return

        # Create a tab for each evidence
        for evidence in self.case_data.list_evidences():
            evidence_id = int(evidence["id"])
            evidence_label = evidence["label"]

            # Create evidence tab with sub-tabs (immediate loading)
            evidence_tab_widget = self._build_evidence_tab(evidence_id, evidence_label, defer_load=False)
            tab_index = self.main_tabs.addTab(evidence_tab_widget, shown_text(evidence_label))
            self._evidence_tabs[evidence_id] = tab_index

            # Initialize extraction tab context (modular extractors)
            extraction_tab = evidence_tab_widget.property("extraction_tab")
            if extraction_tab and hasattr(extraction_tab, 'set_current_case'):
                # Get case object
                case_meta = self.case_data.get_case_metadata() if self.case_data else {}

                # Create a simple case object (since we don't have the full Case class here)
                from types import SimpleNamespace
                case = SimpleNamespace(
                    workspace_dir=str(self.case_path),
                    database_path=str(self.case_db_path) if self.case_db_path else None
                )

                # Set context (evidence_fs will be None until evidence is mounted)
                # Pass db_manager so worker can create thread-local connections
                extraction_tab.set_current_case(
                    case=case,
                    evidence=evidence,
                    evidence_fs=None,  # Will be set when evidence is mounted
                    db_manager=self.db_manager,  # Pass DatabaseManager, not connection
                    audit_logger=self.audit_logger  # For persistent logging
                )

            # Load partition data if available
            if evidence.get('partition_info'):
                self._load_partition_data_into_tab(evidence_tab_widget, evidence)

        # Select first evidence tab if exists
        if self.main_tabs.count() > 1:
            self.main_tabs.setCurrentIndex(1)
            # The index may not have changed (no currentChanged): load the
            # shown Overview explicitly; duplicate requests are coalesced.
            self._refresh_counts()

    def _load_existing_evidences_lazy(self, evidences: List[Dict[str, Any]]) -> None:
        """
        Load evidences with deferred data loading (Phase 3).

        Creates evidence tabs immediately but defers heavy data loading
        until each tab becomes visible.
        """
        # Remove all evidence tabs (keep Case tab at index 0). Their sub-tabs
        # may run background work on the previous case's databases.
        self._remove_evidence_tabs()

        if not self.case_data or not evidences:
            return

        # Create a tab for each evidence with deferred loading
        for evidence in evidences:
            evidence_id = int(evidence["id"])
            evidence_label = evidence["label"]

            # Create evidence tab with sub-tabs (deferred loading)
            evidence_tab_widget = self._build_evidence_tab(evidence_id, evidence_label, defer_load=True)
            tab_index = self.main_tabs.addTab(evidence_tab_widget, shown_text(evidence_label))
            self._evidence_tabs[evidence_id] = tab_index

            # Initialize extraction tab context (modular extractors)
            extraction_tab = evidence_tab_widget.property("extraction_tab")
            if extraction_tab and hasattr(extraction_tab, 'set_current_case'):
                from types import SimpleNamespace
                case = SimpleNamespace(
                    workspace_dir=str(self.case_path),
                    database_path=str(self.case_db_path) if self.case_db_path else None
                )
                extraction_tab.set_current_case(
                    case=case,
                    evidence=evidence,
                    evidence_fs=None,
                    db_manager=self.db_manager,
                    audit_logger=self.audit_logger
                )

            # Load partition data if available
            if evidence.get('partition_info'):
                self._load_partition_data_into_tab(evidence_tab_widget, evidence)

        # Select first evidence tab if exists
        if self.main_tabs.count() > 1:
            self.main_tabs.setCurrentIndex(1)
            # The index may not have changed (no currentChanged): load the
            # shown Overview explicitly; duplicate requests are coalesced.
            self._refresh_counts()

    def _record_evidence(self, source_path: Path, partition_index: Optional[int] = None,
                        partition_info: Optional[str] = None, *,
                        label: Optional[str] = None,
                        ewf_info_json: Optional[str] = None) -> int:
        """
        Record an evidence in the case database and in the case audit log.

        Args:
            source_path: The image file, or the folder of directory evidence
            partition_index: Partition the evidence is limited to (not used
                for new evidence)
            partition_info: Partitions of the image as JSON
            label: Evidence name. Default: derived from the file name of the
                image. A folder is recorded with the name given in its form.
            ewf_info_json: Identity record of an EWF image (issue #41)
        """
        assert self.conn is not None
        assert self.case_db_id is not None
        utc_now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        # A folder has no size of its own (st_size is that of the directory entry)
        size = source_path.stat().st_size if source_path.is_file() else None

        if label is None:
            # Auto-derive label from E01 filename
            # Extract base name (strip .E01, .E02, etc. extensions)
            base_name = source_path.stem
            # For multi-segment E01s, all segments use same base name
            # Example: "4Dell Latitude CPi.E01" -> "4Dell Latitude CPi"
            label = base_name
            if partition_index is not None:
                label = f"{base_name} [Partition {partition_index}]"

        # Refuses a name whose folder another evidence of the case uses (#157)
        evidence_id = insert_evidence(
            self.conn,
            case_id=self.case_db_id,
            label=label,
            source_path=str(source_path),
            size=size,
            added_at_utc=utc_now,
            partition_index=partition_index,
            partition_info=partition_info,
            ewf_info_json=ewf_info_json,
        )
        self.logger.info("Registered evidence %s (id=%s, partition=%s)",
                        source_path, evidence_id, partition_index)

        # Log to case audit log
        if hasattr(self, 'audit_logger') and self.audit_logger.case_logger:
            try:
                self.audit_logger.case_logger.log_evidence_added(
                    evidence_id=evidence_id,
                    label=label,
                    source_path=str(source_path),
                    size_bytes=size
                )
            except Exception as e:
                self.logger.warning(f"Failed to log evidence added to case audit: {e}")

        return evidence_id

    def _auto_generate_file_list(self, extraction_tab, *, folder: bool = False) -> bool:
        """
        Generate the file list of an E01 image or a folder that was just added.

        Called after evidence addition if the auto_generate_file_list config
        is enabled. Runs the File List extractor through the evidence's
        Extraction tab, so the generation leaves the same records as a run
        from that tab: process_log row, evidence log, statistics run and
        manifest.json (issue #104).

        SleuthKit (fls) is required: when it is missing, the user is told and
        no file list is generated. A failed generation is reported in a
        dialog; a cancelled one is not. A partial one (fls failed on a
        partition, entries can be missing; issue #105) is generated, and a
        dialog names the partitions.

        A folder is listed by a walk of the folder (issue #146): SleuthKit is
        not needed, and a partial list names what could not be read.

        Args:
            extraction_tab: Extraction tab of the evidence (context already
                set with set_current_case)
            folder: True for directory evidence

        Returns:
            True if generation succeeded, False otherwise
        """
        from extractors.system.file_list.run_status import (
            incomplete_cause_text,
            read_manifest,
        )
        from extractors.system.file_list.sleuthkit_utils import (
            SLEUTHKIT_REQUIRED_DETAILS,
            SLEUTHKIT_REQUIRED_TITLE,
            get_sleuthkit_bin,
        )

        # fls is required for an image: without it the evidence has no file list
        if not folder and not get_sleuthkit_bin("fls"):
            self.logger.warning(
                "SleuthKit (fls) not found (bundled or PATH) - no file list generated "
                "for the evidence that was just added. SleuthKit is required for the file list."
            )
            # Keep it in the case: the evidence log says why there is no file list
            if hasattr(extraction_tab, "log_unattended_run"):
                extraction_tab.log_unattended_run(
                    "file_list",
                    "Automatic file list generation not started: SleuthKit (fls) was not found",
                    "warning",
                )
            QMessageBox.warning(
                self,
                SLEUTHKIT_REQUIRED_TITLE,
                plain_text("No file list was generated for the evidence that was just added.\n\n"
                f"{SLEUTHKIT_REQUIRED_DETAILS}\n\n"
                "Without a file list, extractors do not find files on other "
                "partitions, and some find nothing or stop with an error. "
                "After installing SleuthKit, run File List in the Extraction tab."),
            )
            return False

        if extraction_tab is None or not hasattr(extraction_tab, "run_extractor_unattended"):
            self.logger.warning("No Extraction tab - skipping auto file list generation")
            return False

        try:
            outcome = extraction_tab.run_extractor_unattended(
                "file_list",
                progress_title="Auto File List Generation",
                progress_text=(
                    (
                        "Listing the files of the folder...\n"
                        if folder else
                        "Generating file list from E01...\n"
                    )
                    + "This enables fast file discovery for all extractors."
                ),
            )
            success, cancelled, error = outcome.success, outcome.cancelled, outcome.error
            partial = outcome.partial
            output_dir = outcome.output_dir
        except Exception as exc:
            # Report it like a failed generation instead of leaving the
            # evidence without a file list and without a message.
            self.logger.exception("File list generation could not be started")
            success, cancelled, error = False, False, f"{type(exc).__name__}: {exc}"
            partial, output_dir = False, None
            try:
                extraction_tab.log_unattended_run(
                    "file_list", f"Automatic run not started: {error}", "warning"
                )
            except Exception:
                self.logger.exception("Could not write to the evidence log")

        if success and partial:
            manifest = read_manifest(output_dir) if output_dir is not None else None
            if folder and manifest is None:
                cause = "a part of the folder could not be listed"
            else:
                cause = incomplete_cause_text(manifest)
            self.logger.warning("Auto-generated file list is incomplete: %s", cause)
            _show_plain_warning(
                self,
                FILE_LIST_INCOMPLETE_TITLE,
                "The file list of the evidence that was just added is incomplete: "
                + cause
                + ".\n\n"
                + (
                    "Files of the folder can be missing from the file list, and "
                    if folder else
                    "Entries of that partition can be missing from the file list, and "
                )
                + "extractors that use the file list do not find them. "
                "The log of the evidence has the details of this run; "
                "Audit → Statistics shows the run as partial.",
            )
            return True

        if success:
            self.logger.info("Auto-generated the file list of the added evidence")
            return True

        if cancelled:
            self.logger.info("File list generation cancelled by user")
            return False

        self.logger.warning("File list generation failed: %s", error)
        _show_plain_warning(
            self,
            FILE_LIST_GENERATION_FAILED_TITLE,
            "The file list of the evidence that was just added is missing or incomplete.\n\n"
            f"{error}\n\n"
            + (
                "Without a file list, extractors find nothing in the folder or "
                "stop with an error. "
                if folder else
                "Without a file list, extractors do not find files on other "
                "partitions, and some find nothing or stop with an error. "
            )
            + "Run File List in the Extraction tab to generate it again; "
            "the log of the evidence has the details of this run.",
        )
        return False

    def _open_preferences_dialog(self, initial_tab: Optional[str] = None) -> None:
        dialog = PreferencesDialog(
            self.settings,
            self.settings_file.parent,
            self.tool_registry,  # Pass tool registry for enhanced tools tab
            initial_tab=initial_tab,
            parent=self,
        )
        if dialog.exec() != QDialog.Accepted or not dialog.result_settings:
            return
        new_settings = dialog.result_settings
        self.settings = new_settings
        try:
            self.settings.save(self.settings_file)
        except Exception as exc:  # pragma: no cover - file system error path
            QMessageBox.warning(
                self,
                "Preferences",
                plain_text(f"Failed to save settings: {exc}"),
            )

        # Update all open evidence tabs' ImagesTab instances with new settings
        # self.main_tabs contains: [0] = Case tab, [1...n] = Evidence tabs
        for i in range(1, self.main_tabs.count()):  # Skip Case tab at index 0
            evidence_tab_widget = self.main_tabs.widget(i)
            if evidence_tab_widget and isinstance(evidence_tab_widget, QTabWidget):
                images_tab = evidence_tab_widget.property("images_tab")
                if images_tab is not None:
                    images_tab.set_thumbnail_size(self.settings.general.thumbnail_size)

        self.logger.info("Preferences updated")

    def _load_partition_data_into_tab(self, evidence_tab_widget: QTabWidget, evidence: dict) -> None:
        """
        Load partition information into the Overview tab.
        Moved from Extraction tab to Overview tab.
        """
        import json

        # Get the Overview widget
        overview_widget = evidence_tab_widget.property("overview_widget")
        if not overview_widget:
            return

        # Find the DiskTabWidget within Overview
        disk_tab = None
        for child in overview_widget.findChildren(DiskTabWidget):
            disk_tab = child
            break

        if not disk_tab:
            return

        if not evidence.get('partition_info'):
            disk_tab.set_partitions([], evidence.get('label', ''), current_selections=None)
            return

        # Parse partition data (display only)
        partition_info_list = json.loads(evidence['partition_info'])
        scan_slack = bool(evidence.get('scan_slack_space', 1))  # Default True

        disk_tab.set_partitions(
            partition_info_list,
            evidence.get('label', ''),
            current_selections=None,
            scan_slack=scan_slack
        )

    # Evidence actions ----------------------------------------------------

    def _add_evidence_dialog(self) -> None:
        if not self.case_path:
            QMessageBox.warning(
                self,
                "No case",
                "Open or create a case before adding evidence.",
            )
            return
        files, _ = QFileDialog.getOpenFileNames(
            self,
            "Select EWF files",
            str(self.case_path),
            "EWF Images, first segment (*.E01 *.e01);;All files (*)",
        )
        if not files:
            return

        added = 0
        refused: List[Path] = []
        for path_str in files:
            path = Path(path_str)

            # An image is added by its first segment (.E01); its other
            # segments are found beside it. Nothing opens another file
            # (issue #196).
            if not is_first_segment(path):
                refused.append(path)
                continue

            # The name of the evidence; asked for when the case cannot take
            # the file name or has this image already (issue #157)
            label = self._image_evidence_label(path)
            if label is None:
                continue
            tab_title = label if label != path.stem else None

            # The identity record of the image, for a later Relink Image
            # (issue #41); read in the detection thread below
            ewf_info_json: Optional[str] = None
            # Discover segments and partitions in background thread.
            # Only the partition detection is inside this try: its except
            # branch reports a failed detection, and the evidence is then
            # recorded once, with or without partitions (issue #106).
            try:
                ewf_segments = find_ewf_segments(path)

                # Show progress dialog during partition detection
                progress = QProgressDialog(
                    "Analyzing E01 image structure...\nThis may take a moment for large images.",
                    "Cancel",
                    0, 0,
                    self
                )
                progress.setWindowTitle("Detecting Partitions")
                progress.setWindowModality(Qt.WindowModal)
                progress.setMinimumDuration(500)  # Show after 500ms
                progress.setCancelButton(None)  # Can't cancel partition detection
                progress.show()
                QApplication.processEvents()  # Force immediate display

                # Run partition detection in thread
                from PySide6.QtCore import QThread

                class PartitionDetectionThread(QThread):
                    def __init__(self, ewf_segments):
                        super().__init__()
                        self.ewf_segments = ewf_segments
                        self.partitions = None
                        self.error = None
                        self.identity = None
                        self.identity_error = None

                    def run(self):
                        # Read first: a failed partition detection keeps it
                        try:
                            self.identity = read_ewf_identity(self.ewf_segments)
                        except Exception as e:
                            self.identity_error = e
                        try:
                            self.partitions = list_ewf_partitions(self.ewf_segments)
                        except Exception as e:
                            self.error = e

                detection_thread = PartitionDetectionThread(ewf_segments)
                detection_thread.start()

                # Wait for thread to finish while keeping UI responsive
                while detection_thread.isRunning():
                    QApplication.processEvents()
                    detection_thread.wait(100)

                progress.close()

                if detection_thread.identity is not None:
                    ewf_info_json = identity_json(detection_thread.identity)
                else:
                    self.logger.warning(
                        "The image record of %s could not be read (Relink Image will compare "
                        "less): %s", path, detection_thread.identity_error,
                    )

                # Check for errors
                if detection_thread.error:
                    raise detection_thread.error

                partitions = detection_thread.partitions

                # Store ALL partitions - user will select which to scan in Disk tab
                import json
                partition_info_json = json.dumps(partitions)

            except Exception as exc:
                self.logger.exception("Failed to detect partitions")
                partitions = None
                partition_info_json = None
                _show_plain_warning(
                    self,
                    "Partition Detection Failed",
                    f"Could not detect partitions: {exc}\n\n"
                    "The evidence will be added without partition selection."
                )

            # Add evidence with all partition data (None after a failed
            # detection). No specific partition: partition_index=None.
            evidence_id = self._record_new_evidence(
                path, partition_info_json, label=label, ewf_info_json=ewf_info_json
            )
            if evidence_id is None:
                continue
            added += 1

            auto_file_list = self.app_config.extraction.auto_generate_file_list
            extraction_tab = self._open_new_evidence_tab(
                evidence_id,
                path,
                failure_note=(
                    "Its file list was not generated: run File List from its "
                    "Extractors tab after opening the case again."
                    if auto_file_list else ""
                ),
                tab_title=tab_title,
            )
            if extraction_tab is None:
                continue

            if partitions is not None:
                self.logger.info(
                    "Added E01 evidence with %d partition(s). Use Disk tab to select which to scan.",
                    len(partitions)
                )

            # Auto-generate the file list if enabled, also when the
            # partition detection above failed (the File List extractor
            # detects the partitions itself).
            if auto_file_list:
                self._auto_generate_file_list(extraction_tab)

        if refused:
            self.logger.warning(
                "Not added, not the first segment of an EWF image (.E01): %s",
                ", ".join(str(path) for path in refused),
            )
            _show_plain_warning(
                self,
                "Not Added",
                "These files were not added:\n\n"
                + "\n".join(f"- {path}" for path in refused)
                + "\n\nAn image is added by its first segment (.E01); its other segments "
                "(.E02, …) are found beside it. Other image formats (raw or split raw such "
                "as .dd or .001, Ex01) are not supported. A folder is added with Add Folder.",
            )

        self.logger.info("Added %d evidence file(s).", added)

        # Refresh Case Info tab evidence list
        if self.case_data:
            self.case_info_tab.load_evidences(self.case_data.list_evidences())

        # Switch to the newly added evidence tab if one was added
        if added > 0 and self.main_tabs.count() > 1:
            self.main_tabs.setCurrentIndex(self.main_tabs.count() - 1)
            # Load its Overview even if the index did not change (issue #63).
            self._refresh_counts()

    def _add_folder_evidence_dialog(self) -> None:
        """
        Add a folder (directory evidence) to the case (issue #146).

        The form gives the folder, the evidence name and whether the file
        times of the folder are the original times. The choice about the
        times and whether the folder could be written to are kept with the
        evidence (its database) and in the case audit log. Then the file
        list is made by a walk of the folder, as it is made with fls for an
        image; the extractors read a folder through that list.
        """
        if not self.case_path:
            QMessageBox.warning(
                self,
                "No case",
                "Open or create a case before adding evidence.",
            )
            return

        existing = self.case_data.list_evidences() if self.case_data else []
        dialog = AddFolderEvidenceDialog(
            self.case_path,
            [evidence.get("label") or "" for evidence in existing],
            parent=self,
        )
        if dialog.exec() != QDialog.Accepted:
            return

        folder = dialog.folder_path()
        resolved_folder = dialog.resolved_folder()
        label = dialog.evidence_label()
        store_file_times = dialog.store_file_times()
        writable = dialog.writable()

        evidence_id = self._record_new_evidence(folder, None, label=label)
        if evidence_id is None:
            return

        options_stored = self._store_folder_evidence_options(
            evidence_id, label, folder, resolved_folder, store_file_times, writable
        )
        if not options_stored:
            _show_plain_warning(
                self,
                "Folder Options Not Stored",
                "The folder was added, but the choice about its file times could "
                "not be stored with the evidence. The file list is made without "
                "file times.\n\n"
                "The application log has the error.",
            )

        auto_file_list = self.app_config.extraction.auto_generate_file_list
        extraction_tab = self._open_new_evidence_tab(
            evidence_id,
            folder,
            failure_note=(
                "Its file list was not generated: run File List from its "
                "Extractors tab after opening the case again."
                if auto_file_list else ""
            ),
            tab_title=label,
        )
        if extraction_tab is not None:
            self.logger.info("Added folder evidence id=%s", evidence_id)
            if auto_file_list:
                self._auto_generate_file_list(extraction_tab, folder=True)

        # Refresh Case Info tab evidence list
        if self.case_data:
            self.case_info_tab.load_evidences(self.case_data.list_evidences())

        if extraction_tab is not None and self.main_tabs.count() > 1:
            self.main_tabs.setCurrentIndex(self.main_tabs.count() - 1)
            # Load its Overview even if the index did not change (issue #63).
            self._refresh_counts()

    def _store_folder_evidence_options(
        self,
        evidence_id: int,
        label: str,
        folder: Path,
        resolved_folder: Path,
        store_file_times: bool,
        writable: Optional[bool],
    ) -> bool:
        """
        Keep the choices of the Add Folder form with the evidence.

        They go to the evidence database, where the File List extractor
        reads them at every run, and to the case audit log, together with
        the folder that the given path resolves to (a link in the path can
        be pointed elsewhere later). When the
        database cannot be written, the audit log says that the file times
        are not stored: without the record the extractor leaves them empty.

        Returns:
            True if the options are in the evidence database.
        """
        from core.database import set_folder_evidence_options

        stored = False
        try:
            assert self.db_manager is not None
            conn = self.db_manager.get_evidence_conn(evidence_id, label)
            set_folder_evidence_options(
                conn,
                evidence_id,
                store_file_times=store_file_times,
                writable_when_added=writable,
                recorded_at_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                resolved_folder=str(resolved_folder),
            )
            stored = True
        except Exception:
            self.logger.exception(
                "Could not store the folder options of evidence id=%s", evidence_id
            )

        if hasattr(self, 'audit_logger') and self.audit_logger.case_logger:
            try:
                self.audit_logger.case_logger.log_folder_evidence_options(
                    evidence_id=evidence_id,
                    label=label,
                    folder=str(folder),
                    store_file_times=store_file_times and stored,
                    writable_when_added=writable,
                    options_stored=stored,
                    resolved_folder=str(resolved_folder),
                )
            except Exception as e:
                self.logger.warning(f"Failed to log folder options to case audit: {e}")
        return stored

    def _image_evidence_label(self, image_path: Path) -> Optional[str]:
        """
        The evidence name for an image that is added, or None to skip it.

        An image is named after its file (``suspect.E01``: ``suspect``). The
        name gives the folder of the evidence in the case, so it must not
        give the folder of an evidence the case has (issue #157). When it
        does, or when the image is already an evidence of the case, the
        Evidence Name dialog asks for a name and proposes a free one;
        nothing is named without asking. A file name without a letter or
        digit (a-z, 0-9) names no folder: the dialog shows it as it is and
        asks for a name. Cancel skips the image.
        """
        label = image_path.stem
        try:
            evidences = self.case_data.list_evidences() if self.case_data else []
        except Exception:
            # The write of the row compares the names again and reports it
            self.logger.exception("Could not read the evidences of the case")
            evidences = []
        labels = [evidence.get("label") or "" for evidence in evidences]
        same_image_as = next(
            (
                evidence.get("label") or ""
                for evidence in evidences
                if evidence.get("source_path")
                and is_same_image(image_path, Path(evidence["source_path"]))
            ),
            None,
        )
        no_slug = evidence_label_slug(label) is None
        taken_by = evidence_with_same_slug(label, labels)
        if same_image_as is None and taken_by is None and not no_slug:
            return label

        dialog = EvidenceNameDialog(
            image_path,
            # No proposal is made up for a name without a letter or digit
            label if no_slug else free_evidence_label(label, labels, max_length=MAX_LABEL_LENGTH),
            labels,
            taken_by=taken_by,
            same_image_as=same_image_as,
            no_slug=no_slug,
            parent=self,
        )
        if dialog.exec() != QDialog.Accepted:
            self.logger.info("Image not added (no other evidence name given): %s", image_path)
            return None
        return dialog.evidence_label()

    def _record_new_evidence(
        self,
        source_path: Path,
        partition_info: Optional[str],
        *,
        label: Optional[str] = None,
        ewf_info_json: Optional[str] = None,
    ) -> Optional[int]:
        """
        Record a selected image or folder as a new evidence of the case.

        Args:
            source_path: The image file or the folder
            partition_info: Partitions of the image as JSON
            label: Evidence name (default: the file name of the image)
            ewf_info_json: Identity record of an EWF image (issue #41)

        Returns:
            The evidence id, or None if recording failed (the user is told).
        """
        try:
            return self._record_evidence(
                source_path,
                partition_index=None,
                partition_info=partition_info,
                label=label,
                ewf_info_json=ewf_info_json,
            )
        except Exception as exc:
            self.logger.exception("Failed to add evidence %s", source_path)
            _show_plain_warning(
                self,
                "Adding Evidence Failed",
                f"Could not add {source_path.name} to the case:\n{exc}",
            )
            return None

    def _open_new_evidence_tab(
        self,
        evidence_id: int,
        source_path: Path,
        *,
        failure_note: str = "",
        tab_title: Optional[str] = None,
    ) -> Optional[QWidget]:
        """
        Build and show the tab of an evidence that was just recorded.

        A failure does not record the evidence again and does not remove it
        from the case (issue #106): the tab built so far is discarded with
        its background work, and the message names the step that failed.
        The tab appears when the case is opened again.

        Args:
            evidence_id: Id of the recorded evidence
            source_path: Selected image (its file name is the tab title) or
                folder
            failure_note: Extra sentence for the failure message
            tab_title: Tab title when it is not the file name (a folder: the
                evidence name)

        Returns:
            The evidence's Extraction tab, with its context set; None if a
            step failed.
        """
        step = "reading the evidence record"
        evidence_tab_widget: Optional[QWidget] = None
        try:
            # Use canonical evidence label from the database for filesystem paths/logging
            evidence_data = self.case_data.get_evidence(evidence_id) if self.case_data else None
            evidence_label = evidence_data.get("label") if evidence_data else source_path.stem

            # Create evidence tab (display name keeps original path for clarity)
            step = "building the evidence tab"
            evidence_tab_widget = self._build_evidence_tab(evidence_id, evidence_label)
            step = "showing the evidence tab"
            tab_index = self.main_tabs.addTab(evidence_tab_widget, shown_text(tab_title or source_path.name))
            self._evidence_tabs[evidence_id] = tab_index

            # Initialize extraction tab context (modular extractors)
            step = "setting up the Extractors tab"
            extraction_tab = evidence_tab_widget.property("extraction_tab")
            if extraction_tab and hasattr(extraction_tab, 'set_current_case'):
                from types import SimpleNamespace
                case = SimpleNamespace(
                    workspace_dir=str(self.case_path),
                    database_path=str(self.case_db_path) if self.case_db_path else None
                )
                extraction_tab.set_current_case(
                    case=case,
                    evidence=evidence_data,
                    evidence_fs=None,  # Will be set when evidence is mounted
                    db_manager=self.db_manager,
                    audit_logger=self.audit_logger
                )

            # Load partition data into Disk tab
            step = "showing the partitions in the Overview tab"
            if evidence_data and evidence_data.get('partition_info'):
                self._load_partition_data_into_tab(evidence_tab_widget, evidence_data)
            return extraction_tab

        except Exception as exc:
            self.logger.exception(
                "Evidence id=%s was added to the case, but %s failed", evidence_id, step
            )
            try:
                if evidence_id in self._evidence_tabs:
                    self._close_evidence_tab_by_id(evidence_id)
                    evidence_tab_widget.deleteLater()
                elif evidence_tab_widget is not None:
                    self._discard_evidence_tab(evidence_tab_widget)
                self._evidence_log_widgets.pop(evidence_id, None)
            except Exception:
                self.logger.exception("Could not discard the tab of evidence id=%s", evidence_id)
            text = (
                f"{tab_title or source_path.name} was added to the case, but {step} failed:\n{exc}\n\n"
                "The evidence stays in the case. Its tab appears when the case is "
                f"opened again; do not add the {'folder' if tab_title else 'image'} a second time."
            )
            if failure_note:
                text += f"\n\n{failure_note}"
            _show_plain_warning(self, "Evidence Tab Failed", text)
            return None

    # Relink Image (issue #41) --------------------------------------------

    def _relink_image_dialog(self) -> None:
        """
        Point an evidence at its image in a new place, after a check.

        The dialog chooses the evidence and the image. A background task
        compares what the case recorded about the image with the selected
        image and computes MD5 and SHA-1 of all its media data
        (``RelinkImageCheckTask``). The path is stored only if no compared
        value differs (``_apply_relink``). Every refusal after the choice is
        written to the case audit log and the evidence log.
        """
        if self._case_change_busy():
            return
        if not self.case_path or not self.case_data:
            QMessageBox.warning(self, "No Case", "Open or create a case first.")
            return
        evidences = []
        for row in self.case_data.list_evidences():
            evidence = self.case_data.get_evidence(int(row["id"]))
            if evidence:
                evidences.append(evidence)
        dialog = RelinkImageDialog(evidences, start_folder=self.case_path, parent=self)
        if dialog.exec() != QDialog.Accepted:
            return
        evidence = dialog.selected_evidence()
        image_path = dialog.selected_image()
        if evidence is None or image_path is None:
            return
        self._start_relink_check(evidence, image_path)

    def _start_relink_check(self, evidence: Dict[str, Any], image_path: Path) -> None:
        """Refuse what cannot be relinked, else start the check of the image."""
        evidence_id = int(evidence["id"])
        old_path = evidence.get("source_path") or ""
        if not is_first_segment(image_path):
            self._refuse_relink(
                evidence, image_path,
                f"{image_path.name} is not the first segment of an EWF image (.E01).",
            )
            return
        if str(image_path) == old_path:
            QMessageBox.information(
                self,
                "Image Not Relinked",
                plain_text(f"{image_path} is already the image of evidence '{evidence.get('label')}'. "
                           "Nothing was changed."),
            )
            return
        if self.case_data is not None and self.case_data.stats_cache.writes_open(evidence_id):
            self._refuse_relink(
                evidence, image_path,
                "The evidence is being extracted or ingested. Cancel the run or wait until it "
                "has ended, then relink the image again.",
            )
            return

        task = RelinkImageCheckTask(RelinkCheckConfig(evidence=dict(evidence), image_path=image_path))
        state = {"result": None, "error": None}
        progress = QProgressDialog(
            plain_text(f"Checking {image_path.name}…"), "Cancel", 0, 100, self
        )
        progress.setWindowTitle("Relink Image")
        progress.setWindowModality(Qt.WindowModal)
        progress.setMinimumDuration(0)
        progress.setAutoClose(False)
        progress.setAutoReset(False)
        progress.setMinimumWidth(500)
        # Open until the task has ended, also after Cancel
        keep_open_after_cancel(progress)
        task_ref = weakref.ref(task)

        def on_progress(percent: int, message: str) -> None:
            current = task_ref()
            if current is not None and current.is_cancelled():
                return  # the dialog says that the cancel is on its way
            progress.setValue(max(0, min(100, int(percent))))
            progress.setLabelText(plain_text(message))

        def on_cancel() -> None:
            show_cancel_pending(progress, "Cancelling the check…")
            current = task_ref()
            if current is not None:
                current.cancel()

        def on_result(check: object) -> None:
            state["result"] = check

        def on_error(message: str, _details: str) -> None:
            state["error"] = message

        def on_finished() -> None:
            finished_task = task_ref()
            # A result that arrived after Cancel is not used. Read before the
            # dialog is closed: its close event emits canceled()
            cancelled = finished_task is not None and finished_task.is_cancelled()
            progress.canceled.disconnect(on_cancel)
            progress.close()
            if finished_task is not None and finished_task in self._active_tasks:
                self._active_tasks.remove(finished_task)
            self._on_relink_check_ended(
                evidence, image_path, None if cancelled else state["result"], state["error"]
            )

        progress.canceled.connect(on_cancel)
        task.signals.progress.connect(on_progress)
        task.signals.result.connect(on_result)
        task.signals.error.connect(on_error)
        task.signals.finished.connect(on_finished)
        # Referenced until it ends, or its handlers may never run
        self._active_tasks.append(task)
        self.logger.info("Relink Image: checking %s for evidence id=%s", image_path, evidence_id)
        self.thread_pool.start(task)
        progress.show()

    def _on_relink_check_ended(
        self,
        evidence: Dict[str, Any],
        image_path: Path,
        check: Optional[object],
        error: Optional[str],
    ) -> None:
        """Store the new path after a check that passed, else say why not."""
        if error is not None:
            self._refuse_relink(evidence, image_path, f"The selected image could not be checked: {error}")
            return
        if not isinstance(check, RelinkCheck):
            self._refuse_relink(evidence, image_path, "The check was cancelled.")
            return
        if not check.passed:
            self._refuse_relink(evidence, image_path, check.refusal_reason(), check)
            return
        self._apply_relink(evidence, image_path, check)

    def _apply_relink(self, evidence: Dict[str, Any], image_path: Path, check: RelinkCheck) -> None:
        """Store the new path and the image record, log it and update the evidence tab."""
        evidence_id = int(evidence["id"])
        label = evidence.get("label") or f"Evidence {evidence_id:d}"
        old_path = evidence.get("source_path") or ""
        # A run may have started while the image was read
        if self.case_data is None or self.conn is None:
            self._refuse_relink(evidence, image_path, "The case was closed during the check.", check)
            return
        if self.case_data.stats_cache.writes_open(evidence_id):
            self._refuse_relink(
                evidence, image_path,
                "An extraction or ingestion of the evidence was started during the check. "
                "Relink the image again when it has ended.",
                check,
            )
            return
        try:
            relink_evidence_source(
                self.conn,
                evidence_id,
                old_source_path=old_path,
                new_source_path=str(image_path),
                ewf_info_json=identity_json(check.identity),
            )
        except Exception as exc:
            self.logger.exception("Relink Image: the new path of evidence id=%s was not stored", evidence_id)
            self._refuse_relink(evidence, image_path, f"The new path could not be stored: {exc}", check)
            return

        self.logger.info("Relink Image: evidence id=%s now uses %s (was %s)", evidence_id, image_path, old_path)
        self._log_relink_outcome(evidence, image_path, None, check)
        self._refresh_evidence_source(evidence_id)
        QMessageBox.information(
            self,
            "Image Relinked",
            plain_text(
                f"Evidence '{label}' now uses\n{image_path}\n(was {old_path}).\n\n"
                f"{relink_result_text(check)}"
            ),
        )

    def _refuse_relink(
        self,
        evidence: Dict[str, Any],
        image_path: Path,
        reason: str,
        check: Optional[RelinkCheck] = None,
    ) -> None:
        """Say why the path was not changed, and log it."""
        evidence_id = int(evidence["id"])
        label = evidence.get("label") or f"Evidence {evidence_id:d}"
        old_path = evidence.get("source_path") or ""
        self.logger.info("Relink Image: evidence id=%s not relinked to %s: %s", evidence_id, image_path, reason)
        self._log_relink_outcome(evidence, image_path, reason, check)
        text = f"Evidence '{label}' still uses\n{old_path}\n\n{reason}"
        if check is not None:
            text += f"\n\n{relink_result_text(check)}"
        _show_plain_warning(self, "Image Not Relinked", text)

    def _log_relink_outcome(
        self,
        evidence: Dict[str, Any],
        image_path: Path,
        refused_reason: Optional[str],
        check: Optional[RelinkCheck],
    ) -> None:
        """
        Write a relink (``refused_reason`` None) or a refused relink to the
        case audit log and the evidence log. The audit entry of a relink
        keeps the image record the evidence had before.
        """
        evidence_id = int(evidence["id"])
        label = evidence.get("label") or f"Evidence {evidence_id:d}"
        old_path = evidence.get("source_path") or ""
        summary = check.summary() if check is not None else ""
        details = check.details() if check is not None else None
        case_logger = self.audit_logger.case_logger
        if case_logger:
            try:
                if refused_reason is None:
                    case_logger.log_evidence_relinked(
                        evidence_id, label, old_path, str(image_path), summary,
                        {**(details or {}), "old_ewf_info_json": evidence.get("ewf_info_json")},
                    )
                else:
                    case_logger.log_evidence_relink_refused(
                        evidence_id, label, old_path, str(image_path), refused_reason, summary, details
                    )
            except Exception as exc:
                self.logger.warning("Could not write the relink to the case audit log: %s", exc)
        evidence_logger = self._relink_evidence_logger(evidence_id, label)
        if evidence_logger is not None:
            try:
                if refused_reason is None:
                    evidence_logger.log_image_relinked(old_path, str(image_path), summary)
                else:
                    evidence_logger.log_image_relink_refused(old_path, str(image_path), refused_reason, summary)
            except Exception as exc:
                self.logger.warning("Could not write the relink to the log of evidence id=%s: %s", evidence_id, exc)

    def _relink_evidence_logger(self, evidence_id: int, label: str):
        """The log of the evidence, or None if it cannot be opened."""
        if not self.db_manager:
            return None
        try:
            evidence_db_path = self.db_manager.evidence_db_path(evidence_id, label, create_dirs=False)
        except ValueError:
            evidence_db_path = None  # no folder name, no database
        try:
            return self.audit_logger.get_evidence_logger(evidence_id, evidence_db_path)
        except Exception as exc:
            self.logger.warning("Could not open the log of evidence id=%s: %s", evidence_id, exc)
            return None

    def _refresh_evidence_source(self, evidence_id: int) -> None:
        """Show the new path in the Case tab, let the File List check the
        source again, and give the Extractors tab of the evidence its row
        with the new path.

        A file system it opened on the old path is dropped; the next run
        opens the new image.
        """
        if self.case_data is None:
            return
        # The evidence list of the Case tab names the image
        self.case_info_tab.load_evidences(self.case_data.list_evidences())
        tab_index = self._evidence_tabs.get(evidence_id)
        if tab_index is None:
            return
        evidence_tab_widget = self.main_tabs.widget(tab_index)
        # The File List shows its export from the evidence once it finds the image
        file_list_tab = evidence_tab_widget.property("file_list_tab") if evidence_tab_widget else None
        if file_list_tab is not None and hasattr(file_list_tab, "evidence_source_changed"):
            file_list_tab.evidence_source_changed()
        extraction_tab = evidence_tab_widget.property("extraction_tab") if evidence_tab_widget else None
        if extraction_tab is None or not hasattr(extraction_tab, "set_current_case"):
            return
        evidence = self.case_data.get_evidence(evidence_id)
        if not evidence:
            return
        extraction_tab.set_current_case(
            case=extraction_tab.current_case,
            evidence=evidence,
            evidence_fs=None,
            db_manager=self.db_manager,
            audit_logger=self.audit_logger,
        )

    def _remove_evidence_dialog(self) -> None:
        """
        Show dialog to select and remove an evidence from the case.

        Added evidence removal functionality.

        This will (see ``_remove_evidence``):
        1. Refuse while a write to the evidence is open; cancel the other
           tasks on the evidence and wait for background work
        2. Close the evidence tab and every connection to its database
        3. Delete the evidence folder (database, artifacts, downloads, thumbnails)
        4. Remove the evidence record from the case database
        5. End the evidence log with a line about the removal and close it;
           the log files stay
        6. Log the action to the case audit log
        """
        if self._case_change_busy():
            return
        if not self.case_path or not self.case_data:
            QMessageBox.warning(
                self,
                "No Case",
                "Open or create a case first.",
            )
            return

        # Get list of evidences
        evidences = self.case_data.list_evidences()
        if not evidences:
            QMessageBox.information(
                self,
                "No Evidence",
                "There are no evidences to remove.",
            )
            return

        # Callback to get evidence table counts
        def get_evidence_counts(evidence_id: int) -> dict:
            """Get counts for an evidence from its database."""
            evidence = next((e for e in evidences if e["id"] == evidence_id), None)
            if not evidence:
                return {}

            label = evidence.get("label", f"Evidence {evidence_id}")

            try:
                # Check if evidence DB exists (a name that gives no folder
                # name has none: ValueError)
                if not self.db_manager or not self.db_manager.evidence_db_exists(evidence_id, label):
                    return {}
                from core.database.helpers.batch import get_evidence_table_counts
                conn = self.db_manager.get_evidence_conn(evidence_id, label)
                return get_evidence_table_counts(conn, evidence_id)
            except Exception as e:
                self.logger.warning("Failed to get evidence counts: %s", e)
                return {}

        # Show dialog
        dialog = RemoveEvidenceDialog(evidences, get_evidence_counts, parent=self)
        if dialog.exec() != QDialog.Accepted:
            return

        selected_evidence = dialog.get_selected_evidence()
        if not selected_evidence:
            return

        evidence_id = selected_evidence["id"]
        evidence_label = selected_evidence.get("label", f"Evidence {evidence_id}")

        self.logger.info("Removing evidence: %s (id=%d)", evidence_label, evidence_id)

        # Perform the removal
        try:
            self._remove_evidence(evidence_id, evidence_label)

            QMessageBox.information(
                self,
                "Evidence Removed",
                plain_text(f"Evidence '{evidence_label}' has been removed successfully."),
            )

        except EvidenceRemovalRefused as e:
            self.logger.info("Evidence not removed: %s", e)
            _show_plain_warning(self, "Evidence Not Removed", str(e))
        except Exception as e:
            self.logger.exception("Failed to remove evidence: %s", e)
            QMessageBox.critical(
                self,
                "Removal Failed",
                plain_text(f"Failed to remove evidence:\n\n{e}"),
            )

    def _remove_evidence(self, evidence_id: int, evidence_label: str) -> None:
        """
        Remove an evidence from the case.

        Args:
            evidence_id: ID of the evidence to remove
            evidence_label: Label of the evidence (for paths and logging)

        The log files of the evidence (``logs/evidence_<id>.log`` and the
        full files beside it) stay: the log gets a last line about the
        removal and is closed. If deleting the folder or the record fails,
        the evidence log and the case audit log get a line about the failure
        and what was already deleted, and the evidence log stays open,
        because the evidence is still in the case.

        Before anything is deleted (issue #175): the removal is refused while
        a write to the evidence is open; the evidence tab is closed; the id
        is refused by every ``DatabaseManager`` of the case, so a late
        request does not make the folder and database again; background work
        that may still read the evidence is waited for; then every cached
        connection to its database is closed, of all threads. An evidence
        whose name gives no folder name has no folder: only its row goes.

        Raises:
            EvidenceRemovalRefused: Nothing was deleted (a run of the
                evidence is open, or background work did not end in time)
            Exception: If removal fails
        """
        import shutil

        evidence_id = int(evidence_id)
        try:
            slug: Optional[str] = slugify_label(evidence_label, evidence_id)
        except ValueError:
            slug = None  # its name gives no folder name: it has no folder
        evidence_folder = f"evidences/{slug}" if slug else None
        # Rows of versions up to 0.5.0-beta can share the folder: their
        # connections to it are closed too
        sharing = self._evidences_sharing_folder(evidence_id, slug)

        # 0. A run that writes to the evidence (or to another evidence of its
        # folder) cannot be stopped safely: closing a connection that another
        # thread uses ends the process
        if self.case_data is not None:
            if self.case_data.stats_cache.writes_open(evidence_id):
                raise EvidenceRemovalRefused(
                    f"Evidence '{evidence_label}' is being extracted or ingested. Cancel the run or "
                    "wait until it has ended, then remove the evidence again. Nothing was changed."
                )
            for other_id, other_label in sharing:
                if self.case_data.stats_cache.writes_open(other_id):
                    raise EvidenceRemovalRefused(
                        f"Evidence '{other_label}' uses the same evidence folder as '{evidence_label}' "
                        "and is being extracted or ingested. Cancel the run or wait until it has ended, "
                        "then remove the evidence again. Nothing was changed."
                    )

        # 1. Stop the background work of its tab (and of the tabs of the
        # evidences of its folder) and close the tabs
        for tab_evidence_id in (evidence_id, *(other_id for other_id, _ in sharing)):
            self._close_evidence_tab_by_id(tab_evidence_id)
        # Forget its cached statistics (#63), and those of the evidences of
        # its folder, whose database goes with it
        if self.case_data is not None:
            for stats_evidence_id in (evidence_id, *(other_id for other_id, _ in sharing)):
                self.case_data.drop_evidence_stats(stats_evidence_id)

        # 2. From here on a late request for its database raises instead of
        # making the folder and the database again
        if self.db_manager is not None:
            self.db_manager.refuse_evidence(evidence_id)

        removed = False
        folder_deleted = False
        step: Optional[str] = None
        try:
            # 3. Nothing may read it any more when its connections are closed
            if not self._wait_for_background_work(evidence_id, REMOVAL_WAIT_MS, any_evidence=bool(sharing)):
                self.logger.warning(
                    "Background work did not end in time; evidence id=%s not removed", evidence_id
                )
                raise EvidenceRemovalRefused(
                    f"Background work of the case is still running and may still read evidence "
                    f"'{evidence_label}'. Nothing was deleted; the evidence is still in the case. "
                    "Try again in a moment. Its tab was closed: close and open the case to get it back."
                )

            # 4. Close every cached connection to its database, of all threads
            if self.db_manager is not None:
                self.db_manager.close_evidence_connections(evidence_id, evidence_label)

            # Its image or folder, for the last line of its log (read before
            # the record is deleted)
            source_path = None
            if self.case_data is not None:
                try:
                    evidence = self.case_data.get_evidence(evidence_id)
                    source_path = evidence.get("source_path") if evidence else None
                except Exception as exc:
                    self.logger.warning("Could not read the source of evidence id=%s: %s", evidence_id, exc)

            # 5. Delete the evidence folder
            step = "folder"
            if slug:
                folder_path = self.case_path / "evidences" / slug
                if folder_path.exists():
                    self.logger.info("Deleting evidence folder: %s", folder_path)
                    shutil.rmtree(folder_path)
                    folder_deleted = True

            # 6. Remove from case database (cascades to report_sections)
            step = "record"
            if self.conn:
                with self.conn:
                    self.conn.execute(
                        "DELETE FROM evidences WHERE id = ?",
                        (evidence_id,)
                    )
                self.logger.info("Removed evidence record from database")
            removed = True
        except BaseException as exc:
            # The evidence is still in the case
            if self.db_manager is not None:
                self.db_manager.admit_evidence(evidence_id)
            if step is not None and isinstance(exc, Exception):
                self._log_failed_evidence_removal(
                    evidence_id, evidence_label, step, exc, evidence_folder, folder_deleted
                )
            raise
        finally:
            if not removed:
                # The Overview load of the tab now shown was cancelled in step 3;
                # an error here must not hide the error of the removal
                try:
                    self._refresh_counts()
                except Exception as exc:
                    self.logger.warning("Could not refresh the Overview: %s", exc)

        # 7. End the evidence log: a last line, then the file is closed; the
        # log files stay (audit logs are kept). The removal is done, so a
        # failure here is only logged.
        log_files: Optional[List[str]] = None
        try:
            kept = self.audit_logger.end_removed_evidence_log(
                evidence_id, evidence_label, source_path, evidence_folder, folder_deleted
            )
            log_files = [f"logs/{path.name}" for path in kept]
        except Exception as exc:
            self.logger.warning(
                "Could not write the last line of the log of evidence id=%s: %s", evidence_id, exc
            )

        # 8. Log to case audit
        if self.audit_logger.case_logger:
            self.audit_logger.case_logger.log_evidence_removed(evidence_id, evidence_label, log_files)

        # 9. Clean up in-memory state
        if evidence_id in self._evidence_log_widgets:
            del self._evidence_log_widgets[evidence_id]

        # 10. Refresh Case Info tab, and the Overview of the tab now shown
        # (its load was cancelled in step 3)
        if self.case_data:
            self.case_info_tab.load_evidences(self.case_data.list_evidences())
        self._refresh_counts()

        self.logger.info("Evidence removal complete: %s (id=%d)", evidence_label, evidence_id)

    def _wait_for_background_work(
        self, evidence_id: Optional[int], timeout_ms: int, *, any_evidence: bool = False
    ) -> bool:
        """
        Wait until no background work can still use the evidence (issue #175).

        Covers the work that closing its tab does not end: the Overview
        loader (its load is cancelled), the URL search index builds of the
        evidence (of every evidence with ``any_evidence``, for evidences that
        share its folder, and for a change of case), the threads that were
        told to stop and are still ending (``wait_or_retire``: query threads
        and tab workers), and the tasks of the thread pool.
        Returns False if one of them still runs after ``timeout_ms`` in all.
        """
        deadline = time.monotonic() + max(0, timeout_ms) / 1000

        def remaining_ms() -> int:
            return max(0, int((deadline - time.monotonic()) * 1000))

        loader = self._overview_loader
        if loader is not None:
            loader.cancel()
        done = loader is None or loader.wait_idle(remaining_ms())
        done = done and wait_for_url_search_index_builds(
            remaining_ms(), None if any_evidence else evidence_id
        )
        done = done and wait_for_retiring_threads(remaining_ms())
        done = done and self.thread_pool.waitForDone(remaining_ms())
        return done

    def _evidences_sharing_folder(self, evidence_id: int, slug: Optional[str]) -> List[Tuple[int, str]]:
        """
        The other evidences of the case whose name gives the same folder
        (rows of versions up to 0.5.0-beta), as (id, name).
        """
        if not slug or self.case_data is None:
            return []
        sharing = []
        for evidence in self.case_data.list_evidences():
            other_id = int(evidence["id"])
            if other_id == evidence_id:
                continue
            label = evidence.get("label") or ""
            try:
                if slugify_label(label, other_id) == slug:
                    sharing.append((other_id, label))
            except ValueError:
                continue
        return sharing

    def _log_failed_evidence_removal(
        self,
        evidence_id: int,
        evidence_label: str,
        step: str,
        error: Exception,
        evidence_folder: Optional[str],
        folder_deleted: bool,
    ) -> None:
        """
        Write a failed removal to the log of the evidence, which is still in
        the case, and to the case audit log, with what was already deleted
        (see ``removal_failure_text`` in ``core.audit_logging``).
        """
        if self.audit_logger.case_logger:
            try:
                self.audit_logger.case_logger.log_evidence_removal_failed(
                    evidence_id, evidence_label, step, error, evidence_folder, folder_deleted
                )
            except Exception as exc:
                self.logger.warning(
                    "Could not write the failed removal of evidence id=%s to the case audit log: %s",
                    evidence_id, exc,
                )
        if not self.db_manager:
            return
        try:
            try:
                evidence_db_path: Optional[Path] = self.db_manager.evidence_db_path(
                    evidence_id, evidence_label, create_dirs=False
                )
            except ValueError:
                evidence_db_path = None  # no folder name, no database
            evidence_logger = self.audit_logger.get_evidence_logger(evidence_id, evidence_db_path)
            evidence_logger.log_removal_failed(step, error, evidence_folder, folder_deleted)
        except Exception as exc:
            self.logger.warning(
                "Could not write the failed removal to the log of evidence id=%s: %s", evidence_id, exc
            )

    def _close_evidence_tab_by_id(self, evidence_id: int) -> None:
        """
        Close and cleanup an evidence tab by evidence ID.

        This handles:
        - Shutting down any running workers/tasks
        - Removing the tab from the UI
        - Cleaning up internal mappings

        Args:
            evidence_id: ID of the evidence whose tab to close
        """
        if evidence_id not in self._evidence_tabs:
            return

        tab_index = self._evidence_tabs[evidence_id]

        # Get evidence tab widget
        evidence_tab_widget = self.main_tabs.widget(tab_index)

        # Shutdown workers in the closing evidence tab
        self._shutdown_evidence_tab(evidence_tab_widget)

        # Remove from mapping first
        del self._evidence_tabs[evidence_id]

        # Remove the tab
        self.main_tabs.removeTab(tab_index)

        # Update remaining tab indices
        for eid, idx in list(self._evidence_tabs.items()):
            if idx > tab_index:
                self._evidence_tabs[eid] = idx - 1

    # Counts --------------------------------------------------------------

    def _refresh_counts(self) -> None:
        """Refresh overview counts for the current evidence tab."""
        current_index = self.main_tabs.currentIndex()
        if current_index <= 0:
            return
        evidence_tab_widget = self.main_tabs.widget(current_index)
        if isinstance(evidence_tab_widget, QTabWidget):
            self._refresh_overview_for_evidence(evidence_tab_widget)

    _OVERVIEW_STAT_LABELS = (
        "urls_count_label",
        "images_count_label",
        "indicators_count_label",
        "last_run_label",
        "tags_count_label",
        "tagged_artifacts_label",
    )

    def _refresh_overview_for_evidence(self, evidence_tabs: QTabWidget) -> None:
        """Load the Overview summary labels of an evidence, if they are shown.

        Only the current evidence's Overview sub-tab is loaded (issue #63);
        hidden evidences are loaded when they are shown. Cached statistics
        are applied immediately; otherwise they load in the background and
        the labels show "Loading…" meanwhile.
        """
        if not self.case_data or self._overview_loader is None:
            return
        evidence_id = evidence_tabs.property("evidence_id")
        if evidence_id is None:
            return

        overview_widget = evidence_tabs.property("overview_widget")
        if overview_widget is None:
            return

        if self.main_tabs.currentWidget() is not evidence_tabs or evidence_tabs.currentIndex() != 0:
            return

        stats = self._overview_loader.request(int(evidence_id))
        if stats is not None:
            self._apply_overview_stats(overview_widget, stats)
        else:
            self._set_overview_labels(overview_widget, "Loading…")

    def _set_overview_labels(self, overview_widget: QWidget, text: str) -> None:
        """Set every statistics label of an Overview to the same text."""
        for name in self._OVERVIEW_STAT_LABELS:
            label = overview_widget.property(name)
            if label:
                label.setText(text)

    @staticmethod
    def _apply_overview_stats(overview_widget: QWidget, stats: OverviewStats) -> None:
        """Show loaded statistics on an Overview."""
        counts = stats.counts
        texts = {
            "urls_count_label": f"{counts.urls:,}",
            "images_count_label": f"{counts.images:,}",
            "indicators_count_label": f"{counts.indicators:,}",
            "last_run_label": counts.last_run_utc or "No extraction yet",
            "tags_count_label": f"{stats.tag_count:,}",
            "tagged_artifacts_label": f"{stats.tagged_artifact_count:,}",
        }
        for name, text in texts.items():
            label = overview_widget.property(name)
            if label:
                label.setText(text)

    def _evidence_tab_for(self, evidence_id: int) -> Optional[QTabWidget]:
        """The open evidence tab of ``evidence_id``, or None."""
        for index in range(1, self.main_tabs.count()):
            widget = self.main_tabs.widget(index)
            if isinstance(widget, QTabWidget) and widget.property("evidence_id") == evidence_id:
                return widget
        return None

    def _on_overview_stats_ready(self, evidence_id: int, stats: object) -> None:
        """Background Overview statistics arrived (issue #63)."""
        evidence_tabs = self._evidence_tab_for(int(evidence_id))
        if evidence_tabs is None:
            return
        overview_widget = evidence_tabs.property("overview_widget")
        if overview_widget is not None and isinstance(stats, OverviewStats):
            self._apply_overview_stats(overview_widget, stats)

    def _on_overview_stats_failed(self, evidence_id: int, message: str) -> None:
        """Loading the Overview statistics failed: show "—" (issue #63)."""
        self.logger.warning("Failed to load overview statistics for evidence %s: %s", evidence_id, message)
        evidence_tabs = self._evidence_tab_for(int(evidence_id))
        if evidence_tabs is None:
            return
        overview_widget = evidence_tabs.property("overview_widget")
        if overview_widget is not None:
            self._set_overview_labels(overview_widget, "—")

    def _shutdown_overview_loader(self) -> None:
        """Stop the Overview statistics loader of the open case."""
        loader, self._overview_loader = self._overview_loader, None
        if loader is None:
            return
        try:
            loader.stats_ready.disconnect(self._on_overview_stats_ready)
            loader.stats_failed.disconnect(self._on_overview_stats_failed)
        except (RuntimeError, TypeError):
            pass
        try:
            loader.shutdown()
        except Exception as e:
            self.logger.warning("Error during overview loader shutdown: %s", e)
        # The loader is parented to the window: delete it, or one would pile
        # up per case open. Safe even if its thread is still stopping: the
        # CancellableQueryWorker is parentless (not a Qt child of the loader)
        # and wait_or_retire() keeps a running thread referenced until it
        # finishes, so deleting the loader never destroys a running QThread.
        loader.deleteLater()

    def _invalidate_evidence_stats(self, evidence_tabs: QWidget, categories: Optional[Any] = None) -> None:
        """Mark cached statistics of an evidence tab's evidence stale (issue #63)."""
        if self.case_data is None:
            return
        evidence_id = evidence_tabs.property("evidence_id") if evidence_tabs is not None else None
        if evidence_id is None:
            return
        self.case_data.invalidate_stats(int(evidence_id), categories)

    def _refresh_evidence_subtabs(self, evidence_tabs: QTabWidget) -> None:
        """After a data change of an evidence: refresh what is shown, mark the rest stale.

        Only the visible sub-tab of the current evidence is refreshed now;
        every other sub-tab (all of them for a hidden evidence) is marked
        stale and refreshes when shown. Prevents multi-second UI freezes
        from refreshing every tab synchronously.
        """
        is_current_evidence = self.main_tabs.currentWidget() is evidence_tabs
        current_index = evidence_tabs.currentIndex()

        for tab_index in range(evidence_tabs.count()):
            tab_widget = evidence_tabs.widget(tab_index)
            tab_name = evidence_tabs.tabText(tab_index)

            # Only tabs with a mark_stale() method take part
            if not hasattr(tab_widget, 'mark_stale'):
                continue
            if is_current_evidence and tab_index == current_index:
                # Visible tab: refresh immediately
                if hasattr(tab_widget, 'refresh'):
                    tab_widget.refresh()
                    self.logger.info(f"Refreshed {tab_name} tab (visible)")
                elif hasattr(tab_widget, 'load_inventory'):
                    tab_widget.load_inventory()
                    self.logger.info(f"Refreshed {tab_name} tab (visible)")
            else:
                # Other tabs: mark as stale for lazy refresh
                tab_widget.mark_stale()
                self.logger.debug(f"Marked {tab_name} tab as stale")

    def _clear_counts(self) -> None:
        # Counts are now per-evidence tab
        pass

    def _update_overview_summary(self) -> None:
        # Overview is now per-evidence tab
        pass

    # Task handlers -------------------------------------------------------

    def _run_all_extractors(self) -> None:
        # Get current evidence tab
        current_index = self.main_tabs.currentIndex()
        if current_index == 0:  # Case tab
            QMessageBox.information(
                self,
                "Select Evidence",
                "Select an evidence tab before running extractors.",
            )
            return

        if not self.case_path or not self.case_db_path or not self.case_data:
            QMessageBox.warning(
                self,
                "No Case",
                "Please open a case first.",
            )
            return

        evidence_tab_widget = self.main_tabs.widget(current_index)
        if not evidence_tab_widget:
            return

        evidence_id = evidence_tab_widget.property("evidence_id")
        if not evidence_id:
            QMessageBox.warning(
                self,
                "Missing Evidence",
                "Unable to determine evidence identifier.",
            )
            return

        # Get evidence data from database
        evidence_data = self.case_data.get_evidence(evidence_id)
        if not evidence_data:
            return

        evidence_path_str = evidence_data.get("source_path")
        evidence_path = Path(evidence_path_str) if evidence_path_str else None
        is_ewf = evidence_path is not None and is_first_segment(evidence_path)

        config_kwargs = {
            "case_root": self.case_path,
            "db_path": self.case_db_path,
            "evidence_id": int(evidence_id),
            "db_manager": self.db_manager,
        }

        if is_ewf and evidence_path:
            # Direct E01 reading - discover all segments
            try:
                ewf_segments = find_ewf_segments(evidence_path)

                # Always analyze the full E01 image (auto partition detection)
                partition_index = -1
                self.logger.info(
                    "Using direct E01 reading with %d segment(s) across the full image (auto partition detection).",
                    len(ewf_segments),
                )
                config_kwargs["ewf_paths"] = ewf_segments
                config_kwargs["partition_index"] = partition_index
            except Exception as exc:
                # Fall back to asking for mount directory
                self.logger.warning("Cannot use direct E01 reading: %s", exc)
                QMessageBox.warning(
                    self,
                    "Direct E01 Reading Unavailable",
                    plain_text(f"Could not read E01 directly: {str(exc)}\n\nPlease mount the image and select the mount point."),
                )
                mount_dir = QFileDialog.getExistingDirectory(
                    self,
                    "Select Mounted Evidence Root",
                    str(self.case_path),
                )
                if not mount_dir:
                    return
                config_kwargs["mount_root"] = Path(mount_dir)
        else:
            # Not an E01 or no path - ask for mount directory
            mount_dir = QFileDialog.getExistingDirectory(
                self,
                "Select Mounted Evidence Root",
                str(self.case_path),
            )
            if not mount_dir:
                return
            config_kwargs["mount_root"] = Path(mount_dir)

        config = ExecutorTaskConfig(**config_kwargs)
        task = ExecutorTask(config)
        # The run writes to the evidence DB: no statistics are cached until
        # it ends, in any outcome (issue #63).
        stats_scope = self.case_data.stats_write_scope(int(evidence_id))

        def on_result(summary: object, tabs: QWidget = evidence_tab_widget) -> None:
            stats_scope.close()
            self._on_executor_result(summary, tabs)

        # Weak: the connected closure is kept alive by PySide, so a strong
        # reference to the task would make an uncollectable cycle.
        task_ref = weakref.ref(task)

        def on_finished() -> None:
            stats_scope.close()
            finished_task = task_ref()
            if finished_task is not None and finished_task in self._active_tasks:
                self._active_tasks.remove(finished_task)

        task.signals.progress.connect(self._on_task_progress)
        task.signals.result.connect(on_result)
        task.signals.error.connect(self._on_task_error)
        # A closure, not a bound method: PySide does not keep the instance of
        # a connected bound method of a plain Python object alive.
        task.signals.finished.connect(on_finished)
        task.signals.finished.connect(self._on_task_finished)
        # Keep the task (and its signals) referenced until it finishes, or its
        # result/finished handlers may never run and the scope stays open.
        self._active_tasks.append(task)

        self.progress_dialog = QProgressDialog(
            "Running extractors…",
            "Cancel",
            0,
            0,
            self,
        )
        self.progress_dialog.setWindowTitle("Extraction in progress")
        self.progress_dialog.setModal(True)
        self.progress_dialog.show()
        self.progress_dialog.canceled.connect(task.cancel)

        start_task(task, self.thread_pool)

    def _on_task_progress(self, percent: int, message: str) -> None:  # noqa: ARG002
        if self.progress_dialog:
            self.progress_dialog.setLabelText(plain_text(message))

    def _on_url_page_size_changed(self, page_size: int) -> None:
        """Persist the URLs tab rows-per-page choice (issue #61)."""
        self.settings.general.url_page_size = int(page_size)
        try:
            self.settings.save(self.settings_file)
        except OSError as exc:
            self.logger.warning("Failed to save URL page size: %s", exc)

    def _on_executor_result(self, summary: object, evidence_tabs: QWidget) -> None:  # noqa: ARG002
        self.logger.info("Extraction completed successfully")

        # The evidence the run was started for
        evidence_tab_widget = evidence_tabs
        self._invalidate_evidence_stats(evidence_tab_widget)
        if self.main_tabs.currentWidget() is evidence_tab_widget:
            # Refresh each sub-tab
            for tab_name in ('urls_tab', 'images_tab', 'os_tab', 'timeline_tab'):
                tab = evidence_tab_widget.property(tab_name)
                if tab and hasattr(tab, 'refresh'):
                    tab.refresh()
        elif isinstance(evidence_tab_widget, QTabWidget):
            # Hidden evidence: refresh its sub-tabs when they are shown
            self._refresh_evidence_subtabs(evidence_tab_widget)
        if isinstance(evidence_tab_widget, QTabWidget):
            self._refresh_overview_for_evidence(evidence_tab_widget)

    def _on_task_error(self, message: str, details: str) -> None:
        LOGGER.error("Worker error: %s", message)
        show_error_dialog(
            self,
            "Task Error",
            message,
            details,
            log_provider=lambda: self._collect_recent_logs(),
        )

    def _on_task_finished(self) -> None:
        if self.progress_dialog:
            self.progress_dialog.close()
            self.progress_dialog = None

    def _get_evidence_label(self, evidence_id: int) -> Optional[str]:
        """
        Get evidence label for the given evidence ID.

        Helper for computing download folder paths.

        Args:
            evidence_id: Evidence ID

        Returns:
            Evidence label or None if not found
        """
        if not self.case_data:
            return None
        if self.case_db_path is None:
            return None
        try:
            with sqlite3.connect(self.case_db_path) as conn:
                conn.row_factory = sqlite3.Row
                row = conn.execute(
                    "SELECT label FROM evidences WHERE id = ?",
                    (evidence_id,)
                ).fetchone()
                return row["label"] if row else None
        except Exception as e:
            self.logger.warning(f"Failed to get evidence label for {evidence_id}: {e}")
            return None

    def _cancel_download_task(self) -> None:
        if self._download_task:
            self._download_task.cancel()

    # New  handlers -----------------------------------------------

    def _on_extraction_started(self) -> None:
        """Handle extraction started signal from ExtractionTab."""
        self.log_widget.append("Extraction started...")

    def _on_extraction_finished(
        self,
        evidence_tabs: QTabWidget,
        extractor_name: str = "",
        success: bool = False,
        message: str = "",
    ) -> None:
        """Handle extraction finished signal from an evidence's ExtractionTab.

        Changed to lazy refresh pattern - marks non-visible tabs as stale
        instead of refreshing all tabs synchronously. Only the sub-tab shown
        for the current evidence is refreshed; a hidden evidence's sub-tabs
        are all marked stale (issue #63).
        """
        self.log_widget.append(
            plain_text(f"Extraction finished: {extractor_name}")
        )

        # The run may have written to this evidence's DB (e.g. process_log)
        self._invalidate_evidence_stats(evidence_tabs)
        self._refresh_evidence_subtabs(evidence_tabs)
        self._refresh_overview_for_evidence(evidence_tabs)

    def _on_data_changed(self, evidence_tabs: QTabWidget) -> None:
        """
        Handle data_changed signal from ExtractionTab.

        Changed to lazy refresh pattern - only refreshes the currently
        visible tab immediately, marks all other tabs as stale for refresh
        when they become visible. This prevents multi-second UI freezes after
        ingestion when all tabs were being refreshed synchronously. For an
        evidence that is not the current main tab, every sub-tab is marked
        stale (issue #63).
        """
        self.logger.info("Data changed - marking tabs stale, refreshing current")

        # Every cached statistic of this evidence may be outdated (issue #63)
        self._invalidate_evidence_stats(evidence_tabs)
        self._refresh_evidence_subtabs(evidence_tabs)
        self._refresh_overview_for_evidence(evidence_tabs)

        self.log_widget.append("Data updated - current tab refreshed, others will refresh on view")

    def _on_hash_lookup_finished(self, evidence_tabs: QTabWidget) -> None:
        """Image hash lookup finished: show the Overview's reloaded statistics.

        ``ImagesTab`` invalidates the statistics before it emits the signal
        (issue #63).
        """
        self._refresh_overview_for_evidence(evidence_tabs)

    def _on_extraction_log_message(self, evidence_id: int, message: str) -> None:
        """
        Forward log messages from ExtractionTab to the correct per-evidence log widget.

        Refactored for per-evidence isolated logs (performance optimization).
        Each evidence only sees its own extraction/ingestion messages.

        Args:
            evidence_id: ID of the evidence generating the log
            message: Log message text
        """
        # Route to the specific evidence's log widget
        if hasattr(self, '_evidence_log_widgets') and evidence_id in self._evidence_log_widgets:
            append_log_record(self._evidence_log_widgets[evidence_id], message)

    def _on_download_started_from_tab(self, selected_items: list) -> None:
        """
        Handle download started signal from DownloadTab.

        Refactored to handle URL dict list from new Download tab.
        Creates download records in database, then starts DownloadTask.

        Args:
            selected_items: List of URL dicts with id, url, domain, etc.
        """
        if not self.case_path or not self.case_data:
            QMessageBox.warning(
                self,
                "Downloads",
                "Open a case before downloading.",
            )
            return

        # Get current evidence tab
        current_index = self.main_tabs.currentIndex()
        if current_index == 0:  # Case tab
            QMessageBox.warning(
                self,
                "Downloads",
                "Select an evidence tab before downloading.",
            )
            return

        evidence_tab_widget = self.main_tabs.widget(current_index)
        if not evidence_tab_widget:
            return

        evidence_id = evidence_tab_widget.property("evidence_id")
        if not evidence_id:
            QMessageBox.warning(
                self,
                "Downloads",
                "Unable to determine evidence identifier.",
            )
            return

        from core.file_classifier import classify_file_type, get_extension

        # Prepare download items with database records
        urls_for_download: List[Dict[str, Any]] = []

        def insert_pending_download(url: str, domain: str, filename: str, url_id: Any) -> int:
            """A new pending row of the downloads table; 0 if it could not be written."""
            try:
                return self.case_data.insert_download(
                    int(evidence_id),
                    url=url,
                    domain=domain,
                    file_type=classify_file_type(filename),
                    file_extension=get_extension(filename),
                    url_id=url_id,
                    status="pending",
                    filename=filename,
                )
            except Exception as e:
                self.logger.warning("Failed to insert download record: %s", e)
                return 0

        for item in selected_items:
            url = item.get("url")
            if not url:
                continue

            parsed = urlparse(url)
            domain = item.get("domain") or (parsed.hostname or "unknown")
            filename = Path(parsed.path).name or "download.bin"
            url_id = item.get("id")  # From urls table

            # Insert pending download record
            download_id = insert_pending_download(url, domain, filename, url_id)

            urls_for_download.append({
                "url": url,
                "domain": domain,
                "filename": filename,
                "url_id": url_id,
                "download_id": download_id,
            })

        if not urls_for_download:
            QMessageBox.information(
                self,
                "Downloads",
                "No valid URLs to download.",
            )
            return

        self.log_widget.append(plain_text(f"Starting download of {len(urls_for_download)} items..."))

        # Show download dialog and start task (reusing existing flow)
        dialog = DownloadManagerDialog(self)
        queue = [
            DownloadQueueItem(
                item_id=idx,
                url=row["url"],
                domain=row["domain"],
                filename=row["filename"],
                url_id=row.get("url_id"),
                download_id=row.get("download_id"),
            )
            for idx, row in enumerate(urls_for_download, start=1)
        ]
        dialog.set_queue(queue)
        # Use evidences/{slug}/_downloads/ path (aligned with other extractors)
        evidence_label = self._get_evidence_label(int(evidence_id))
        evidence_slug = slugify_label(evidence_label, int(evidence_id)) if evidence_label else f"evidence_{int(evidence_id)}"
        dialog.set_download_root(
            (self.case_path / "evidences" / evidence_slug / "_downloads")
            if self.case_path
            else Path()
        )
        dialog.pause_button.setEnabled(False)
        self._download_dialog = dialog

        network = self.settings.network

        # Track successful image downloads for post-processing
        images_to_process: List[Tuple[int, int, Path]] = []  # (item_id, download_id, path)
        runs_started = [0]

        def start_download() -> None:
            if self._download_task is not None:
                return
            # Read at every start: Start again can repeat a run with the
            # box ticked or not
            verify_tls = dialog.verify_tls
            dialog.set_tls_failures(0)
            dialog.clear_tls_states()
            dialog.set_info(dialog.tr("Starting downloads…"))
            dialog.cancel_button.setText(dialog.tr("Cancel"))
            images_to_process.clear()  # Reset for new download run

            if self.case_path is None or self.case_db_path is None:
                self.logger.error("Cannot start download: case_path or case_db_path is None")
                return
            if runs_started[0]:
                # Start again in the same dialog: every download of this run
                # gets a row of its own. The rows of the earlier run keep
                # the files they recorded (a new file gets a new name).
                for row in urls_for_download:
                    row["download_id"] = insert_pending_download(
                        row["url"], row["domain"], row["filename"], row.get("url_id")
                    )
            runs_started[0] += 1
            config = DownloadTaskConfig(
                case_root=self.case_path,
                case_db_path=self.case_db_path,
                evidence_id=int(evidence_id),
                items=urls_for_download,
                network=network,
                db_manager=self.db_manager,
                verify_tls=verify_tls,
            )
            task = DownloadTask(config)
            self._download_task = task

            def handle_progress(item_id: int, pct: int, note: str) -> None:
                dialog.update_item(item_id, progress=pct, status=note)

            def handle_finished(
                item_id: int,
                ok: bool,
                path: str,
                err: str,
                bytes_written: int,
                sha256: str,
                content_type: str,
                duration: float,
                download_id: int,
                md5: str,
            ) -> None:
                status_label = dialog.tr("Completed") if ok else dialog.tr("Failed")
                if content_type:
                    status_label = f"{status_label} ({content_type})"
                dialog.update_item(
                    item_id,
                    progress=100 if ok else 0,
                    status=status_label,
                    error=err,
                    dest_path=path,
                    bytes_written=bytes_written,
                    sha256=sha256,
                    content_type=content_type,
                    duration_s=duration,
                    tls_verified=verify_tls,
                )

                # Update downloads table
                if download_id and self.case_data:
                    try:
                        if ok:
                            # Compute case-relative path
                            rel_path = path
                            if path and self.case_path:
                                try:
                                    rel_path = str(Path(path).relative_to(self.case_path))
                                except ValueError:
                                    pass

                            self.case_data.update_download_status(
                                int(evidence_id),
                                download_id,
                                "completed",
                                dest_path=rel_path,
                                filename=Path(path).name if path else None,
                                size_bytes=bytes_written,
                                md5=md5,
                                sha256=sha256,
                                content_type=content_type,
                                duration_seconds=duration,
                                tls_verified=verify_tls,
                            )

                            # Copy tags from source URL
                            queue_item = next((q for q in queue if q.item_id == item_id), None)
                            if queue_item and queue_item.url_id:
                                try:
                                    self.case_data.copy_tags_from_url(
                                        int(evidence_id),
                                        queue_item.url_id,
                                        download_id,
                                    )
                                except Exception:
                                    pass

                            # Track image downloads for post-processing
                            if path:
                                from core.file_classifier import classify_file_type, get_extension
                                ext = get_extension(path)
                                file_type = classify_file_type(path)
                                if file_type == "image" and download_id:
                                    images_to_process.append((item_id, download_id, Path(path)))
                        else:
                            self.case_data.update_download_status(
                                int(evidence_id),
                                download_id,
                                "failed",
                                error_message=err,
                                duration_seconds=duration,
                                tls_verified=verify_tls,
                            )
                    except Exception as e:
                        self.logger.warning("Failed to update download status: %s", e)

            task.signals.item_progress.connect(handle_progress)
            task.signals.item_finished.connect(handle_finished)

            def handle_result(summary: Dict[str, Any]) -> None:
                dialog.set_tls_failures(sum(1 for r in summary["results"] if r.get("tls_error")))
                dialog.set_info(
                    dialog.tr("Completed {success}/{total}").format(
                        success=sum(1 for r in summary["results"] if r["ok"]),
                        total=len(queue),
                    )
                )

            task.signals.result.connect(handle_result)
            task.signals.error.connect(self._on_task_error)
            task.signals.finished.connect(
                lambda: self._on_download_tab_finished(evidence_tab_widget, int(evidence_id), images_to_process)
            )
            start_task(task, self.thread_pool)
            dialog.set_run_active(True)

        def cancel_download() -> None:
            if self._download_task:
                self._download_task.cancel()
            dialog.reject()

        dialog.start_button.clicked.connect(start_download)
        dialog.cancel_button.clicked.connect(cancel_download)
        dialog.finished.connect(lambda _: self._cancel_download_task())
        dialog.exec()
        self._download_dialog = None

    def _on_download_tab_finished(
        self,
        evidence_tabs: QWidget,
        evidence_id: int = 0,
        images_to_process: Optional[List[Tuple[int, int, Path]]] = None,
    ) -> None:
        """
        Handle download completion from Download tab - refresh the tab and start post-processing.

        Extended to accept list of image downloads for pHash/EXIF processing.
        """
        if self._download_dialog:
            self._download_dialog.set_info(self._download_dialog.tr("Downloads finished."))
            self._download_dialog.set_run_active(False)
            self._download_dialog.cancel_button.setText(self._download_dialog.tr("Close"))
        self._download_task = None

        # The download run logged to process_log (Overview's last run; #63)
        if self.case_data is not None and evidence_id:
            self.case_data.invalidate_stats(int(evidence_id), STATS_PROCESS_LOG)

        # Refresh Download tab to show new downloads
        if isinstance(evidence_tabs, QTabWidget):
            download_tab = evidence_tabs.property("download_tab")
            if download_tab and hasattr(download_tab, 'refresh'):
                download_tab.refresh()

        # Start image post-processing if there are images to process
        if images_to_process and self.case_path and self.case_db_path:
            self._start_image_post_processing(evidence_id, images_to_process)

        self._refresh_counts()

    def _start_image_post_processing(
        self,
        evidence_id: int,
        images: List[Tuple[int, int, Path]],
    ) -> None:
        """
        Start background task to compute pHash, EXIF, and dimensions for downloaded images.

        Post-processing for image downloads.
        """
        if not images:
            return

        self.logger.info("Starting post-processing for %d downloaded images", len(images))

        # Get evidence label for thumbnail path
        evidence_label = self._get_evidence_label(evidence_id)

        if self.case_path is None or self.case_db_path is None:
            self.logger.error("Cannot post-process: case_path or case_db_path is None")
            return
        config = DownloadPostProcessConfig(
            case_root=self.case_path,
            case_db_path=self.case_db_path,
            evidence_id=evidence_id,
            items=images,
            db_manager=self.db_manager,
            evidence_label=evidence_label,
        )
        task = DownloadPostProcessTask(config)

        def on_result(result: Dict[str, Any]) -> None:
            processed = result.get("processed", 0)
            failed = result.get("failed", 0)
            self.logger.info(
                "Image post-processing complete: %d processed, %d failed",
                processed, failed,
            )
            if self._download_dialog:
                self._download_dialog.set_info(
                    self._download_dialog.tr("Post-processing complete ({processed} images)").format(
                        processed=processed
                    )
                )
            # The Download tab was refreshed before this task started: load
            # the perceptual hashes and sizes it wrote (Find Similar reads
            # the hash from the loaded rows).
            self._refresh_downloaded_images(evidence_id)

        def on_error(error: str, tb: str) -> None:
            self.logger.warning("Image post-processing error: %s", error)
            # Images processed before the error have their data
            self._refresh_downloaded_images(evidence_id)

        task.signals.result.connect(on_result)
        task.signals.error.connect(on_error)
        # Keep the task until it has finished: without a reference it is
        # deleted together with its signals when this method returns, and
        # neither handler runs. The handler below takes the key, not the
        # task, so the task is not kept alive by its own signal.
        key = id(task)
        self._post_process_tasks[key] = task
        task.signals.finished.connect(lambda key=key: self._post_process_tasks.pop(key, None))
        start_task(task, self.thread_pool)

    def _refresh_downloaded_images(self, evidence_id: int) -> None:
        """Reload the Images list of an evidence's Download tab, if the tab is still open.

        A hidden tab reloads the list when it is shown next.
        """
        index = self._evidence_tabs.get(int(evidence_id))
        evidence_tabs = self.main_tabs.widget(index) if index is not None else None
        download_tab = evidence_tabs.property("download_tab") if evidence_tabs is not None else None
        if download_tab is not None:
            download_tab.refresh_images()

    def _on_download_paused(self) -> None:
        """Handle download paused signal from DownloadTab."""
        self.log_widget.append("Downloads paused")
        if self._download_task:
            # TODO(post-beta): Implement pause functionality
            # See docs/developer/DEFERRED_FEATURES.md
            pass

    def _on_download_cancelled(self) -> None:
        """Handle download cancelled signal from DownloadTab."""
        self.log_widget.append("Downloads cancelled")
        self._cancel_download_task()

    # Events --------------------------------------------------------------

    def _on_main_tab_changed(self, index: int) -> None:
        """Handle main tab changes (Case tab or Evidence tabs)."""
        if index == 0:
            # Case tab selected
            return

        # Evidence tab selected - load its Overview if shown (cached: instant)
        self._refresh_counts()

    def _on_evidence_subtab_changed(self, evidence_tabs: QTabWidget, index: int) -> None:
        """
        Handle evidence sub-tab changes for lazy loading (Phase 3).

        Triggers deferred data loading when a lazy-loaded tab becomes visible.
        """
        if index == 0:  # Overview tab (loads only for the current evidence)
            self._refresh_overview_for_evidence(evidence_tabs)
            return

        widget = evidence_tabs.widget(index)
        if widget is None:
            return

        # Primary: deferred loading for first visit
        if hasattr(widget, '_perform_deferred_load') and hasattr(widget, '_load_pending'):
            if widget._load_pending and not getattr(widget, '_data_loaded', False):
                self.logger.debug("Triggering deferred load for tab index %d", index)
                QTimer.singleShot(10, widget._perform_deferred_load)
                return

        # Secondary: stale data refresh (backup for showEvent)
        if getattr(widget, '_data_stale', False):
            if hasattr(widget, 'refresh'):
                widget._data_stale = False
                self.logger.debug("Triggering stale refresh for tab index %d", index)
                QTimer.singleShot(10, widget.refresh)

    def _on_close_evidence_tab(self, index: int) -> None:
        """Handle closing an evidence tab."""
        if index == 0:
            # Can't close Case tab
            return

        # Get evidence tab widget before removing
        evidence_tab_widget = self.main_tabs.widget(index)

        # Shutdown workers in the closing evidence tab
        self._shutdown_evidence_tab(evidence_tab_widget)

        # Remove from evidence mapping
        if evidence_tab_widget:
            evidence_id = evidence_tab_widget.property("evidence_id")
            if evidence_id in self._evidence_tabs:
                del self._evidence_tabs[evidence_id]

        self.main_tabs.removeTab(index)

        # Update tab indices in mapping
        for eid, tab_idx in list(self._evidence_tabs.items()):
            if tab_idx > index:
                self._evidence_tabs[eid] = tab_idx - 1

    def _on_rescan_partitions_requested(self, evidence_id: int) -> None:
        """Handle partition rescan request for an evidence."""
        if not self.case_data:
            return

        # Get evidence data
        evidence_data = self.case_data.get_evidence(evidence_id)
        if not evidence_data:
            return

        source_path = Path(evidence_data['source_path'])

        # Check if it's an E01 file
        if not is_first_segment(source_path):
            QMessageBox.information(
                self,
                "Not an E01 Image",
                "Partition detection is only available for E01 images."
            )
            return

        try:
            # Find all segments
            ewf_segments = find_ewf_segments(source_path)
            self.logger.info("Discovered %d EWF segment(s) for %s", len(ewf_segments), source_path.name)

            # Show progress dialog
            from PySide6.QtWidgets import QProgressDialog
            progress = QProgressDialog(
                "Re-analyzing E01 image structure...\nThis may take a moment for large images.",
                "Cancel",
                0, 0,
                self
            )
            progress.setWindowTitle("Rescanning Partitions")
            progress.setWindowModality(Qt.WindowModal)
            progress.setMinimumDuration(500)
            progress.setCancelButton(None)
            progress.show()
            QApplication.processEvents()

            # Run partition detection in thread
            from PySide6.QtCore import QThread

            class PartitionDetectionThread(QThread):
                def __init__(self, ewf_segments):
                    super().__init__()
                    self.ewf_segments = ewf_segments
                    self.partitions = None
                    self.error = None

                def run(self):
                    try:
                        self.partitions = list_ewf_partitions(self.ewf_segments)
                    except Exception as e:
                        self.error = e

            detection_thread = PartitionDetectionThread(ewf_segments)
            detection_thread.start()

            # Wait for thread to finish while keeping UI responsive
            while detection_thread.isRunning():
                QApplication.processEvents()
                detection_thread.wait(100)

            progress.close()

            # Check for errors
            if detection_thread.error:
                raise detection_thread.error

            partitions = detection_thread.partitions

            # Update database with new partition info
            import json
            partition_info_json = json.dumps(partitions)
            self.case_data.update_partition_info(evidence_id, partition_info_json)

            # Reload partition data into Disk tab
            evidence_tab_index = self._evidence_tabs.get(evidence_id)
            if evidence_tab_index is not None:
                evidence_tab_widget = self.main_tabs.widget(evidence_tab_index)
                if evidence_tab_widget:
                    updated_evidence = self.case_data.get_evidence(evidence_id)
                    if updated_evidence:
                        self._load_partition_data_into_tab(evidence_tab_widget, updated_evidence)

            num_partitions = len(partitions) if partitions else 0
            self.logger.info("Rescanned partitions for evidence %d: found %d partition(s)",
                           evidence_id, num_partitions)

            QMessageBox.information(
                self,
                "Rescan Complete",
                plain_text(f"Found {num_partitions} partition(s) in {source_path.name}"),
            )

        except Exception as exc:
            self.logger.exception("Failed to rescan partitions")
            QMessageBox.critical(
                self,
                "Rescan Failed",
                plain_text(f"Could not rescan partitions: {str(exc)}"),
            )

    def _on_partition_rescan_requested(self) -> None:
        """
        Handle partition rescan request from Overview tab's DiskTabWidget.
        """
        # Get current evidence
        current_index = self.main_tabs.currentIndex()
        if current_index < 0:
            return

        evidence_tab_widget = self.main_tabs.widget(current_index)
        if not evidence_tab_widget:
            return

        evidence_id = evidence_tab_widget.property("evidence_id")
        if not evidence_id:
            return

        # Delegate to existing rescan handler
        self._on_rescan_partitions_requested(evidence_id)


    def _on_case_field_changed(self, field_name: str, value: str) -> None:
        """Handle case metadata field changes and save to database."""
        if not self.case_data:
            return

        # Get current case data
        case_data = self.case_info_tab.get_case_data()

        # Update database
        self.case_data.update_case_metadata(
            case_number=case_data.get("case_number"),
            case_name=case_data.get("case_name"),
            investigator=case_data.get("investigator"),
            notes=case_data.get("notes")
        )

        self.logger.info("Updated case field '%s'", field_name)

    def _export_case(self) -> None:
        """Handle Export Case menu action."""
        if not self.case_path or not self.case_data:
            QMessageBox.warning(
                self,
                "No Case Open",
                "Please open a case before exporting."
            )
            return

        # Get case ID for dialog
        case_metadata = self.case_data.get_case_metadata()
        case_id = case_metadata.get("case_id", "Unknown")

        # The URL search index build (#62) writes to evidence databases in the
        # background; pause it so files are not changed while they are hashed
        # and archived. Builds of closed tabs may still be finishing too.
        urls_tabs = self._urls_tabs()
        for urls_tab in urls_tabs:
            urls_tab.pause_search_index_build(timeout_ms=0)
        try:
            if not wait_for_url_search_index_builds(15000):
                self.logger.warning("URL search index build still running; export not started")
                QMessageBox.warning(
                    self,
                    "Export Case",
                    "The URL search index is still finishing a write to an evidence database.\n"
                    "Please try the export again in a moment.",
                )
                return
            # Show export dialog
            dialog = ExportDialog(self.case_path, case_id, self)
            if dialog.exec() == QDialog.Accepted:
                self.statusBar().showMessage("Case exported successfully", 5000)
        finally:
            for urls_tab in urls_tabs:
                urls_tab.resume_search_index_build()

    def _shutdown_evidence_tab(self, evidence_tab_widget: Optional[QWidget]) -> None:
        """Stop the background work of every sub-tab of one evidence tab.

        Calls ``shutdown()`` and ``cancel_tasks()`` where available; a failing
        sub-tab is logged and does not stop the others. Sub-tabs that were
        never shown shut down too.
        """
        if evidence_tab_widget is None or not hasattr(evidence_tab_widget, 'count'):
            return
        for j in range(evidence_tab_widget.count()):
            self._shutdown_sub_tab(evidence_tab_widget.widget(j))

    def _shutdown_sub_tab(self, tab: Optional[QWidget]) -> None:
        """Call ``shutdown()`` and ``cancel_tasks()`` of one sub-tab where available.

        A failing call is logged and does not stop the other.
        """
        for method_name in ('shutdown', 'cancel_tasks'):
            method = getattr(tab, method_name, None)
            if method is None:
                continue
            try:
                method()
            except Exception as e:
                self.logger.warning(
                    "Error during %s of %s: %s", method_name, type(tab).__name__, e
                )

    def _shutdown_all_evidence_tabs(self) -> None:
        """Stop the background work of all evidence tabs (case switch, window close)."""
        for index in range(1, self.main_tabs.count()):
            self._shutdown_evidence_tab(self.main_tabs.widget(index))

    def _urls_tabs(self) -> List[Any]:
        """URLs tabs of the open evidence tabs."""
        tabs = []
        for index in range(1, self.main_tabs.count()):
            widget = self.main_tabs.widget(index)
            urls_tab = widget.property("urls_tab") if widget is not None else None
            if urls_tab is not None:
                tabs.append(urls_tab)
        return tabs

    def _import_case(self) -> None:
        """Handle Import Case menu action."""
        if self._case_change_busy():
            return
        # Get cases directory (parent of current case, or base_dir if no case open)
        if self.case_path:
            cases_dir = self.case_path.parent
        else:
            cases_dir = self.browse_dir

        # Show import dialog (dialog now has destination picker)
        # The open case is passed so that Overwrite does not replace it
        dialog = ImportDialog(cases_dir, self, open_case_path=self.case_path)
        if dialog.exec() == QDialog.Accepted:
            # Get import result from dialog
            result = getattr(dialog, 'import_result', None)

            if result and result.success and result.imported_path:
                imported_case_folder = result.imported_path

                # Find the case database in the imported folder
                db_path_found = find_case_database(imported_case_folder)
                if not db_path_found:
                    # Fallback: any sqlite that's not an evidence DB
                    db_files = [
                        f for f in imported_case_folder.glob("*.sqlite")
                        if "evidence" not in f.stem.lower()
                    ]
                    db_path_found = sorted(db_files)[0] if db_files else None

                if db_path_found:
                    reply = QMessageBox.question(
                        self,
                        "Open Imported Case?",
                        plain_text(f"Case '{result.imported_case_id}' imported successfully to:\n"
                        f"{imported_case_folder}\n\n"
                        f"Would you like to open it now?"),
                        QMessageBox.Yes | QMessageBox.No,
                        QMessageBox.Yes
                    )

                    if reply == QMessageBox.Yes:
                        # A refused change of case keeps the import (issue #185)
                        self._open_case(
                            imported_case_folder, db_path_found,
                            refused_note=f"The case was imported but not opened. Its database is:\n"
                            f"{db_path_found}\nOpen it with Open Case later.",
                        )
                    else:
                        self.statusBar().showMessage(
                            f"Case imported to: {imported_case_folder}", 10000
                        )
                else:
                    QMessageBox.warning(
                        self,
                        "Import Warning",
                        plain_text(f"Case imported but no database found in:\n{imported_case_folder}")
                    )
            else:
                # Legacy path - result not stored or incomplete
                validation_result = getattr(dialog, 'validation_result', None)
                if validation_result and hasattr(validation_result, 'manifest') and validation_result.manifest:
                    case_id = validation_result.manifest.get('case_id', 'unknown')
                else:
                    case_id = 'unknown'
                self.statusBar().showMessage(
                    f"Case '{case_id}' imported successfully",
                    5000
                )

    # =========================================================================
    # Case-Wide Extract & Ingest
    # =========================================================================

    def _on_case_wide_extract_requested(self, evidence_ids: List[int]) -> None:
        """Handle case-wide extract & ingest request from Case tab."""
        from .common.dialogs import CaseWideExtractIngestDialog
        from .services.workers import CaseWideExtractAndIngestWorker
        from extractors import ExtractorRegistry

        if not self.case_data or not self.db_manager:
            QMessageBox.warning(self, "No Case", "Please open a case first.")
            return

        # Fetch FULL evidence data for each selected ID (includes partition_index)
        selected_evidences = []
        for eid in evidence_ids:
            ev = self.case_data.get_evidence(eid)
            if ev:
                selected_evidences.append(ev)

        if not selected_evidences:
            QMessageBox.warning(self, "No Selection", "Please select at least one evidence.")
            return

        # Show dialog
        dialog = CaseWideExtractIngestDialog(selected_evidences, self)
        if dialog.exec() != QDialog.Accepted:
            return

        extractor_names = dialog.get_selected_extractors()
        overwrite_mode = dialog.get_overwrite_mode()  # Returns 'overwrite' or 'skip_existing'
        extractor_configs = dialog.get_extractor_configs()

        if not extractor_names:
            return

        # Compute total phases for progress bar (extract + ingest per extractor)
        registry = ExtractorRegistry()
        phases_per_evidence = 0
        for name in extractor_names:
            ext = registry.get(name)
            if ext and ext.metadata.can_extract:
                phases_per_evidence += 1 + (1 if ext.metadata.can_ingest else 0)
        total_phases = max(1, phases_per_evidence * len(selected_evidences))

        # Create and start worker (orchestrates ExtractAndIngestWorker per evidence)
        # case_data and db_manager already guarded above
        assert self.case_path is not None
        self._case_wide_worker = CaseWideExtractAndIngestWorker(
            evidence_ids=evidence_ids,
            extractor_names=extractor_names,
            extractor_configs=extractor_configs,
            case_data=self.case_data,
            case_path=self.case_path,
            db_manager=self.db_manager,
            overwrite_mode=overwrite_mode,
            audit_logger=self.audit_logger,
            parent=self
        )

        # Create progress dialog
        self._case_wide_progress = QProgressDialog(
            "Initializing...",
            "Cancel",
            0, total_phases,
            self
        )
        self._case_wide_progress.setWindowTitle("Case-Wide Extract & Ingest")
        self._case_wide_progress.setWindowModality(Qt.WindowModal)
        # Open until the worker has ended, also after Cancel (#177)
        keep_open_after_cancel(self._case_wide_progress)
        self._case_wide_cancel_requested = False
        self._case_wide_progress.canceled.connect(self._on_case_wide_cancelled)

        # Connect signals
        self._case_wide_worker.progress.connect(self._on_case_wide_progress)
        self._case_wide_worker.log_message.connect(self._on_case_wide_log)
        self._case_wide_worker.batch_finished.connect(self._on_case_wide_finished)
        # A run() that ends on an error emits no batch_finished: the end of
        # the thread closes the dialog then (#220)
        self._case_wide_error = None
        self._case_wide_worker.run_error.connect(self._on_case_wide_error)
        self._case_wide_worker.finished.connect(self._on_case_wide_thread_ended)

        # The worker writes to every selected evidence DB: no statistics are
        # cached for them until it ends, whatever the outcome (issue #63).
        # Closed in _on_case_wide_finished, or when the thread ends without
        # reporting (e.g. an exception in run()); close() is idempotent.
        stats_scopes = [self.case_data.stats_write_scope(int(eid)) for eid in evidence_ids]
        self._case_wide_stats_scopes = stats_scopes
        self._case_wide_evidence_ids = {int(eid) for eid in evidence_ids}
        # The lambda keeps the scopes alive until the thread ends (PySide does
        # not keep the instance of a connected bound method alive).
        self._case_wide_worker.finished.connect(
            lambda scopes=tuple(stats_scopes): [scope.close() for scope in scopes]
        )

        # Start
        try:
            self._case_wide_worker.start()
        except Exception:
            self._close_case_wide_stats_scopes()
            raise

    def _on_case_wide_progress(self, current: int, total: int, message: str) -> None:
        """Handle progress update from case-wide worker."""
        if hasattr(self, '_case_wide_progress') and self._case_wide_progress:
            self._case_wide_progress.setValue(current)
            # Re-check: setValue() calls processEvents() internally, which may
            # deliver a queued batch_finished signal that sets _case_wide_progress
            # to None before we return here.
            # After Cancel the label keeps saying that the cancel is on its way
            if self._case_wide_progress is not None and not getattr(
                self, '_case_wide_cancel_requested', False
            ):
                self._case_wide_progress.setLabelText(plain_text(message))

    def _on_case_wide_log(self, evidence_id: int, message: str) -> None:
        """Route log message to appropriate evidence's log tab."""
        self.logger.info("[Evidence %d] %s", evidence_id, message)
        # Note: Could route to specific evidence tab's log widget if needed

    def _on_case_wide_cancelled(self) -> None:
        """
        Handle cancel request for case-wide operation (Cancel, or a close of
        the dialog's window): the worker passes it on to the extraction or
        ingestion that runs, and the dialog shows until the worker has ended
        that the cancel is on its way (#177).
        """
        if hasattr(self, '_case_wide_worker') and self._case_wide_worker:
            self._case_wide_cancel_requested = True
            self._case_wide_worker.cancel()
            progress = getattr(self, '_case_wide_progress', None)
            if progress is not None:
                show_cancel_pending(
                    progress, "Cancelling case-wide processing...\nWaiting for the run to stop."
                )

    def _close_case_wide_stats_scopes(self) -> None:
        """Close the statistics write scopes of the case-wide run (issue #63)."""
        scopes = getattr(self, '_case_wide_stats_scopes', None) or []
        self._case_wide_stats_scopes = []
        for scope in scopes:
            scope.close()

    def _on_case_wide_finished(self, results: dict) -> None:
        """Handle completion of case-wide operation."""
        # Writes have ended (also when cancelled): statistics may be cached again
        self._close_case_wide_stats_scopes()

        # Close progress dialog
        if hasattr(self, '_case_wide_progress') and self._case_wide_progress:
            self._case_wide_progress.close()
            self._case_wide_progress = None
        self._case_wide_worker = None

        # Show summary; evidences with partial runs are listed (#107)
        summary = case_wide_summary(results)
        if summary.warning:
            QMessageBox.warning(self, summary.title, plain_text(summary.text))
        else:
            QMessageBox.information(self, summary.title, plain_text(summary.text))

        self._refresh_after_case_wide()

    def _on_case_wide_error(self, error: str) -> None:
        """The case-wide worker ended on an error, without batch_finished (#220)."""
        self._case_wide_error = error

    def _on_case_wide_thread_ended(self) -> None:
        """
        The thread of the case-wide run has ended (#220).

        ``batch_finished`` comes before the end of the thread, and its slot
        has cleared the worker. If it has not, the run ended without a
        summary: the dialog is closed and a box says that the run ended on
        an error. The end of the thread of an earlier run changes nothing.
        """
        worker = getattr(self, '_case_wide_worker', None)
        if worker is None or self.sender() is not worker:
            return
        error = getattr(self, '_case_wide_error', None)
        self._close_case_wide_stats_scopes()
        if getattr(self, '_case_wide_progress', None) is not None:
            self._case_wide_progress.close()
            self._case_wide_progress = None
        self._case_wide_worker = None

        QMessageBox.critical(
            self,
            "Case-Wide Extract & Ingest",
            plain_text(
                "Case-wide processing ended on an error.\n\n"
                f"{error or 'The run ended without a summary.'}\n\n"
                "The evidences processed before keep their results. "
                "The application log and the evidence logs have the details."
            ),
        )
        self._refresh_after_case_wide()

    def _refresh_after_case_wide(self) -> None:
        """Refresh what the case-wide run may have changed."""
        # Show the new data: the current evidence refreshes what is shown,
        # the others refresh their sub-tabs when shown (issue #63).
        processed_ids = getattr(self, '_case_wide_evidence_ids', set())
        self._case_wide_evidence_ids = set()
        for i in range(1, self.main_tabs.count()):  # Skip Case tab at index 0
            evidence_tab_widget = self.main_tabs.widget(i)
            if not isinstance(evidence_tab_widget, QTabWidget):
                continue
            # Extractor run status: refreshed now if shown, else on next show;
            # the status rows only of the evidences that were processed
            processed = evidence_tab_widget.property("evidence_id") in processed_ids
            extraction_tab = evidence_tab_widget.property("extraction_tab")
            if extraction_tab is not None and hasattr(extraction_tab, 'refresh_status'):
                extraction_tab.refresh_status(status_rows=processed)
            if processed:
                self._refresh_evidence_subtabs(evidence_tab_widget)
        self._refresh_counts()



def main() -> int:
    # Handle --version before starting the GUI
    if "--version" in sys.argv or "-V" in sys.argv:
        from core.app_version import get_app_version
        print(f"SurfSifter {get_app_version()}")
        return 0

    # The source tree, or the unpacked bundle of a build; never the start folder
    base_dir = app_root()

    app = QApplication(sys.argv)
    # A cell shows marks for characters that draw nothing; Ctrl+C copies the stored text
    install_stored_text_copy(app)
    window = MainWindow(base_dir)
    window.show()
    return _end_process(app.exec(), window.finish_close)


def _end_process(exit_code: int, when_pool_idle: Optional[Callable[[], None]] = None) -> int:
    """
    The exit code of the application, after its event loop has ended.

    ``when_pool_idle`` is called when no task of the thread pool runs any
    more (``MainWindow.finish_close``); an error it raises is logged.

    A task of the thread pool that still runs (the close of the window
    waited for it and left its database connections open, issue #203) is
    waited for here, without a limit: the window and the signal objects of
    the task still exist, so the task finishes its writes as while the
    window was open. Qt would wait for it too when the process ends, but
    only after it has deleted those objects, and what the task emits then
    fails.

    A tab worker that was told to stop and is still running (``wait_or_retire``,
    issue #185) would be destroyed while its thread runs when Python ends,
    and Qt then aborts the process. Such a process is ended here at once,
    after the log is written out, without waiting for the worker.
    """
    pool = QThreadPool.globalInstance()
    if not pool.waitForDone(0):
        LOGGER.warning(
            "Background tasks are still running at exit; the process ends when they have ended"
        )
        pool.waitForDone()
    if when_pool_idle is not None:
        try:
            when_pool_idle()
        except Exception:
            LOGGER.exception("The close of the application could not be finished")
    if wait_for_retiring_threads(0):
        return exit_code
    LOGGER.warning("Tab workers are still running at exit; the process ends without waiting for them")
    # atexit does not run after os._exit: the profile folders of external
    # browsers that still run are named here (issue #207)
    from app.common.dialogs.sandbox_browser import name_external_profiles_still_in_use

    name_external_profiles_still_in_use()
    logging.shutdown()
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
    os._exit(exit_code)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
