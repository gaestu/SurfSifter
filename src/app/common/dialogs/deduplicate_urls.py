"""
URL deduplication dialog.

Provides UI for deduplicating URLs based on user-selected constraints.
Of each group of duplicates one row stays; the others are deleted, and their
source_path values and occurrence counts are merged into the row that stays.
The tags of the deleted rows (``tag_associations``) are not carried over to
it; their associations stay and are still counted by the Tags tab (see
``core.database.helpers.urls.deduplicate_urls``).

Initial implementation for URL debloating.
"""
from __future__ import annotations

import json
import weakref
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Set

from PySide6.QtCore import QObject, Qt, Signal, SIGNAL, QThread
from PySide6.QtWidgets import (
    QCheckBox,
    QDialog,
    QDialogButtonBox,
    QGroupBox,
    QHBoxLayout,
    QListWidget,
    QListWidgetItem,
    QMessageBox,
    QProgressBar,
    QPushButton,
    QVBoxLayout,
    QWidget,
)
from app.common.gui_text import PlainLabel, RichLabel, markup, plain_text, shown_item

from app.common.screen_fit import limit_to_screen
from app.common.widgets import add_dialog_body
from app.data import UrlDeduplicationCancelled, UrlDeduplicationFailed
from app.services.query_loader import wait_or_retire
from core.logging import get_logger
from extractors._shared.run_id import new_run_id

logger = get_logger(__name__)


@dataclass
class DeduplicationConfig:
    """Configuration for URL deduplication."""
    sources: List[str]  # Sources to deduplicate
    unique_by_url: bool = True  # Always True
    unique_by_first_seen: bool = True
    unique_by_last_seen: bool = True
    unique_by_source: bool = False  # discovered_by


def _same_configuration(first: DeduplicationConfig, second: DeduplicationConfig) -> bool:
    """The same sources (as a set) and the same three constraints."""
    return (
        set(first.sources) == set(second.sources)
        and first.unique_by_first_seen == second.unique_by_first_seen
        and first.unique_by_last_seen == second.unique_by_last_seen
        and first.unique_by_source == second.unique_by_source
    )


def _connect_with_worker(worker: QThread, signature: str, dialog: QObject, slot: Callable) -> None:
    """Connect the signal ``signature`` of ``worker`` to ``slot``, with the worker as its first argument.

    The worker is bound here, when the connection is made (issue #211), by a
    weak reference: a strong one in its own connection would keep it alive
    for good; ``slot`` gets ``None`` once it is gone. The dialog is the
    context of the connection: ``slot`` runs in the GUI thread, and it is
    not called once the dialog is deleted, as with a method of the dialog.
    """
    worker_ref = weakref.ref(worker)
    QObject.connect(worker, SIGNAL(signature), dialog, lambda *args: slot(worker_ref(), *args))


class DeduplicationAnalyzeWorker(QThread):
    """Background worker for analyzing duplicates."""

    finished = Signal(dict)  # {total, duplicates, unique_count, preview_groups}
    error = Signal(str)

    def __init__(
        self,
        case_data,  # CaseDataAccess
        evidence_id: int,
        config: DeduplicationConfig,
    ):
        super().__init__()
        self.case_data = case_data
        self.evidence_id = evidence_id
        self.config = config

    def run(self):
        """Analyze duplicates in background thread."""
        try:
            result = self.case_data.analyze_url_duplicates(
                self.evidence_id,
                sources=self.config.sources,
                unique_by_first_seen=self.config.unique_by_first_seen,
                unique_by_last_seen=self.config.unique_by_last_seen,
                unique_by_source=self.config.unique_by_source,
            )
            self.finished.emit(result)
        except Exception as e:
            logger.error("Deduplication analysis error: %s", e, exc_info=True)
            self.error.emit(str(e))


class DeduplicationExecuteWorker(QThread):
    """Background worker for executing deduplication."""

    progress = Signal(int, int)  # current, total
    finished = Signal(object)  # Dict with total_before, total_after, etc.
    # The exception; a UrlDeduplicationFailed tells whether it is known that no URL was changed
    error = Signal(object)

    def __init__(
        self,
        case_data,  # CaseDataAccess
        evidence_id: int,
        config: DeduplicationConfig,
    ):
        super().__init__()
        self.case_data = case_data
        self.evidence_id = evidence_id
        self.config = config

    def run(self):
        """Execute deduplication in background thread.

        Stops when interruption is requested, before the next group of
        duplicates (issue #202); the run is then rolled back and recorded as
        cancelled by ``CaseDataAccess.deduplicate_urls``, and neither
        ``finished`` nor ``error`` is emitted.
        """
        try:
            result = self.case_data.deduplicate_urls(
                self.evidence_id,
                sources=self.config.sources,
                unique_by_first_seen=self.config.unique_by_first_seen,
                unique_by_last_seen=self.config.unique_by_last_seen,
                unique_by_source=self.config.unique_by_source,
                progress_callback=self._report_progress,
                run_id=new_run_id(),
            )
            self.finished.emit(result)
        except UrlDeduplicationCancelled:
            logger.info("Deduplication cancelled; no URL was changed")
        except Exception as e:
            logger.error("Deduplication execution error: %s", e, exc_info=True)
            self.error.emit(e)

    def _report_progress(self, current: int, total: int) -> None:
        """Report progress to main thread; stop the run when interruption is requested."""
        if self.isInterruptionRequested():
            raise UrlDeduplicationCancelled()
        self.progress.emit(current, total)


class DeduplicateUrlsDialog(QDialog):
    """
    Dialog for deduplicating URLs based on user-selected constraints.

    Allows selecting which sources to deduplicate and which columns
    define uniqueness. Provides analysis preview before executing.

    Initial implementation.
    """

    deduplication_complete = Signal()  # Emitted when deduplication finishes

    # Lines of text the preview has room for when the dialog opens, with the
    # progress bar below them
    RESULT_LINES = 8

    def __init__(
        self,
        case_data,  # CaseDataAccess
        evidence_id: int,
        parent: Optional[QWidget] = None,
    ):
        super().__init__(parent)
        self.case_data = case_data
        self.evidence_id = evidence_id

        # Workers. The analysis that runs, the one started last: one at a
        # time; an Analyze meanwhile is kept as the pending one (issue #211)
        self._analyze_worker: Optional[DeduplicationAnalyzeWorker] = None
        self._pending_analysis: Optional[DeduplicationConfig] = None
        self._execute_worker: Optional[DeduplicationExecuteWorker] = None
        # A deduplication stopped by closing the dialog (issue #202)
        self._stopped_execute_worker: Optional[DeduplicationExecuteWorker] = None
        # Set by ignore_results()
        self._results_ignored = False

        # The analysis shown, with the configuration it ran with: the one
        # Deduplicate runs with
        self._analysis_result: Optional[Dict[str, Any]] = None
        self._analysis_config: Optional[DeduplicationConfig] = None

        self.setWindowTitle("Deduplicate URLs")

        self._init_ui()
        self._set_opening_size()
        self._load_sources()

    def _set_opening_size(self) -> None:
        """
        Set the opening size from the content, high enough for a result.

        The height is the one the dialog needs with ``RESULT_LINES`` lines
        and the progress bar in the preview, so that the result of an
        analysis fits, also when a text elsewhere in the dialog takes more
        lines (#230). ``limit_to_screen`` keeps the size within the screen.
        The preview shows its first text again afterwards.
        """
        self.preview_label.setText(markup("<br>").join(["…"] * self.RESULT_LINES))
        self.progress_bar.setVisible(True)
        # The layouts keep the heights of the texts they had; they are
        # worked out again with the lines of the result
        self.preview_label.parentWidget().layout().invalidate()
        self.layout().invalidate()
        limit_to_screen(self, 550, 0)
        self.progress_bar.setVisible(False)
        self.preview_label.setText(markup("Click 'Analyze' to see how many duplicates will be merged."))

    def _init_ui(self) -> None:
        """Initialize the UI."""
        layout = add_dialog_body(self)

        # Sources selection
        sources_group = QGroupBox("Sources to deduplicate")
        sources_layout = QVBoxLayout(sources_group)

        sources_info = PlainLabel(
            "Select which URL sources to deduplicate. "
            "Only URLs from selected sources will be affected."
        )
        sources_info.setWordWrap(True)
        sources_layout.addWidget(sources_info)

        self.sources_list = QListWidget()
        self.sources_list.setSelectionMode(QListWidget.MultiSelection)
        self.sources_list.itemSelectionChanged.connect(self._on_selection_changed)
        sources_layout.addWidget(self.sources_list)

        # Select all / none buttons
        select_buttons = QHBoxLayout()
        self.select_all_btn = QPushButton("Select All")
        self.select_all_btn.clicked.connect(self._select_all_sources)
        self.select_none_btn = QPushButton("Select None")
        self.select_none_btn.clicked.connect(self._select_no_sources)
        select_buttons.addWidget(self.select_all_btn)
        select_buttons.addWidget(self.select_none_btn)
        select_buttons.addStretch()
        sources_layout.addLayout(select_buttons)

        layout.addWidget(sources_group)

        # Uniqueness constraints
        constraints_group = QGroupBox("Keep entries unique by")
        constraints_layout = QVBoxLayout(constraints_group)

        self.url_checkbox = QCheckBox("URL (required)")
        self.url_checkbox.setChecked(True)
        self.url_checkbox.setEnabled(False)  # Always required
        constraints_layout.addWidget(self.url_checkbox)

        self.first_seen_checkbox = QCheckBox("First Seen timestamp")
        self.first_seen_checkbox.setChecked(True)  # Default on per user request
        self.first_seen_checkbox.toggled.connect(self._on_constraint_changed)
        constraints_layout.addWidget(self.first_seen_checkbox)

        self.last_seen_checkbox = QCheckBox("Last Seen timestamp")
        self.last_seen_checkbox.setChecked(True)  # Default on per user request
        self.last_seen_checkbox.toggled.connect(self._on_constraint_changed)
        constraints_layout.addWidget(self.last_seen_checkbox)

        self.source_checkbox = QCheckBox("Source (discovered_by)")
        self.source_checkbox.setChecked(False)
        self.source_checkbox.toggled.connect(self._on_constraint_changed)
        constraints_layout.addWidget(self.source_checkbox)

        layout.addWidget(constraints_group)

        # Analysis result and warning stay visible above the buttons
        preview_group = QGroupBox("Preview")
        preview_layout = QVBoxLayout(preview_group)

        self.preview_label = RichLabel(markup("Click 'Analyze' to see how many duplicates will be merged."))
        self.preview_label.setWordWrap(True)
        preview_layout.addWidget(self.preview_label)

        self.progress_bar = QProgressBar()
        self.progress_bar.setVisible(False)
        preview_layout.addWidget(self.progress_bar)

        self.layout().addWidget(preview_group)

        # Warning
        warning_layout = QHBoxLayout()
        warning_icon = PlainLabel("⚠️")
        warning_icon.setStyleSheet("font-size: 18px;")
        warning_layout.addWidget(warning_icon)

        warning_text = RichLabel(markup(
            "This action is <b>permanent</b> and cannot be undone. "
            "Duplicate rows will be deleted and their source_path values merged. "
            "The tags of the removed rows are not carried over: the row that stays keeps only its own tags."
        ))
        warning_text.setWordWrap(True)
        warning_layout.addWidget(warning_text, 1)
        self.layout().addLayout(warning_layout)

        # Buttons
        button_layout = QHBoxLayout()

        self.analyze_button = QPushButton("Analyze")
        self.analyze_button.clicked.connect(self._analyze)
        self.analyze_button.setEnabled(False)
        button_layout.addWidget(self.analyze_button)

        button_layout.addStretch()

        self.button_box = QDialogButtonBox()
        self.deduplicate_button = self.button_box.addButton(
            "Deduplicate", QDialogButtonBox.AcceptRole
        )
        self.deduplicate_button.setEnabled(False)
        self.cancel_button = self.button_box.addButton(QDialogButtonBox.Cancel)

        self.button_box.accepted.connect(self._execute_deduplication)
        self.button_box.rejected.connect(self.reject)

        button_layout.addWidget(self.button_box)
        self.layout().addLayout(button_layout)

    def _load_sources(self) -> None:
        """Load available URL sources."""
        try:
            sources = self.case_data.list_url_sources(self.evidence_id)

            for source in sources:
                item = shown_item(QListWidgetItem(), source)
                item.setData(Qt.UserRole, source)
                self.sources_list.addItem(item)

            if not sources:
                self.preview_label.setText(markup("No URL sources found in this evidence."))

        except Exception as e:
            logger.error("Failed to load URL sources: %s", e)
            self.preview_label.setText(markup("Error loading sources: {}", e))

    def _select_all_sources(self) -> None:
        """Select all sources."""
        self.sources_list.selectAll()

    def _select_no_sources(self) -> None:
        """Deselect all sources."""
        self.sources_list.clearSelection()

    def _on_selection_changed(self) -> None:
        """Handle source selection change."""
        selected = len(self.sources_list.selectedItems()) > 0
        self.analyze_button.setEnabled(selected)
        self._configuration_changed()

    def _on_constraint_changed(self) -> None:
        """Handle constraint checkbox change."""
        self._configuration_changed()

    def _configuration_changed(self) -> None:
        """
        The analysis shown and a pending one belong to another configuration
        now: both are dropped (issue #211). An analysis that runs goes on;
        its result is shown only when the dialog shows the configuration it
        ran with again by the time it arrives.
        """
        self.deduplicate_button.setEnabled(False)
        self._analysis_result = None
        self._analysis_config = None
        self._pending_analysis = None
        self.preview_label.setText(markup("Click 'Analyze' to see how many duplicates will be merged."))

    def _get_config(self) -> DeduplicationConfig:
        """Get current deduplication configuration."""
        sources = [
            item.data(Qt.UserRole)
            for item in self.sources_list.selectedItems()
        ]

        return DeduplicationConfig(
            sources=sources,
            unique_by_url=True,
            unique_by_first_seen=self.first_seen_checkbox.isChecked(),
            unique_by_last_seen=self.last_seen_checkbox.isChecked(),
            unique_by_source=self.source_checkbox.isChecked(),
        )

    def _analyze(self) -> None:
        """
        Analyze duplicates based on current configuration.

        One analysis runs at a time (issue #211). While one runs, this
        starts nothing beside it: the configuration is kept as the pending
        analysis (a further Analyze replaces it), which starts when the
        running one has delivered its result or its error. The analysis is
        two queries and checks for no interruption: it cannot be stopped.
        """
        config = self._get_config()

        if not config.sources:
            QMessageBox.warning(
                self,
                "No Sources Selected",
                "Please select at least one source to analyze.",
            )
            return

        self.analyze_button.setEnabled(False)
        self.deduplicate_button.setEnabled(False)
        self._analysis_result = None
        self._analysis_config = None

        worker = self._analyze_worker
        if worker is not None:
            if worker.isRunning():
                self._pending_analysis = config
                self._show_analysis_running()
                return
            # Its thread has ended without its result or error handled
            # yet: one still queued is dropped, as it is not from the
            # analysis started last
            self._analyze_worker = None
            wait_or_retire(worker, 0, "DeduplicationAnalyzeWorker")

        self._start_analysis(config)

    def _start_analysis(self, config: DeduplicationConfig) -> None:
        self._pending_analysis = None
        self._show_analysis_running()
        worker = DeduplicationAnalyzeWorker(self.case_data, self.evidence_id, config)
        _connect_with_worker(worker, "finished(QVariantMap)", self, self._on_analysis_complete)
        _connect_with_worker(worker, "error(QString)", self, self._on_analysis_error)
        self._analyze_worker = worker
        worker.start()

    def _show_analysis_running(self) -> None:
        self.preview_label.setText(markup("Analyzing duplicates..."))
        self.progress_bar.setVisible(True)
        self.progress_bar.setRange(0, 0)  # Indeterminate

    def _analysis_delivered(self, worker: Optional[DeduplicationAnalyzeWorker]) -> bool:
        """
        Let go of ``worker`` after its result or its error; True when that is
        to be shown (issue #211).

        It is shown only when ``worker`` is the analysis the dialog started
        last, no other analysis is pending, and the configuration it ran with
        is the one the dialog shows. Otherwise it is dropped without a box,
        and a pending analysis is started.
        """
        current = worker is not None and worker is self._analyze_worker
        if current:
            self._analyze_worker = None
        if worker is not None:
            # It has emitted its last signal: the wait ends as soon as run() returns
            wait_or_retire(worker, 1000, "DeduplicationAnalyzeWorker")
        if self._analyze_worker is not None:
            # A later analysis runs
            return False
        if self._pending_analysis is not None:
            self._start_analysis(self._pending_analysis)
            return False
        if current and _same_configuration(worker.config, self._get_config()):
            return True
        if self._execute_worker is None and self._analysis_result is None:
            self.preview_label.setText(markup("Click 'Analyze' to see how many duplicates will be merged."))
            self.deduplicate_button.setEnabled(False)
            self.progress_bar.setVisible(False)
            self.analyze_button.setEnabled(len(self.sources_list.selectedItems()) > 0)
        return False

    def _on_analysis_complete(
        self, worker: Optional[DeduplicationAnalyzeWorker], result: Dict[str, Any]
    ) -> None:
        """Handle analysis completion."""
        if not self._analysis_delivered(worker):
            return
        self._analysis_result = result
        self._analysis_config = worker.config

        self.progress_bar.setVisible(False)
        self.analyze_button.setEnabled(True)

        total = result.get("total", 0)
        unique_count = result.get("unique_count", 0)
        duplicates = result.get("duplicates", 0)

        if duplicates == 0:
            self.preview_label.setText(markup(
                "<b>No duplicates found.</b>\n\n"
                "Total URLs: {}\n"
                "All URLs are already unique based on selected constraints.",
                f"{total:,}",
            ))
            self.deduplicate_button.setEnabled(False)
        else:
            self.preview_label.setText(markup(
                "<b>Found {} duplicate rows</b>\n\n"
                "• Total URLs matching sources: {}\n"
                "• Unique entries after merge: {}\n"
                "• Rows to be removed: {}",
                f"{duplicates:,}",
                f"{total:,}",
                f"{unique_count:,}",
                f"{duplicates:,}",
            ))
            self.deduplicate_button.setEnabled(True)

    def _on_analysis_error(self, worker: Optional[DeduplicationAnalyzeWorker], error: str) -> None:
        """Handle analysis error."""
        if not self._analysis_delivered(worker):
            return
        self.progress_bar.setVisible(False)
        self.analyze_button.setEnabled(True)

        self.preview_label.setText(markup("<b>Analysis failed:</b> {}", error))
        logger.error("Deduplication analysis failed: %s", error)

    def _execute_deduplication(self) -> None:
        """
        Execute the deduplication after confirmation, with the configuration
        of the analysis shown (issue #211).
        """
        if self._analysis_result is None or self._analysis_config is None:
            return

        config = self._analysis_config
        duplicates = self._analysis_result.get("duplicates", 0)

        # Confirm
        reply = QMessageBox.warning(
            self,
            "Confirm Deduplication",
            plain_text(f"This will permanently remove {duplicates:,} duplicate rows.\n\n"
            f"Sources affected: {', '.join(config.sources)}\n\n"
            "The tags of the removed rows are not carried over: the row that stays keeps only its own tags.\n\n"
            "This action cannot be undone.\n\n"
            "Continue?"),
            QMessageBox.Yes | QMessageBox.No,
            QMessageBox.No,
        )

        if reply != QMessageBox.Yes:
            return

        # Disable UI during execution
        self.analyze_button.setEnabled(False)
        self.deduplicate_button.setEnabled(False)
        self.cancel_button.setEnabled(False)
        self.sources_list.setEnabled(False)
        self.first_seen_checkbox.setEnabled(False)
        self.last_seen_checkbox.setEnabled(False)
        self.source_checkbox.setEnabled(False)

        self.preview_label.setText(markup("Deduplicating URLs..."))
        self.progress_bar.setVisible(True)
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setValue(0)

        # Start worker
        worker = DeduplicationExecuteWorker(self.case_data, self.evidence_id, config)
        worker.progress.connect(self._on_execute_progress)
        _connect_with_worker(worker, "finished(PyObject)", self, self._on_execute_complete)
        _connect_with_worker(worker, "error(PyObject)", self, self._on_execute_error)
        self._execute_worker = worker
        worker.start()

    def _on_execute_progress(self, current: int, total: int) -> None:
        """Handle execution progress update."""
        if total > 0:
            self.progress_bar.setValue(int((current / total) * 100))
            self.preview_label.setText(markup(
                "Deduplicating URLs... {} / {}", f"{current:,}", f"{total:,}"
            ))

    def _execute_delivered(self, worker: Optional[DeduplicationExecuteWorker]) -> bool:
        """
        Let go of ``worker`` after its result or its error; True when that is
        to be handled (issue #211): it comes from the deduplication of the
        dialog (also one stopped by closing it) and ``ignore_results()`` was
        not called.
        """
        current = worker is not None and (
            worker is self._execute_worker or worker is self._stopped_execute_worker
        )
        if current:
            if worker is self._execute_worker:
                self._execute_worker = None
            else:
                self._stopped_execute_worker = None
        if worker is not None:
            # It has emitted its last signal: the wait ends as soon as run() returns
            wait_or_retire(worker, 2000, "DeduplicationExecuteWorker")
        return current and not self._results_ignored

    def _on_execute_complete(
        self, worker: Optional[DeduplicationExecuteWorker], result: Dict[str, Any]
    ) -> None:
        """Handle execution completion."""
        if not self._execute_delivered(worker):
            return
        self.progress_bar.setVisible(False)

        text = (
            f"Successfully deduplicated URLs.\n\n"
            f"• URLs before: {result['total_before']:,}\n"
            f"• URLs after: {result['total_after']:,}\n"
            f"• Duplicates removed: {result['duplicates_removed']:,}\n"
            f"• Unique URLs affected: {result['unique_urls_affected']:,}"
        )
        process_log_error = result.get("process_log_error")
        if process_log_error is not None:
            text += (
                f"\n\nThe process log row of this deduplication could not be finished: "
                f"{process_log_error}"
            )
        QMessageBox.information(self, "Deduplication Complete", plain_text(text))

        self.deduplication_complete.emit()
        self.accept()

    def _on_execute_error(self, worker: Optional[DeduplicationExecuteWorker], error: Exception) -> None:
        """Handle execution error."""
        if not self._execute_delivered(worker):
            return
        self.progress_bar.setVisible(False)

        # Re-enable UI
        self.cancel_button.setEnabled(True)
        self.sources_list.setEnabled(True)
        self.first_seen_checkbox.setEnabled(True)
        self.last_seen_checkbox.setEnabled(True)
        self.source_checkbox.setEnabled(True)
        self._on_selection_changed()  # Reset analyze/deduplicate buttons

        text = f"Failed to deduplicate URLs:\n\n{error}"
        if isinstance(error, UrlDeduplicationFailed):
            if error.urls_unchanged:
                text += "\n\nNo URL was changed."
            else:
                text += (
                    f"\n\nThe rollback of the deduplication failed: {error.rollback_error}\n"
                    "It is not known whether URLs were changed."
                )
        QMessageBox.critical(self, "Deduplication Failed", plain_text(text))
        logger.error("Deduplication execution failed: %s", error)

    def ignore_results(self) -> None:
        """
        From now on a result of the deduplication is ignored: no box and no
        ``deduplication_complete`` (issue #202).
        """
        self._results_ignored = True

    def closeEvent(self, event) -> None:
        """Handle dialog close - stop workers."""
        self._stop_workers()
        super().closeEvent(event)

    def reject(self) -> None:
        """Handle dialog rejection - stop workers."""
        self._stop_workers()
        super().reject()

    def _stop_workers(self) -> None:
        """
        Stop the running workers when the dialog is closed (issue #202).

        The analysis only reads: its ``finished`` and ``error`` are
        disconnected and it runs on until its query ends. Of the
        deduplication only ``progress`` is disconnected: it stops before its
        next group of duplicates, rolls back what it changed and emits
        nothing; once it has started on its last group, it is not stopped: it
        ends normally and commits, and its ``finished`` (or, when it fails,
        its ``error``) is handled as after a normal end
        (``_on_execute_complete`` / ``_on_execute_error``, on the closed
        dialog), unless ``ignore_results()`` was called. A worker
        that has not ended after 1 second (the analysis) or 2 seconds (the
        deduplication) is kept until it ends (``wait_or_retire``), not ended
        by force: it works through a database connection, and a change of
        case and Remove Evidence wait for it up to 10 seconds and are refused
        when it has not ended by then. A pending analysis is dropped (issue
        #211).
        """
        self._pending_analysis = None
        if self._analyze_worker is not None:
            worker, self._analyze_worker = self._analyze_worker, None
            self._stop_worker(worker, (worker.finished, worker.error), 1000, "DeduplicationAnalyzeWorker")

        if self._execute_worker is not None:
            worker, self._execute_worker = self._execute_worker, None
            # Referenced until its result or its error is handled; as long as
            # the dialog exists when it ends as cancelled and emits neither
            self._stopped_execute_worker = worker
            self._stop_worker(worker, (worker.progress,), 2000, "DeduplicationExecuteWorker")

    @staticmethod
    def _stop_worker(worker: QThread, signals, timeout_ms: int, name: str) -> None:
        for signal in signals:
            try:
                signal.disconnect()
            except (RuntimeError, TypeError):
                pass
        worker.requestInterruption()
        wait_or_retire(worker, timeout_ms, name)
