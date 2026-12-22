"""
Extractors Tab Widget MODULAR
Modular extractor architecture with registry-based UI generation.

Each extractor is a self-contained module with its own:
- Configuration UI
- Execution logic
- Ingestion logic
- Status reporting

Dialogs and workers extracted to separate modules.
"""

from __future__ import annotations

import inspect
import json
import shutil
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple, TYPE_CHECKING
from pathlib import Path

from PySide6.QtCore import QObject, QThread, Qt, Signal, SIGNAL
from PySide6.QtWidgets import (
    QApplication,
    QWidget,
    QVBoxLayout,
    QHBoxLayout,
    QGroupBox,
    QPushButton,
    QMessageBox,
    QScrollArea,
    QProgressDialog,
    QFrame,
    QFileDialog,
    QSplitter,
    QTextEdit,
    QDialog,
    QDialogButtonBox,
)
from PySide6.QtGui import QFont, QTextDocumentFragment
from app.common.gui_text import PlainLabel, PlainMessageBox, RichLabel, markup, plain_text, shown_text
from app.common.progress_cancel import keep_open_after_cancel, show_cancel_pending

from app.data import StatsWriteScope
from app.data.case_data import CaseDataAccess
from app.common.screen_fit import limit_to_screen
from app.common.widgets import ExtractorRunStatusWidget, CollapsibleSection, wrap_in_scroll_area
from app.services.query_loader import wait_or_retire
from extractors import ExtractorRegistry
from extractors.workers import (
    OUTPUT_MARKED_TEXT,
    OUTPUT_UNMARKED_TEXT,
    ExtractionWorker,
    IngestionWorker,
    ingestion_run_id,
)
from extractors._shared.ingestion_frame import IngestionResult, as_ingestion_result
from extractors._shared.output_reuse import (
    has_reusable_output,
    last_run_notes,
    not_reused_message,
    unusable_output_message,
    unusable_run_status,
)
from extractors._shared.run_check import check_failed_reason
from extractors._shared.run_id import new_run_id
from core.database import slugify_label
from core.ingestion_status import IngestionStatus
from core.logging import get_logger
from core.process_log_service import get_extractor_run_status
from core.extractor_sections import (
    EXTRACTOR_SECTIONS,
    group_extractors_by_section,
    get_section_by_name,
)

# Dialogs and workers extracted to separate modules
from app.features.extraction.dialogs import PurgeDataDialog, ExtractAndIngestDialog
from app.services.batch_summary import run_all_summary
from app.services.workers import ExtractAndIngestWorker

if TYPE_CHECKING:
    from extractors.base import BaseExtractor
    from core.audit_logging import AuditLogger, EvidenceLogger

LOGGER = get_logger(__name__)

# Entries of a partial ingestion's "not ingested" list shown in the message
# box; the log holds all of them
_MISSING_SHOWN = 15


def _shortened(text: str, limit: int = 1500) -> str:
    """``text`` cut to ``limit`` characters for a message box."""
    text = str(text)
    return text if len(text) <= limit else text[:limit] + " ..."


def _progress_label_text(progress: QProgressDialog) -> str:
    """The text the progress label shows; plain_text() made a text with '<' into escaped rich text."""
    text = progress.labelText()
    if "<" not in text:
        return text
    return QTextDocumentFragment.fromHtml(text).toPlainText()

# Extractors whose status widget (get_status_widget) is shown in their card.
# No other extractor has one (issue #147): the state of the last run is on
# every card, and the results of every run are in Audit → Statistics.
STATUS_ROW_EXTRACTORS = frozenset({"file_list"})


def _manifest_status(output_dir: Path) -> Optional[str]:
    """The "status" of an extractor's manifest.json, or None if it has none."""
    try:
        with open(Path(output_dir) / "manifest.json", encoding="utf-8") as handle:
            manifest = json.load(handle)
    except (OSError, ValueError):
        return None
    status = manifest.get("status") if isinstance(manifest, dict) else None
    return status if isinstance(status, str) else None


@dataclass(frozen=True)
class UnattendedRunOutcome:
    """
    Outcome of ExtractionTab.run_extractor_unattended().

    Attributes:
        status: "success", "partial" (the run ended, its manifest.json says
            "partial"), "failed" or "cancelled"
        error: What failed, as plain text for the user (empty unless failed)
        output_dir: Output folder of the run, once it was prepared
    """
    status: str
    error: str = ""
    output_dir: Optional[Path] = None

    @property
    def success(self) -> bool:
        """The run ended without an error (also a partial run)."""
        return self.status in ("success", "partial")

    @property
    def partial(self) -> bool:
        return self.status == "partial"

    @property
    def cancelled(self) -> bool:
        return self.status == "cancelled"


@dataclass(frozen=True)
class _PreparedExtraction:
    """What a run needs before its worker is created (_prepare_extraction)."""
    evidence_fs: Any
    output_dir: Path
    evidence_id: Any
    evidence_label: Any
    evidence_source_path: Any


class _ExtractionNotPrepared(Exception):
    """
    A run cannot start (_prepare_extraction).

    Attributes:
        kind: "mount" (the evidence could not be opened) or "cannot_run"
            (the extractor refused)
        reason: The reason, as plain text
    """

    def __init__(self, kind: str, reason: str):
        super().__init__(reason)
        self.kind = kind
        self.reason = reason


class ExtractionTab(QWidget):
    """
    Extractors Tab MODULAR

    Dynamic UI generated from ExtractorRegistry.
    Each extractor has individual run/ingest buttons.
    No pipeline orchestration - each extractor is independent.
    """

    # Signals (kept for backward compatibility with main window)
    extraction_started = Signal(str)  # extractor_name
    extraction_finished = Signal(str, bool, str)  # extractor_name, success, message
    log_message = Signal(int, str)  # evidence_id, message (per-evidence logs)
    data_changed = Signal()  # Emitted when data is ingested - other tabs should refresh

    def __init__(
        self,
        evidence_id: int,
        case_data: Optional[CaseDataAccess] = None,
        tool_registry = None,
        parent: Optional[QWidget] = None
    ):
        super().__init__(parent)
        self.evidence_id = evidence_id
        self.case_data = case_data
        self.tool_registry = tool_registry

        # Modular architecture
        self.registry = ExtractorRegistry()
        self._extractors: Dict[str, BaseExtractor] = {}
        self._active_workers: Dict[str, ExtractionWorker | IngestionWorker] = {}

        # Current context (set via set_current_case)
        self.current_case = None
        self.current_evidence = None
        self.evidence_fs = None
        self.db_manager = None  # DatabaseManager for creating thread-local connections
        self.audit_logger: Optional["AuditLogger"] = None  # For persistent logging
        self.evidence_logger: Optional["EvidenceLogger"] = None  # Evidence-specific logging

        # Run status widget tracking (keyed by extractor name)
        self._run_status_widgets: Dict[str, ExtractorRunStatusWidget] = {}

        # Status rows (get_status_widget) of STATUS_ROW_EXTRACTORS: the
        # layout of the card that holds the row, the row shown, and the rows
        # to build again at the next refresh (context changed, run ended).
        self._status_row_layouts: Dict[str, QVBoxLayout] = {}
        self._status_rows: Dict[str, QWidget] = {}
        self._stale_status_rows: set = set()

        # Run status queries (one process_log query per extractor) wait until
        # the tab is shown (issue #63).
        self._status_stale = False

        # Statistics write scopes of running writers (issue #63):
        # (worker or None, scope). Only touched on the GUI thread; a scope
        # closed from a worker thread (thread finished) stays listed until
        # the next prune here.
        self._stats_write_scopes: List[Tuple[Optional[QThread], StatsWriteScope]] = []

        self._setup_ui()

    def cancel_active_extraction(self):
        """
        Cancel the extractions and ingestions that run. Called by ``shutdown``.

        A worker that has not ended 1 second after the cancel is kept until
        it has ended (``wait_or_retire``), as Run All is (issue #203): the
        close of the application then leaves the database connections open
        and ends the process without destroying a thread that still runs,
        and a change of case and Remove Evidence wait for it. Its statistics
        write scope stays open until its thread ends, so they refuse
        meanwhile.
        """
        workers = list(self._active_workers.values())
        for worker in workers:
            if hasattr(worker, 'cancel'):
                worker.cancel()

        for worker in workers:
            wait_or_retire(worker, 1000, type(worker).__name__)

    def shutdown(self) -> None:
        """
        Gracefully stop all background workers before widget destruction.

        Called by MainWindow.closeEvent() and _on_close_evidence_tab() to prevent
        Qt abort from destroying QThread while still running.
        """
        # First cancel any active extraction/ingestion workers
        self.cancel_active_extraction()

        # Stop Run All (extract and ingest) worker if running
        if hasattr(self, '_run_all_worker') and self._run_all_worker is not None:
            if hasattr(self._run_all_worker, 'cancel'):
                self._run_all_worker.cancel()
            # It writes through database connections: if it does not stop in
            # time it is kept until it has ended (``wait_or_retire``), not
            # terminated (issue #185). Its statistics write scope stays open
            # until then, so a change of case and Remove Evidence refuse; the
            # tab no longer takes its progress and result.
            if self._run_all_worker.isRunning():
                self._run_all_worker.requestInterruption()
                self._run_all_worker.quit()
                if not wait_or_retire(self._run_all_worker, 2000, "ExtractAndIngestWorker"):
                    for signal in (
                        self._run_all_worker.extractor_started,
                        self._run_all_worker.extractor_finished,
                        self._run_all_worker.batch_finished,
                        self._run_all_worker.run_error,
                    ):
                        try:
                            signal.disconnect()
                        except (RuntimeError, TypeError):
                            pass
            self._run_all_worker = None

        # Writers that have stopped no longer hold their statistics scope
        self._close_stopped_stats_write_scopes()

        # Close any progress dialogs
        for dialog_attr in ['_batch_progress', '_run_all_progress']:
            if hasattr(self, dialog_attr):
                dialog = getattr(self, dialog_attr)
                if dialog is not None:
                    try:
                        dialog.close()
                    except RuntimeError:
                        pass
                    setattr(self, dialog_attr, None)

        LOGGER.debug("ExtractionTab shutdown complete")

    # ─── Statistics write scopes (issue #63) ──────────────────────────

    def _open_stats_write_scope(
        self, worker: Optional[QThread] = None, *, close_on_thread_end: bool = False
    ) -> Optional[StatsWriteScope]:
        """Open a statistics write scope for this evidence (GUI thread).

        While it is open no statistics of the evidence are cached (shared case
        statistics cache); closing bumps all of them. ``data_changed`` is only
        emitted on success, so the scope also covers failed, cancelled and
        crashed runs that may have written partially. The scope is tracked
        with ``worker`` for ``_close_stats_write_scopes`` and ``shutdown``.

        With ``close_on_thread_end`` it also closes when the worker's thread
        ends, whatever the outcome. ``ExtractionWorker`` / ``IngestionWorker``
        shadow QThread's ``finished`` with their own result signal, so the
        native ``finished()`` (emitted when run() returns in any outcome) is
        connected by signature. ``close()`` is idempotent and thread-safe.
        """
        case_data = self.case_data
        evidence_id = self.evidence_id
        if case_data is None or evidence_id is None:
            return None
        self._prune_stats_write_scopes()
        scope = case_data.stats_write_scope(int(evidence_id))
        self._stats_write_scopes.append((worker, scope))
        if close_on_thread_end and worker is not None:
            # A lambda keeps the scope alive until the thread ends (PySide does
            # not keep the instance of a connected bound method alive).
            QObject.connect(worker, SIGNAL("finished()"), lambda: scope.close())
        return scope

    def _close_stats_write_scopes(self, worker: Optional[QThread]) -> None:
        """Close the scopes opened for ``worker`` (no-op if already closed)."""
        for scope_worker, scope in self._stats_write_scopes:
            if scope_worker is worker:
                scope.close()
        self._prune_stats_write_scopes()

    def _close_stopped_stats_write_scopes(self) -> None:
        """Close the scopes of writers whose thread is no longer running."""
        for worker, scope in self._stats_write_scopes:
            try:
                running = worker is not None and worker.isRunning()
            except RuntimeError:  # C++ object already deleted
                running = False
            if not running:
                scope.close()
        self._prune_stats_write_scopes()

    def _prune_stats_write_scopes(self) -> None:
        """Forget closed scopes (GUI thread only)."""
        self._stats_write_scopes = [
            (worker, scope) for worker, scope in self._stats_write_scopes if not scope.closed
        ]

    # ─── Run status (issue #63) ───────────────────────────────────────

    def refresh_status(self, *, status_rows: bool = False) -> None:
        """Refresh the extractors' run status now if shown, else on next show.

        Each refresh queries ``process_log`` once per extractor, so hidden
        tabs (e.g. of other evidences) defer it.

        Args:
            status_rows: Also build the status rows (get_status_widget) again,
                after runs that this tab did not finish itself (Run All,
                case-wide). A row can query a large table (the file list),
                so it is not built again on every refresh.
        """
        if status_rows:
            self._stale_status_rows.update(self._status_row_layouts)
        if self.isVisible():
            self._status_stale = False
            self._refresh_ui()
        else:
            self._status_stale = True

    def showEvent(self, event):
        """Run a run-status refresh deferred while the tab was hidden."""
        super().showEvent(event)
        if self._status_stale:
            self._status_stale = False
            self._refresh_ui()

    def _setup_ui(self):
        """Build the UI dynamically from registry."""
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        # Scroll area for small windows
        scroll_area = QScrollArea()
        scroll_area.setWidgetResizable(True)
        scroll_area.setFrameShape(QScrollArea.NoFrame)

        # Container
        container = QWidget()
        container_layout = QVBoxLayout(container)

        # Header
        header = self._create_header()
        container_layout.addWidget(header)

        # Create sections from registry
        self._create_extractor_sections(container_layout)

        container_layout.addStretch()

        scroll_area.setWidget(container)
        layout.addWidget(scroll_area)

    def _create_header(self) -> QWidget:
        """Create header with info about modular architecture."""
        header = QFrame()
        header.setFrameShape(QFrame.StyledPanel)
        layout = QVBoxLayout(header)

        # Title row with batch button
        title_row = QHBoxLayout()
        title = RichLabel(markup("<h3>🔧 Modular Extractors</h3>"))
        title_row.addWidget(title)
        title_row.addStretch()

        # Run All button (extract + ingest combined)
        self.run_all_btn = QPushButton("▶️ Run All")
        self.run_all_btn.setToolTip("Extract from evidence and ingest to database in one step")
        self.run_all_btn.setMinimumWidth(160)
        self.run_all_btn.clicked.connect(self._show_run_all_dialog)
        title_row.addWidget(self.run_all_btn)

        # Purge Data button
        self.purge_btn = QPushButton("🗑️ Purge Data")
        self.purge_btn.setToolTip("Delete all ingested data (preserves extraction outputs)")
        self.purge_btn.setMinimumWidth(150)
        self.purge_btn.setStyleSheet("QPushButton { border: 2px solid #d32f2f; color: #d32f2f; } QPushButton:hover { background-color: #ffebee; }")
        self.purge_btn.clicked.connect(self._show_purge_dialog)
        title_row.addWidget(self.purge_btn)

        layout.addLayout(title_row)

        info = RichLabel(markup(
            "Each extractor runs on its own. "
            "Click <b>▶️ Run Extraction</b> to extract from evidence, "
            "or <b>📥 Ingest Results</b> to load existing output files into the database. "
            "An extractor with settings has <b>⚙️ Configure</b>; the browser extractors have none "
            "and always extract everything. "
            "Use <b>▶️ Run All</b> on section headers to batch extract and ingest all extractors in a section."
        ))
        info.setWordWrap(True)
        info.setStyleSheet("color: gray; font-size: 10pt;")
        layout.addWidget(info)

        return header

    def _create_extractor_sections(self, parent_layout: QVBoxLayout):
        """Create UI sections dynamically from registry using EXTRACTOR_SECTIONS."""
        # Group extractors by section
        grouped = group_extractors_by_section(self.registry.get_all())

        # Track section widgets for later updates
        self._section_widgets = {}

        # Create sections in defined order
        for section_def in EXTRACTOR_SECTIONS:
            section_name = section_def["name"]
            section_extractors = grouped.get(section_name, [])

            # Create collapsible section
            section_widget = CollapsibleSection(
                title=section_name,
                icon=section_def["icon"],
                count=len(section_extractors),
                collapsed=section_def["collapsed"],
                show_run_all=True,
                parent=self,
            )

            # Connect Run All signal
            section_widget.run_all_clicked.connect(
                lambda sn=section_name: self._on_run_all_section(sn)
            )

            # Sort extractors within section by defined order
            section_extractor_names = section_def["extractors"]

            def get_sort_index(extractor):
                name = extractor.metadata.name
                if name in section_extractor_names:
                    return section_extractor_names.index(name)
                return 999

            sorted_extractors = sorted(section_extractors, key=get_sort_index)

            # Store reference for later (use sorted list for Run All)
            self._section_widgets[section_name] = {
                "widget": section_widget,
                "extractors": sorted_extractors,
            }

            # Add extractor widgets to section
            if sorted_extractors:
                for extractor in sorted_extractors:
                    extractor_widget = self._create_extractor_widget(extractor)
                    section_widget.add_widget(extractor_widget)
            else:
                # Empty section - show grayed message
                section_widget.set_empty_state(True, "No extractors available in this section")

            parent_layout.addWidget(section_widget)

    def _on_run_all_section(self, section_name: str):
        """
        Handle Run All button click for a section.

        Shows confirmation dialog, then runs extract + ingest for all
        extractors in the section using the existing batch workflow.
        """
        # Validation
        if not self.current_case or not self.current_evidence:
            QMessageBox.warning(
                self,
                "No Case/Evidence",
                "Please load a case and select evidence first."
            )
            return

        # Get extractors for this section
        section_info = self._section_widgets.get(section_name)
        if not section_info:
            return

        extractors = section_info.get("extractors", [])
        if not extractors:
            QMessageBox.information(
                self,
                "No Extractors",
                plain_text(f"No extractors available in {section_name}.")
            )
            return

        # Filter to extractors that can extract
        runnable = [e for e in extractors if e.metadata.can_extract]
        if not runnable:
            QMessageBox.information(
                self,
                "No Runnable Extractors",
                plain_text(f"No extractors in {section_name} can run extraction.")
            )
            return

        # Show confirmation dialog
        section_def = get_section_by_name(section_name)
        icon = section_def["icon"] if section_def else ""

        extractor_names = [e.metadata.display_name for e in runnable]

        # Build message
        if len(extractor_names) <= 5:
            names_text = "\n".join(f"  • {name}" for name in extractor_names)
        else:
            names_text = "\n".join(f"  • {name}" for name in extractor_names[:5])
            names_text += f"\n  ... ({len(extractor_names) - 5} more)"

        msg = PlainMessageBox(self)
        msg.setWindowTitle(f"Run All: {icon} {section_name}")
        msg.setIcon(QMessageBox.Question)
        msg.setText(f"Extract and ingest all extractors in {section_name}?")
        # Only an extractor with a configuration has settings to name (#162)
        settings_line = (
            "Using the current settings of the extractors with a configuration.\n"
            if any(e.has_configuration for e in runnable) else ""
        )
        msg.setInformativeText(
            f"This will run:\n{names_text}\n\n"
            f"{settings_line}"
            f"Total: {len(runnable):d} extractor(s)"
        )
        msg.setStandardButtons(QMessageBox.Cancel | QMessageBox.Ok)
        msg.button(QMessageBox.Ok).setText("Run All")

        if msg.exec() != QMessageBox.Ok:
            return

        # Run using existing extract and ingest workflow
        self._run_all(runnable, 'overwrite')

    def _show_run_all_dialog(self):
        """Show the Run All dialog and run selected extractors."""
        # Validation
        if not self.current_case or not self.current_evidence:
            QMessageBox.warning(
                self,
                "No Case/Evidence",
                "Please load a case and select evidence first."
            )
            return

        # Get all extractors (evidence_fs will be auto-mounted if needed by batch extraction)
        extractors = self.registry.get_all()

        if not extractors:
            QMessageBox.warning(
                self,
                "No Extractors",
                "No extractors are available."
            )
            return

        # Show dialog
        dialog = ExtractAndIngestDialog(extractors, self)
        if dialog.exec() != QDialog.Accepted:
            return

        selected = dialog.get_selected_extractors()
        mode = dialog.get_selected_mode()

        if not selected:
            return

        # Run extract & ingest
        self._run_all(selected, mode)

    def _run_all(self, extractors: list, mode: str):
        """Run extraction + ingestion for multiple extractors in sequence."""
        import inspect

        total = len(extractors)

        # Mount evidence filesystem once (if any extractor needs it)
        needs_fs = any(
            'evidence_fs' in inspect.signature(e.run_extraction).parameters
            for e in extractors
        )

        if needs_fs and self.evidence_fs is None:
            self.log_message.emit(self.evidence_id, "Mounting evidence filesystem for Run All...")
            self.evidence_fs = self.mount_evidence_filesystem()
            if self.evidence_fs is None:
                # Some extractors may still work without FS
                self.log_message.emit(
                    self.evidence_id,
                    "⚠️ Could not mount filesystem - some extractors may be skipped"
                )

        # Get evidence info
        evidence_id = self.current_evidence.get("id") if isinstance(self.current_evidence, dict) else self.current_evidence.id
        evidence_label = self.current_evidence.get("label") if isinstance(self.current_evidence, dict) else getattr(self.current_evidence, "label", None)
        evidence_source_path = self.current_evidence.get("source_path") if isinstance(self.current_evidence, dict) else getattr(self.current_evidence, "source_path", None)
        if evidence_source_path and isinstance(evidence_source_path, str):
            evidence_source_path = Path(evidence_source_path)

        # Calculate total phases dynamically: 1 for extract, +1 if can_ingest
        total_phases = sum(1 + (1 if e.metadata.can_ingest else 0) for e in extractors)

        # Create progress dialog
        self._run_all_progress = QProgressDialog(
            plain_text(f"Run All: 0/{total} complete"),
            "Cancel All",
            0, total_phases,  # Actual number of phases
            self
        )
        self._run_all_progress.setWindowModality(Qt.WindowModal)
        self._run_all_progress.setWindowTitle("Run All")
        self._run_all_progress.setMinimumDuration(0)
        self._run_all_progress.setMinimumWidth(500)
        # Open until the worker has ended, also after Cancel All (#177)
        keep_open_after_cancel(self._run_all_progress)

        # Create and start worker
        self._run_all_worker = ExtractAndIngestWorker(
            extractors=extractors,
            evidence_fs=self.evidence_fs,
            evidence_source_path=evidence_source_path,
            evidence_id=evidence_id,
            evidence_label=evidence_label,
            workspace_dir=Path(self.current_case.workspace_dir),
            db_manager=self.db_manager,
            overwrite_mode=mode,
            evidence_logger=self.evidence_logger,
            parent=self
        )

        # Track state
        self._run_all_succeeded = []
        self._run_all_skipped = []
        self._run_all_failed = []
        self._run_all_total = total
        self._run_all_current_step = 0
        # The extractor whose phase runs (display name), and whether Cancel
        # All was pressed (#177)
        self._run_all_running_display = None
        self._run_all_cancel_requested = False
        # The error the worker ended on without batch_finished (#220)
        self._run_all_error = None
        # Track cumulative phase index for progress bar
        self._run_all_phase_index = {}  # meta.name -> cumulative_phase_start
        self._run_all_name_to_display = {}  # name -> display_name for reverse lookup

        # Build phase index map (cumulative phase positions)
        # Use meta.name (unique) not display_name (can have duplicates)
        phase_idx = 0
        for ext in extractors:
            self._run_all_phase_index[ext.metadata.name] = phase_idx
            self._run_all_name_to_display[ext.metadata.name] = ext.metadata.display_name
            phase_idx += 1  # Extract phase
            if ext.metadata.can_ingest:
                phase_idx += 1  # Ingest phase

        # Connect signals
        self._run_all_worker.extractor_started.connect(self._on_run_all_extractor_started)
        self._run_all_worker.extractor_finished.connect(self._on_run_all_extractor_finished)
        self._run_all_worker.batch_finished.connect(self._on_run_all_finished)
        # A run() that ends on an error emits no batch_finished: the end of
        # the thread closes the dialog then (#220)
        self._run_all_worker.run_error.connect(self._on_run_all_error)
        self._run_all_worker.finished.connect(self._on_run_all_thread_ended)
        self._run_all_worker.log_message.connect(lambda msg: self.log_message.emit(self.evidence_id, msg))

        # Handle cancel button
        self._run_all_progress.canceled.connect(self._on_run_all_cancel_requested)

        # Start worker (writes to the evidence DB; issue #63). The scope also
        # closes when the thread ends without reporting.
        self._open_stats_write_scope(self._run_all_worker, close_on_thread_end=True)
        try:
            self._run_all_worker.start()
        except Exception:
            self._close_stats_write_scopes(self._run_all_worker)
            raise

    def _on_run_all_extractor_started(self, index: int, extractor_name: str, phase: str):
        """Handle Run All start signal.

        Args:
            index: Extractor index in batch
            extractor_name: meta.name (unique identifier, not display_name)
            phase: 'extract' or 'ingest'
        """
        phase_label = "Extracting" if phase == "extract" else "Ingesting"

        # Get cumulative phase position from map (extractor_name is meta.name)
        base_phase = self._run_all_phase_index.get(extractor_name, 0)
        # Add 1 if this is ingestion phase (base + extract=0, ingest=1)
        step = base_phase if phase == "extract" else base_phase + 1

        # Get display name for UI (reverse lookup)
        display_name = self._run_all_name_to_display.get(extractor_name, extractor_name)
        self._run_all_running_display = display_name

        if self._run_all_cancel_requested:
            # A start the worker reported before it saw the cancel
            show_cancel_pending(self._run_all_progress, self._run_all_cancel_text())
        else:
            self._run_all_progress.setLabelText(
                plain_text(f"{phase_label} {display_name}...\n"
                f"Phase {step + 1}/{self._run_all_progress.maximum()}\n"
                f"✅ Succeeded: {len(self._run_all_succeeded)} | "
                f"⚠️ Skipped: {len(self._run_all_skipped)} | "
                f"❌ Failed: {len(self._run_all_failed)}")
            )

        self._run_all_progress.setValue(step)
        self._run_all_current_step = step

    def _on_run_all_extractor_finished(self, index: int, extractor_name: str, phase: str, success: bool, message: str):
        """Handle Run All finish signal.

        Args:
            index: Extractor index in batch
            extractor_name: meta.name (unique identifier)
            phase: 'extract' or 'ingest'
            success: True if phase succeeded
            message: Error message if failed
        """
        # Get display name for result tracking
        display_name = self._run_all_name_to_display.get(extractor_name, extractor_name)
        self._run_all_running_display = None

        # Track results only after ingestion phase or if extraction skipped/failed
        if phase == "ingest" or (phase == "extract" and not success):
            if success:
                if display_name not in self._run_all_succeeded:
                    self._run_all_succeeded.append(display_name)
            elif message and ("skipped" in message.lower() or "already exists" in message.lower() or "No output" in message):
                if display_name not in [name for name, _ in self._run_all_skipped]:
                    self._run_all_skipped.append((display_name, message))
            else:
                if display_name not in [name for name, _ in self._run_all_failed]:
                    self._run_all_failed.append((display_name, message))

        # Update progress
        self._run_all_progress.setValue(self._run_all_current_step + 1)

    def _on_run_all_cancel_requested(self) -> None:
        """
        Cancel All, or a close of the dialog's window: tell the worker, which
        passes it on to the extraction or ingestion that runs, and show until
        the worker has ended that the cancel is on its way (#177).
        """
        worker = self._run_all_worker
        if worker is None:
            return
        self._run_all_cancel_requested = True
        worker.cancel()
        show_cancel_pending(self._run_all_progress, self._run_all_cancel_text())

    def _run_all_cancel_text(self) -> str:
        """Label of the Run All dialog after Cancel All."""
        if self._run_all_running_display:
            return f"Cancelling Run All...\nWaiting for {self._run_all_running_display} to stop."
        return "Cancelling Run All..."

    def _on_run_all_finished(
        self, succeeded: list, partial: list, skipped: list, failed: list, cancelled: bool,
        cancelled_extractors: list = (),
    ):
        """Handle Run All completion signal."""
        self._run_all_progress.close()

        # Clean up worker
        self._run_all_worker.wait()
        self._close_stats_write_scopes(self._run_all_worker)
        self._run_all_worker.deleteLater()
        self._run_all_worker = None

        # Show summary
        self._show_run_all_summary(succeeded, partial, skipped, failed, cancelled, cancelled_extractors)

        # Emit data changed if any succeeded (a partial run also wrote data)
        if succeeded or partial:
            self.data_changed.emit()
        # Refresh extractor cards to show updated extraction/ingestion dates;
        # a failed or cancelled run can also have written its manifest, which
        # the status rows show
        self.refresh_status(status_rows=True)

    def _on_run_all_error(self, error: str) -> None:
        """The Run All worker ended on an error, without batch_finished (#220)."""
        self._run_all_error = error

    def _on_run_all_thread_ended(self) -> None:
        """
        The thread of Run All has ended (#220).

        ``batch_finished`` comes before the end of the thread, and its slot
        has cleaned up the worker. If it has not, the run ended without a
        summary: the dialog is closed, the worker cleaned up as after a
        summary, and a box says that the run ended on an error. The end of
        the thread of an earlier run changes nothing.
        """
        worker = self._run_all_worker
        if worker is None or self.sender() is not worker:
            return
        error = self._run_all_error
        self._run_all_progress.close()

        worker.wait()
        self._close_stats_write_scopes(worker)
        worker.deleteLater()
        self._run_all_worker = None

        msg = PlainMessageBox(self)
        msg.setWindowTitle("Run All")
        msg.setIcon(QMessageBox.Critical)
        msg.setText("Run All ended on an error.")
        msg.setInformativeText(
            f"{error or 'The run ended without a summary.'}\n\n"
            "The extractors that ended before keep their results. The run log and "
            "the evidence log have the details."
        )
        msg.exec()

        # Extractors that ended before the error may have written data
        self.data_changed.emit()
        self.refresh_status(status_rows=True)

    def _show_run_all_summary(
        self, succeeded: list, partial: list, skipped: list, failed: list, cancelled: bool,
        cancelled_extractors: list = (),
    ):
        """Show summary dialog after Run All; partial (#107) and cancelled (#177) runs have their own group."""
        summary = run_all_summary(succeeded, partial, skipped, failed, cancelled, cancelled_extractors)
        msg = PlainMessageBox(self)
        msg.setWindowTitle(summary.title)
        msg.setIcon(QMessageBox.Warning if summary.warning else QMessageBox.Information)
        msg.setText(summary.text)
        msg.setInformativeText(summary.informative_text)
        msg.setDetailedText(summary.detailed_text)
        msg.exec()

    def _show_purge_dialog(self):
        """Show purge data dialog."""
        if not self.current_evidence:
            QMessageBox.warning(
                self,
                "No Evidence",
                "Please select an evidence before purging data."
            )
            return

        # Extract evidence details from current_evidence (dict or object)
        evidence_id = (
            self.current_evidence.get("id")
            if isinstance(self.current_evidence, dict)
            else self.current_evidence.id
        )
        evidence_label = (
            self.current_evidence.get("label")
            if isinstance(self.current_evidence, dict)
            else getattr(self.current_evidence, "label", None)
        )

        dialog = PurgeDataDialog(
            evidence_id,
            evidence_label,
            self.db_manager,
            self.audit_logger,
            self
        )

        # The purge runs inside the dialog and deletes evidence data; even a
        # failed purge may have deleted some (issue #63).
        stats_scope = self._open_stats_write_scope()
        try:
            purged = dialog.exec() == QDialog.Accepted and dialog.confirmed
        finally:
            if stats_scope is not None:
                stats_scope.close()
            self._prune_stats_write_scopes()

        if purged:
            # Refresh all tabs to reflect purged data
            self.data_changed.emit()
            QMessageBox.information(
                self,
                "Purge Complete",
                "All ingested data has been purged successfully.\n"
                "All tabs have been refreshed to reflect the purged data."
            )

    def _create_extractor_widget(self, extractor) -> QWidget:
        """Create widget for individual extractor."""
        # extractor is already an instance
        meta = extractor.metadata

        # Store reference
        self._extractors[meta.name] = extractor

        # Container
        widget = QWidget()
        main_layout = QVBoxLayout()
        main_layout.setContentsMargins(5, 10, 5, 10)

        # === Header Row: Name + Buttons ===
        header_layout = QHBoxLayout()

        # Name + description
        info_layout = QVBoxLayout()

        name_label = RichLabel(markup("<b>{}</b>", meta.display_name))
        name_font = QFont()
        name_font.setPointSize(11)
        name_label.setFont(name_font)
        info_layout.addWidget(name_label)

        desc_label = PlainLabel(meta.description)
        desc_label.setStyleSheet("color: gray; font-size: 9pt;")
        desc_label.setWordWrap(True)
        info_layout.addWidget(desc_label)

        header_layout.addLayout(info_layout, 1)

        # Buttons
        btn_layout = QHBoxLayout()

        # Configure button, only for an extractor with a configuration (#162)
        if extractor.has_configuration:
            config_btn = QPushButton("⚙️ Configure")
            config_btn.setObjectName(f"configure_{meta.name}")
            config_btn.setMaximumWidth(140)
            config_btn.clicked.connect(lambda: self._show_config_dialog(extractor))
            btn_layout.addWidget(config_btn)

        # Import button (for extractors that import external data)
        if meta.name == "bulk_extractor":
            import_btn = QPushButton("📂 Import Data")
            import_btn.setMaximumWidth(140)
            import_btn.clicked.connect(lambda: self._import_bulk_extractor_data(extractor))
            btn_layout.addWidget(import_btn)

        # Run Extraction button (if can_extract)
        if meta.can_extract:
            run_btn = QPushButton("▶️ Run Extraction")
            run_btn.setMaximumWidth(140)
            run_btn.clicked.connect(lambda: self._run_extraction(extractor))
            btn_layout.addWidget(run_btn)

        # Ingest Results button (if can_ingest)
        if meta.can_ingest:
            ingest_btn = QPushButton("📥 Ingest Results")
            ingest_btn.setMaximumWidth(140)
            ingest_btn.clicked.connect(lambda: self._run_ingestion(extractor))
            btn_layout.addWidget(ingest_btn)

        header_layout.addLayout(btn_layout)
        main_layout.addLayout(header_layout)

        # === Run Status Row (process_log based) ===
        # Always create and add - will be updated when set_current_case is called
        run_status_widget = self._create_run_status_widget(meta.name)
        main_layout.addWidget(run_status_widget)

        # === Status Row ===
        # The card is built before the case is set: the row is added by
        # _refresh_status_rows() once the context is there.
        if meta.name in STATUS_ROW_EXTRACTORS:
            status_row_layout = QVBoxLayout()
            status_row_layout.setContentsMargins(0, 0, 0, 0)
            main_layout.addLayout(status_row_layout)
            self._status_row_layouts[meta.name] = status_row_layout
            self._stale_status_rows.add(meta.name)

        # === Capabilities Info ===
        caps = []
        if meta.can_extract:
            caps.append("✓ Can extract from evidence")
        if meta.can_ingest:
            caps.append("✓ Can ingest external results")

        if caps:
            caps_label = PlainLabel(" | ".join(caps))
            caps_label.setStyleSheet("color: #28a745; font-size: 8pt;")
            main_layout.addWidget(caps_label)

        # === Separator ===
        sep = QFrame()
        sep.setFrameShape(QFrame.HLine)
        sep.setFrameShadow(QFrame.Sunken)
        main_layout.addWidget(sep)

        widget.setLayout(main_layout)
        return widget

    def _create_run_status_widget(self, extractor_name: str) -> ExtractorRunStatusWidget:
        """
        Create run status widget for extractor showing last successful runs.

        Always creates a widget and registers it for later updates when
        case context becomes available. The widget starts in "Not run yet"
        state and is updated via _refresh_ui() when set_current_case() is called.

        Args:
            extractor_name: Name of the extractor (e.g., 'browser_history').

        Returns:
            ExtractorRunStatusWidget (always returns a widget, never None).

        Note:
            Resolves DB path based on db_manager.enable_split flag:
            - If True: uses evidence-local database
            - If False: falls back to case database
        """
        # Get current status if context is available
        status = self._get_run_status_for_extractor(extractor_name)

        # Create widget (may show "Not run yet" if no context)
        widget = ExtractorRunStatusWidget(
            extraction_info=status.get("extraction") if status else None,
            ingestion_info=status.get("ingestion") if status else None,
            parent=self
        )

        # Register for future updates
        self._run_status_widgets[extractor_name] = widget

        return widget

    def _show_config_dialog(self, extractor: BaseExtractor):
        """
        Show the configuration dialog of an extractor with a configuration.

        The card has the Configure button only for such an extractor
        (``has_configuration``); the settings are kept on OK and dropped on
        Cancel.
        """
        config_widget = extractor.get_config_widget(self)
        if config_widget is None:
            return

        dialog = QDialog(self)
        dialog.setWindowTitle(shown_text(f"{extractor.metadata.display_name} - Configuration"))

        layout = QVBoxLayout()

        # Info label
        info = RichLabel(markup(
            "<p>Configure settings for <b>{}</b>.</p>"
            "<p>Settings are saved when you click OK.</p>",
            extractor.metadata.display_name,
        ))
        info.setWordWrap(True)
        info.setStyleSheet("background: #e7f3ff; padding: 10px; margin-bottom: 10px;")
        layout.addWidget(info)

        # The actual config widget
        layout.addWidget(wrap_in_scroll_area(config_widget), 1)

        # Buttons
        button_box = QDialogButtonBox(QDialogButtonBox.Ok | QDialogButtonBox.Cancel)
        button_box.accepted.connect(dialog.accept)
        button_box.rejected.connect(dialog.reject)
        layout.addWidget(button_box)

        dialog.setLayout(layout)
        limit_to_screen(dialog, 600, 400)

        if dialog.exec() == QDialog.Accepted:
            # The settings of the run: read from the widget on OK and kept on
            # the extractor instance
            extractor._config = config_widget.get_config()

            self.log_message.emit(self.evidence_id, f"Configuration updated for {extractor.metadata.display_name}")

    def _evidence_value(self, key: str):
        """Value of the current evidence (a dict or an object)."""
        evidence = self.current_evidence
        if isinstance(evidence, dict):
            return evidence.get(key)
        return getattr(evidence, key, None)

    def _prepare_extraction(self, extractor: BaseExtractor) -> _PreparedExtraction:
        """
        Do what every run of one extractor needs before its worker is created:
        mount the evidence on demand, ask the extractor whether it can run,
        and create its output folder.

        Shared by a run from this tab and an unattended run. Existing output
        is left to the caller: over output that a run would reuse, one asks
        the user, the other does not start; output of a run that ended with
        error or cancelled is deleted by both (_remove_unusable_output).

        Raises:
            _ExtractionNotPrepared: The run cannot start; the caller reports it.
        """
        # - evidence_source_path: Path-based extractors (bulk_extractor) - no FS mount needed
        # - evidence_fs: Filesystem-based extractors (browser_history, cache, etc.) - needs FS
        run_params = list(inspect.signature(extractor.run_extraction).parameters.keys())
        needs_filesystem = 'evidence_fs' in run_params
        LOGGER.info(
            "Extractor %s run_extraction params: %s, needs_filesystem=%s",
            extractor.metadata.name, run_params, needs_filesystem,
        )

        # Mount evidence filesystem on-demand only if extractor needs it
        evidence_fs = self.evidence_fs
        if needs_filesystem and evidence_fs is None:
            LOGGER.info("Evidence filesystem not mounted, mounting on-demand")
            self.log_message.emit(self.evidence_id, "Mounting evidence filesystem...")
            evidence_fs, mount_message = self._mount_evidence_filesystem()
            if mount_message:
                self.log_message.emit(self.evidence_id, mount_message)
            if evidence_fs is None:
                LOGGER.error("Failed to mount evidence filesystem")
                self._log_not_run(
                    extractor.metadata.name,
                    "The evidence filesystem could not be opened"
                    + (f": {mount_message}" if mount_message else ""),
                    status="error",
                )
                raise _ExtractionNotPrepared("mount", mount_message)
            # Store for future use
            self.evidence_fs = evidence_fs
            LOGGER.info("Evidence filesystem mounted: %s", type(evidence_fs).__name__)
            self.log_message.emit(self.evidence_id, f"Evidence filesystem mounted ({type(evidence_fs).__name__})")

        evidence_id = self._evidence_value("id")
        evidence_label = self._evidence_value("label")
        evidence_source_path = self._evidence_value("source_path")
        if evidence_source_path and isinstance(evidence_source_path, str):
            evidence_source_path = Path(evidence_source_path)

        # Call can_run_extraction with the parameter it expects
        can_run_params = inspect.signature(extractor.can_run_extraction).parameters
        try:
            if 'evidence_source_path' in can_run_params:
                LOGGER.info("Checking if %s can run (evidence_source_path=%s)", extractor.metadata.name, evidence_source_path)
                can_run, reason = extractor.can_run_extraction(evidence_source_path)
            else:
                # Default: evidence_fs (for modular extractors)
                LOGGER.info("Checking if %s can run (evidence_fs=%s)", extractor.metadata.name, evidence_fs)
                can_run, reason = extractor.can_run_extraction(evidence_fs)
        except Exception as exc:
            # Answered as "cannot run", with the error as the reason (#220)
            LOGGER.warning("The extraction check of %s failed", extractor.metadata.name, exc_info=True)
            can_run, reason = False, check_failed_reason(exc)
            check_failed = True
        else:
            check_failed = False
        if not can_run:
            LOGGER.warning("Cannot run %s: %s", extractor.metadata.name, reason)
            # A run that was asked for and refused is recorded (#168); a
            # check that failed is an error, as in Run All
            self._log_not_run(
                extractor.metadata.name, reason, status="error" if check_failed else "skipped"
            )
            raise _ExtractionNotPrepared("cannot_run", reason)

        # Slugify evidence label for filesystem-safe folder name
        output_dir = extractor.get_output_dir(
            Path(self.current_case.workspace_dir),
            slugify_label(evidence_label, evidence_id),
        )
        output_dir.mkdir(parents=True, exist_ok=True)

        return _PreparedExtraction(
            evidence_fs=evidence_fs,
            output_dir=output_dir,
            evidence_id=evidence_id,
            evidence_label=evidence_label,
            evidence_source_path=evidence_source_path,
        )

    def _create_extraction_worker(
        self,
        extractor: BaseExtractor,
        prepared: _PreparedExtraction,
        config: Dict[str, Any],
    ) -> ExtractionWorker:
        """
        Create the worker of one extraction, with the evidence logger.

        Shared by a run from this tab and an unattended run, so both write
        the same process_log row and evidence log.
        """
        # Get evidence logger for persistent logging
        evidence_logger = None
        if self.audit_logger and self.db_manager:
            try:
                # Ensure evidence database exists with migrations (creates process_log table)
                _ = self.db_manager.get_evidence_conn(prepared.evidence_id, prepared.evidence_label)
                evidence_db_path = self.db_manager.evidence_db_path(
                    prepared.evidence_id, prepared.evidence_label
                )
                evidence_logger = self.audit_logger.get_evidence_logger(
                    prepared.evidence_id, evidence_db_path
                )
            except Exception as e:
                LOGGER.warning(f"Could not create evidence logger: {e}")

        return ExtractionWorker(
            extractor,
            prepared.evidence_fs,
            prepared.output_dir,
            config,
            db_manager=self.db_manager,
            evidence_id=prepared.evidence_id,
            evidence_label=prepared.evidence_label,
            evidence_source_path=prepared.evidence_source_path,
            evidence_logger=evidence_logger,
            parent=self
        )

    def _start_extraction_worker(
        self,
        extractor: BaseExtractor,
        worker: ExtractionWorker,
        *,
        note: str = "",
    ) -> None:
        """Register and start the worker of one extraction (signals connected by the caller)."""
        self._active_workers[extractor.metadata.name] = worker

        self.extraction_started.emit(extractor.metadata.display_name)
        self.log_message.emit(
            self.evidence_id, f"Starting extraction: {extractor.metadata.display_name}{note}"
        )

        # Extractions may write to the evidence DB (process_log, direct
        # imports); issue #63.
        self._open_stats_write_scope(worker, close_on_thread_end=True)
        try:
            worker.start()
        except Exception:
            self._close_stats_write_scopes(worker)
            if self._active_workers.get(extractor.metadata.name) is worker:
                self._active_workers.pop(extractor.metadata.name, None)
            raise

    def _finish_extraction(
        self,
        extractor: BaseExtractor,
        worker: ExtractionWorker,
        success: bool,
        message: str,
    ) -> None:
        """
        Clean up after the worker of one extraction and tell the other tabs.

        Shared by a run from this tab and an unattended run.
        """
        # Remove worker (a later run of the same extractor may have replaced it)
        if self._active_workers.get(extractor.metadata.name) is worker:
            self._active_workers.pop(extractor.metadata.name, None)
        worker.wait()
        self._close_stats_write_scopes(worker)

        self.extraction_finished.emit(extractor.metadata.display_name, bool(success), message)
        self.log_message.emit(self.evidence_id, message)

        # Refresh UI to show updated status (also the extractor's status row)
        if extractor.metadata.name in self._status_row_layouts:
            self._stale_status_rows.add(extractor.metadata.name)
        self.refresh_status()

        # If this extractor doesn't have a separate ingestion step, it imported data directly
        # Emit data_changed so other tabs can refresh
        if success and not extractor.metadata.can_ingest:
            self.data_changed.emit()

    def _run_extraction(self, extractor: BaseExtractor):
        """Run extraction in background worker."""
        LOGGER.info(f"_run_extraction called for {extractor.metadata.name}")

        # Validation
        if not self.current_case or not self.current_evidence:
            LOGGER.warning("No case or evidence - showing warning dialog")
            QMessageBox.warning(
                self,
                "No Case/Evidence",
                "Please load a case and select evidence first."
            )
            return

        try:
            prepared = self._prepare_extraction(extractor)
        except _ExtractionNotPrepared as exc:
            if exc.kind == "mount":
                QMessageBox.critical(
                    self,
                    "Mount Failed",
                    "Failed to mount evidence filesystem.\n\nCannot run extraction."
                )
            else:
                QMessageBox.warning(
                    self,
                    "Cannot Run Extraction",
                    plain_text(f"{extractor.metadata.display_name} cannot run:\n\n{exc.reason}")
                )
            return

        output_dir = prepared.output_dir

        # Get config from extractor instance (saved by Configure dialog)
        config = getattr(extractor, '_config', {})

        # Check for existing output files
        if output_dir.exists():
            # Check if extractor has output that a run would reuse; output of
            # a run that ended with error or cancelled is not (#96)
            has_output = False
            try:
                has_output = has_reusable_output(extractor, output_dir)
            except Exception as e:
                LOGGER.warning(f"Error checking existing output: {e}")

            if has_output:
                # Ask user what to do
                reply = QMessageBox.question(
                    self,
                    "Output Files Exist",
                    plain_text(f"{extractor.metadata.display_name} has already been run.\n\n"
                    f"Output directory: {output_dir.name}\n\n"
                    "Do you want to overwrite the existing output files?\n\n"
                    "• Yes: Delete existing output and re-run extraction\n"
                    "• No: Cancel extraction"),
                    QMessageBox.Yes | QMessageBox.No,
                    QMessageBox.No  # Default to No for safety
                )

                if reply == QMessageBox.No:
                    LOGGER.info("User cancelled extraction (existing output)")
                    return

                # User chose Yes - delete existing output
                try:
                    LOGGER.info(f"Deleting existing output directory: {output_dir}")
                    self.log_message.emit(self.evidence_id, f"Deleting existing output: {output_dir.name}")
                    shutil.rmtree(output_dir)
                    output_dir.mkdir(parents=True, exist_ok=True)
                    self.log_message.emit(self.evidence_id, "Existing output deleted, starting fresh extraction")

                    # Force overwrite mode in config (in case deletion didn't fully work)
                    config = dict(config)  # Make a copy
                    config['output_reuse_policy'] = 'overwrite'

                except Exception as e:
                    LOGGER.error(f"Failed to delete existing output: {e}")
                    QMessageBox.critical(
                        self,
                        "Error",
                        plain_text(f"Failed to delete existing output:\n\n{e}\n\nCannot continue.")
                    )
                    return
            else:
                try:
                    self._remove_unusable_output(extractor, output_dir)
                except OSError as e:
                    LOGGER.error(f"Failed to delete the output of the last run: {e}")
                    QMessageBox.critical(
                        self,
                        "Error",
                        plain_text(f"Failed to delete the output of the last run:\n\n{e}\n\nCannot continue.")
                    )
                    return

        # Create progress dialog
        progress = QProgressDialog(
            plain_text(f"Running {extractor.metadata.display_name}...\n\nInitializing..."),
            "Cancel",
            0, 0,  # Indeterminate
            self
        )
        progress.setWindowModality(Qt.WindowModal)
        progress.setMinimumDuration(0)
        progress.show()

        # Create worker
        worker = self._create_extraction_worker(extractor, prepared, config)

        # What the extractor reports with on_error (the reason of a run that
        # ends with an error, #153), and whether the exception of the worker
        # has been shown already: one message box per run
        run_errors: Dict[str, Any] = {"reported": [], "shown": False}

        # Connect signals
        worker.callbacks.progress.connect(
            lambda cur, tot, msg: self._on_extraction_progress(progress, cur, tot, msg)
        )
        worker.callbacks.log_message.connect(
            lambda msg, level: self._on_extraction_log(progress, extractor, msg, level)
        )
        worker.callbacks.step.connect(
            lambda step: progress.setLabelText(plain_text(f"{extractor.metadata.display_name}\n\n{step}"))
        )
        worker.callbacks.error.connect(
            lambda error, details: run_errors["reported"].append((error, details))
        )
        worker.finished.connect(
            lambda success: self._on_extraction_finished(extractor, progress, worker, success, run_errors)
        )
        worker.error.connect(
            lambda err: self._on_extraction_error(extractor, progress, worker, err, run_errors)
        )

        # Handle cancel
        progress.canceled.connect(worker.cancel)

        # Store and start
        self._start_extraction_worker(extractor, worker)

    # ─── Unattended run (issue #104) ──────────────────────────────────

    def run_extractor_unattended(
        self,
        extractor_name: str,
        *,
        progress_title: str,
        progress_text: str,
    ) -> UnattendedRunOutcome:
        """
        Run the extraction of one extractor without the dialogs of a manual
        run, and wait for it (GUI thread).

        Used for the automatic file list generation when an image is added.
        The run is prepared, started and finished by the same methods as a
        run from this tab (_prepare_extraction, _create_extraction_worker,
        _start_extraction_worker, _finish_extraction), so it leaves the same
        records: process_log row, evidence log, statistics run and the
        extractor's manifest. Nothing is asked or reported in a message box;
        the caller gets the outcome and decides what to show. Output that a
        run would reuse is never deleted: an extractor that has such output
        is not started. Output of a run that ended with error or cancelled
        is deleted first, as Run Extraction does (#96).

        A progress dialog with Cancel is shown and the UI stays responsive.
        After Cancel the method returns at once; the worker stops at its next
        cancellation check and is cleaned up when it ends.

        Args:
            extractor_name: Registry name of the extractor (metadata.name)
            progress_title: Window title of the progress dialog
            progress_text: First line of the progress dialog

        Returns:
            UnattendedRunOutcome ("success", "partial" when the extractor's
            manifest.json says so, "failed" with the error, "cancelled")
        """
        def failed(error: str) -> UnattendedRunOutcome:
            LOGGER.warning("Unattended run of %s did not succeed: %s", extractor_name, error)
            return UnattendedRunOutcome("failed", error)

        def not_started(error: str) -> UnattendedRunOutcome:
            # No worker ran, so nothing else records this in the case
            self.log_unattended_run(
                extractor_name, f"Automatic run not started: {error}", "warning"
            )
            return failed(error)

        extractor = self.registry.get(extractor_name)
        if extractor is None:
            return not_started(f"The extractor '{extractor_name}' is not available.")
        if not self.current_case or not self.current_evidence:
            return not_started("No case or evidence is loaded.")
        if extractor.metadata.name in self._active_workers:
            return not_started(f"{extractor.metadata.display_name} is already running.")

        display_name = extractor.metadata.display_name

        progress = QProgressDialog(plain_text(progress_text), "Cancel", 0, 0, self.window())
        progress.setWindowTitle(shown_text(progress_title))
        progress.setWindowModality(Qt.WindowModal)
        progress.setMinimumDuration(0)
        progress.show()
        QApplication.processEvents()

        # Shared with the slots below; "waiting" is False once this method
        # has returned, so a worker that ends later leaves the dialog alone.
        state: Dict[str, Any] = {
            "done": False, "success": False, "waiting": True, "cancelled": False,
            "errors": [], "exception": "",
        }

        try:
            try:
                prepared = self._prepare_extraction(extractor)
            except _ExtractionNotPrepared as exc:
                if exc.kind == "mount":
                    return not_started(
                        "The evidence could not be opened."
                        + (f"\n{exc.reason}" if exc.reason else "")
                    )
                return not_started(f"{display_name} cannot run: {exc.reason}")

            if has_reusable_output(extractor, prepared.output_dir):
                return not_started(
                    f"{display_name} has output from an earlier run. "
                    "Run it from the Extraction tab to replace the output."
                )
            try:
                self._remove_unusable_output(extractor, prepared.output_dir)
            except OSError as exc:
                return not_started(f"The output of the last run could not be deleted: {exc}")

            worker = self._create_extraction_worker(
                extractor, prepared, getattr(extractor, "_config", {})
            )

            def on_step(step: str) -> None:
                if state["waiting"]:
                    progress.setLabelText(plain_text(f"{progress_text}\n\n{step}"))

            worker.callbacks.step.connect(on_step)
            worker.callbacks.log_message.connect(
                lambda msg, level: self.log_message.emit(
                    self.evidence_id, f"[{extractor.metadata.name}] {msg}"
                )
            )
            worker.callbacks.error.connect(
                lambda error, details: state["errors"].append((error, details))
            )
            worker.error.connect(lambda err: state.__setitem__("exception", err))
            worker.finished.connect(
                lambda success: self._on_unattended_run_finished(extractor, worker, success, state)
            )

            self.log_unattended_run(
                extractor.metadata.name, "Automatic run started (not started by the user)"
            )
            self._start_extraction_worker(extractor, worker, note=" (automatic)")

            # Wait while keeping the UI responsive
            while not state["done"]:
                QApplication.processEvents()
                if state["done"]:
                    break
                if progress.wasCanceled():
                    state["cancelled"] = True
                    worker.cancel()
                    self.log_unattended_run(
                        extractor.metadata.name, "Automatic run cancelled by the user", "warning"
                    )
                    return UnattendedRunOutcome("cancelled")
                if worker.wait(50):
                    # The thread has ended: deliver its queued signals. If
                    # it ended without reporting a result, count it as failed.
                    QApplication.processEvents()
                    if not state["done"]:
                        self._on_unattended_run_finished(extractor, worker, False, state)

            if state["success"]:
                # The run ended; its manifest.json says whether it is complete
                if _manifest_status(prepared.output_dir) == "partial":
                    return UnattendedRunOutcome("partial", output_dir=prepared.output_dir)
                return UnattendedRunOutcome("success", output_dir=prepared.output_dir)

            error = "\n\n".join(
                f"{title}\n{details}" if details else title
                for title, details in state["errors"]
            )
            if not error and state["exception"]:
                error = state["exception"]
            return failed(error or f"{display_name} failed. The log of the evidence has the details.")
        finally:
            state["waiting"] = False
            progress.close()

    def _remove_unusable_output(self, extractor: BaseExtractor, output_dir: Path) -> None:
        """
        Delete the output of the last run if it ended with error or cancelled.

        Such output is not reused (#96), and a new run must not leave files
        of it in the folder without an entry in the new manifest. Output of
        any other run, and a folder without a manifest (for example the
        partial manifest from which Chromium Cache resumes an interrupted
        run), is left as it is. The deletion is written to the evidence log.

        Raises:
            OSError: The folder could not be deleted.
        """
        not_reused = not_reused_message(output_dir)
        if not not_reused:
            return
        extractor_name = extractor.metadata.name
        LOGGER.info("Deleting output of the last %s run: %s", extractor_name, output_dir)
        shutil.rmtree(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        message = f"{not_reused}; deleted {output_dir.name} before extracting again"
        if self.evidence_logger is not None:
            try:
                self.evidence_logger.log_message(message, "warning", extractor_name)
            except Exception as exc:
                LOGGER.warning("Could not write to the evidence log: %s", exc)
        self.log_message.emit(self.evidence_id, f"[{extractor_name}] {message}")

    def _log_not_run(
        self, extractor_name: str, reason: str, *, status: str = "skipped",
        run_id: Optional[str] = None,
    ) -> None:
        """
        Write the process_log row of a run that was asked for and did not
        run (#168): refused (``skipped``) or not started on an error
        (``error``). ``extractor_name`` is ``<name>:ingest`` for an
        ingestion; ``run_id`` the run it belonged to (a new id without one).
        """
        if self.evidence_logger is None:
            return
        try:
            self.evidence_logger.log_not_run(
                extractor_name, run_id or new_run_id(), reason or "", status=status
            )
        except Exception:
            LOGGER.warning(
                "Could not record in process_log that %s did not run", extractor_name, exc_info=True
            )

    def log_unattended_run(self, extractor_name: str, message: str, level: str = "info") -> None:
        """
        Write a line about an unattended run to the evidence log and the log panel.

        For what the worker does not record itself: that the run was started
        automatically, that it was not started (and why), that it was
        cancelled. Without it, the case would not say why an evidence has no
        file list.
        """
        # One line per note: a reason can have several lines
        message = " ".join(part.strip() for part in str(message).splitlines() if part.strip())
        if self.evidence_logger is not None:
            try:
                self.evidence_logger.log_message(message, level, extractor_name)
            except Exception as exc:
                LOGGER.warning("Could not write to the evidence log: %s", exc)
        self.log_message.emit(self.evidence_id, f"[{extractor_name}] {message}")

    def _on_unattended_run_finished(
        self,
        extractor: BaseExtractor,
        worker: ExtractionWorker,
        success: bool,
        state: Dict[str, Any],
    ) -> None:
        """Finish an unattended run once (also one that ends after Cancel)."""
        if state["done"]:
            return
        state["done"] = True
        state["success"] = bool(success)

        display_name = extractor.metadata.display_name
        if success:
            message = f"{display_name} extraction completed successfully."
        elif getattr(worker, "ended_cancelled", False) or (
            state["cancelled"] and not state["errors"] and not state["exception"]
        ):
            # The worker recorded the run as cancelled (#190)
            message = f"{display_name} extraction stopped after Cancel."
        else:
            # Also a run that failed for another reason before it reached a
            # cancellation check: the caller has returned "cancelled" by then
            message = f"{display_name} extraction failed."
        self._finish_extraction(extractor, worker, bool(success), message)

    def _run_ingestion(self, extractor: BaseExtractor):
        """Run ingestion in background worker."""
        # Validation
        if not self.current_case or not self.current_evidence:
            QMessageBox.warning(
                self,
                "No Case/Evidence",
                "Please load a case and select evidence first."
            )
            return

        if not self.db_manager:
            QMessageBox.warning(
                self,
                "No Database Manager",
                "Database manager not available. Cannot run ingestion."
            )
            return

        # Get output directory
        # current_evidence is a dict, not an object
        evidence_id = self.current_evidence.get("id") if isinstance(self.current_evidence, dict) else self.current_evidence.id
        evidence_label = self.current_evidence.get("label") if isinstance(self.current_evidence, dict) else getattr(self.current_evidence, "label", None)

        # Slugify evidence label for filesystem-safe folder name
        evidence_slug = slugify_label(evidence_label, evidence_id)

        output_dir = extractor.get_output_dir(
            Path(self.current_case.workspace_dir),
            evidence_slug
        )

        # Output of a run that ended with error or cancelled is not ingested (#96)
        unusable_status = unusable_run_status(output_dir)
        if unusable_status:
            # A run that was asked for and refused is recorded (#168)
            self._log_not_run(
                f"{extractor.metadata.name}:ingest",
                unusable_output_message(extractor.metadata.display_name, unusable_status),
                run_id=ingestion_run_id(extractor, output_dir),
            )
            QMessageBox.warning(
                self,
                "Cannot Run Ingestion",
                plain_text(unusable_output_message(
                    extractor.metadata.display_name, unusable_status, last_run_notes(output_dir)
                ))
            )
            return

        # Check if can run; a check that raises is answered as "cannot run",
        # with the error as the reason (#220)
        try:
            can_run, reason = extractor.can_run_ingestion(output_dir)
        except Exception as exc:
            LOGGER.warning("The ingestion check of %s failed", extractor.metadata.name, exc_info=True)
            can_run, reason = False, check_failed_reason(exc)
            check_failed = True
        else:
            check_failed = False
        if not can_run:
            self._log_not_run(
                f"{extractor.metadata.name}:ingest", reason, run_id=ingestion_run_id(extractor, output_dir),
                status="error" if check_failed else "skipped",
            )
            QMessageBox.warning(
                self,
                "Cannot Run Ingestion",
                plain_text(f"{extractor.metadata.display_name} cannot ingest:\n\n{reason}")
            )
            return

        # Get config from extractor instance (saved by Configure dialog)
        config = getattr(extractor, '_config', {})

        # Create progress dialog
        progress = QProgressDialog(
            plain_text(f"Ingesting {extractor.metadata.display_name}...\n\nInitializing..."),
            "Cancel",
            0, 0,  # Indeterminate
            self
        )
        progress.setWindowModality(Qt.WindowModal)
        progress.setMinimumDuration(0)
        progress.show()

        # Get evidence logger for persistent logging
        evidence_logger = None
        if self.audit_logger and self.db_manager:
            try:
                # Ensure evidence database exists with migrations (creates process_log table)
                _ = self.db_manager.get_evidence_conn(evidence_id, evidence_label)
                evidence_db_path = self.db_manager.evidence_db_path(evidence_id, evidence_label)
                evidence_logger = self.audit_logger.get_evidence_logger(evidence_id, evidence_db_path)
            except Exception as e:
                LOGGER.warning(f"Could not create evidence logger for ingestion: {e}")

        # Create worker
        worker = IngestionWorker(
            extractor,
            output_dir,
            self.db_manager,
            evidence_id,
            evidence_label,
            config,
            evidence_logger=evidence_logger,
            parent=self
        )

        # Connect signals
        worker.callbacks.progress.connect(
            lambda cur, tot, msg: self._on_extraction_progress(progress, cur, tot, msg)
        )

        # Store reference to progress dialog for log updates
        self._current_progress_dialog = progress

        worker.callbacks.log_message.connect(
            lambda msg, level: self._on_ingestion_log(progress, extractor, msg, level)
        )
        worker.callbacks.step.connect(
            lambda step: progress.setLabelText(plain_text(f"{extractor.metadata.display_name}\n\n{step}"))
        )
        worker.finished.connect(
            lambda success, counts: self._on_ingestion_finished(extractor, progress, worker, success, counts)
        )
        worker.error.connect(
            lambda err: self._on_ingestion_error(extractor, progress, worker, err)
        )

        # Handle cancel
        progress.canceled.connect(worker.cancel)

        # Store and start
        self._active_workers[extractor.metadata.name] = worker

        self.log_message.emit(self.evidence_id, f"Starting ingestion: {extractor.metadata.display_name}")
        self.log_message.emit(self.evidence_id, f"Output directory: {output_dir}")
        self.log_message.emit(self.evidence_id, f"Evidence ID: {evidence_id}")

        # Ingestion writes to the evidence DB (issue #63)
        self._open_stats_write_scope(worker, close_on_thread_end=True)
        try:
            worker.start()
        except Exception:
            self._close_stats_write_scopes(worker)
            raise

    def _on_extraction_log(self, progress: QProgressDialog, extractor, msg: str, level: str):
        """Handle log messages during extraction - show in both dialog and log panel."""
        # Send to log panel
        self.log_message.emit(self.evidence_id, f"[{extractor.metadata.name}] {msg}")

        # Update progress dialog with all messages for extraction (more verbose than ingestion)
        # Get current label
        current_text = _progress_label_text(progress)
        lines = current_text.split('\n')

        # Keep header (first line with extractor name)
        if lines:
            header = lines[0]

            # Keep only last 5 detail lines to prevent dialog from growing too large
            detail_lines = [line for line in lines[1:] if line.strip()]
            detail_lines.append(msg)

            # Keep last 5 messages for extraction (more verbose)
            detail_lines = detail_lines[-5:]

            # Rebuild label
            new_text = header + '\n\n' + '\n'.join(detail_lines)
            progress.setLabelText(plain_text(new_text))

    def _on_ingestion_log(self, progress: QProgressDialog, extractor, msg: str, level: str):
        """Handle log messages during ingestion - show in both dialog and log panel."""
        # Send to log panel
        self.log_message.emit(self.evidence_id, f"[{extractor.metadata.name}] {msg}")

        # Update progress dialog with important messages
        # Show progress updates, batch operations, and completion messages
        important_keywords = [
            'Processed', 'Imported', 'Inserting', 'Reading',
            'complete', 'Skipped', 'Successfully', '📄', '✓', '✅', '🎉'
        ]

        if any(keyword in msg for keyword in important_keywords):
            # Get current label
            current_text = _progress_label_text(progress)
            lines = current_text.split('\n')

            # Keep header (first line with extractor name)
            if lines:
                header = lines[0]

                # Keep only last 3 detail lines to prevent dialog from growing too large
                detail_lines = [line for line in lines[1:] if line.strip()]
                detail_lines.append(msg)

                # Keep last 4 messages (more context)
                detail_lines = detail_lines[-4:]

                # Rebuild label
                new_text = header + '\n\n' + '\n'.join(detail_lines)
                progress.setLabelText(plain_text(new_text))

    def _on_extraction_progress(self, progress: QProgressDialog, current: int, total: int, message: str):
        """Update progress dialog."""
        if total > 0:
            progress.setMaximum(total)
            progress.setValue(current)

        if message:
            current_text = _progress_label_text(progress)
            # Keep extractor name on first line, update message on second line
            lines = current_text.split('\n')
            if len(lines) >= 2:
                progress.setLabelText(plain_text(f"{lines[0]}\n\n{message}"))
            else:
                progress.setLabelText(plain_text(f"{current_text}\n{message}"))

    def _on_extraction_finished(
        self,
        extractor: BaseExtractor,
        progress: QProgressDialog,
        worker: ExtractionWorker,
        success: bool,
        run_errors: Optional[Dict[str, Any]] = None,
    ):
        """Handle extraction completion.

        A run that failed with the errors the extractor reported (on_error,
        collected in ``run_errors``) shows them in the log panel and in one
        message box, unless the worker's exception was shown already. A run
        that reported none shows no message box, and neither does a run that
        Cancel reached (#190): the worker recorded it as cancelled, and the
        log panel says so.
        """
        progress.close()

        if getattr(worker, "ended_cancelled", False):
            # What the extractor reported goes to the log panel, without a box
            for error, details in (run_errors or {}).get("reported", []):
                reason = f"{error}: {details}" if details else str(error)
                self.log_message.emit(self.evidence_id, f"[{extractor.metadata.name}] {reason}")
            if getattr(worker, "output_unmarked", False):
                outcome = OUTPUT_UNMARKED_TEXT
            else:
                outcome = OUTPUT_MARKED_TEXT
            self._finish_extraction(
                extractor, worker, False,
                f"{extractor.metadata.display_name} extraction cancelled; {outcome}.",
            )
            return

        reasons: List[str] = []
        if not success and run_errors:
            reasons = [
                f"{error}: {details}" if details else str(error)
                for error, details in run_errors["reported"]
            ]
            for reason in reasons:
                self.log_message.emit(self.evidence_id, f"[{extractor.metadata.name}] {reason}")

        if success:
            message = f"{extractor.metadata.display_name} extraction completed successfully."
        else:
            message = f"{extractor.metadata.display_name} extraction failed."
        self._finish_extraction(extractor, worker, success, message)

        if success:
            QMessageBox.information(
                self,
                "Extraction Complete",
                plain_text(f"{extractor.metadata.display_name} completed.\n\n"
                "Output files have been written. "
                "Click 'Ingest Results' to load data into the database.")
            )
        elif reasons and not run_errors["shown"]:
            run_errors["shown"] = True
            QMessageBox.critical(
                self,
                "Extraction Failed",
                plain_text(f"{extractor.metadata.display_name} failed:\n\n" + "\n\n".join(reasons))
            )

    def _on_extraction_error(
        self,
        extractor: BaseExtractor,
        progress: QProgressDialog,
        worker: ExtractionWorker,
        error: str,
        run_errors: Optional[Dict[str, Any]] = None,
    ):
        """Handle extraction error (an exception of the extractor)."""
        if run_errors is not None:
            # The finished signal that follows shows no second message box
            run_errors["shown"] = True
        progress.close()

        # Remove worker
        self._active_workers.pop(extractor.metadata.name, None)
        worker.wait()
        self._close_stats_write_scopes(worker)

        message = f"{extractor.metadata.display_name} extraction failed: {error}"
        self.extraction_finished.emit(extractor.metadata.display_name, False, error)
        self.log_message.emit(self.evidence_id, message)

        QMessageBox.critical(
            self,
            "Extraction Failed",
            plain_text(
                f"{extractor.metadata.display_name} failed:\n\n{_shortened(error)}\n\n"
                "processing.log has the details."
            )
        )

    def _on_ingestion_finished(
        self,
        extractor: BaseExtractor,
        progress: QProgressDialog,
        worker: IngestionWorker,
        success: bool,
        counts: Dict[str, int]
    ):
        """
        Handle the end of an ingestion: what the result's status says.

        ``counts`` is the ``IngestionResult`` of the worker. ``success`` and
        ``partial`` changed the database, ``error`` and ``cancelled`` left
        it as it was.
        """
        progress.close()

        # Remove worker
        self._active_workers.pop(extractor.metadata.name, None)
        worker.wait()
        self._close_stats_write_scopes(worker)

        # A stand-in worker gives a plain dict: read it by ``success``. (Not by
        # the truth value of ``counts``: a failed result is false.)
        if isinstance(counts, IngestionResult):
            result = counts
        else:
            result = as_ingestion_result(counts if success else False)
        name = extractor.metadata.display_name
        counts_str = "\n".join(f"  {line}" for line in result.count_lines())
        # What the ingestion did to earlier rows, tags and pictures: shown in
        # the message, so that removed tags are not only in the log
        changes = result.change_lines()
        changes_str = ("\n\n" + "\n".join(changes)) if changes else ""
        unchanged = "The database was not changed; the rows of an earlier ingestion stay."

        if result.status == IngestionStatus.CANCELLED:
            self.log_message.emit(self.evidence_id, f"{name} ingestion cancelled. {unchanged}")
            return

        if result.status == IngestionStatus.ERROR:
            # The error of an exception on one line, here where it is shown:
            # result.error is also the reason stored in process_log (#235)
            error = " ".join(result.error.split()) if result.raised else result.error
            self.log_message.emit(self.evidence_id, f"{name} ingestion failed: {error}")
            details = "\n\nprocessing.log has the details." if result.raised else ""
            QMessageBox.critical(
                self,
                "Ingestion Failed",
                plain_text(f"{name} failed:\n\n{_shortened(error)}\n\n{unchanged}{details}")
            )
            return

        if result.status == IngestionStatus.PARTIAL:
            missing = "\n".join(f"  {_shortened(item, 300)}" for item in result.missing[:_MISSING_SHOWN])
            if len(result.missing) > _MISSING_SHOWN:
                missing += f"\n  ... and {len(result.missing) - _MISSING_SHOWN} more (see the log)"
            self.log_message.emit(
                self.evidence_id,
                f"{name} ingestion partial:\n{counts_str}\nNot ingested:\n{missing}{changes_str}"
            )
            QMessageBox.warning(
                self,
                "Ingestion Partial",
                plain_text(
                    f"{name} ingested what could be read.\n\n{counts_str}\n\n"
                    f"Not ingested:\n{missing}{changes_str}"
                )
            )
        else:
            self.log_message.emit(self.evidence_id, f"{name} ingestion completed:\n{counts_str}{changes_str}")
            QMessageBox.information(
                self,
                "Ingestion Complete",
                plain_text(f"{name} completed.\n\n{counts_str}{changes_str}")
            )

        # Refresh UI to show updated status
        self.refresh_status()

        # Emit signal so other tabs can refresh their data
        self.data_changed.emit()

    def _on_ingestion_error(
        self,
        extractor: BaseExtractor,
        progress: QProgressDialog,
        worker: IngestionWorker,
        error: str
    ):
        """Handle ingestion error."""
        progress.close()

        # Remove worker
        self._active_workers.pop(extractor.metadata.name, None)
        worker.wait()
        self._close_stats_write_scopes(worker)

        message = f"{extractor.metadata.display_name} ingestion failed: {error}"
        self.log_message.emit(self.evidence_id, message)

        QMessageBox.critical(
            self,
            "Ingestion Failed",
            plain_text(
                f"{extractor.metadata.display_name} failed:\n\n{_shortened(error)}\n\n"
                "processing.log has the details."
            )
        )

    def _import_bulk_extractor_data(self, extractor: BaseExtractor):
        """
        Import existing bulk_extractor output files.

        Opens a file dialog to select folder or files, validates them,
        copies to output directory, and refreshes status.
        """
        from PySide6.QtWidgets import QFileDialog
        import shutil

        # Validation
        if not self.current_case or not self.current_evidence:
            QMessageBox.warning(
                self,
                "No Case/Evidence",
                "Please load a case and select evidence first."
            )
            return

        # Get output directory
        evidence_id = self.current_evidence.get("id") if isinstance(self.current_evidence, dict) else self.current_evidence.id
        evidence_label = self.current_evidence.get("label") if isinstance(self.current_evidence, dict) else getattr(self.current_evidence, "label", None)

        # Slugify evidence label for filesystem-safe folder name
        evidence_slug = slugify_label(evidence_label, evidence_id)

        output_dir = extractor.get_output_dir(
            Path(self.current_case.workspace_dir),
            evidence_slug
        )

        # Ask user what they want to import with custom button labels
        msg_box = PlainMessageBox(self)
        msg_box.setWindowTitle("Import bulk_extractor Output")
        msg_box.setText("What would you like to import?")
        msg_box.setInformativeText(
            "• Click 'Folder' to select a FOLDER containing bulk_extractor output\n"
            "• Click 'File' to select individual FILES"
        )
        msg_box.setIcon(QMessageBox.Question)

        # Custom buttons
        folder_btn = msg_box.addButton("Folder", QMessageBox.YesRole)
        file_btn = msg_box.addButton("File", QMessageBox.NoRole)
        cancel_btn = msg_box.addButton("Cancel", QMessageBox.RejectRole)

        msg_box.setDefaultButton(folder_btn)
        msg_box.exec()

        clicked = msg_box.clickedButton()

        if clicked == cancel_btn:
            return

        # Known bulk_extractor output files
        valid_extensions = [".txt"]
        known_files = [
            "url.txt", "email.txt", "domain.txt", "ip.txt",
            "telephone.txt", "ccn.txt", "bitcoin.txt", "ether.txt"
        ]

        files_to_import = []

        if clicked == folder_btn:
            # Select folder
            folder = QFileDialog.getExistingDirectory(
                self,
                "Select Folder with bulk_extractor Output",
                "",
                QFileDialog.ShowDirsOnly
            )

            if not folder:
                return

            folder_path = Path(folder)
            txt_files = list(folder_path.glob("*.txt"))
            files_to_import.extend(txt_files)

        else:
            # Select files
            files, _ = QFileDialog.getOpenFileNames(
                self,
                "Select bulk_extractor Output Files",
                "",
                "Text Files (*.txt);;All Files (*)"
            )

            if not files:
                return

            files_to_import = [Path(f) for f in files]

        if not files_to_import:
            QMessageBox.warning(
                self,
                "No Files Found",
                "No bulk_extractor output files (.txt) found in selection."
            )
            return

        # Filter to known bulk_extractor files
        recognized = [f for f in files_to_import if f.name in known_files]

        if not recognized:
            QMessageBox.warning(
                self,
                "No Recognized Files",
                plain_text(f"No recognized bulk_extractor output files found.\n\n"
                f"Expected files: {', '.join(known_files)}")
            )
            return

        # Check for existing files
        output_dir.mkdir(parents=True, exist_ok=True)
        existing = [f for f in recognized if (output_dir / f.name).exists()]

        if existing:
            # Ask for confirmation to overwrite
            existing_names = "\n".join([f"  • {f.name}" for f in existing])
            reply = QMessageBox.question(
                self,
                "Overwrite Existing Files?",
                plain_text(f"The following files already exist in the output directory:\n\n{existing_names}\n\n"
                f"Do you want to overwrite them?"),
                QMessageBox.Yes | QMessageBox.No,
                QMessageBox.No
            )

            if reply == QMessageBox.No:
                return

        # Copy files
        try:
            copied_count = 0
            for src_file in recognized:
                dest_file = output_dir / src_file.name
                shutil.copy2(src_file, dest_file)
                copied_count += 1
                self.log_message.emit(self.evidence_id, f"Imported: {src_file.name}")

            # Show success message
            file_list = "\n".join([f"  • {f.name}" for f in recognized])
            QMessageBox.information(
                self,
                "Import Successful",
                plain_text(f"Successfully imported {copied_count} file(s):\n\n{file_list}\n\n"
                f"You can now click 'Ingest Results' to import the data into the database.")
            )

            # Refresh UI to update status widget
            self.refresh_status()

        except Exception as e:
            QMessageBox.critical(
                self,
                "Import Failed",
                plain_text(f"Failed to import files:\n\n{e}")
            )
            self.log_message.emit(self.evidence_id, f"Import failed: {e}")

    def _refresh_ui(self):
        """Refresh the UI to update run status widgets with current context."""
        self._refresh_status_rows()

        if not self._run_status_widgets:
            return

        # Update all tracked run status widgets
        for extractor_name, widget in self._run_status_widgets.items():
            status = self._get_run_status_for_extractor(extractor_name)
            widget.update_status(
                extraction_info=status.get("extraction") if status else None,
                ingestion_info=status.get("ingestion") if status else None,
            )

        self.log_message.emit(self.evidence_id, "Run status widgets refreshed")

    def _refresh_status_rows(self) -> None:
        """
        Build the stale status rows (get_status_widget) again.

        A row is stale after the case context was set and after a run of its
        extractor ended. It is built new, with the evidence connection of
        this thread, so it never keeps a connection or an output folder of an
        earlier context. Without a case, evidence or evidence database there
        is no row.
        """
        for name in sorted(self._stale_status_rows):
            layout = self._status_row_layouts.get(name)
            if layout is None:
                continue
            old = self._status_rows.pop(name, None)
            if old is not None:
                layout.removeWidget(old)
                old.deleteLater()

            row = self._build_status_row(name)
            if row is not None:
                layout.addWidget(row)
                self._status_rows[name] = row
        self._stale_status_rows.clear()

    def _build_status_row(self, extractor_name: str) -> Optional[QWidget]:
        """The status widget of one extractor for the current context, or None."""
        extractor = self.registry.get(extractor_name)
        if extractor is None or not self.db_manager or not self.current_case or not self.current_evidence:
            return None
        try:
            evidence_id = self._evidence_value("id")
            evidence_label = self._evidence_value("label")
            if evidence_id is None:
                return None
            # Do not create an evidence database just to show its status
            if self.db_manager.enable_split and not self.db_manager.evidence_db_path(
                evidence_id, evidence_label, create_dirs=False
            ).exists():
                return None

            output_dir = extractor.get_output_dir(
                Path(self.current_case.workspace_dir),
                slugify_label(evidence_label, evidence_id),
            )
            evidence_conn = self.db_manager.get_evidence_conn(evidence_id, evidence_label)
            return extractor.get_status_widget(self, output_dir, evidence_conn, evidence_id)
        except Exception as exc:
            # The status row is optional: the card works without it
            LOGGER.warning("Status row of %s not shown: %s", extractor_name, exc)
            return None

    def _get_run_status_for_extractor(self, extractor_name: str) -> Optional[Dict]:
        """
        Get run status for an extractor from process_log.

        Args:
            extractor_name: Name of the extractor.

        Returns:
            Dict with 'extraction' and 'ingestion' status, or None.
        """
        if not self.db_manager or not self.current_evidence:
            return None

        try:
            evidence_id = (
                self.current_evidence.get("id")
                if isinstance(self.current_evidence, dict)
                else getattr(self.current_evidence, "id", None)
            )
            evidence_label = (
                self.current_evidence.get("label")
                if isinstance(self.current_evidence, dict)
                else getattr(self.current_evidence, "label", None)
            )

            if evidence_id is None:
                return None

            # Resolve database path based on enable_split flag
            if self.db_manager.enable_split:
                db_path = self.db_manager.evidence_db_path(
                    evidence_id, evidence_label, create_dirs=False
                )
            else:
                db_path = self.db_manager.case_db_path

            if not db_path.exists():
                return None

            return get_extractor_run_status(db_path, extractor_name, evidence_id)
        except Exception as e:
            LOGGER.debug("Failed to get run status for %s: %s", extractor_name, e)
            return None

    def set_current_case(self, case, evidence=None, evidence_fs=None, db_manager=None, audit_logger=None):
        """
        Update current case and evidence context.

        Args:
            case: Case object
            evidence: Evidence object (dict with 'source_path', 'partition_index', etc.)
            evidence_fs: Evidence filesystem (pytsk3 or mounted) - optional, can be None
            db_manager: DatabaseManager for creating thread-local connections
            audit_logger: AuditLogger for persistent forensic logging

        Note:
            evidence_fs is optional. Extractors that need filesystem access
            will mount on-demand using mount_evidence_filesystem().
        """
        self.current_case = case
        self.current_evidence = evidence
        self.db_manager = db_manager
        self.evidence_fs = evidence_fs
        self.audit_logger = audit_logger

        # Get evidence logger from audit logger if available
        if audit_logger and evidence and db_manager:
            evidence_id = evidence.get("id") if isinstance(evidence, dict) else getattr(evidence, "id", None)
            evidence_label = evidence.get("label") if isinstance(evidence, dict) else getattr(evidence, "label", None)
            if evidence_id is not None and evidence_label is not None:
                try:
                    # Ensure evidence database exists with migrations applied (creates process_log table)
                    # This must be done BEFORE getting the evidence logger, which writes to process_log
                    _ = db_manager.get_evidence_conn(evidence_id, evidence_label)
                    evidence_db_path = db_manager.evidence_db_path(evidence_id, evidence_label)
                    self.evidence_logger = audit_logger.get_evidence_logger(evidence_id, evidence_db_path)
                except Exception as e:
                    LOGGER.warning(f"Could not get evidence logger: {e}")
                    self.evidence_logger = None
            else:
                self.evidence_logger = None
        else:
            self.evidence_logger = None

        # Test log emission to verify connection
        self.log_message.emit(self.evidence_id, "ExtractionTab: Case context updated")

        # Enable/disable based on context
        self.setEnabled(
            case is not None and
            evidence is not None and
            (evidence_fs is not None or db_manager is not None)
        )

        # Refresh the run status with the new context; its process_log
        # queries wait until the tab is shown (issue #63). The status rows
        # are built again for the new context.
        if case and evidence:
            self.refresh_status(status_rows=True)
        else:
            self._stale_status_rows.update(self._status_row_layouts)

    def mount_evidence_filesystem(self):
        """
        Mount evidence filesystem on-demand (E01 or directory).

        Called by extractors that need filesystem access.
        Uses self.current_evidence to get source_path and partition_index.
        The outcome is written to the log panel.

        Returns:
            EvidenceFS instance (PyEwfTskFS or MountedFS) or None on failure
        """
        fs, message = self._mount_evidence_filesystem()
        if message:
            self.log_message.emit(self.evidence_id, message)
        return fs

    def _mount_evidence_filesystem(self):
        """
        Mount the evidence filesystem and say what happened.

        Returns:
            (EvidenceFS instance or None on failure, message for the log:
            what was mounted, or why it could not be)
        """
        if self.current_evidence is None:
            return None, (
                "⚠️ Cannot mount evidence: no evidence context set"
            )

        from pathlib import Path
        from core.evidence_fs import PyEwfTskFS, MountedFS, find_ewf_segments, is_ewf_first_segment

        # Helper to handle dict/object attribute access
        def get_attr(obj, key, default=None):
            if isinstance(obj, dict):
                return obj.get(key, default)
            return getattr(obj, key, default)

        source_path_str = get_attr(self.current_evidence, 'source_path', '')
        if not source_path_str:
            return None, (
                "⚠️ Evidence has no source_path - cannot mount"
            )

        source_path = Path(source_path_str)

        # Check existence - may fail if file is on encrypted filesystem without key
        try:
            exists = source_path.exists()
        except OSError as e:
            # errno 126 = "Required key not available" (encrypted filesystem)
            if e.errno == 126:
                LOGGER.error(
                    "Encrypted filesystem access denied (errno 126): %s. "
                    "Unlock the encrypted directory or mount it with proper credentials.",
                    source_path
                )
                return None, (
                    f"❌ Cannot access evidence - file is on encrypted filesystem and key not loaded: {source_path}"
                )
            LOGGER.error("OSError accessing evidence path %s: %s", source_path, e)
            return None, f"❌ Cannot access evidence file: {e}"

        if not exists:
            return None, (
                f"⚠️ Evidence source not found: {source_path}. "
                "If the image was moved, use Relink Image beside Remove Evidence."
            )

        # Case 1: Directory - use MountedFS
        if source_path.is_dir():
            try:
                fs = MountedFS(source_path)
                return fs, f"✅ Mounted directory: {source_path}"
            except Exception as e:
                return None, (
                    f"❌ Failed to mount directory {source_path}: {e}"
                )

        # Case 2: E01 image - use PyEwfTskFS
        if is_ewf_first_segment(source_path):
            try:
                # Discover all segments (.E01, .E02, .E03, ...)
                segments = find_ewf_segments(source_path)
                if not segments:
                    return None, (
                        f"❌ No E01 segments found for {source_path}"
                    )

                # Get partition index if specified (None = auto-detect)
                partition_index = get_attr(self.current_evidence, 'partition_index')
                if partition_index is None:
                    partition_index = -1  # Auto-detect

                # Mount filesystem
                fs = PyEwfTskFS(segments, partition_index=partition_index)

                # Log success with partition info
                partition_msg = f" (partition {partition_index})" if partition_index != -1 else " (auto-detected)"
                return fs, (
                    f"✅ Mounted E01: {source_path.name}{partition_msg} - {fs.fs_type}"
                )

            except Exception as e:
                # Log full traceback for debugging
                LOGGER.error("E01 mount error details", exc_info=True)
                return None, (
                    f"❌ Failed to mount E01 {source_path.name}: {e}"
                )

        # Unknown format
        return None, (
            f"⚠️ Unsupported evidence format: {source_path.suffix}"
        )

    def _load_evidence_data(self):
        """Load evidence data (kept for compatibility)."""
        # In modular architecture, this is handled via set_current_case
        pass
