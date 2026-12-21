from __future__ import annotations

from dataclasses import dataclass
from typing import Optional
import csv
from pathlib import Path

from PySide6.QtCore import Qt, QTimer
from PySide6.QtWidgets import (
    QCheckBox,
    QComboBox,
    QHBoxLayout,
    QLineEdit,
    QMenu,
    QPushButton,
    QTableView,
    QVBoxLayout,
    QWidget,
    QTabWidget,
    QFileDialog,
    QMessageBox,
)
from app.common.gui_text import PlainLabel, plain_text, shown_text

from app.common.dialogs.tagging import TagArtifactsDialog
from app.data.case_data import CaseDataAccess
from app.features.os_artifacts.models import (
    AppCompatCacheModel,
    AppExecutionModel,
    IndicatorsTableModel,
    JumpListsTableModel,
    InstalledSoftwareModel,
    ShellbagsModel,
    UserActivityModel,
)
from core.logging import get_logger

LOGGER = get_logger(__name__)

# The types with a subtab of their own (#17, #18): a system has hundreds of
# such rows, far more than of all other types together, so Registry Findings
# leaves them out unless its check box asks for them
OWN_SUBTAB_TYPES = (ShellbagsModel.INDICATOR_TYPE, AppCompatCacheModel.INDICATOR_TYPE)

# What an entry proves, shown above the table (issues #17 and #18)
SHELLBAGS_NOTE = (
    "An entry shows that the folder (or other item of the shell) was shown through the "
    "Windows shell in this user profile: in an Explorer window or, after the "
    "literature, in the Open or Save dialog of a program; or that it lies on the path "
    "to such a folder. The entry stays when the folder no longer exists. It does not "
    "show which files in it were opened. Key Last Written is the time Windows last "
    "wrote the entry's own key, Parent Key Last Written that of the key that holds "
    "the entry: neither is by itself the time the folder was opened. The item times "
    "are those of the folder when the entry was written."
)
APPCOMPATCACHE_NOTE = (
    "An entry shows that the program file was present on the system. It does not "
    "show that the program was run. File Last Modified is the modification time of "
    "the file, not a time of use; a packaged app has none. Position is the place in "
    "the stored list, 0 first; Windows writes the list when it shuts down. The "
    "Executed Flag exists only on Windows Vista to 8.1, and Microsoft does not "
    "describe it: a flag that is not set does not show that the program was not run."
)


@dataclass
class IndicatorFilters:
    indicator_type: str = ""


class OSArtifactsTab(QWidget):
    def __init__(self, case_data: Optional[CaseDataAccess] = None, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self.case_data = case_data
        self.evidence_id: Optional[int] = None
        self.filters = IndicatorFilters()
        # True while rows of OWN_SUBTAB_TYPES are left out of Registry Findings
        self._own_subtab_rows_left_out = False

        # Phase 3: Lazy loading state
        self._data_loaded = False
        self._load_pending = False

        # Stale data flag for lazy refresh after ingestion
        self._data_stale = False

        # DPAPI subtab (created when db_manager is provided)
        self._dpapi_tab: Optional[QWidget] = None
        self._db_manager = None
        self._evidence_label: str = ""

        layout = QVBoxLayout()

        # Create tab widget for Registry and Platform Detections
        self.tabs = QTabWidget()

        # ===== Registry Tab =====
        registry_widget = QWidget()
        registry_layout = QVBoxLayout(registry_widget)

        # Registry filters
        registry_filter_layout = QHBoxLayout()
        registry_filter_layout.addWidget(PlainLabel("Indicator Type"))
        self.type_combo = QComboBox()
        self.type_combo.addItem("All", userData="")
        self.type_combo.currentIndexChanged.connect(self._on_filters_changed)
        registry_filter_layout.addWidget(self.type_combo)

        # Off: the rows of OWN_SUBTAB_TYPES are not in the table, the type
        # list and the export
        self.own_subtab_checkbox = QCheckBox("Show Shellbags and AppCompatCache entries")
        self.own_subtab_checkbox.setToolTip(
            "These entries have their own subtabs. Check to list them here too."
        )
        self.own_subtab_checkbox.toggled.connect(self._on_own_subtab_types_toggled)
        registry_filter_layout.addWidget(self.own_subtab_checkbox)

        # Export button for registry
        export_registry_btn = QPushButton("📄 Export CSV")
        export_registry_btn.clicked.connect(self._export_registry_csv)
        registry_filter_layout.addWidget(export_registry_btn)

        registry_filter_layout.addStretch()
        registry_layout.addLayout(registry_filter_layout)

        # Registry table
        self.model = IndicatorsTableModel(case_data)
        self.table = QTableView()
        self.table.setModel(self.model)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.setSelectionBehavior(QTableView.SelectRows)
        self.table.setSortingEnabled(True)
        registry_layout.addWidget(self.table)

        self.summary_label = PlainLabel("No indicators loaded.")
        registry_layout.addWidget(self.summary_label)

        self.tabs.addTab(registry_widget, "Registry Findings")

        # ===== Jump Lists Tab =====
        self.jump_lists_widget = QWidget()
        jump_lists_layout = QVBoxLayout(self.jump_lists_widget)

        # Jump Lists filters
        jl_filter_layout = QHBoxLayout()
        jl_filter_layout.addWidget(PlainLabel("Browser"))
        self.jl_browser_combo = QComboBox()
        self.jl_browser_combo.addItem("All", userData="")
        self.jl_browser_combo.currentIndexChanged.connect(self._on_jump_lists_filters_changed)
        jl_filter_layout.addWidget(self.jl_browser_combo)

        jl_filter_layout.addWidget(PlainLabel("Pin Status"))
        self.jl_pin_combo = QComboBox()
        self.jl_pin_combo.addItem("All", userData="")
        self.jl_pin_combo.addItem("Recent", userData="recent")
        self.jl_pin_combo.addItem("Pinned", userData="pinned")
        self.jl_pin_combo.currentIndexChanged.connect(self._on_jump_lists_filters_changed)
        jl_filter_layout.addWidget(self.jl_pin_combo)

        self.jl_urls_only_checkbox = QCheckBox("URLs Only")
        self.jl_urls_only_checkbox.stateChanged.connect(self._on_jump_lists_filters_changed)
        jl_filter_layout.addWidget(self.jl_urls_only_checkbox)

        # Export button for Jump Lists
        export_jl_btn = QPushButton("📄 Export CSV")
        export_jl_btn.clicked.connect(self._export_jump_lists_csv)
        jl_filter_layout.addWidget(export_jl_btn)

        jl_filter_layout.addStretch()
        jump_lists_layout.addLayout(jl_filter_layout)

        # Jump Lists table (model initialized later when evidence is set)
        self.jl_model: Optional[JumpListsTableModel] = None
        self.jl_table = QTableView()
        self.jl_table.horizontalHeader().setStretchLastSection(True)
        self.jl_table.setSelectionBehavior(QTableView.SelectRows)
        self.jl_table.setSelectionMode(QTableView.ExtendedSelection)
        self.jl_table.setSortingEnabled(True)
        self.jl_table.doubleClicked.connect(self._on_jump_list_double_clicked)
        self.jl_table.setContextMenuPolicy(Qt.CustomContextMenu)
        self.jl_table.customContextMenuRequested.connect(self._show_jump_lists_context_menu)
        jump_lists_layout.addWidget(self.jl_table)

        self.jl_summary_label = PlainLabel("No Jump List entries loaded.")
        jump_lists_layout.addWidget(self.jl_summary_label)

        self.tabs.addTab(self.jump_lists_widget, "Jump Lists")

        # ===== Installed Applications Tab =====
        self.software_widget = QWidget()
        software_layout = QVBoxLayout(self.software_widget)

        # Software filters
        sw_filter_layout = QHBoxLayout()
        sw_filter_layout.addWidget(PlainLabel("Search"))
        self.sw_search_edit = QLineEdit()
        self.sw_search_edit.setPlaceholderText("Filter by name or publisher...")
        self.sw_search_edit.textChanged.connect(self._on_software_filters_changed)
        sw_filter_layout.addWidget(self.sw_search_edit)

        self.sw_forensic_checkbox = QCheckBox("Forensic Interest Only")
        self.sw_forensic_checkbox.stateChanged.connect(self._on_software_filters_changed)
        sw_filter_layout.addWidget(self.sw_forensic_checkbox)

        # Export button for software
        export_sw_btn = QPushButton("📄 Export CSV")
        export_sw_btn.clicked.connect(self._export_software_csv)
        sw_filter_layout.addWidget(export_sw_btn)

        sw_filter_layout.addStretch()
        software_layout.addLayout(sw_filter_layout)

        # Software table (model initialized later when evidence is set)
        self.sw_model: Optional[InstalledSoftwareModel] = None
        self.sw_table = QTableView()
        self.sw_table.horizontalHeader().setStretchLastSection(True)
        self.sw_table.setSelectionBehavior(QTableView.SelectRows)
        self.sw_table.setSelectionMode(QTableView.ExtendedSelection)
        self.sw_table.setSortingEnabled(True)
        self.sw_table.doubleClicked.connect(self._on_software_double_clicked)
        self.sw_table.setContextMenuPolicy(Qt.CustomContextMenu)
        self.sw_table.customContextMenuRequested.connect(self._show_software_context_menu)
        software_layout.addWidget(self.sw_table)

        self.sw_summary_label = PlainLabel("No installed software loaded.")
        software_layout.addWidget(self.sw_summary_label)

        self.tabs.addTab(self.software_widget, "Installed Applications")

        # ===== Application Execution Tab =====
        self.app_exec_widget = QWidget()
        app_exec_layout = QVBoxLayout(self.app_exec_widget)

        # App Execution filters
        ae_filter_layout = QHBoxLayout()
        ae_filter_layout.addWidget(PlainLabel("Search"))
        self.ae_search_edit = QLineEdit()
        self.ae_search_edit.setPlaceholderText("Filter by application path...")
        self.ae_search_edit.textChanged.connect(self._on_app_execution_filters_changed)
        ae_filter_layout.addWidget(self.ae_search_edit)

        self.ae_forensic_checkbox = QCheckBox("Forensic Interest Only")
        self.ae_forensic_checkbox.stateChanged.connect(self._on_app_execution_filters_changed)
        ae_filter_layout.addWidget(self.ae_forensic_checkbox)

        export_ae_btn = QPushButton("Export CSV")
        export_ae_btn.clicked.connect(self._export_app_execution_csv)
        ae_filter_layout.addWidget(export_ae_btn)

        ae_filter_layout.addStretch()
        app_exec_layout.addLayout(ae_filter_layout)

        # App Execution table (model initialized later when evidence is set)
        self.ae_model: Optional[AppExecutionModel] = None
        self.ae_table = QTableView()
        self.ae_table.horizontalHeader().setStretchLastSection(True)
        self.ae_table.setSelectionBehavior(QTableView.SelectRows)
        self.ae_table.setSelectionMode(QTableView.ExtendedSelection)
        self.ae_table.setSortingEnabled(True)
        self.ae_table.doubleClicked.connect(self._on_app_execution_double_clicked)
        self.ae_table.setContextMenuPolicy(Qt.CustomContextMenu)
        self.ae_table.customContextMenuRequested.connect(self._show_app_execution_context_menu)
        app_exec_layout.addWidget(self.ae_table)

        self.ae_summary_label = PlainLabel("No application execution data loaded.")
        app_exec_layout.addWidget(self.ae_summary_label)

        self.tabs.addTab(self.app_exec_widget, "Application Execution")

        # ===== User Activity Tab =====
        self.ua_widget = QWidget()
        ua_layout = QVBoxLayout(self.ua_widget)

        # User Activity filters
        ua_filter_layout = QHBoxLayout()
        ua_filter_layout.addWidget(PlainLabel("Search"))
        self.ua_search_edit = QLineEdit()
        self.ua_search_edit.setPlaceholderText("Filter by name, value, or type...")
        self.ua_search_edit.textChanged.connect(self._on_user_activity_filters_changed)
        ua_filter_layout.addWidget(self.ua_search_edit)

        export_ua_btn = QPushButton("📄 Export CSV")
        export_ua_btn.clicked.connect(self._export_user_activity_csv)
        ua_filter_layout.addWidget(export_ua_btn)

        ua_filter_layout.addStretch()
        ua_layout.addLayout(ua_filter_layout)

        # User Activity table (model initialized later when evidence is set)
        self.ua_model: Optional[UserActivityModel] = None
        self.ua_table = QTableView()
        self.ua_table.horizontalHeader().setStretchLastSection(True)
        self.ua_table.setSelectionBehavior(QTableView.SelectRows)
        self.ua_table.setSelectionMode(QTableView.ExtendedSelection)
        self.ua_table.setSortingEnabled(True)
        self.ua_table.doubleClicked.connect(self._on_user_activity_double_clicked)
        self.ua_table.setContextMenuPolicy(Qt.CustomContextMenu)
        self.ua_table.customContextMenuRequested.connect(self._show_user_activity_context_menu)
        ua_layout.addWidget(self.ua_table)

        self.ua_summary_label = PlainLabel("No user activity data loaded.")
        ua_layout.addWidget(self.ua_summary_label)

        self.tabs.addTab(self.ua_widget, "User Activity")

        # ===== Shellbags Tab (issue #17) =====
        self.sb_widget = QWidget()
        sb_layout = QVBoxLayout(self.sb_widget)

        self.sb_note_label = PlainLabel(SHELLBAGS_NOTE)
        self.sb_note_label.setWordWrap(True)
        sb_layout.addWidget(self.sb_note_label)

        sb_filter_layout = QHBoxLayout()
        sb_filter_layout.addWidget(PlainLabel("Search"))
        self.sb_search_edit = QLineEdit()
        self.sb_search_edit.setPlaceholderText("Filter by folder path...")
        self.sb_search_edit.textChanged.connect(self._on_shellbags_filters_changed)
        sb_filter_layout.addWidget(self.sb_search_edit)

        export_sb_btn = QPushButton("📄 Export CSV")
        export_sb_btn.clicked.connect(self._export_shellbags_csv)
        sb_filter_layout.addWidget(export_sb_btn)

        sb_filter_layout.addStretch()
        sb_layout.addLayout(sb_filter_layout)

        # Shellbags table (model initialized later when evidence is set);
        # the rows keep the stored order, the model does not sort
        self.sb_model: Optional[ShellbagsModel] = None
        self.sb_table = QTableView()
        self.sb_table.horizontalHeader().setStretchLastSection(True)
        self.sb_table.setSelectionBehavior(QTableView.SelectRows)
        self.sb_table.setSelectionMode(QTableView.ExtendedSelection)
        sb_layout.addWidget(self.sb_table)

        self.sb_summary_label = PlainLabel("No shellbag data loaded.")
        sb_layout.addWidget(self.sb_summary_label)

        self.tabs.addTab(self.sb_widget, "Shellbags")

        # ===== AppCompatCache Tab (issue #18) =====
        self.acc_widget = QWidget()
        acc_layout = QVBoxLayout(self.acc_widget)

        self.acc_note_label = PlainLabel(APPCOMPATCACHE_NOTE)
        self.acc_note_label.setWordWrap(True)
        acc_layout.addWidget(self.acc_note_label)

        acc_filter_layout = QHBoxLayout()
        acc_filter_layout.addWidget(PlainLabel("Search"))
        self.acc_search_edit = QLineEdit()
        self.acc_search_edit.setPlaceholderText("Filter by program path...")
        self.acc_search_edit.textChanged.connect(self._on_appcompatcache_filters_changed)
        acc_filter_layout.addWidget(self.acc_search_edit)

        export_acc_btn = QPushButton("📄 Export CSV")
        export_acc_btn.clicked.connect(self._export_appcompatcache_csv)
        acc_filter_layout.addWidget(export_acc_btn)

        acc_filter_layout.addStretch()
        acc_layout.addLayout(acc_filter_layout)

        # AppCompatCache table (model initialized later when evidence is set);
        # the model keeps the order of the stored lists, it does not sort
        self.acc_model: Optional[AppCompatCacheModel] = None
        self.acc_table = QTableView()
        self.acc_table.horizontalHeader().setStretchLastSection(True)
        self.acc_table.setSelectionBehavior(QTableView.SelectRows)
        self.acc_table.setSelectionMode(QTableView.ExtendedSelection)
        acc_layout.addWidget(self.acc_table)

        self.acc_summary_label = PlainLabel("No AppCompatCache data loaded.")
        acc_layout.addWidget(self.acc_summary_label)

        self.tabs.addTab(self.acc_widget, "AppCompatCache")

        layout.addWidget(self.tabs)

        # Analyze section
        from PySide6.QtWidgets import QGroupBox
        analyze_group = QGroupBox("ANALYZE")
        analyze_layout = QVBoxLayout()
        self.setLayout(layout)

    def set_case_data(self, case_data: Optional[CaseDataAccess], defer_load: bool = False) -> None:
        """
        Set the case data access object.

        Args:
            case_data: CaseDataAccess instance
            defer_load: If True, defer data loading until tab is visible (Phase 3)
        """
        self.case_data = case_data
        self.model.set_case_data(case_data)
        if not defer_load:
            self._populate_filters()
        else:
            self._data_loaded = False
            self._load_pending = True

    def set_evidence(self, evidence_id: Optional[int], defer_load: bool = False) -> None:
        """
        Set the current evidence ID.

        Args:
            evidence_id: Evidence ID to display
            defer_load: If True, defer data loading until tab is visible (Phase 3)
        """
        self.evidence_id = evidence_id
        self._data_loaded = False
        # Pending until loaded; deferred loading waits for showEvent
        self._load_pending = True

        if not defer_load:
            # Immediate loading (legacy behavior), same lifecycle as deferred
            self._perform_deferred_load()

    def set_db_manager(self, db_manager, evidence_label: str = "") -> None:
        """Store database manager reference for subtab models."""
        self._db_manager = db_manager
        self._evidence_label = evidence_label

    def add_subtab(self, widget: QWidget, label: str) -> None:
        """Add an externally-created widget as a subtab.

        Used by main.py to embed feature widgets (e.g. DPAPITab) without
        creating cross-feature imports inside this module.
        """
        self._dpapi_tab = widget
        self.tabs.addTab(widget, shown_text(label))

    def refresh(self) -> None:
        """Reload rows, filter choices and summaries of every subtab (issue #68).

        Before the first load only a visible tab loads now; a hidden one keeps
        its pending load, which reads the current rows when shown. On failure
        the tab stays stale so the next show retries.
        """
        if not self._data_loaded:
            if self._load_pending and self.isVisible():
                self._perform_deferred_load()
            return
        try:
            self._reload_data()
        except Exception:
            LOGGER.exception("Failed to refresh OS Artifacts for evidence %s", self.evidence_id)
            self._data_stale = True
            return
        self._data_stale = False

    def mark_stale(self) -> None:
        """Mark data as stale - will refresh on next showEvent.

        Part of lazy refresh pattern to prevent UI freezes.
        Called by main.py when data changes but tab is not visible.
        """
        self._data_stale = True
        # Once loaded, the refresh on next show also covers DPAPI (refreshed
        # if shown, else marked stale); marking it here too would load twice
        if self._dpapi_tab and not self._data_loaded:
            self._dpapi_tab.mark_stale()

    def showEvent(self, event):
        """Override showEvent to perform lazy loading when tab becomes visible."""
        super().showEvent(event)

        # Phase 3: load on first visibility, or refresh data marked stale while
        # hidden. State is checked again when the timer fires, so repeated
        # show events and MainWindow's sub-tab fallback do no redundant work.
        if (self._load_pending and not self._data_loaded) or (self._data_stale and self._data_loaded):
            QTimer.singleShot(10, self._run_scheduled_update)

    def _run_scheduled_update(self) -> None:
        """Run the load or refresh scheduled by showEvent, if still needed."""
        if not self._data_loaded:
            if self._load_pending:
                self._perform_deferred_load()
        elif self._data_stale:
            self.refresh()

    def _perform_deferred_load(self) -> None:
        """Perform the deferred data loading.

        The tab counts as loaded only after the load succeeded; a failed load
        stays pending and is retried on the next show.
        """
        if self._data_loaded:
            return

        try:
            self._load_data()
        except Exception:
            LOGGER.exception("Failed to load OS Artifacts for evidence %s", self.evidence_id)
            self._load_pending = True
            return

        self._data_loaded = True
        self._load_pending = False
        # Loaded fresh: an earlier mark_stale() is satisfied
        self._data_stale = False

    def _load_data(self) -> None:
        """Initialize all subtab models, filter choices and summaries."""
        if self.evidence_id is not None:
            self.model.set_evidence(self.evidence_id)
            self._init_jump_lists_model()
            self._init_software_model()
            self._init_app_execution_model()
            self._init_user_activity_model()
            self._init_shellbags_model()
            self._init_appcompatcache_model()
        self._populate_filters()
        self._populate_jump_lists_filters()
        self._update_all_summaries()
        self._raise_if_model_load_failed()

    def _raise_if_model_load_failed(self) -> None:
        """Turn a load error caught inside a model into a retryable failure."""
        failed = [
            type(model).__name__
            for model in (
                self.jl_model, self.sw_model, self.ae_model, self.ua_model,
                self.sb_model, self.acc_model,
            )
            if model is not None and getattr(model, "load_failed", False)
        ]
        if failed:
            raise RuntimeError(f"Failed to load {', '.join(failed)}")

    def _reload_data(self) -> None:
        """Reload the loaded models together with their filter choices."""
        if self._dpapi_tab:
            # Embedded DPAPI refreshes now only if shown, else on its next show.
            # First, so a failure below cannot skip it.
            if self._dpapi_tab.isVisible():
                self._dpapi_tab.refresh()
            else:
                self._dpapi_tab.mark_stale()
        # Rebuilds the indicator types and reloads the indicator model
        self._populate_filters()
        # Reload existing models; create those that could not be created before
        if self.jl_model:
            self.jl_model.reload()
        else:
            self._init_jump_lists_model()
        if self.sw_model:
            self.sw_model.reload()
        else:
            self._init_software_model()
        if self.ae_model:
            self.ae_model.reload()
        else:
            self._init_app_execution_model()
        if self.ua_model:
            self.ua_model.reload()
        else:
            self._init_user_activity_model()
        if self.sb_model:
            self.sb_model.reload()
        else:
            self._init_shellbags_model()
        if self.acc_model:
            self.acc_model.reload()
        else:
            self._init_appcompatcache_model()
        self._populate_jump_lists_filters()
        self._update_all_summaries()
        self._raise_if_model_load_failed()

    def _update_all_summaries(self) -> None:
        self._update_summary()
        self._update_jump_lists_summary()
        self._update_software_summary()
        self._update_app_execution_summary()
        self._update_user_activity_summary()
        self._update_shellbags_summary()
        self._update_appcompatcache_summary()

    def _populate_filters(self) -> None:
        """Populate registry indicator type filters."""
        if not self.case_data or self.evidence_id is None:
            self._own_subtab_rows_left_out = False
            self.type_combo.blockSignals(True)
            self.type_combo.clear()
            self.type_combo.addItem("All", userData="")
            self.type_combo.blockSignals(False)
            self._on_filters_changed()
            return
        all_types = self.case_data.list_indicator_types(int(self.evidence_id))
        excluded = self._excluded_types()
        types = [indicator_type for indicator_type in all_types if indicator_type not in excluded]
        # For the summary line: rows are left out of the table
        self._own_subtab_rows_left_out = len(types) != len(all_types)
        current = self.type_combo.currentData()
        self.type_combo.blockSignals(True)
        self.type_combo.clear()
        self.type_combo.addItem("All", userData="")
        for indicator_type in types:
            self.type_combo.addItem(shown_text(indicator_type.title()), userData=indicator_type)
        # Keep a selection that still exists; otherwise "All" (issue #68)
        if current is not None:
            index = self.type_combo.findData(current)
            if index != -1:
                self.type_combo.setCurrentIndex(index)
        self.type_combo.blockSignals(False)
        # Apply the (possibly reset) selection to the model once
        self._on_filters_changed()

    def _excluded_types(self) -> tuple:
        """The types Registry Findings leaves out: those with a subtab of
        their own, unless the check box asks for them."""
        return () if self.own_subtab_checkbox.isChecked() else OWN_SUBTAB_TYPES

    def _on_own_subtab_types_toggled(self) -> None:
        # The type list changes with the check box; it applies the filters
        self._populate_filters()

    def _on_filters_changed(self) -> None:
        self.filters.indicator_type = self.type_combo.currentData() or ""
        indicator_type = self.filters.indicator_type or None
        self.model.set_filters(indicator_type, self._excluded_types())
        self._update_summary()

    def _update_summary(self) -> None:
        count = self.model.rowCount()
        left_out = (
            " Shellbags and AppCompatCache entries are not listed here (see the check box)."
            if self._own_subtab_rows_left_out else ""
        )
        if count == 0:
            self.summary_label.setText(f"No indicators found for current filters.{left_out}")
            return
        self.summary_label.setText(f"Indicators: {count}{'.' if left_out else ''}{left_out}")

    # ===== Jump Lists Methods =====

    def _init_jump_lists_model(self) -> None:
        """Initialize Jump Lists model when evidence is set."""
        if not self.case_data or self.evidence_id is None:
            return

        # Get db_manager and evidence_label from case_data
        db_manager = self.case_data._db_manager
        evidence_label = self.case_data.get_evidence_label(self.evidence_id)

        if not db_manager or not evidence_label:
            LOGGER.warning("Cannot initialize Jump Lists model: missing db_manager or evidence_label")
            return

        self.jl_model = JumpListsTableModel(
            db_manager=db_manager,
            evidence_id=self.evidence_id,
            evidence_label=evidence_label,
            case_data=self.case_data,
            parent=self
        )
        self.jl_table.setModel(self.jl_model)

    def _populate_jump_lists_filters(self) -> None:
        """Populate Jump Lists browser filter combo."""
        if not self.jl_model:
            return

        browsers = self.jl_model.get_browsers()
        current = self.jl_browser_combo.currentData()

        self.jl_browser_combo.blockSignals(True)
        self.jl_browser_combo.clear()
        self.jl_browser_combo.addItem("All", userData="")
        for browser in browsers:
            self.jl_browser_combo.addItem(shown_text(browser), userData=browser)
        # Keep a selection that still exists; otherwise "All" (issue #68)
        if current:
            index = self.jl_browser_combo.findData(current)
            if index != -1:
                self.jl_browser_combo.setCurrentIndex(index)
        self.jl_browser_combo.blockSignals(False)
        # Apply the widgets' filters to the model (reloads only if they differ)
        self._on_jump_lists_filters_changed()

    def _on_jump_lists_filters_changed(self) -> None:
        """Apply Jump Lists filters."""
        if not self.jl_model:
            return

        browser = self.jl_browser_combo.currentData() or ""
        pin_status = self.jl_pin_combo.currentData() or ""
        urls_only = self.jl_urls_only_checkbox.isChecked()

        self.jl_model.set_filters(browser=browser, pin_status=pin_status, urls_only=urls_only)
        self._update_jump_lists_summary()

    def _update_jump_lists_summary(self) -> None:
        """Update Jump Lists summary label."""
        if not self.jl_model:
            self.jl_summary_label.setText("No Jump List entries loaded.")
            return

        count = self.jl_model.rowCount()
        if count == 0:
            self.jl_summary_label.setText("No Jump List entries found for current filters.")
            return

        stats = self.jl_model.get_stats()
        url_count = stats.get("url_count", 0)
        pinned_count = stats.get("pinned_count", 0)

        summary = f"Jump List Entries: {count}"
        if url_count > 0:
            summary += f" | URLs: {url_count}"
        if pinned_count > 0:
            summary += f" | Pinned: {pinned_count}"

        self.jl_summary_label.setText(summary)

    def _on_jump_list_double_clicked(self, index) -> None:
        """Handle double-click on Jump List entry to show details."""
        if not self.jl_model:
            return

        row_data = self.jl_model.get_row_data(index.row())
        if not row_data:
            return

        # Show details dialog
        from app.features.os_artifacts.dialogs import JumpListDetailsDialog
        dialog = JumpListDetailsDialog(row_data, parent=self)
        dialog.exec()

    def _show_jump_lists_context_menu(self, pos) -> None:
        """Show context menu for Jump Lists table."""
        index = self.jl_table.indexAt(pos)
        if not index.isValid():
            return

        menu = QMenu(self)

        view_action = menu.addAction("View Details")
        view_action.triggered.connect(lambda: self._on_jump_list_double_clicked(index))

        menu.addSeparator()

        tag_action = menu.addAction("🏷️ Tag Selected…")
        tag_action.triggered.connect(self._tag_selected_jump_lists)

        menu.exec(self.jl_table.viewport().mapToGlobal(pos))

    def _tag_selected_jump_lists(self) -> None:
        """Launch tagging dialog for selected Jump List entries."""
        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(self, "Tagging Unavailable", "Case data is not loaded.")
            return

        if not self.jl_model:
            return

        selection_model = self.jl_table.selectionModel()
        if not selection_model:
            return

        selected_ids: list[int] = []
        for index in selection_model.selectedRows():
            row_data = self.jl_model.get_row_data(index.row())
            if row_data and row_data.get("id") is not None:
                selected_ids.append(int(row_data["id"]))

        if not selected_ids:
            QMessageBox.information(self, "No Selection", "Select at least one Jump List entry to tag.")
            return

        dialog = TagArtifactsDialog(
            self.case_data, self.evidence_id, self.jl_model.ARTIFACT_TYPE, selected_ids, self
        )
        dialog.tags_changed.connect(self._on_jump_list_tags_changed)
        dialog.exec()

    def _on_jump_list_tags_changed(self) -> None:
        """Refresh Jump Lists after tag changes."""
        if self.case_data:
            self.case_data.invalidate_filter_cache(self.evidence_id)
        if self.jl_model:
            self.jl_model.reload()
        self._update_jump_lists_summary()

    def _export_registry_csv(self) -> None:
        """Export registry indicators to CSV."""
        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(self, "Export Error", "No case data available.")
            return

        file_path, _ = QFileDialog.getSaveFileName(
            self,
            "Export Registry Indicators",
            f"registry_indicators_{self.evidence_id}.csv",
            "CSV Files (*.csv)"
        )
        if not file_path:
            return

        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                # Write headers
                writer.writerow([
                    "Type", "Name", "Value", "Path", "Hive",
                    "Confidence", "Detected (UTC)", "Provenance", "Partition"
                ])

                # Write data
                indicator_type = self.filters.indicator_type or None
                for indicator in self.case_data.iter_indicators(
                    self.evidence_id, indicator_type=indicator_type,
                    exclude_types=self._excluded_types(),
                ):
                    writer.writerow([
                        indicator.get("type", ""),
                        indicator.get("name", ""),
                        indicator.get("value", ""),
                        indicator.get("path", ""),
                        indicator.get("hive", ""),
                        indicator.get("confidence", ""),
                        indicator.get("detected_at_utc", ""),
                        indicator.get("provenance", ""),
                        # NULL (written as an empty cell): row from before
                        # the partition was recorded (issue #93)
                        indicator.get("partition_index", ""),
                    ])

            left_out = (
                "\n\nShellbags and AppCompatCache entries are not in the file "
                "(see the check box)."
                if self._own_subtab_rows_left_out else ""
            )
            QMessageBox.information(
                self,
                "Export Complete",
                plain_text(
                    f"Exported {self.model.rowCount()} registry indicators to:\n{file_path}{left_out}"
                )
            )
            LOGGER.info(f"Exported {self.model.rowCount()} registry indicators to {file_path}")
        except Exception as e:
            LOGGER.error(f"Export failed: {e}")
            QMessageBox.critical(self, "Export Error", plain_text(f"Failed to export: {e}"))

    def _export_jump_lists_csv(self) -> None:
        """Export Jump List entries to CSV."""
        if not self.jl_model or self.evidence_id is None:
            QMessageBox.warning(self, "Export Error", "No Jump List data available.")
            return

        file_path, _ = QFileDialog.getSaveFileName(
            self,
            "Export Jump List Entries",
            f"jump_list_entries_{self.evidence_id}.csv",
            "CSV Files (*.csv)"
        )
        if not file_path:
            return

        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                # Write headers
                writer.writerow([
                    "Browser", "URL", "Title", "Access Time", "Creation Time",
                    "Modification Time", "Access Count", "Pin Status", "App ID",
                    "Target Path", "Arguments", "Jump List Path", "Run ID"
                ])

                # Write data from model
                for row_idx in range(self.jl_model.rowCount()):
                    row_data = self.jl_model.get_row_data(row_idx)
                    if row_data:
                        writer.writerow([
                            row_data.get("browser", ""),
                            row_data.get("url", ""),
                            row_data.get("title", ""),
                            row_data.get("lnk_access_time", ""),
                            row_data.get("lnk_creation_time", ""),
                            row_data.get("lnk_modification_time", ""),
                            row_data.get("access_count", ""),
                            row_data.get("pin_status", ""),
                            row_data.get("appid", ""),
                            row_data.get("target_path", ""),
                            row_data.get("arguments", ""),
                            row_data.get("jumplist_path", ""),
                            row_data.get("run_id", ""),
                        ])

            QMessageBox.information(
                self,
                "Export Complete",
                plain_text(f"Exported {self.jl_model.rowCount()} Jump List entries to:\n{file_path}")
            )
            LOGGER.info(f"Exported {self.jl_model.rowCount()} Jump List entries to {file_path}")
        except Exception as e:
            LOGGER.error(f"Export failed: {e}")
            QMessageBox.critical(self, "Export Error", plain_text(f"Failed to export: {e}"))

    # ===== Installed Applications Methods =====

    def _init_software_model(self) -> None:
        """Initialize Installed Software model when evidence is set."""
        if not self.case_data or self.evidence_id is None:
            return

        # Get db_manager and evidence_label from case_data
        db_manager = self.case_data._db_manager
        evidence_label = self.case_data.get_evidence_label(self.evidence_id)

        if not db_manager or not evidence_label:
            LOGGER.warning("Cannot initialize Installed Software model: missing db_manager or evidence_label")
            return

        self.sw_model = InstalledSoftwareModel(
            db_manager=db_manager,
            evidence_id=self.evidence_id,
            evidence_label=evidence_label,
            case_data=self.case_data,
            parent=self
        )
        self.sw_table.setModel(self.sw_model)

        # Resize columns for better display
        self.sw_table.resizeColumnsToContents()

    def _on_software_filters_changed(self) -> None:
        """Apply Installed Software filters."""
        if not self.sw_model:
            return

        search_text = self.sw_search_edit.text()
        forensic_only = self.sw_forensic_checkbox.isChecked()

        self.sw_model.set_filters(search_text=search_text, forensic_only=forensic_only)
        self._update_software_summary()

    def _update_software_summary(self) -> None:
        """Update Installed Software summary label."""
        if not self.sw_model:
            self.sw_summary_label.setText("No installed software loaded.")
            return

        count = self.sw_model.rowCount()
        if count == 0:
            self.sw_summary_label.setText("No installed software found for current filters.")
            return

        stats = self.sw_model.get_stats()
        forensic_count = stats.get("forensic_count", 0)
        with_date = stats.get("with_install_date", 0)

        summary = f"Installed Software: {count}"
        if forensic_count > 0:
            summary += f" | ⚠️ Forensic Interest: {forensic_count}"
        if with_date > 0:
            summary += f" | With Install Date: {with_date}"

        self.sw_summary_label.setText(summary)

    def _on_software_double_clicked(self, index) -> None:
        """Handle double-click on software entry to show details."""
        if not self.sw_model:
            return

        row_data = self.sw_model.get_row_data(index.row())
        if not row_data:
            return

        # Show details dialog
        from app.features.os_artifacts.dialogs import SoftwareDetailsDialog
        dialog = SoftwareDetailsDialog(row_data, parent=self)
        dialog.exec()

    def _export_software_csv(self) -> None:
        """Export installed software to CSV."""
        if not self.sw_model or self.evidence_id is None:
            QMessageBox.warning(self, "Export Error", "No installed software data available.")
            return

        file_path, _ = QFileDialog.getSaveFileName(
            self,
            "Export Installed Software",
            f"installed_software_{self.evidence_id}.csv",
            "CSV Files (*.csv)"
        )
        if not file_path:
            return

        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                # Write headers
                writer.writerow([
                    "Software Name", "Publisher", "Version", "Install Date",
                    "Install Location", "Size (KB)", "Forensic Interest",
                    "Forensic Category", "Registry Key", "Uninstall Command",
                    "Architecture", "Registry Path"
                ])

                # Write data from model
                for row_idx in range(self.sw_model.rowCount()):
                    row_data = self.sw_model.get_row_data(row_idx)
                    if row_data:
                        writer.writerow([
                            row_data.get("name", ""),
                            row_data.get("publisher", ""),
                            row_data.get("version", ""),
                            row_data.get("install_date", ""),
                            row_data.get("install_location", ""),
                            row_data.get("size_kb", ""),
                            "Yes" if row_data.get("forensic_interest") else "No",
                            row_data.get("forensic_category", ""),
                            row_data.get("registry_key", ""),
                            row_data.get("uninstall_command", ""),
                            row_data.get("architecture", ""),
                            row_data.get("path", ""),
                        ])

            QMessageBox.information(
                self,
                "Export Complete",
                plain_text(f"Exported {self.sw_model.rowCount()} installed software entries to:\n{file_path}")
            )
            LOGGER.info(f"Exported {self.sw_model.rowCount()} installed software entries to {file_path}")
        except Exception as e:
            LOGGER.error(f"Export failed: {e}")
            QMessageBox.critical(self, "Export Error", plain_text(f"Failed to export: {e}"))

    def _show_software_context_menu(self, pos) -> None:
        """Show context menu for software table."""
        index = self.sw_table.indexAt(pos)
        if not index.isValid():
            return

        menu = QMenu(self)

        # View details action
        view_action = menu.addAction("View Details")
        view_action.triggered.connect(lambda: self._on_software_double_clicked(index))

        menu.addSeparator()

        # Tag action
        tag_action = menu.addAction("🏷️ Tag Selected…")
        tag_action.triggered.connect(self._tag_selected_software)

        menu.exec(self.sw_table.viewport().mapToGlobal(pos))

    def _tag_selected_software(self) -> None:
        """Launch tagging dialog for selected software entries."""
        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(self, "Tagging Unavailable", "Case data is not loaded.")
            return

        if not self.sw_model:
            return

        # Get selected IDs
        selection_model = self.sw_table.selectionModel()
        if not selection_model:
            return

        selected_ids = []
        for index in selection_model.selectedRows():
            row_data = self.sw_model.get_row_data(index.row())
            if row_data and row_data.get("id") is not None:
                selected_ids.append(int(row_data["id"]))

        if not selected_ids:
            QMessageBox.information(self, "No Selection", "Select at least one application to tag.")
            return

        dialog = TagArtifactsDialog(
            self.case_data, self.evidence_id, "installed_software", selected_ids, self
        )
        dialog.tags_changed.connect(self._on_software_tags_changed)
        dialog.exec()

    def _on_software_tags_changed(self) -> None:
        """Refresh after software tag changes."""
        if self.case_data:
            self.case_data.invalidate_filter_cache(self.evidence_id)
        if self.sw_model:
            self.sw_model.reload()
        self._update_software_summary()

    # ===== Application Execution Methods =====

    def _init_app_execution_model(self) -> None:
        """Initialize Application Execution model when evidence is set."""
        if not self.case_data or self.evidence_id is None:
            return

        db_manager = self.case_data._db_manager
        evidence_label = self.case_data.get_evidence_label(self.evidence_id)

        if not db_manager or not evidence_label:
            LOGGER.warning("Cannot initialize App Execution model: missing db_manager or evidence_label")
            return

        self.ae_model = AppExecutionModel(
            db_manager=db_manager,
            evidence_id=self.evidence_id,
            evidence_label=evidence_label,
            case_data=self.case_data,
            parent=self,
        )
        self.ae_table.setModel(self.ae_model)
        self.ae_table.resizeColumnsToContents()

    def _on_app_execution_filters_changed(self) -> None:
        """Apply Application Execution filters."""
        if not self.ae_model:
            return

        search_text = self.ae_search_edit.text()
        forensic_only = self.ae_forensic_checkbox.isChecked()

        self.ae_model.set_filters(search_text=search_text, forensic_only=forensic_only)
        self._update_app_execution_summary()

    def _update_app_execution_summary(self) -> None:
        """Update Application Execution summary label."""
        if not self.ae_model:
            self.ae_summary_label.setText("No application execution data loaded.")
            return

        count = self.ae_model.rowCount()
        if count == 0:
            self.ae_summary_label.setText("No application execution entries found for current filters.")
            return

        stats = self.ae_model.get_stats()
        forensic_count = stats.get("forensic_count", 0)
        with_last_run = stats.get("with_last_run", 0)

        summary = f"Application Execution Entries: {count}"
        if forensic_count > 0:
            summary += f" | Forensic Interest: {forensic_count}"
        if with_last_run > 0:
            summary += f" | With Timestamps: {with_last_run}"

        self.ae_summary_label.setText(summary)

    def _on_app_execution_double_clicked(self, index) -> None:
        """Handle double-click on app execution entry to show details."""
        if not self.ae_model:
            return

        row_data = self.ae_model.get_row_data(index.row())
        if not row_data:
            return

        from app.features.os_artifacts.dialogs import AppExecutionDetailsDialog
        dialog = AppExecutionDetailsDialog(row_data, parent=self)
        dialog.exec()

    def _show_app_execution_context_menu(self, pos) -> None:
        """Show context menu for app execution table."""
        index = self.ae_table.indexAt(pos)
        if not index.isValid():
            return

        menu = QMenu(self)

        view_action = menu.addAction("View Details")
        view_action.triggered.connect(lambda: self._on_app_execution_double_clicked(index))

        menu.addSeparator()

        tag_action = menu.addAction("Tag Selected...")
        tag_action.triggered.connect(self._tag_selected_app_execution)

        menu.exec(self.ae_table.viewport().mapToGlobal(pos))

    def _tag_selected_app_execution(self) -> None:
        """Launch tagging dialog for selected app execution entries."""
        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(self, "Tagging Unavailable", "Case data is not loaded.")
            return

        if not self.ae_model:
            return

        selection_model = self.ae_table.selectionModel()
        if not selection_model:
            return

        selected_ids = []
        for index in selection_model.selectedRows():
            row_data = self.ae_model.get_row_data(index.row())
            if row_data and row_data.get("id") is not None:
                selected_ids.append(int(row_data["id"]))

        if not selected_ids:
            QMessageBox.information(self, "No Selection", "Select at least one entry to tag.")
            return

        dialog = TagArtifactsDialog(
            self.case_data, self.evidence_id, "app_execution", selected_ids, self
        )
        dialog.tags_changed.connect(self._on_app_execution_tags_changed)
        dialog.exec()

    def _on_app_execution_tags_changed(self) -> None:
        """Refresh after app execution tag changes."""
        if self.case_data:
            self.case_data.invalidate_filter_cache(self.evidence_id)
        if self.ae_model:
            self.ae_model.reload()
        self._update_app_execution_summary()

    def _export_app_execution_csv(self) -> None:
        """Export application execution entries to CSV."""
        if not self.ae_model or self.evidence_id is None:
            QMessageBox.warning(self, "Export Error", "No application execution data available.")
            return

        file_path, _ = QFileDialog.getSaveFileName(
            self,
            "Export Application Execution",
            f"app_execution_{self.evidence_id}.csv",
            "CSV Files (*.csv)",
        )
        if not file_path:
            return

        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow([
                    "Application Path", "Run Count", "Focus Count",
                    "Focus Time (ms)", "Last Run (UTC)",
                    "Forensic Interest", "Forensic Category",
                    "Registry Path", "Hive",
                ])

                for row_idx in range(self.ae_model.rowCount()):
                    row_data = self.ae_model.get_row_data(row_idx)
                    if row_data:
                        writer.writerow([
                            row_data.get("decoded_path", ""),
                            row_data.get("run_count", ""),
                            row_data.get("focus_count", ""),
                            row_data.get("focus_time_ms", ""),
                            row_data.get("last_run_utc", ""),
                            "Yes" if row_data.get("forensic_interest") else "No",
                            row_data.get("forensic_category", ""),
                            row_data.get("path", ""),
                            row_data.get("hive", ""),
                        ])

            QMessageBox.information(
                self,
                "Export Complete",
                plain_text(f"Exported {self.ae_model.rowCount()} application execution entries to:\n{file_path}"),
            )
            LOGGER.info(f"Exported {self.ae_model.rowCount()} app execution entries to {file_path}")
        except Exception as e:
            LOGGER.error(f"Export failed: {e}")
            QMessageBox.critical(self, "Export Error", plain_text(f"Failed to export: {e}"))

    # ===== User Activity Methods =====

    def _init_user_activity_model(self) -> None:
        """Initialize User Activity model when evidence is set."""
        if not self.case_data or self.evidence_id is None:
            return

        db_manager = self.case_data._db_manager
        evidence_label = self.case_data.get_evidence_label(self.evidence_id)

        if not db_manager or not evidence_label:
            LOGGER.warning("Cannot initialize User Activity model: missing db_manager or evidence_label")
            return

        self.ua_model = UserActivityModel(
            db_manager=db_manager,
            evidence_id=self.evidence_id,
            evidence_label=evidence_label,
            case_data=self.case_data,
            parent=self,
        )
        self.ua_table.setModel(self.ua_model)
        self.ua_table.resizeColumnsToContents()

    def _on_user_activity_filters_changed(self) -> None:
        """Apply User Activity filters."""
        if not self.ua_model:
            return

        search_text = self.ua_search_edit.text()
        self.ua_model.set_filters(search_text=search_text)
        self._update_user_activity_summary()

    def _update_user_activity_summary(self) -> None:
        """Update User Activity summary label."""
        if not self.ua_model:
            self.ua_summary_label.setText("No user activity data loaded.")
            return

        count = self.ua_model.rowCount()
        if count == 0:
            self.ua_summary_label.setText("No user activity entries found for current filters.")
            return

        stats = self.ua_model.get_stats()
        quarantine = stats.get("quarantine_count", 0)
        recent = stats.get("recent_count", 0)

        summary = f"User Activity Entries: {count}"
        if quarantine > 0:
            summary += f" | ⚠️ Quarantine Events: {quarantine}"
        if recent > 0:
            summary += f" | Recent Items: {recent}"

        self.ua_summary_label.setText(summary)

    def _on_user_activity_double_clicked(self, index) -> None:
        """Handle double-click on user activity entry to show details."""
        if not self.ua_model:
            return

        row_data = self.ua_model.get_row_data(index.row())
        if not row_data:
            return

        from app.features.os_artifacts.dialogs import UserActivityDetailsDialog
        dialog = UserActivityDetailsDialog(row_data, parent=self)
        dialog.exec()

    def _show_user_activity_context_menu(self, pos) -> None:
        """Show context menu for user activity table."""
        index = self.ua_table.indexAt(pos)
        if not index.isValid():
            return

        menu = QMenu(self)

        view_action = menu.addAction("View Details")
        view_action.triggered.connect(lambda: self._on_user_activity_double_clicked(index))

        menu.addSeparator()

        tag_action = menu.addAction("🏷️ Tag Selected…")
        tag_action.triggered.connect(self._tag_selected_user_activity)

        menu.exec(self.ua_table.viewport().mapToGlobal(pos))

    def _tag_selected_user_activity(self) -> None:
        """Launch tagging dialog for selected user activity entries."""
        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(self, "Tagging Unavailable", "Case data is not loaded.")
            return

        if not self.ua_model:
            return

        selection_model = self.ua_table.selectionModel()
        if not selection_model:
            return

        selected_ids = []
        for index in selection_model.selectedRows():
            row_data = self.ua_model.get_row_data(index.row())
            if row_data and row_data.get("id") is not None:
                selected_ids.append(int(row_data["id"]))

        if not selected_ids:
            QMessageBox.information(self, "No Selection", "Select at least one entry to tag.")
            return

        dialog = TagArtifactsDialog(
            self.case_data, self.evidence_id, "user_activity", selected_ids, self
        )
        dialog.tags_changed.connect(self._on_user_activity_tags_changed)
        dialog.exec()

    def _on_user_activity_tags_changed(self) -> None:
        """Refresh after user activity tag changes."""
        if self.case_data:
            self.case_data.invalidate_filter_cache(self.evidence_id)
        if self.ua_model:
            self.ua_model.reload()
        self._update_user_activity_summary()

    def _export_user_activity_csv(self) -> None:
        """Export user activity entries to CSV."""
        if not self.ua_model or self.evidence_id is None:
            QMessageBox.warning(self, "Export Error", "No user activity data available.")
            return

        file_path, _ = QFileDialog.getSaveFileName(
            self,
            "Export User Activity",
            f"user_activity_{self.evidence_id}.csv",
            "CSV Files (*.csv)",
        )
        if not file_path:
            return

        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow([
                    "Activity Type", "Name", "Value", "Timestamp",
                    "Source Path", "OS", "Confidence", "Provenance",
                ])

                for row_idx in range(self.ua_model.rowCount()):
                    row_data = self.ua_model.get_row_data(row_idx)
                    if row_data:
                        writer.writerow([
                            row_data.get("activity_type", ""),
                            row_data.get("name", ""),
                            row_data.get("value", ""),
                            row_data.get("detected_at_utc", ""),
                            row_data.get("path", ""),
                            row_data.get("os_source", ""),
                            row_data.get("confidence", ""),
                            row_data.get("provenance", ""),
                        ])

            QMessageBox.information(
                self,
                "Export Complete",
                plain_text(f"Exported {self.ua_model.rowCount()} user activity entries to:\n{file_path}"),
            )
            LOGGER.info(f"Exported {self.ua_model.rowCount()} user activity entries to {file_path}")
        except Exception as e:
            LOGGER.error(f"Export failed: {e}")
            QMessageBox.critical(self, "Export Error", plain_text(f"Failed to export: {e}"))

    # ===== Shellbags Methods (issue #17) =====

    def _init_shellbags_model(self) -> None:
        """Initialize the Shellbags model when evidence is set."""
        if not self.case_data or self.evidence_id is None:
            return

        db_manager = self.case_data._db_manager
        evidence_label = self.case_data.get_evidence_label(self.evidence_id)

        if not db_manager or not evidence_label:
            LOGGER.warning("Cannot initialize Shellbags model: missing db_manager or evidence_label")
            return

        self.sb_model = ShellbagsModel(
            db_manager=db_manager,
            evidence_id=self.evidence_id,
            evidence_label=evidence_label,
            case_data=self.case_data,
            parent=self,
        )
        # A filter typed before the model existed applies to it
        if self.sb_search_edit.text():
            self.sb_model.set_filters(search_text=self.sb_search_edit.text())
        self.sb_table.setModel(self.sb_model)
        self.sb_table.resizeColumnsToContents()

    def _on_shellbags_filters_changed(self) -> None:
        """Apply the Shellbags filter."""
        if not self.sb_model:
            return
        self.sb_model.set_filters(search_text=self.sb_search_edit.text())
        self._update_shellbags_summary()

    def _update_shellbags_summary(self) -> None:
        """Update the Shellbags summary label."""
        if not self.sb_model:
            self.sb_summary_label.setText("No shellbag data loaded.")
            return

        total = self.sb_model.total_count()
        shown = self.sb_model.rowCount()
        if total == 0:
            self.sb_summary_label.setText("No shellbag entries found.")
        elif shown == total:
            self.sb_summary_label.setText(f"Shellbag Entries: {total:d}")
        else:
            self.sb_summary_label.setText(f"Shellbag Entries: {shown:d} of {total:d}")

    def _export_shellbags_csv(self) -> None:
        """Export the shown Shellbags rows with their stored values to CSV."""
        if not self.sb_model or self.evidence_id is None:
            QMessageBox.warning(self, "Export Error", "No shellbag data available.")
            return

        file_path, _ = QFileDialog.getSaveFileName(
            self,
            "Export Shellbags",
            f"shellbags_{self.evidence_id}.csv",
            "CSV Files (*.csv)",
        )
        if not file_path:
            return

        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(ShellbagsModel.CSV_HEADERS)

                for row_idx in range(self.sb_model.rowCount()):
                    csv_row = self.sb_model.csv_row(row_idx)
                    if csv_row is not None:
                        writer.writerow(csv_row)

            count = self.sb_model.rowCount()
            QMessageBox.information(
                self,
                "Export Complete",
                plain_text(f"Exported {count:d} shellbag entries to:\n{file_path}"),
            )
            LOGGER.info("Exported %d shellbag entries to %s", count, file_path)
        except Exception as e:
            LOGGER.error("Export failed: %s", e)
            QMessageBox.critical(self, "Export Error", plain_text(f"Failed to export: {e}"))

    # ===== AppCompatCache Methods (issue #18) =====

    def _init_appcompatcache_model(self) -> None:
        """Initialize the AppCompatCache model when evidence is set."""
        if not self.case_data or self.evidence_id is None:
            return

        db_manager = self.case_data._db_manager
        evidence_label = self.case_data.get_evidence_label(self.evidence_id)

        if not db_manager or not evidence_label:
            LOGGER.warning("Cannot initialize AppCompatCache model: missing db_manager or evidence_label")
            return

        self.acc_model = AppCompatCacheModel(
            db_manager=db_manager,
            evidence_id=self.evidence_id,
            evidence_label=evidence_label,
            case_data=self.case_data,
            parent=self,
        )
        # A filter typed before the model existed applies to it
        if self.acc_search_edit.text():
            self.acc_model.set_filters(search_text=self.acc_search_edit.text())
        self.acc_table.setModel(self.acc_model)
        self.acc_table.resizeColumnsToContents()

    def _on_appcompatcache_filters_changed(self) -> None:
        """Apply the AppCompatCache filter."""
        if not self.acc_model:
            return
        self.acc_model.set_filters(search_text=self.acc_search_edit.text())
        self._update_appcompatcache_summary()

    def _update_appcompatcache_summary(self) -> None:
        """Update the AppCompatCache summary label."""
        if not self.acc_model:
            self.acc_summary_label.setText("No AppCompatCache data loaded.")
            return

        total = self.acc_model.total_count()
        shown = self.acc_model.rowCount()
        if total == 0:
            self.acc_summary_label.setText("No AppCompatCache entries found.")
        elif shown == total:
            self.acc_summary_label.setText(f"AppCompatCache Entries: {total:d}")
        else:
            self.acc_summary_label.setText(f"AppCompatCache Entries: {shown:d} of {total:d}")

    def _export_appcompatcache_csv(self) -> None:
        """Export the shown AppCompatCache rows with their stored values to CSV."""
        if not self.acc_model or self.evidence_id is None:
            QMessageBox.warning(self, "Export Error", "No AppCompatCache data available.")
            return

        file_path, _ = QFileDialog.getSaveFileName(
            self,
            "Export AppCompatCache",
            f"appcompatcache_{self.evidence_id}.csv",
            "CSV Files (*.csv)",
        )
        if not file_path:
            return

        try:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(AppCompatCacheModel.CSV_HEADERS)

                for row_idx in range(self.acc_model.rowCount()):
                    csv_row = self.acc_model.csv_row(row_idx)
                    if csv_row is not None:
                        writer.writerow(csv_row)

            count = self.acc_model.rowCount()
            QMessageBox.information(
                self,
                "Export Complete",
                plain_text(f"Exported {count:d} AppCompatCache entries to:\n{file_path}"),
            )
            LOGGER.info("Exported %d AppCompatCache entries to %s", count, file_path)
        except Exception as e:
            LOGGER.error("Export failed: %s", e)
            QMessageBox.critical(self, "Export Error", plain_text(f"Failed to export: {e}"))
