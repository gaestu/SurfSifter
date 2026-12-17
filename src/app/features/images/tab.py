"""
Images Tab Widget
Workers extracted to separate module.
"""

from __future__ import annotations

import weakref
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from PySide6.QtCore import SIGNAL, Qt, QObject, QSize, Signal, QPoint, QModelIndex, QRect, QThreadPool, QTimer
from PySide6.QtWidgets import (
    QAbstractItemView,
    QDialog,
    QFileDialog,
    QGridLayout,
    QHBoxLayout,
    QHeaderView,
    QListView,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QSplitter,
    QTableView,
    QTabWidget,
    QTextEdit,
    QVBoxLayout,
    QWidget,
    QComboBox,
    QProgressBar,
    QProgressDialog,
    QStyle,
    QStyleOptionButton,
    QStyleOptionViewItem,
    QStyledItemDelegate,
    QApplication,
    QMenu,
)
from PySide6.QtGui import QPainter, QPalette, QPen
from app.common.gui_text import PlainLabel, markup, plain_text, shown_text
from app.common.local_files import open_folder
from app.common.progress_cancel import keep_open_after_cancel, show_cancel_pending

from app.common.dialogs import (
    HashListSelectorDialog,
    ImagePreviewDialog,
    SimilarImagesDialog,
    SimilarReference,
    TagArtifactsDialog,
    describe_similarity,
    similar_count_line,
)
from app.common.file_export import ExportItem, export_files, show_export_result
from app.data import STATS_IMAGES, STATS_PROCESS_LOG
from app.data.case_data import CaseDataAccess
from app.features.images.models import ImagesListModel, ImageClustersModel, ImagesTableModel
from app.features.images.clustering import cluster_count_line
from app.features.images.models.image_rows import display_name, export_name, first_path_text
from core.matching import ReferenceListManager
from core.phash import phash_to_int
from core.logging import get_logger
from core.enums import BROWSER_IMAGE_SOURCES

from app.features.images.workers import (
    ClusterLoadWorker,
    ImageFilterLoadWorker,
    MissingPhashResult,
    MissingPhashTask,
)
from app.services.matching_workers import HashCheckWorker
from app.services.query_loader import wait_or_retire

LOGGER = get_logger("app.features.images")


def _invalidate_hash_check_stats_of(case_data_ref: "weakref.ref", evidence_id: int) -> None:
    """Invalidate the statistics a hash check writes, if the case data still exists (issue #202)."""
    case_data = case_data_ref()
    if case_data is not None:
        case_data.invalidate_stats(evidence_id, (STATS_IMAGES, STATS_PROCESS_LOG))


# Item data of the Tags dropdown's fixed "Untagged" entry (issue #74). Not a
# string, so it never equals a tag name: a tag may itself be named "Untagged".
_UNTAGGED_TAG = object()


class ImageThumbnailDelegate(QStyledItemDelegate):
    """
    Custom delegate for image thumbnails with checkbox overlay and browser badge.

    Renders a checkbox in the top-left corner and a browser badge in the top-right
    corner for images from browser cache/storage sources.
    """

    CHECKBOX_SIZE = 20
    CHECKBOX_MARGIN = 4
    BADGE_SIZE = 18
    BADGE_MARGIN = 4
    # Space around the icon in a cell, and between the icon and a text line
    CELL_MARGIN = 4
    TEXT_GAP = 4
    SELECTION_FRAME = 2

    def sizeHint(self, option: QStyleOptionViewItem, index: QModelIndex) -> QSize:
        """The same cell for every item: the icon size of the view plus a margin.

        The views use uniform item sizes: Qt asks for the size of one item
        (the last one) and uses it for every cell. The default hint follows
        the thumbnail of that item: a small or wide image, or one without a
        thumbnail, made all cells too small and the other images were cut.
        """
        icon_size = option.decorationSize
        width = icon_size.width() + 2 * self.CELL_MARGIN
        height = icon_size.height() + 2 * self.CELL_MARGIN
        if index.data(Qt.DisplayRole):
            # One line of text below the icon (the Clusters view). The width
            # stays that of the icon: a longer text is shortened with "…".
            height += option.fontMetrics.height() + self.TEXT_GAP
        return QSize(width, height)

    def initStyleOption(self, option: QStyleOptionViewItem, index: QModelIndex) -> None:
        """Initialize style option, suppressing Qt's default checkbox rendering."""
        icon_box = QSize(option.decorationSize)
        super().initStyleOption(option, index)
        # Qt shrinks the decoration size to the size of the thumbnail. Every
        # item keeps the full icon box instead: the thumbnail is centred in
        # it, and a text line below is at the same height in every cell.
        option.decorationSize = icon_box
        # Clear the check state so Qt doesn't draw its own checkbox
        # We handle checkbox rendering ourselves in paint()
        option.checkState = Qt.Unchecked
        option.features &= ~QStyleOptionViewItem.HasCheckIndicator

    def paint(self, painter: QPainter, option: QStyleOptionViewItem, index: QModelIndex) -> None:
        """Paint the item with checkbox overlay and browser badge."""
        # Draw the base item (thumbnail) - checkbox suppressed via initStyleOption.
        # The style puts the icon box one pixel below the top of the rect it
        # is given; moved down, the box has the same margin above as at the
        # sides (and, without a text line, as below).
        base_option = QStyleOptionViewItem(option)
        base_option.rect = option.rect.adjusted(0, self.CELL_MARGIN - 1, 0, 0)
        super().paint(painter, base_option, index)

        # A frame around a selected cell. The style marks the selection on
        # the text line and tints the thumbnail; a cell without text has no
        # such line, and a small thumbnail shows little of the tint.
        if option.state & QStyle.State_Selected:
            painter.save()
            pen = QPen(option.palette.color(QPalette.Highlight))
            pen.setWidth(self.SELECTION_FRAME)
            pen.setJoinStyle(Qt.MiterJoin)
            painter.setPen(pen)
            painter.setBrush(Qt.NoBrush)
            painter.drawRect(option.rect.adjusted(1, 1, -1, -1))
            painter.restore()

        # Get check state from model
        check_state = index.data(Qt.CheckStateRole)
        if check_state is None:
            return  # No checkbox for this item

        # Calculate checkbox rect in top-left corner
        checkbox_rect = QRect(
            option.rect.left() + self.CHECKBOX_MARGIN,
            option.rect.top() + self.CHECKBOX_MARGIN,
            self.CHECKBOX_SIZE,
            self.CHECKBOX_SIZE,
        )

        # Draw checkbox using style
        style = option.widget.style() if option.widget else QApplication.style()
        checkbox_option = QStyleOptionButton()
        checkbox_option.rect = checkbox_rect
        checkbox_option.state = QStyle.State_Enabled

        if check_state == Qt.Checked:
            checkbox_option.state |= QStyle.State_On
        else:
            checkbox_option.state |= QStyle.State_Off

        # Draw semi-transparent background for checkbox visibility
        painter.save()
        painter.setBrush(Qt.white)
        painter.setPen(Qt.NoPen)
        painter.setOpacity(0.7)
        painter.drawRoundedRect(checkbox_rect.adjusted(-2, -2, 2, 2), 3, 3)
        painter.restore()

        style.drawControl(QStyle.CE_CheckBox, checkbox_option, painter)

        # Draw browser badge in top-right corner for browser-sourced images
        # Uses has_browser_source field from v_image_sources view join
        row = index.data(Qt.UserRole)
        if row and row.get("has_browser_source"):
            badge_rect = QRect(
                option.rect.right() - self.BADGE_SIZE - self.BADGE_MARGIN,
                option.rect.top() + self.BADGE_MARGIN,
                self.BADGE_SIZE,
                self.BADGE_SIZE,
            )

            # Draw badge background (blue circle)
            painter.save()
            from PySide6.QtGui import QColor, QFont
            painter.setRenderHint(QPainter.Antialiasing, True)
            painter.setBrush(QColor(0, 120, 212))  # Windows blue
            painter.setPen(Qt.NoPen)
            painter.drawEllipse(badge_rect)

            # Draw globe icon (🌐 approximation using text)
            painter.setPen(Qt.white)
            font = QFont()
            font.setPixelSize(12)
            font.setBold(True)
            painter.setFont(font)
            painter.drawText(badge_rect, Qt.AlignCenter, "🌐")
            painter.restore()

    def editorEvent(self, event, model, option, index) -> bool:
        """Handle mouse clicks on checkbox."""
        from PySide6.QtCore import QEvent
        from PySide6.QtGui import QMouseEvent

        # Only handle mouse button release
        if event.type() != QEvent.MouseButtonRelease:
            return super().editorEvent(event, model, option, index)

        # Check if click is within checkbox area
        checkbox_rect = QRect(
            option.rect.left() + self.CHECKBOX_MARGIN,
            option.rect.top() + self.CHECKBOX_MARGIN,
            self.CHECKBOX_SIZE,
            self.CHECKBOX_SIZE,
        )

        if isinstance(event, QMouseEvent) and checkbox_rect.contains(event.pos()):
            # Toggle check state
            current_state = index.data(Qt.CheckStateRole)
            if current_state is not None:
                new_state = Qt.Unchecked if current_state == Qt.Checked else Qt.Checked
                model.setData(index, new_state, Qt.CheckStateRole)
                return True

        return super().editorEvent(event, model, option, index)


@dataclass
class ImageFilters:
    tags: str = ""
    source: str = ""
    extension: str = ""
    hash_match: str = ""  # Filter by hash list matches
    url_text: str = ""  # Case-insensitive URL substring filter
    cache_key_text: str = ""  # Case-insensitive cache key substring filter
    url_exclude_text: str = ""  # Hide images with a URL containing this
    cache_key_exclude_text: str = ""  # Hide images with a cache key containing this
    untagged: bool = False  # Only images without a tag ("Untagged" entry)
    min_size_bytes: Optional[int] = None
    max_size_bytes: Optional[int] = None


# Size filter presets (label, min_bytes, max_bytes)
SIZE_FILTER_PRESETS = [
    ("All sizes", None, None),
    ("< 50 KB", None, 50 * 1024),
    ("50 KB – 500 KB", 50 * 1024, 500 * 1024),
    ("500 KB – 5 MB", 500 * 1024, 5 * 1024 * 1024),
    ("> 5 MB", 5 * 1024 * 1024, None),
]


class ImagesTab(QWidget):
    hashLookupFinished = Signal()
    def __init__(
        self,
        case_data: Optional[CaseDataAccess] = None,
        case_folder: Optional[Path] = None,
        parent: Optional[QWidget] = None,
    ) -> None:
        super().__init__(parent)
        self.case_data = case_data
        self.case_folder = case_folder
        self.evidence_id: Optional[int] = None
        self.filters = ImageFilters()
        self._view_mode = "grid"  # "grid", "clusters", or "table"

        # Phase 2: Checkbox tagging - persistent checked state across pagination
        self._checked_image_ids: Set[int] = set()

        # Phase 3: Lazy loading state
        self._data_loaded = False
        self._load_pending = False

        # Stale data flag for lazy refresh after ingestion
        self._data_stale = False

        # Background filter loading worker
        self._filter_worker: Optional[ImageFilterLoadWorker] = None
        # Filter workers replaced by a newer load, kept until their thread has ended
        self._ended_filter_workers: List[ImageFilterLoadWorker] = []
        # Hash checks stopped by Cancel; one is taken out when its result is
        # handled (issue #202)
        self._stopped_hash_check_workers: List[HashCheckWorker] = []
        # Hash checks the tab had at shutdown(); their results are ignored
        self._unheard_hash_check_workers: List[HashCheckWorker] = []

        # Background cluster loading worker
        self._cluster_worker: Optional[ClusterLoadWorker] = None
        # Count line of the Clusters view (#165): set by the cluster load
        self._cluster_count_text = ""

        # Total image count for pagination display
        self._total_image_count: int = 0

        # Compute Missing Hashes (issue #164): the task while it runs, its
        # progress dialog, and the audit logger for the line in the evidence log
        self._phash_task: Optional[MissingPhashTask] = None
        self._phash_progress: Optional[QProgressDialog] = None
        self._phash_cancelling = False
        # True when a change of case told the run to stop (cancel_tasks):
        # the box with the numbers of the cancelled run is not shown
        self._phash_quiet = False
        self.audit_logger = None

        layout = QVBoxLayout()

        # Filters row (shared across all tabs)
        filter_layout = QGridLayout()
        self.tags_label = PlainLabel("Tags")
        filter_layout.addWidget(self.tags_label, 0, 0)
        self.tag_combo = QComboBox()
        self._rebuild_tag_combo([])
        self.tag_combo.currentIndexChanged.connect(self._on_filters_changed)
        filter_layout.addWidget(self.tag_combo, 0, 1)

        self.source_label = PlainLabel("Source")
        filter_layout.addWidget(self.source_label, 0, 2)
        self.source_combo = QComboBox()
        self.source_combo.addItem("All sources", userData="")
        self.source_combo.currentIndexChanged.connect(self._on_filters_changed)
        filter_layout.addWidget(self.source_combo, 0, 3)

        # Extension filter
        self.extension_label = PlainLabel("Extension")
        filter_layout.addWidget(self.extension_label, 0, 4)
        self.extension_combo = QComboBox()
        self.extension_combo.addItem("All extensions", userData="")
        self.extension_combo.currentIndexChanged.connect(self._on_filters_changed)
        self.extension_combo.setToolTip("Filter by file extension (gif, jpg, bmp, etc.)")
        filter_layout.addWidget(self.extension_combo, 0, 5)

        # Phase 3: Size filter
        self.size_label = PlainLabel("Size")
        filter_layout.addWidget(self.size_label, 0, 6)
        self.size_combo = QComboBox()
        for label, _min, _max in SIZE_FILTER_PRESETS:
            self.size_combo.addItem(shown_text(label), userData=(_min, _max))
        self.size_combo.currentIndexChanged.connect(self._on_filters_changed)
        self.size_combo.setToolTip("Filter by file size (requires size data)")
        filter_layout.addWidget(self.size_combo, 0, 7)

        # Hash match filter
        self.hash_match_label = PlainLabel("Hash Match")
        filter_layout.addWidget(self.hash_match_label, 0, 8)
        self.hash_match_combo = QComboBox()
        self.hash_match_combo.addItem("All images", userData="")
        self.hash_match_combo.addItem("Any match", userData="__any__")
        self.hash_match_combo.currentIndexChanged.connect(self._on_filters_changed)
        self.hash_match_combo.setToolTip("Filter by hash list matches (run 'Check Known Hashes' first)")
        filter_layout.addWidget(self.hash_match_combo, 0, 9)

        # URL text filter
        self.url_filter_label = PlainLabel("URL")
        filter_layout.addWidget(self.url_filter_label, 1, 0)
        self.url_filter_input = QLineEdit()
        self.url_filter_input.setPlaceholderText("Filter URLs (contains...)")
        self.url_filter_input.setToolTip("Case-insensitive URL substring filter on image cache URLs")
        self.url_filter_input.setClearButtonEnabled(True)
        self._url_filter_timer = QTimer(self)
        self._url_filter_timer.setSingleShot(True)
        self._url_filter_timer.setInterval(400)  # Debounce 400ms
        self._url_filter_timer.timeout.connect(self._on_filters_changed)
        self.url_filter_input.textChanged.connect(self._on_url_filter_text_changed)
        filter_layout.addWidget(self.url_filter_input, 1, 1, 1, 3)

        # URL exclude filter, next to its counterpart (issue #74)
        filter_layout.addWidget(PlainLabel("URL exclude"), 1, 4)
        self.url_exclude_input = QLineEdit()
        self.url_exclude_input.setPlaceholderText("Exclude URLs containing...")
        self.url_exclude_input.setToolTip(
            "Hide images with any cache URL containing this text "
            "(case-insensitive; images without a URL are kept)"
        )
        self.url_exclude_input.setClearButtonEnabled(True)
        self._url_exclude_timer = QTimer(self)
        self._url_exclude_timer.setSingleShot(True)
        self._url_exclude_timer.setInterval(400)
        self._url_exclude_timer.timeout.connect(self._on_filters_changed)
        self.url_exclude_input.textChanged.connect(self._on_url_exclude_text_changed)
        filter_layout.addWidget(self.url_exclude_input, 1, 5, 1, 3)

        # Cache Key text filter (row 2)
        filter_layout.addWidget(PlainLabel("Cache Key"), 2, 0)
        self.cache_key_filter_input = QLineEdit()
        self.cache_key_filter_input.setPlaceholderText("Filter cache keys (contains...)")
        self.cache_key_filter_input.setToolTip("Case-insensitive cache key substring filter on image discoveries")
        self.cache_key_filter_input.setClearButtonEnabled(True)
        self._cache_key_filter_timer = QTimer(self)
        self._cache_key_filter_timer.setSingleShot(True)
        self._cache_key_filter_timer.setInterval(400)
        self._cache_key_filter_timer.timeout.connect(self._on_filters_changed)
        self.cache_key_filter_input.textChanged.connect(self._on_cache_key_filter_text_changed)
        filter_layout.addWidget(self.cache_key_filter_input, 2, 1, 1, 3)

        # Cache Key exclude filter, next to its counterpart (issue #74)
        filter_layout.addWidget(PlainLabel("Cache Key exclude"), 2, 4)
        self.cache_key_exclude_input = QLineEdit()
        self.cache_key_exclude_input.setPlaceholderText("Exclude cache keys containing...")
        self.cache_key_exclude_input.setToolTip(
            "Hide images with any cache key containing this text "
            "(case-insensitive; images without a cache key are kept)"
        )
        self.cache_key_exclude_input.setClearButtonEnabled(True)
        self._cache_key_exclude_timer = QTimer(self)
        self._cache_key_exclude_timer.setSingleShot(True)
        self._cache_key_exclude_timer.setInterval(400)
        self._cache_key_exclude_timer.timeout.connect(self._on_filters_changed)
        self.cache_key_exclude_input.textChanged.connect(self._on_cache_key_exclude_text_changed)
        filter_layout.addWidget(self.cache_key_exclude_input, 2, 5, 1, 3)

        # Reset filters button
        self.reset_filters_button = QPushButton("↻ Reset")
        self.reset_filters_button.setToolTip("Reset all filters to defaults and reload images")
        self.reset_filters_button.clicked.connect(self._reset_filters)
        self.reset_filters_button.setMaximumWidth(80)
        filter_layout.addWidget(self.reset_filters_button, 2, 8)

        layout.addLayout(filter_layout)

        # Images without a perceptual hash (issue #164): shown only when the
        # evidence has some, with the action that computes them
        self.missing_phash_row = QWidget()
        missing_phash_layout = QHBoxLayout(self.missing_phash_row)
        missing_phash_layout.setContentsMargins(0, 0, 0, 0)
        self.missing_phash_label = PlainLabel()
        self.missing_phash_label.setWordWrap(True)
        missing_phash_layout.addWidget(self.missing_phash_label, 1)
        self.compute_phash_button = QPushButton("Compute Missing Hashes")
        self.compute_phash_button.setToolTip(
            "Compute the perceptual hash of each image of this evidence that has none, "
            "from its copy in the case folder. Images that have a hash are not changed."
        )
        self.compute_phash_button.clicked.connect(self._compute_missing_hashes)
        missing_phash_layout.addWidget(self.compute_phash_button)
        self.missing_phash_row.hide()
        layout.addWidget(self.missing_phash_row)

        # === Subtabs: Grid, Clusters, Table ===
        self.view_tabs = QTabWidget()
        self.view_tabs.currentChanged.connect(self._on_tab_changed)

        # --- Grid Tab ---
        grid_widget = QWidget()
        grid_layout = QVBoxLayout(grid_widget)
        grid_layout.setContentsMargins(0, 0, 0, 0)

        self.model = ImagesListModel(case_data, case_folder=case_folder)
        self.model.set_checked_ids(self._checked_image_ids)
        self.model.set_check_callback(self.on_image_check_changed)
        self.list_view = QListView()
        self.list_view.setViewMode(QListView.IconMode)
        self.list_view.setResizeMode(QListView.Adjust)
        self.list_view.setIconSize(QSize(200, 200))
        self.list_view.setUniformItemSizes(True)
        self.list_view.setSpacing(8)
        self.list_view.setLayoutMode(QListView.Batched)
        self.list_view.setWordWrap(False)
        self.list_view.setItemDelegate(ImageThumbnailDelegate(self.list_view))
        self.list_view.setModel(self.model)
        self.list_view.setContextMenuPolicy(Qt.CustomContextMenu)
        self.list_view.customContextMenuRequested.connect(self._show_context_menu)
        self.list_view.doubleClicked.connect(self._on_image_double_clicked)
        grid_layout.addWidget(self.list_view)
        self.view_tabs.addTab(grid_widget, "🖼️ Grid")

        # --- Clusters Tab ---
        clusters_widget = QWidget()
        clusters_layout = QVBoxLayout(clusters_widget)
        clusters_layout.setContentsMargins(0, 0, 0, 0)

        # Splitter: cluster list on top, member detail on bottom
        self.cluster_splitter = QSplitter(Qt.Vertical)

        self.cluster_model = ImageClustersModel(case_data, case_folder=case_folder)
        self.cluster_model.set_checked_ids(self._checked_image_ids)
        self.cluster_model.set_check_callback(self.on_image_check_changed)
        self.cluster_view = QListView()
        self.cluster_view.setViewMode(QListView.IconMode)
        self.cluster_view.setResizeMode(QListView.Adjust)
        self.cluster_view.setIconSize(QSize(160, 160))
        self.cluster_view.setUniformItemSizes(True)
        self.cluster_view.setSpacing(8)
        self.cluster_view.setLayoutMode(QListView.Batched)
        self.cluster_view.setItemDelegate(ImageThumbnailDelegate(self.cluster_view))
        self.cluster_view.setModel(self.cluster_model)
        self.cluster_view.clicked.connect(self._on_cluster_clicked)
        self.cluster_view.doubleClicked.connect(self._on_cluster_double_clicked)
        self.cluster_splitter.addWidget(self.cluster_view)

        # Cluster member detail view
        self.cluster_members_view = QListView()
        self.cluster_members_view.setViewMode(QListView.IconMode)
        self.cluster_members_view.setResizeMode(QListView.Adjust)
        self.cluster_members_view.setIconSize(QSize(120, 120))
        self.cluster_members_view.setUniformItemSizes(True)
        self.cluster_members_view.setSpacing(4)
        self.cluster_members_model = ImagesListModel(case_data, case_folder=case_folder)
        self.cluster_members_model.set_checked_ids(self._checked_image_ids)
        self.cluster_members_model.set_check_callback(self.on_image_check_changed)
        self.cluster_members_view.setItemDelegate(ImageThumbnailDelegate(self.cluster_members_view))
        self.cluster_members_view.setModel(self.cluster_members_model)
        self.cluster_members_view.doubleClicked.connect(self._on_cluster_member_double_clicked)

        # Wrap members view with a label
        members_container = QWidget()
        members_layout = QVBoxLayout(members_container)
        members_layout.setContentsMargins(0, 0, 0, 0)
        self.cluster_members_label = PlainLabel("Click a cluster above to see all similar images")
        self.cluster_members_label.setStyleSheet("color: #666; padding: 4px;")
        members_layout.addWidget(self.cluster_members_label)
        members_layout.addWidget(self.cluster_members_view)
        self.cluster_splitter.addWidget(members_container)

        self.cluster_splitter.setSizes([300, 200])
        clusters_layout.addWidget(self.cluster_splitter)
        self.view_tabs.addTab(clusters_widget, "🔗 Clusters")

        # --- Table Tab ---
        table_widget = QWidget()
        table_layout = QVBoxLayout(table_widget)
        table_layout.setContentsMargins(0, 0, 0, 0)

        self.table_model = ImagesTableModel(case_data, case_folder=case_folder)
        self.table_model.set_checked_ids(self._checked_image_ids)
        self.table_model.set_check_callback(self.on_image_check_changed)
        self.table_view = QTableView()
        self.table_view.setModel(self.table_model)
        self.table_view.setSelectionBehavior(QTableView.SelectRows)
        self.table_view.setSelectionMode(QTableView.ExtendedSelection)
        # A sort shows the first page: the page label follows (issue #158)
        self.table_model.sort_applied.connect(self._on_table_sorted)
        self.table_view.setSortingEnabled(True)
        self.table_view.setAlternatingRowColors(True)
        self.table_view.verticalHeader().setVisible(False)
        self.table_view.horizontalHeader().setStretchLastSection(True)
        self.table_view.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        self.table_view.setContextMenuPolicy(Qt.CustomContextMenu)
        self.table_view.customContextMenuRequested.connect(self._show_table_context_menu)
        self.table_view.doubleClicked.connect(self._on_table_double_clicked)
        # Set row height for thumbnails and column widths
        self.table_view.verticalHeader().setDefaultSectionSize(40)
        self.table_view.setColumnWidth(0, 50)   # Thumbnail
        self.table_view.setColumnWidth(1, 200)  # Filename
        self.table_view.setColumnWidth(2, 80)   # Size
        self.table_view.setColumnWidth(3, 180)  # Sources
        self.table_view.setColumnWidth(4, 300)  # Original Path
        self.table_view.setColumnWidth(5, 150)  # Timestamp
        self.table_view.setColumnWidth(6, 150)  # MD5
        table_layout.addWidget(self.table_view)
        self.view_tabs.addTab(table_widget, "📋 Table")

        layout.addWidget(self.view_tabs)

        # Phase 2: Checked count label
        checked_layout = QHBoxLayout()
        self.checked_count_label = PlainLabel()
        self.checked_count_label.setStyleSheet("color: #0066cc; font-weight: bold;")
        checked_layout.addWidget(self.checked_count_label)

        self.check_visible_button = QPushButton("Check Visible")
        self.check_visible_button.setToolTip("Check all currently visible images")
        self.check_visible_button.clicked.connect(self._check_visible)
        checked_layout.addWidget(self.check_visible_button)

        self.uncheck_visible_button = QPushButton("Uncheck Visible")
        self.uncheck_visible_button.setToolTip("Uncheck all currently visible images")
        self.uncheck_visible_button.clicked.connect(self._uncheck_visible)
        checked_layout.addWidget(self.uncheck_visible_button)

        self.clear_checks_button = QPushButton("Clear Checks")
        self.clear_checks_button.clicked.connect(self._clear_checked)
        self.clear_checks_button.setEnabled(False)
        checked_layout.addWidget(self.clear_checks_button)
        checked_layout.addStretch()
        layout.addLayout(checked_layout)
        self._update_checked_count_label()

        controls = QHBoxLayout()
        self.prev_button = QPushButton("Previous")
        self.prev_button.clicked.connect(self._page_up)
        self.next_button = QPushButton("Next")
        self.next_button.clicked.connect(self._page_down)
        self.page_label = PlainLabel()

        self.export_button = QPushButton("Export Selected")
        self.export_button.setToolTip("Copy the images selected in the view shown into a folder")
        self.export_button.clicked.connect(self._export_selected)
        self.export_button.setEnabled(False)
        self.export_clusters_button = QPushButton("Export Clusters CSV")
        self.export_clusters_button.clicked.connect(self._export_clusters)
        self.export_clusters_button.hide()  # Only show in cluster mode

        # Tag Checked button (primary batch-tag action)
        self.tag_checked_button = QPushButton("Tag Checked")
        self.tag_checked_button.clicked.connect(self._tag_checked)
        self.tag_checked_button.setToolTip(
            "Tag all checked images (tick checkboxes, then click here)"
        )
        self.tag_checked_button.setEnabled(False)

        # Check Known Hashes button
        self.check_hashes_button = QPushButton("Check Known Hashes")
        self.check_hashes_button.clicked.connect(self._check_known_hashes)
        self.check_hashes_button.setToolTip(
            "Check all images against selected hash lists"
        )

        self.similar_button = QPushButton("Find Similar")
        self.similar_button.setToolTip(
            "Find the images similar to the current image of the view shown (it needs a perceptual hash)"
        )
        self.similar_button.clicked.connect(self._find_similar)
        self.similar_button.setEnabled(False)

        # Pagination controls
        controls.addWidget(self.prev_button)
        controls.addWidget(self.next_button)

        # Page size selector
        controls.addWidget(PlainLabel("Per page:"))
        self.page_size_combo = QComboBox()
        self.page_size_combo.setFixedWidth(70)
        for size in [100, 200, 500, 1000]:
            self.page_size_combo.addItem(f"{size:d}", userData=size)
        self.page_size_combo.setCurrentIndex(1)  # Default 200
        self.page_size_combo.currentIndexChanged.connect(self._on_page_size_changed)
        controls.addWidget(self.page_size_combo)

        # Page label with total
        controls.addWidget(self.page_label)

        # Go to page
        controls.addWidget(PlainLabel("Go to:"))
        self.goto_page_input = QLineEdit()
        self.goto_page_input.setFixedWidth(50)
        self.goto_page_input.setPlaceholderText("#")
        self.goto_page_input.returnPressed.connect(self._goto_page)
        controls.addWidget(self.goto_page_input)

        controls.addStretch()
        controls.addWidget(self.export_button)
        controls.addWidget(self.export_clusters_button)
        controls.addWidget(self.tag_checked_button)
        controls.addWidget(self.check_hashes_button)
        controls.addWidget(self.similar_button)
        layout.addLayout(controls)

        self.setLayout(layout)
        self._update_page_label()

        # Find Similar and Export Selected take the selection of the view
        # shown (#165): Grid, Table or the members of a cluster
        for view, model in self._selection_views().values():
            view.selectionModel().selectionChanged.connect(self._update_selection_actions)
            view.selectionModel().currentChanged.connect(self._update_selection_actions)
            # A reload of the model empties the selection of its view
            model.modelReset.connect(self._update_selection_actions)

    # Public API ---------------------------------------------------------

    def set_case_data(self, case_data: Optional[CaseDataAccess], case_folder: Optional[Path] = None, defer_load: bool = False) -> None:
        """
        Set the case data access object.

        Args:
            case_data: CaseDataAccess instance
            case_folder: Path to case folder
            defer_load: If True, defer data loading until tab is visible (Phase 3)
        """
        self.case_data = case_data
        if case_folder is not None:
            self.case_folder = case_folder
        self.model.set_case_data(case_data, case_folder=case_folder)
        self.cluster_model.set_case_data(case_data, case_folder=case_folder)
        self.table_model.set_case_data(case_data, case_folder=case_folder)
        self.cluster_members_model.set_case_data(case_data, case_folder=case_folder)
        if not defer_load:
            self._populate_filters()
            self._update_page_label()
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
        # The count line of the Clusters view belongs to the evidence before
        self._cluster_count_text = ""
        # Clear checked state on evidence change
        self._checked_image_ids.clear()
        self._update_checked_count_label()

        if not defer_load:
            # Immediate loading (legacy behavior)
            self.model.set_evidence(evidence_id)
            self.cluster_model.set_evidence(evidence_id)
            self.table_model.set_evidence(evidence_id)
            # Set evidence for cluster members model (no reload since it's populated on click)
            self.cluster_members_model.evidence_id = evidence_id
            self._populate_filters()
            self._load_tags()
            self._update_page_label()
        else:
            # Deferred loading - just store the ID, load on showEvent
            self._load_pending = True

    def refresh(self) -> None:
        # Both views, so images tagged while "Untagged" is active drop out of
        # the Table as well (issue #74).
        self.model.reload()
        self.table_model.reload()
        self._update_page_label()

    def mark_stale(self) -> None:
        """Mark data as stale - will refresh on next showEvent.

        Part of lazy refresh pattern to prevent UI freezes.
        Called by main.py when data changes but tab is not visible.
        """
        self._data_stale = True

    def showEvent(self, event):
        """Override showEvent to perform lazy loading when tab becomes visible."""
        super().showEvent(event)

        # Phase 3: Lazy loading - load data on first visibility
        if self._load_pending and not self._data_loaded:
            QTimer.singleShot(10, self._perform_deferred_load)
        # Refresh if data was marked stale while tab was hidden
        elif self._data_stale and self._data_loaded:
            self._data_stale = False
            QTimer.singleShot(10, self.refresh)

    def _perform_deferred_load(self) -> None:
        """Perform the deferred data loading."""
        if self._data_loaded:
            return

        self._data_loaded = True
        self._load_pending = False

        # Set evidence IDs on models WITHOUT triggering immediate reload.
        # The actual data load will happen in _on_filters_loaded() after
        # the background filter query completes.
        if self.evidence_id is not None:
            self.model.set_evidence(self.evidence_id, reload=False)
            self.cluster_model.set_evidence(self.evidence_id, reload=False)
            self.table_model.set_evidence(self.evidence_id, reload=False)
            # Set evidence for cluster members model (no reload since it's populated on click)
            self.cluster_members_model.evidence_id = self.evidence_id
            self._load_tags()

        # Start background filter loading - this shows loading indicators
        # and triggers _on_filters_loaded() when complete
        self._populate_filters()
        self._update_page_label()

    def current_filters(self) -> Dict[str, str]:
        return {
            "tags": self.filters.tags,
            "source": self.filters.source,
        }

    def selected_image_ids(self) -> List[int]:
        """The ids of the images selected in the view shown."""
        return [int(row["id"]) for row in self._selected_rows() if row.get("id") is not None]

    def set_thumbnail_size(self, size: int) -> None:
        self.list_view.setIconSize(QSize(size, size))
        self.model.set_thumbnail_size(size)

    # Helpers ------------------------------------------------------------

    def _populate_filters(self) -> None:
        """
        Populate filter dropdowns with loading placeholders.

        Uses background worker to prevent UI freeze on large datasets.
        """
        if not self.case_data or self.evidence_id is None:
            self.source_combo.blockSignals(True)
            self.source_combo.clear()
            self.source_combo.addItem("All sources", userData="")
            self.source_combo.blockSignals(False)

            self.extension_combo.blockSignals(True)
            self.extension_combo.clear()
            self.extension_combo.addItem("All extensions", userData="")
            self.extension_combo.blockSignals(False)

            self.hash_match_combo.blockSignals(True)
            self.hash_match_combo.clear()
            self.hash_match_combo.addItem("All images", userData="")
            self.hash_match_combo.addItem("Any match", userData="__any__")
            self.hash_match_combo.blockSignals(False)

            self._on_filters_changed()
            return

        # Show loading indicators in dropdowns
        self.source_combo.blockSignals(True)
        self.source_combo.clear()
        self.source_combo.addItem("Loading sources...", userData="__loading__")
        self.source_combo.setEnabled(False)
        self.source_combo.blockSignals(False)

        self.extension_combo.blockSignals(True)
        self.extension_combo.clear()
        self.extension_combo.addItem("Loading extensions...", userData="__loading__")
        self.extension_combo.setEnabled(False)
        self.extension_combo.blockSignals(False)

        self.hash_match_combo.blockSignals(True)
        self.hash_match_combo.clear()
        self.hash_match_combo.addItem("Loading...", userData="__loading__")
        self.hash_match_combo.setEnabled(False)
        self.hash_match_combo.blockSignals(False)

        # Start background worker
        self._release_filter_worker()
        self._filter_worker = ImageFilterLoadWorker(self.case_data, int(self.evidence_id))
        self._filter_worker.finished.connect(self._on_filters_loaded)
        self._filter_worker.start()

    def _release_filter_worker(self) -> None:
        """
        Stop listening to the filter worker without destroying a running thread.

        Qt ends the application when a thread object is destroyed while its
        thread runs: a worker that still runs is kept until its thread has
        ended (as in the File List tab).
        """
        worker, self._filter_worker = self._filter_worker, None
        self._ended_filter_workers = [w for w in self._ended_filter_workers if w.isRunning()]
        if worker is None:
            return
        try:
            worker.finished.disconnect()
        except (RuntimeError, TypeError):
            pass
        if worker.isRunning():
            self._ended_filter_workers.append(worker)

    def _on_filters_loaded(self, data: dict) -> None:
        """
        Handle filter data loaded from background worker.

        Args:
            data: Dict with sources, extensions, hash_matches, tags, total_images
        """
        # Update total image count for pagination
        self._total_image_count = data.get("total_images", 0)

        # Restore current selections
        current_source = self.source_combo.currentData()
        current_ext = self.extension_combo.currentData()
        current_hash_match = self.hash_match_combo.currentData()

        # Populate sources
        sources_with_counts = data.get("sources", [])
        self.source_combo.blockSignals(True)
        self.source_combo.clear()
        self.source_combo.addItem("All sources", userData="")

        # Add "Browser Sources" option if any browser sources exist
        browser_source_count = sum(
            count or 0 for source, count in sources_with_counts
            if source in BROWSER_IMAGE_SOURCES
        )
        if browser_source_count > 0:
            self.source_combo.addItem(f"🌐 Browser Sources ({browser_source_count:d})", userData="__browser__")

        for source, count in sources_with_counts:
            label = self._format_source_label(source, count)
            self.source_combo.addItem(shown_text(label), userData=source)
        self.source_combo.setEnabled(True)
        self.source_combo.blockSignals(False)
        if current_source and current_source != "__loading__":
            index = self.source_combo.findData(current_source)
            if index != -1:
                self.source_combo.setCurrentIndex(index)

        # Populate extensions
        extensions_with_counts = data.get("extensions", [])
        truncated = data.get("extensions_truncated", False)
        extension_count = data.get("extension_count", 0)

        self.extension_combo.blockSignals(True)
        self.extension_combo.clear()
        if truncated:
            self.extension_combo.addItem(
                f"All extensions (showing {len(extensions_with_counts)} of {extension_count:d})",
                userData=""
            )
        else:
            self.extension_combo.addItem("All extensions", userData="")
        for ext, count in extensions_with_counts:
            if ext:  # Skip empty extensions
                label = f"{ext} ({count})" if count else ext
                self.extension_combo.addItem(shown_text(label), userData=ext)
        self.extension_combo.setEnabled(True)
        self.extension_combo.blockSignals(False)
        if current_ext and current_ext != "__loading__":
            index = self.extension_combo.findData(current_ext)
            if index != -1:
                self.extension_combo.setCurrentIndex(index)

        # Populate hash match lists
        hash_match_counts = data.get("hash_matches", [])
        self.hash_match_combo.blockSignals(True)
        self.hash_match_combo.clear()
        self.hash_match_combo.addItem("All images", userData="")
        # Add "Any match" option with total count
        total_matched = sum(count for _, count in hash_match_counts)
        if total_matched > 0:
            self.hash_match_combo.addItem(f"Any match ({total_matched:d})", userData="__any__")
        else:
            self.hash_match_combo.addItem("Any match", userData="__any__")
        # Add individual hash lists
        for list_name, count in hash_match_counts:
            if list_name:
                label = f"🔒 {list_name} ({count})"
                self.hash_match_combo.addItem(shown_text(label), userData=list_name)
        self.hash_match_combo.setEnabled(True)
        self.hash_match_combo.blockSignals(False)
        if current_hash_match and current_hash_match != "__loading__":
            index = self.hash_match_combo.findData(current_hash_match)
            if index != -1:
                self.hash_match_combo.setCurrentIndex(index)

        # Populate tags from worker data
        self._rebuild_tag_combo(data.get("tags", []))

        self._on_filters_changed()
        self._update_source_counts_label(sources_with_counts)
        self._update_missing_phash_hint(int(data.get("missing_phash") or 0))

    def _update_source_counts_label(self, sources_with_counts: List[Tuple[str, Optional[int]]]) -> None:
        """Update tooltip with provenance counts for quick glance."""
        parts = []
        for source, count in sources_with_counts:
            label = self._format_source_label(source, count)
            parts.append(label)
        self.source_label.setToolTip(plain_text(markup("<br/>").join(parts)) if parts else "No sources found")

    def _on_url_filter_text_changed(self, text: str) -> None:
        """Debounce URL filter text changes."""
        self._url_filter_timer.start()

    def _on_cache_key_filter_text_changed(self, text: str) -> None:
        """Debounce cache key filter text changes."""
        self._cache_key_filter_timer.start()

    def _on_url_exclude_text_changed(self, text: str) -> None:
        """Debounce URL exclude text changes."""
        self._url_exclude_timer.start()

    def _on_cache_key_exclude_text_changed(self, text: str) -> None:
        """Debounce cache key exclude text changes."""
        self._cache_key_exclude_timer.start()

    def _rebuild_tag_combo(self, tags: List[Dict[str, Any]]) -> None:
        """Fill the Tags dropdown and keep its selection (issue #74).

        Fixed entries "All tags" and "Untagged" come first. The selection (a
        tag name or the Untagged sentinel) is restored if still present,
        otherwise "All tags" is selected. Emits no signals.
        """
        current_tag = self.tag_combo.currentData()
        self.tag_combo.blockSignals(True)
        self.tag_combo.clear()
        self.tag_combo.addItem("All tags", userData="")
        self.tag_combo.addItem("Untagged", userData=_UNTAGGED_TAG)
        # Tells it apart from a tag that is itself named "Untagged".
        self.tag_combo.setItemData(1, "Images without any tag", Qt.ToolTipRole)
        for tag in tags:
            name = tag["name"]
            count = tag["usage_count"]
            self.tag_combo.addItem(shown_text(f"{name} ({count})"), userData=name)
        if current_tag:
            index = self.tag_combo.findData(current_tag)
            if index != -1:
                self.tag_combo.setCurrentIndex(index)
        self.tag_combo.blockSignals(False)

    def _on_filters_changed(self) -> None:
        # Process pending events to prevent UI lockup when changing filters quickly
        QApplication.processEvents()

        tag_data = self.tag_combo.currentData()
        self.filters.untagged = tag_data is _UNTAGGED_TAG
        self.filters.tags = "" if self.filters.untagged else (tag_data or "")
        self.filters.source = self.source_combo.currentData() or ""
        self.filters.extension = self.extension_combo.currentData() or ""
        self.filters.hash_match = self.hash_match_combo.currentData() or ""
        self.filters.url_text = self.url_filter_input.text().strip()
        self.filters.cache_key_text = self.cache_key_filter_input.text().strip()
        self.filters.url_exclude_text = self.url_exclude_input.text().strip()
        self.filters.cache_key_exclude_text = self.cache_key_exclude_input.text().strip()

        # Phase 3: Size filter
        size_data = self.size_combo.currentData()
        if size_data:
            self.filters.min_size_bytes, self.filters.max_size_bytes = size_data
        else:
            self.filters.min_size_bytes = None
            self.filters.max_size_bytes = None

        # Handle __browser__ filter as tuple of all browser sources
        if self.filters.source == "__browser__":
            sources = tuple(BROWSER_IMAGE_SOURCES)
        elif self.filters.source:
            sources = (self.filters.source,)
        else:
            sources = None

        # Update all models with new filters
        filter_kwargs = dict(
            tags=self.filters.tags,
            sources=sources,
            extension=self.filters.extension,
            hash_match=self.filters.hash_match,
            url_text=self.filters.url_text,
            cache_key_text=self.filters.cache_key_text,
            url_exclude_text=self.filters.url_exclude_text,
            cache_key_exclude_text=self.filters.cache_key_exclude_text,
            untagged=self.filters.untagged,
            min_size_bytes=self.filters.min_size_bytes,
            max_size_bytes=self.filters.max_size_bytes,
        )
        self.model.set_filters(**filter_kwargs)
        self.table_model.set_filters(**filter_kwargs)
        self._update_page_label()

    def _reset_filters(self) -> None:
        """Reset all filters to defaults and reload images."""
        # Block signals to avoid multiple reloads
        self.tag_combo.blockSignals(True)
        self.source_combo.blockSignals(True)
        self.extension_combo.blockSignals(True)
        self.size_combo.blockSignals(True)
        self.hash_match_combo.blockSignals(True)

        try:
            # Reset all combo boxes to first item (default)
            self.tag_combo.setCurrentIndex(0)
            self.source_combo.setCurrentIndex(0)
            self.extension_combo.setCurrentIndex(0)
            self.size_combo.setCurrentIndex(0)
            self.hash_match_combo.setCurrentIndex(0)

            # Reset filter state
            self.filters.tags = ""
            self.filters.source = ""
            self.filters.extension = ""
            self.filters.hash_match = ""
            self.filters.url_text = ""
            self.filters.cache_key_text = ""
            self.filters.url_exclude_text = ""
            self.filters.cache_key_exclude_text = ""
            self.filters.untagged = False
            self.filters.min_size_bytes = None
            self.filters.max_size_bytes = None

            # Clear URL filter text
            self.url_filter_input.clear()

            # Clear cache key filter text
            self.cache_key_filter_input.clear()

            # Clear exclude filter texts
            self.url_exclude_input.clear()
            self.cache_key_exclude_input.clear()

            # The reload below applies the cleared texts; drop the debounced
            # reloads their textChanged signals started.
            for timer in (
                self._url_filter_timer,
                self._cache_key_filter_timer,
                self._url_exclude_timer,
                self._cache_key_exclude_timer,
            ):
                timer.stop()

            # Clear thumbnail cache to force reload
            self.model._thumb_cache.clear()

            # Reset to page 0 and reload all models
            # Use empty string for filters to ensure they are cleared (None skips update)
            filter_kwargs = dict(
                tags="",
                sources=(),  # Empty tuple to clear sources filter
                extension="",
                hash_match="",
                url_text="",
                cache_key_text="",
                url_exclude_text="",
                cache_key_exclude_text="",
                untagged=False,
                min_size_bytes=None,
                max_size_bytes=None,
            )
            self.model.page = 0
            self.model.set_filters(**filter_kwargs)
            self.table_model.page = 0
            self.table_model.set_filters(**filter_kwargs)

            # Update total image count for accurate pagination
            if self.case_data and self.evidence_id is not None:
                sources = self.case_data.list_image_sources_counts(int(self.evidence_id), use_cache=False)
                self._total_image_count = sum(count or 0 for _, count in sources)
        finally:
            # Restore signals
            self.tag_combo.blockSignals(False)
            self.source_combo.blockSignals(False)
            self.extension_combo.blockSignals(False)
            self.size_combo.blockSignals(False)
            self.hash_match_combo.blockSignals(False)

        self._update_page_label()

    def _format_source_label(self, source: str, count: Optional[int] = None) -> str:
        """Return a human-friendly source label with provenance icon and optional count."""
        if not source:
            return "Unknown"
        # Added browser cache/storage source icons
        icon = {
            # Carving tools. Read side for a case of an earlier version:
            # Foremost Carver and Scalpel were removed (issue #242)
            "foremost_carver": "🔨",
            "scalpel": "✂️",
            "bulk_extractor:images": "🔍",
            "bulk_extractor_images": "🔍",
            "image_carving": "🖼️",
            # Filesystem
            "filesystem_images": "📁",
            # Browser cache/storage
            "cache_simple": "🌐",
            "cache_blockfile": "🌐",
            "cache_firefox": "🦊",
            "browser_storage_indexeddb": "💾",
            "safari": "🧭",
        }.get(source, "📁")
        if count is not None:
            return f"{icon} {source} ({count})"
        return f"{icon} {source}"

    def _summarize_exif(self, exif_json: Optional[str]) -> List[str]:
        """Return a concise EXIF summary."""
        if not exif_json:
            return []
        try:
            import json

            exif = json.loads(exif_json)
        except Exception:
            return []
        keys = [
            ("Make", exif.get("Make")),
            ("Model", exif.get("Model")),
            ("DateTime", exif.get("DateTimeOriginal") or exif.get("DateTime")),
            ("Dimensions", f"{exif.get('ImageWidth')}x{exif.get('ImageLength')}" if exif.get("ImageWidth") and exif.get("ImageLength") else None),
        ]
        return [f"{k}: {v}" for k, v in keys if v]

    def _on_tab_changed(self, index: int) -> None:
        """Handle tab changes between Grid, Clusters, and Table views."""
        self._view_mode = ["grid", "clusters", "table"][index]

        # Guard against early signal before buttons are created
        if not hasattr(self, 'prev_button'):
            return

        # Update pagination visibility based on tab
        if self._view_mode == "clusters":
            # Clusters show all - disable pagination
            self.prev_button.setEnabled(False)
            self.next_button.setEnabled(False)
            # Load clusters asynchronously to avoid UI freeze
            self._load_clusters_async()
        else:
            # Grid and Table support pagination
            self.prev_button.setEnabled(True)
            self.next_button.setEnabled(True)

        # Export Clusters CSV only in the Clusters view; Export Selected in
        # every view, for the images selected there (#165)
        if hasattr(self, 'export_clusters_button'):
            self.export_clusters_button.setVisible(self._view_mode == "clusters")
        if hasattr(self, 'similar_button'):
            self._update_selection_actions()

        self._update_page_label()

    def _load_clusters_async(self) -> None:
        """Load clusters in background thread to avoid UI freeze."""
        if not self.case_data or self.evidence_id is None:
            return

        # Cancel any running cluster worker: it is disconnected, and if it
        # still runs after 1 s it is kept until it has ended
        # (``wait_or_retire``), not destroyed with its thread running
        if self._cluster_worker and self._cluster_worker.isRunning():
            old_worker = self._cluster_worker
            try:
                old_worker.finished.disconnect()
                old_worker.error.disconnect()
            except (RuntimeError, TypeError):
                pass
            old_worker.quit()
            wait_or_retire(old_worker, 1000, "ClusterLoadWorker")

        # Show loading state
        self.cluster_members_label.setText("Loading clusters...")
        self._cluster_count_text = "Loading clusters..."

        # Start background worker
        self._cluster_worker = ClusterLoadWorker(
            self.case_data,
            self.evidence_id,
            threshold=self.cluster_model.threshold
        )
        self._cluster_worker.finished.connect(self._on_clusters_loaded)
        self._cluster_worker.error.connect(self._on_clusters_error)
        self._cluster_worker.start()

    def _on_clusters_loaded(self, clusters: list, compared: int = 0, without_phash: int = 0, not_valid: int = 0) -> None:
        """Handle cluster loading completion."""
        self._cluster_count_text = cluster_count_line(compared, without_phash, not_valid)
        self.cluster_model.beginResetModel()
        self.cluster_model._clusters = clusters
        self.cluster_model._thumb_cache.clear()
        self.cluster_model.endResetModel()

        # Update label
        count = len(clusters)
        self.cluster_members_label.setText(f"Click a cluster above to see all similar images ({count} clusters)")
        self._update_page_label()

    def _on_clusters_error(self, error: str) -> None:
        """Handle cluster loading error."""
        self.cluster_members_label.setText(f"Error loading clusters: {error}")
        self._cluster_count_text = ""
        self._update_page_label()

    def _on_cluster_clicked(self, index: QModelIndex) -> None:
        """Handle cluster click to show members in detail view."""
        cluster = self.cluster_model.data(index, Qt.UserRole)
        if not cluster:
            return

        # The members hold the representative once (#192)
        all_members = list(cluster.get("members", []))

        # Update the members label
        count = len(all_members)
        cluster_id = int(cluster.get("cluster_id", index.row() + 1))
        self.cluster_members_label.setText(
            f"Cluster {cluster_id:d} — {count:,} similar image{'' if count == 1 else 's'}:"
        )

        # Load member images into the members model
        # Need to clear thumb cache and set rows properly for thumbnail loading
        self.cluster_members_model._thumb_cache.clear()
        self.cluster_members_model.beginResetModel()
        self.cluster_members_model._rows = all_members
        self.cluster_members_model.endResetModel()

    def _on_cluster_double_clicked(self, index: QModelIndex) -> None:
        """Handle cluster double-click to open representative image preview."""
        cluster = self.cluster_model.data(index, Qt.UserRole)
        if not cluster:
            return
        representative = cluster.get("representative", {})
        if representative:
            self._show_image_preview(representative)

    def _on_cluster_member_double_clicked(self, index: QModelIndex) -> None:
        """Handle cluster member double-click to open image preview."""
        row = self.cluster_members_model.get_row(index)
        if row:
            self._show_image_preview(row)

    def _on_table_double_clicked(self, index: QModelIndex) -> None:
        """Handle table double-click to open image preview."""
        row = self.table_model.get_row(index)
        if row:
            self._show_image_preview(row)

    def _show_table_context_menu(self, pos: QPoint) -> None:
        """Show context menu for table view."""
        index = self.table_view.indexAt(pos)
        if not index.isValid():
            return

        row = self.table_model.get_row(index)
        if not row:
            return

        menu = QMenu(self)
        preview_action = menu.addAction("Preview Image")
        copy_hash_action = menu.addAction("Copy MD5")
        copy_path_action = menu.addAction("Copy Original Path")
        menu.addSeparator()
        tag_action = menu.addAction("Tag Image")

        action = menu.exec_(self.table_view.viewport().mapToGlobal(pos))

        if action == preview_action:
            self._show_image_preview(row)
        elif action == copy_hash_action:
            md5 = row.get("md5", "")
            if md5:
                QApplication.clipboard().setText(md5)
        elif action == copy_path_action:
            fs_path = row.get("fs_path", "")
            if fs_path:
                QApplication.clipboard().setText(fs_path)
        elif action == tag_action:
            image_id = row.get("id")
            if image_id:
                self._tag_images([image_id])

    def _page_up(self) -> None:
        if self._view_mode == "grid":
            self.model.page_up()
        elif self._view_mode == "table":
            self.table_model.page_up()
        self._update_page_label()
        self._scroll_to_top()

    def _page_down(self) -> None:
        if self._view_mode == "grid":
            self.model.page_down()
        elif self._view_mode == "table":
            self.table_model.page_down()
        self._update_page_label()
        self._scroll_to_top()

    def _on_table_sorted(self) -> None:
        """A header click sorted the Table and went back to its first page."""
        if self._view_mode == "table":
            self._update_page_label()
        self.table_view.scrollToTop()

    def _scroll_to_top(self) -> None:
        """Scroll the view to the top after pagination."""
        if self._view_mode == "grid":
            self.list_view.scrollToTop()
        elif self._view_mode == "table":
            self.table_view.scrollToTop()
        else:
            self.cluster_view.scrollToTop()

    def _on_page_size_changed(self, index: int) -> None:
        """Handle page size dropdown change."""
        size = self.page_size_combo.currentData()
        if size:
            self.model.page_size = size
            self.model.page = 0
            self.table_model.page_size = size
            self.table_model.page = 0
            # Reload active model
            if self._view_mode == "grid":
                self.model.reload()
            elif self._view_mode == "table":
                self.table_model.reload()
            self._update_page_label()
            self._scroll_to_top()

    def _goto_page(self) -> None:
        """Handle go-to-page input."""
        text = self.goto_page_input.text().strip()
        if not text:
            return
        try:
            page_num = int(text)
            if page_num < 1:
                page_num = 1
            total_pages = self._get_total_pages()
            if total_pages > 0 and page_num > total_pages:
                page_num = total_pages
            # Update active model
            if self._view_mode == "grid":
                self.model.page = page_num - 1
                self.model.reload()
            elif self._view_mode == "table":
                self.table_model.page = page_num - 1
                self.table_model.reload()
            self._update_page_label()
            self._scroll_to_top()
        except ValueError:
            pass
        finally:
            self.goto_page_input.clear()

    def _get_total_pages(self) -> int:
        """Calculate total number of pages."""
        if self._total_image_count == 0:
            return 1
        page_size = self.model.page_size if self._view_mode == "grid" else self.table_model.page_size
        return (self._total_image_count + page_size - 1) // page_size

    def _update_page_label(self) -> None:
        """Update page label with current page and total."""
        if self._view_mode == "grid":
            current = self.model.current_page() + 1
        elif self._view_mode == "table":
            current = self.table_model.page + 1
        else:
            # Clusters mode - no pagination; what was compared (#165)
            self.page_label.setText(self._cluster_count_text)
            return

        total_pages = self._get_total_pages()
        if self._total_image_count > 0:
            self.page_label.setText(
                f"Page {current} of {total_pages} ({self._total_image_count} images)"
            )
        else:
            self.page_label.setText(f"Page {current}")

    # Selection of the view shown (#165) ---------------------------------

    def _selection_views(self) -> Dict[str, Tuple[QAbstractItemView, Any]]:
        """The view whose selection counts in each view mode, with its model."""
        return {
            "grid": (self.list_view, self.model),
            "table": (self.table_view, self.table_model),
            "clusters": (self.cluster_members_view, self.cluster_members_model),
        }

    def _selected_rows(self) -> List[Dict[str, Any]]:
        """The image rows selected in the view shown, in the order of the view."""
        view, model = self._selection_views()[self._view_mode]
        selection = view.selectionModel()
        if selection is None:
            return []
        rows: List[Dict[str, Any]] = []
        # One index per row: the Table selects whole rows
        for index in sorted(selection.selectedRows(), key=lambda index: index.row()):
            row = model.get_row(index)
            if row:
                rows.append(row)
        return rows

    def _current_row(self) -> Optional[Dict[str, Any]]:
        """The current image of the view shown, if it is selected; None otherwise."""
        view, model = self._selection_views()[self._view_mode]
        selection = view.selectionModel()
        if selection is None:
            return None
        index = selection.currentIndex()
        if not index.isValid() or not selection.isRowSelected(index.row(), index.parent()):
            return None
        return model.get_row(index)

    def _update_selection_actions(self, *_args: Any) -> None:
        """Find Similar and Export Selected are on only with a selection in the view shown."""
        current = self._current_row()
        self.similar_button.setEnabled(bool(current and current.get("phash")))
        self.export_button.setEnabled(bool(self._selected_rows()))

    def _export_selected(self) -> None:
        selected_rows = self._selected_rows()
        if not selected_rows:
            QMessageBox.information(
                self,
                "No selection",
                "Select an image to export.",
            )
            return
        if not self.case_data:
            QMessageBox.warning(
                self,
                "Unavailable",
                "Case data not available.",
            )
            return
        dest_dir = QFileDialog.getExistingDirectory(
            self,
            "Select Export Folder",
            str(Path.home()),
        )
        if not dest_dir:
            return
        items: List[ExportItem] = []
        for row in selected_rows:
            rel_path = row.get("rel_path")
            if not rel_path:
                name = display_name(row) or f"image {row.get('id')}"
                items.append(ExportItem(None, name, name))
                continue
            # Support both aliased discovered_by and raw first_discovered_by
            discovered_by = row.get("discovered_by") or row.get("first_discovered_by")
            source_path = self.case_data.resolve_image_path(
                rel_path,
                evidence_id=self.evidence_id,
                discovered_by=discovered_by,
            )
            # The copy gets the name shown (issue #158); safe_name in
            # export_files makes it usable as a file name
            items.append(ExportItem(source_path, export_name(row) or Path(rel_path).name, rel_path))
        result = export_files(items, Path(dest_dir))
        show_export_result(self, result, "image", "images")

    def _export_clusters(self) -> None:
        """Export clusters to CSV."""
        if self.evidence_id is None:
            QMessageBox.information(
                self,
                "No data",
                "Select an evidence item before exporting.",
            )
            return

        path_str, _ = QFileDialog.getSaveFileName(
            self,
            "Export Clusters",
            str(Path.home() / "image_clusters.csv"),
            "CSV Files (*.csv)",
        )
        if not path_str:
            return

        self.cluster_model.export_to_csv(Path(path_str))
        QMessageBox.information(
            self,
            "Export complete",
            plain_text(f"Clusters exported to {path_str}"),
        )

    # ---------------------------------------------------------------
    # Check Known Hashes (bulk hash list matching)
    # ---------------------------------------------------------------

    def _check_known_hashes(self) -> None:
        """Open dialog to select hash lists and check all images against them."""
        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(
                self,
                "Check Known Hashes",
                "Please select an evidence first."
            )
            return

        # Get available hash lists
        ref_manager = ReferenceListManager(create_dirs=False)
        available = ref_manager.list_available()
        available_hashlists = available.get("hashlists", [])

        if not available_hashlists:
            QMessageBox.information(
                self,
                "No Hash Lists",
                "No hash lists found.\n\n"
                "Add hash lists in Settings → Preferences → Hash Lists tab."
            )
            return

        # Show selection dialog
        dialog = HashListSelectorDialog(available_hashlists, self)
        if dialog.exec() != QDialog.Accepted:
            return

        selected_lists = dialog.get_selected_lists()
        if not selected_lists:
            QMessageBox.information(
                self,
                "No Selection",
                "Please select at least one hash list to check against."
            )
            return

        # Start worker
        self._start_hash_check(selected_lists)

    def _start_hash_check(self, selected_hashlists: List[str]) -> None:
        """Start the hash check worker thread."""
        # Create progress dialog
        self._hash_check_progress = QProgressDialog(
            "Checking images against hash lists...",
            "Cancel",
            0, 100, self
        )
        self._hash_check_progress.setWindowModality(Qt.WindowModal)
        self._hash_check_progress.setAutoClose(False)
        self._hash_check_progress.setMinimumDuration(0)

        # Create and start worker
        self._hash_check_worker = HashCheckWorker(
            self.case_data.db_manager,
            int(self.evidence_id),
            selected_hashlists
        )

        self._hash_check_worker.progress.connect(self._on_hash_check_progress)
        self._hash_check_worker.finished.connect(self._on_hash_check_finished)
        self._hash_check_worker.error.connect(self._on_hash_check_error)
        self._hash_check_progress.canceled.connect(self._cancel_hash_check_worker)

        self._hash_check_worker.start()
        self._hash_check_progress.show()

    def _cancel_hash_check_worker(self) -> None:
        """
        Stop the hash check when the user clicks Cancel (issue #202).

        Only ``progress`` is disconnected. A worker that stops as cancelled
        emits nothing; one that had passed its last stop point when it was
        asked to stop runs to its end, and its ``finished`` or ``error`` is
        handled as after a normal end (``_take_hash_check_result_source``
        tells it apart). The worker stops before its next list or image; one
        that has not ended after 1 second is kept until it ends
        (``wait_or_retire``), not ended by force: it writes through a
        database connection, and a change of case and Remove Evidence wait
        for it up to 10 seconds and are refused when it has not ended by
        then.
        """
        worker = getattr(self, "_hash_check_worker", None)
        if worker is None:
            return
        self._hash_check_worker = None
        try:
            worker.progress.disconnect()
        except (RuntimeError, TypeError):
            pass
        # Listed until its result is handled, or until shutdown() if it sends none
        self._stopped_hash_check_workers.append(worker)
        worker.requestInterruption()
        if not wait_or_retire(worker, 1000, "HashCheckWorker"):
            # A kept worker that stops as cancelled emits nothing and writes
            # its process_log row at its end: the statistics are invalidated
            # again when its thread ends. The native finished() is connected
            # by its signature, as ``finished`` is the result signal; the case
            # data is held by weak reference, as the connection lasts as long
            # as the worker object.
            case_data = getattr(self, "case_data", None)
            evidence_id = getattr(self, "evidence_id", None)
            if case_data is not None and evidence_id is not None:
                case_data_ref = weakref.ref(case_data)
                evidence = int(evidence_id)
                QObject.connect(
                    worker,
                    SIGNAL("finished()"),
                    lambda: _invalidate_hash_check_stats_of(case_data_ref, evidence),
                )
        # Lists matched before the cancel are committed (issue #63)
        self._invalidate_hash_check_stats()

    def _take_hash_check_result_source(self) -> str:
        """
        Which run a result signal belongs to (issue #202).

        ``"ignore"``: its sender is in ``_unheard_hash_check_workers``
        (``shutdown()`` ran: nothing is shown). ``"current"``: its sender is
        the worker of the tab, or there is no sender (a direct call).
        ``"stopped"``: any other sender; one in
        ``_stopped_hash_check_workers`` is taken out of that list.

        ``finished`` and ``error`` stay connected: ``sender()`` names a
        worker only while a connection from it to the tab remains, and the
        result and progress handlers tell the runs apart by it.
        """
        sender = self.sender()
        if sender is not None and sender in self._unheard_hash_check_workers:
            return "ignore"
        if sender is None or sender is getattr(self, "_hash_check_worker", None):
            return "current"
        if sender in self._stopped_hash_check_workers:
            self._stopped_hash_check_workers.remove(sender)
        return "stopped"

    def _close_hash_check_progress(self) -> None:
        """
        Close the progress dialog of the hash check after its result.

        ``close()`` of a progress dialog emits ``canceled``: that connection is
        removed first, so a normal end is not handled as a cancel (issue #202).
        """
        dialog = getattr(self, "_hash_check_progress", None)
        if dialog is None:
            return
        self._hash_check_progress = None
        try:
            dialog.canceled.disconnect(self._cancel_hash_check_worker)
        except (RuntimeError, TypeError):
            pass
        dialog.close()

    def _release_finished_hash_check_worker(self) -> None:
        """
        Let go of the worker after its result: its thread can still run a
        moment; it is kept until it has ended if it still runs after 1 second,
        as a thread object is not destroyed with its thread running.
        """
        worker = getattr(self, "_hash_check_worker", None)
        if worker is None:
            return
        self._hash_check_worker = None
        if wait_or_retire(worker, 1000, "HashCheckWorker"):
            worker.deleteLater()

    def _invalidate_hash_check_stats(self) -> None:
        """The hash check wrote hash matches and a process_log entry (issue #63).

        Called in every outcome (finished, error, cancel): matches of lists
        processed before a failure or cancel stay committed.
        """
        case_data = getattr(self, "case_data", None)
        evidence_id = getattr(self, "evidence_id", None)
        if case_data is None or evidence_id is None:
            return
        try:
            case_data.invalidate_stats(int(evidence_id), (STATS_IMAGES, STATS_PROCESS_LOG))
        except Exception:  # pragma: no cover - defensive
            LOGGER.warning("Failed to invalidate image statistics", exc_info=True)

    def _on_hash_check_progress(self, current: int, total: int) -> None:
        """Update hash check progress dialog."""
        # A report a worker sent before Cancel or shutdown() can still arrive:
        # only the worker of the tab updates the dialog (issue #202)
        sender = self.sender()
        if sender is not None and sender is not getattr(self, "_hash_check_worker", None):
            return
        # shutdown() sets the attribute to None
        dialog = getattr(self, "_hash_check_progress", None)
        if total > 0 and dialog is not None:
            progress = int((current / total) * 100)
            # setValue() of a modal dialog that is shown processes events, so
            # _on_hash_check_finished can run inside it: label first, nothing
            # after.
            dialog.setLabelText(plain_text(f"Checking images... {progress}%"))
            dialog.setValue(progress)

    def _on_hash_check_finished(self, results: dict) -> None:
        """
        Show the result of the hash check of the tab or of one stopped by
        Cancel; nothing for one the tab had at ``shutdown()`` (issue #202).
        """
        source = self._take_hash_check_result_source()
        if source == "ignore":
            return
        if source == "current":
            self._close_hash_check_progress()
            self._release_finished_hash_check_worker()
        self._invalidate_hash_check_stats()

        total_matches = sum(
            v for v in results.values() if isinstance(v, int)
        )

        message = f"Hash check completed!\n\nTotal matches found: {total_matches}\n\n"

        # Show results for each list
        for list_name in sorted(results.keys()):
            count = results[list_name]
            if isinstance(count, int):
                message += f"• {list_name}: {count} matches\n"
            else:
                message += f"• {list_name}: {count}\n"

        QMessageBox.information(self, "Hash Check Complete", plain_text(message))

        # Repopulate filter dropdowns (including hash match options) and refresh data
        # _populate_filters starts a background worker that calls _on_filters_loaded,
        # which preserves current filter selections and triggers model reload.
        self._populate_filters()
        self.hashLookupFinished.emit()

    def _on_hash_check_error(self, error_msg: str) -> None:
        """
        Show the error of the hash check of the tab or of one stopped by
        Cancel; nothing for one the tab had at ``shutdown()`` (issue #202).
        """
        source = self._take_hash_check_result_source()
        if source == "ignore":
            return
        if source == "current":
            self._close_hash_check_progress()
            self._release_finished_hash_check_worker()
        self._invalidate_hash_check_stats()
        QMessageBox.critical(
            self,
            "Hash Check Error",
            plain_text(f"Hash check failed: {error_msg}")
        )

    # Compute Missing Hashes (issue #164) ----------------------------------

    def set_audit_logger(self, audit_logger) -> None:
        """The audit logger of the main window, for the line in the evidence log."""
        self.audit_logger = audit_logger

    def _update_missing_phash_hint(self, count: int) -> None:
        """Show how many images have no perceptual hash; hide the row when none has."""
        if count <= 0:
            self.missing_phash_row.hide()
            return
        if count == 1:
            text = (
                "1 image of this evidence has no perceptual hash, so Find Similar and Clusters "
                "leave it out. Compute Missing Hashes tries to compute it from its copy in the case folder."
            )
        else:
            text = (
                f"{count:,} images of this evidence have no perceptual hash, so Find Similar and Clusters "
                "leave them out. Compute Missing Hashes tries to compute them from their copies in the case folder."
            )
        self.missing_phash_label.setText(text)
        self.missing_phash_row.show()

    def _evidence_logger(self):
        """The logger of the evidence log, or None (no audit logger, or it cannot be had)."""
        if self.audit_logger is None or self.case_data is None or self.evidence_id is None:
            return None
        try:
            label = self.case_data.get_evidence_label(int(self.evidence_id))
            db_path = self.case_data.db_manager.evidence_db_path(
                int(self.evidence_id), label, create_dirs=False
            )
            return self.audit_logger.get_evidence_logger(int(self.evidence_id), db_path)
        except Exception:
            LOGGER.warning("Could not get the log of evidence id=%s", self.evidence_id, exc_info=True)
            return None

    def _compute_missing_hashes(self) -> None:
        """Compute the perceptual hashes of the images that have none, on the thread pool."""
        if self._phash_task is not None:
            return
        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(self, "Compute Missing Hashes", "Please select an evidence first.")
            return
        stats_cache = getattr(self.case_data, "stats_cache", None)
        if stats_cache is not None and stats_cache.writes_open(int(self.evidence_id)):
            QMessageBox.information(
                self,
                "Compute Missing Hashes",
                "This evidence is being extracted or ingested. Wait until the run has ended, "
                "then compute the missing hashes.",
            )
            return

        task = MissingPhashTask(self.case_data, int(self.evidence_id), self._evidence_logger())
        progress = QProgressDialog("Computing perceptual hashes...", "Cancel", 0, 100, self)
        progress.setWindowTitle("Compute Missing Hashes")
        progress.setWindowModality(Qt.WindowModal)
        progress.setAutoClose(False)
        progress.setAutoReset(False)
        progress.setMinimumDuration(0)
        # Open until the task has ended, also after Cancel (as Run All, #177):
        # until then the window takes no input that could close its connection
        keep_open_after_cancel(progress)
        progress.canceled.connect(self._on_missing_phash_cancel)
        task.signals.progress.connect(self._on_missing_phash_progress)
        task.signals.result.connect(self._on_missing_phash_result)
        task.signals.error.connect(self._on_missing_phash_error)
        task.signals.finished.connect(self._on_missing_phash_finished)
        self._phash_task = task
        self._phash_progress = progress
        self._phash_cancelling = False
        self._phash_quiet = False
        self.compute_phash_button.setEnabled(False)
        progress.show()
        # The pool Remove Evidence waits for (issue #175)
        QThreadPool.globalInstance().start(task)

    def _on_missing_phash_cancel(self) -> None:
        """Cancel (or a close of the dialog's window): the task stops before its next image."""
        task, dialog = self._phash_task, self._phash_progress
        if task is None or dialog is None:
            return
        self._phash_cancelling = True
        task.cancel()
        show_cancel_pending(dialog, "Cancelling...\nThe image that is being computed is finished first.")

    def cancel_tasks(self) -> List[str]:
        """
        Tell Compute Missing Hashes to stop; the tab stays in use (a change
        of case stops it before it waits for the thread pool, issue #204).

        As Cancel in its dialog: the task stops before its next image, the
        hashes it wrote stay, and it finishes its process_log row and its
        log line. The box with the numbers of a cancelled run is not shown,
        as it would hold up the change of case; the numbers are in the log
        line. A run that the user cancelled already is left as it is.

        Returns:
            What was told to stop, for a message; empty if no run was stopped
        """
        task = self._phash_task
        if task is None or self._phash_cancelling or task.run_ended():
            return []
        self._phash_quiet = True
        self._phash_cancelling = True
        task.cancel()
        dialog = self._phash_progress
        if dialog is not None:
            show_cancel_pending(dialog, "Cancelling...\nThe image that is being computed is finished first.")
        return ["Compute Missing Hashes"]

    def _on_missing_phash_progress(self, percent: int, message: str) -> None:
        dialog = self._phash_progress
        if dialog is None or self._phash_cancelling:
            return
        # setValue() of a modal dialog processes events: label first
        dialog.setLabelText(plain_text(message))
        dialog.setValue(percent)

    def _close_missing_phash_progress(self) -> None:
        dialog, self._phash_progress = self._phash_progress, None
        if dialog is not None:
            try:
                # Its close() would send canceled() again
                dialog.blockSignals(True)
                dialog.close()
                dialog.deleteLater()
            except RuntimeError:
                pass

    def _missing_phash_written(self) -> None:
        """Hashes were written: statistics and the hint and lists are read again."""
        self._close_missing_phash_progress()
        if self.case_data is not None and self.evidence_id is not None:
            try:
                # The run wrote hashes and a process_log row
                self.case_data.invalidate_stats(int(self.evidence_id), (STATS_IMAGES, STATS_PROCESS_LOG))
            except Exception:  # pragma: no cover - defensive
                LOGGER.warning("Failed to invalidate image statistics", exc_info=True)
        self._populate_filters()

    def _on_missing_phash_result(self, result: MissingPhashResult) -> None:
        # Read first: what follows may handle events, also the end of the task
        quiet = self._phash_quiet
        self._missing_phash_written()
        if quiet and result.cancelled:
            return  # stopped by a change of case (cancel_tasks): no box
        QMessageBox.information(self, "Compute Missing Hashes", plain_text(result.message()))

    def _on_missing_phash_error(self, error: str, _traceback: str) -> None:
        self._missing_phash_written()
        QMessageBox.critical(
            self,
            "Compute Missing Hashes",
            plain_text(
                f"Computing the missing hashes stopped with an error:\n{error}\n\n"
                "The hashes computed before the error are kept."
            ),
        )

    def _on_missing_phash_finished(self) -> None:
        self._close_missing_phash_progress()
        self._phash_task = None
        self._phash_quiet = False
        self.compute_phash_button.setEnabled(True)

    def _find_similar(self) -> None:
        """Find the images similar to the current image of the view shown, by perceptual hash."""
        current = self._current_row()
        if not current or current.get("id") is None:
            QMessageBox.information(self, "Find Similar", "Select an image in the view shown.")
            return
        if not current.get("phash"):
            QMessageBox.information(
                self,
                "Find Similar",
                "The selected image has no perceptual hash.",
            )
            return

        if not self.case_data or self.evidence_id is None:
            QMessageBox.warning(
                self,
                "Find Similar",
                "Case data not available.",
            )
            return

        # Default threshold: 10 bits (similar images)
        threshold = 10
        search = self.case_data.find_similar_to_image(self.evidence_id, int(current["id"]), threshold=threshold)
        if search is None:
            QMessageBox.warning(self, "Find Similar", "The selected image is no longer in the evidence.")
            return
        if phash_to_int(search.reference.get("phash")) is None:
            QMessageBox.information(
                self,
                "Find Similar",
                "The perceptual hash of the selected image is not valid (not 16 hex digits), "
                "so it cannot be compared.",
            )
            return

        count_line = similar_count_line(search.compared, search.without_phash, search.not_valid)
        if not search.matches:
            QMessageBox.information(
                self,
                "Find Similar",
                plain_text(f"No similar images found (threshold: {threshold} bits).\n\n{count_line}"),
            )
            return

        # One row per image, in the order of the search (nearest first). A
        # dialog with a table, not a message box: a message box does not
        # scroll, and with many results it was higher than the screen.
        rows = []
        for img in search.matches:
            distance = img.get("hamming_distance", "?")
            filename = display_name(img) or "Unknown"
            rows.append((filename, distance, describe_similarity(distance)))

        reference = SimilarReference(
            name=display_name(search.reference) or "Unknown",
            details=(("Original Path", first_path_text(search.reference)),),
            phash=str(search.reference.get("phash") or ""),
        )
        dialog = SimilarImagesDialog(rows, threshold, parent=self, reference=reference, count_line=count_line)
        dialog.exec()
        # It holds one table row per result: not kept until the tab is deleted
        dialog.deleteLater()

    def _tag_images(self, image_ids: List[int]) -> None:
        """Open dialog to tag specific images by ID."""
        if not self.case_data or self.evidence_id is None:
            return
        if not image_ids:
            return

        dialog = TagArtifactsDialog(self.case_data, int(self.evidence_id), "image", image_ids, self)
        dialog.tags_changed.connect(self._load_tags)
        if dialog.exec():
            self.refresh()

    def _show_context_menu(self, point: QPoint) -> None:
        if not self.case_data:
            return
        index = self.list_view.indexAt(point)
        if not index.isValid():
            return
        row = self.model.get_row(index)
        if not row:
            return
        menu = QMenu(self)

        preview_action = menu.addAction("Preview Image")
        tag_action = menu.addAction("Tag Image")
        menu.addSeparator()
        check_action = menu.addAction("Check Image")
        reveal_action = menu.addAction("Reveal in case folder")

        chosen = menu.exec(self.list_view.mapToGlobal(point))
        if chosen == reveal_action:
            self._reveal_in_case_folder(row)
        elif chosen == tag_action:
            image_id = row.get("id")
            if image_id:
                self._tag_images([image_id])
        elif chosen == preview_action:
            self._show_image_preview(row)
        elif chosen == check_action:
            image_id = row.get("id")
            if image_id is not None:
                self._checked_image_ids.add(image_id)
                self._update_checked_count_label()
                self.model.layoutChanged.emit()

    def _reveal_in_case_folder(self, row: Dict[str, Any]) -> None:
        if not self.case_data:
            return
        rel_path = row.get("rel_path")
        if not rel_path:
            return
        target = self.case_data.resolve_image_path(
            rel_path,
            evidence_id=self.evidence_id,
            discovered_by=row.get("discovered_by"),
        )
        if target is None or not target.exists():
            QMessageBox.warning(
                self,
                "Reveal in case folder",
                "Unable to locate image on disk.",
            )
            return
        open_folder(target.parent)

    def _load_tags(self) -> None:
        """Load tags into the filter combo box."""
        if not self.case_data or self.evidence_id is None:
            return

        self._rebuild_tag_combo(self.case_data.list_tags(self.evidence_id))

    # ---------------------------------------------------------------
    # Phase 1: Image Preview
    # ---------------------------------------------------------------

    def _on_image_double_clicked(self, index: QModelIndex) -> None:
        """Open image preview dialog on double-click."""
        row = self.model.get_row(index)
        if row:
            self._show_image_preview(row)

    def _show_image_preview(self, row: Dict[str, Any]) -> None:
        """
        Open image preview dialog for the given image row.

        Extracted from _on_image_double_clicked to support calls from
        table view, cluster view, and context menus.
        """
        if not row:
            return

        if not self.case_data:
            return

        # Get thumbnail path
        thumbnail_path = self._get_thumbnail_path(row)

        # Get full image path
        rel_path = row.get("rel_path")
        full_image_path = None
        if rel_path:
            full_image_path = self.case_data.resolve_image_path(
                rel_path,
                evidence_id=self.evidence_id,
                discovered_by=row.get("discovered_by"),
            )

        # Fetch discovery records for multi-source provenance
        discoveries = []
        hash_matches = []
        image_id = row.get("id")
        if image_id and self.evidence_id and self.case_data and self.case_data.db_manager:
            try:
                from core.database import get_image_discoveries, get_hash_matches
                from core.database.helpers.image_names import get_image_display_name
                # Get evidence label for connection lookup
                evidence = self.case_data.get_evidence(self.evidence_id)
                label = evidence.get("label") if evidence else None
                conn = self.case_data.db_manager.get_evidence_conn(self.evidence_id, label)
                if conn:
                    discoveries = get_image_discoveries(conn, self.evidence_id, image_id)
                    hash_matches = get_hash_matches(
                        conn, int(self.evidence_id), image_id=int(image_id)
                    )
                    # The name shown and where it comes from (issue #158)
                    shown = get_image_display_name(conn, int(self.evidence_id), int(image_id))
                    if shown is not None:
                        row = dict(row)
                        row["display_name"], row["display_name_kind"] = shown
            except Exception as e:
                # Gracefully handle missing table or connection issues
                LOGGER.debug("Could not fetch image discoveries/hash matches: %s", e)

        # Fetch tags on-demand (removed from iter_images)
        if image_id and self.evidence_id and self.case_data:
            try:
                tags_str = self.case_data.get_artifact_tags_str(
                    int(self.evidence_id), "image", int(image_id)
                )
                row = dict(row)  # Make a copy to avoid modifying cached data
                row["tags"] = tags_str
            except Exception as e:
                LOGGER.debug("Could not fetch image tags: %s", e)

        # Open preview dialog
        dialog = ImagePreviewDialog(
            image_data=row,
            thumbnail_path=thumbnail_path,
            full_image_path=full_image_path,
            parent=self,
            discoveries=discoveries,
            hash_matches=hash_matches,
        )
        dialog.exec()

    def _get_thumbnail_path(self, row: Dict[str, Any]) -> Optional[Path]:
        """
        Thumbnail of an image for the preview dialog, at the size of the Grid.

        Taken from the Grid model, whatever view the preview was opened
        from: the cache keeps one file per size, and the preview enlarges
        the thumbnail, so the 32 px file of the Table would not do. The file
        is generated when it is not cached yet.
        """
        if not self.case_data:
            return None
        return self.model.thumbnail_path(row)

    # ---------------------------------------------------------------
    # Phase 2: Checkbox Tagging
    # ---------------------------------------------------------------

    def _update_checked_count_label(self) -> None:
        """Update the label showing checked image count."""
        count = len(self._checked_image_ids)
        if count == 0:
            self.checked_count_label.setText("")
            self.clear_checks_button.setEnabled(False)
            if hasattr(self, 'tag_checked_button'):
                self.tag_checked_button.setEnabled(False)
        else:
            self.checked_count_label.setText(
                f"{count} image(s) checked"
            )
            self.clear_checks_button.setEnabled(True)
            if hasattr(self, 'tag_checked_button'):
                self.tag_checked_button.setEnabled(True)

    def _check_visible(self) -> None:
        """Check all currently visible images."""
        rows = self._get_visible_rows()
        for row in rows:
            image_id = row.get("id")
            if image_id is not None:
                self._checked_image_ids.add(image_id)
        self._update_checked_count_label()
        self._emit_layout_changed_all()

    def _uncheck_visible(self) -> None:
        """Uncheck all currently visible images."""
        rows = self._get_visible_rows()
        for row in rows:
            image_id = row.get("id")
            if image_id is not None:
                self._checked_image_ids.discard(image_id)
        self._update_checked_count_label()
        self._emit_layout_changed_all()

    def _get_visible_rows(self) -> List[Dict[str, Any]]:
        """Return list of row dicts for currently visible items in the active view."""
        if self._view_mode == "grid":
            return list(self.model._rows)
        elif self._view_mode == "table":
            return list(self.table_model._rows)
        elif self._view_mode == "clusters":
            # The rows of the member view if it is filled, else the members of
            # every cluster (the representative among them once, #192)
            rows: List[Dict[str, Any]] = []
            if self.cluster_members_model._rows:
                rows.extend(self.cluster_members_model._rows)
            else:
                for cluster in self.cluster_model._clusters:
                    rows.extend(cluster.get("members", []))
            return rows
        return []

    def _emit_layout_changed_all(self) -> None:
        """Emit layoutChanged on all models to refresh checkbox display."""
        self.model.layoutChanged.emit()
        self.table_model.layoutChanged.emit()
        self.cluster_model.layoutChanged.emit()
        self.cluster_members_model.layoutChanged.emit()

    def _clear_checked(self) -> None:
        """Clear all checked images."""
        self._checked_image_ids.clear()
        self._update_checked_count_label()
        # Refresh models to update checkbox display
        self._emit_layout_changed_all()

    def _tag_checked(self) -> None:
        """Open dialog to tag all checked images."""
        if not self.case_data or self.evidence_id is None:
            return

        if not self._checked_image_ids:
            QMessageBox.information(
                self,
                "No Checked Images",
                "Please check at least one image to tag."
            )
            return

        image_ids = list(self._checked_image_ids)

        dialog = TagArtifactsDialog(
            self.case_data, int(self.evidence_id), "image", image_ids, self
        )
        dialog.tags_changed.connect(self._load_tags)
        if dialog.exec():
            # Optionally clear checks after successful tagging
            # self._clear_checked()
            self.refresh()

    def checked_image_ids(self) -> List[int]:
        """Return list of all checked image IDs."""
        return list(self._checked_image_ids)

    def on_image_check_changed(self, image_id: int, checked: bool) -> None:
        """Called by model when an image's checkbox state changes."""
        if checked:
            self._checked_image_ids.add(image_id)
        else:
            self._checked_image_ids.discard(image_id)
        self._update_checked_count_label()

    def shutdown(self) -> None:
        """
        Gracefully stop all background workers before widget destruction.

        Called by MainWindow.closeEvent() and _on_close_evidence_tab() to prevent
        Qt abort from destroying QThread while still running.
        """
        logger = get_logger(__name__)

        # Stop the filter worker and the replaced ones that still run. They
        # read through a database connection: one that does not end in time
        # is kept until it has ended (``wait_or_retire``), not terminated,
        # where a change of case and Remove Evidence wait for it (issue #185)
        self._release_filter_worker()
        for worker in self._ended_filter_workers:
            if worker.isRunning():
                worker.requestInterruption()
                worker.quit()
                wait_or_retire(worker, 2000, "ImageFilterLoadWorker")
        self._ended_filter_workers.clear()

        # Stop the cluster worker: it cannot be interrupted, so it is waited
        # for and otherwise kept alive until it ends (``wait_or_retire``),
        # where Remove Evidence waits for it (issue #175)
        if self._cluster_worker is not None:
            try:
                self._cluster_worker.finished.disconnect()
                self._cluster_worker.error.disconnect()
            except (RuntimeError, TypeError):
                pass
            wait_or_retire(self._cluster_worker, 2000, "ClusterLoadWorker")
            self._cluster_worker = None

        # Stop the hash check: ``progress`` is disconnected; the worker goes
        # to ``_unheard_hash_check_workers``, so a result it sends is ignored.
        # ``finished`` and ``error`` stay connected: ``sender()`` names a
        # worker only while a connection from it to the tab remains, and the
        # result and progress handlers tell the runs apart by it
        worker = getattr(self, "_hash_check_worker", None)
        if worker is not None:
            self._hash_check_worker = None
            try:
                worker.progress.disconnect()
            except (RuntimeError, TypeError):
                pass
            self._unheard_hash_check_workers.append(worker)
            # Kept until it has ended if it does not stop in time, not
            # terminated: it writes through a database connection (issue #185)
            if worker.isRunning():
                worker.requestInterruption()
                worker.quit()
                wait_or_retire(worker, 2000, "HashCheckWorker")
        # Hash checks stopped by Cancel: their results are ignored too (issue #202)
        self._unheard_hash_check_workers.extend(self._stopped_hash_check_workers)
        self._stopped_hash_check_workers.clear()

        # Compute Missing Hashes: cancelled; the task ends before its next
        # image, and Remove Evidence waits for the thread pool (issue #175)
        if self._phash_task is not None:
            task, self._phash_task = self._phash_task, None
            for signal in (task.signals.progress, task.signals.result, task.signals.error, task.signals.finished):
                try:
                    signal.disconnect()
                except (RuntimeError, TypeError):
                    pass
            task.cancel()
        self._close_missing_phash_progress()

        # Close hash check progress dialog if open (``canceled`` disconnected
        # first, as after a result)
        if hasattr(self, '_hash_check_progress') and self._hash_check_progress is not None:
            try:
                self._close_hash_check_progress()
            except RuntimeError:
                pass
            self._hash_check_progress = None

        logger.debug("ImagesTab shutdown complete")
