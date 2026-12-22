"""
Downloaded Images subtab - view downloaded image files with thumbnails.

Extracted from downloads/tab.py
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from PySide6.QtCore import Qt, Signal, QSize, QModelIndex, QRect, QTimer
from PySide6.QtWidgets import (
    QWidget,
    QVBoxLayout,
    QHBoxLayout,
    QCheckBox,
    QPushButton,
    QLineEdit,
    QComboBox,
    QMessageBox,
    QListView,
    QAbstractItemView,
    QMenu,
    QApplication,
    QStyledItemDelegate,
    QStyleOptionViewItem,
    QStyleOptionButton,
    QStyle,
    QFileDialog,
)
from PySide6.QtGui import QColor, QPainter, QPalette, QPen, QPixmap, QIcon
from app.common.file_export import LISTED_NAMES, ExportItem, export_files, show_export_result
from app.common.local_files import open_file_or_explain, open_folder
from app.common.gui_text import PlainLabel, plain_text, shown_item, shown_text
from app.common.tls_state import tls_state_text
from app.common.dialogs.similar_images import (
    SimilarImagesDialog,
    SimilarReference,
    describe_similarity,
    similar_count_line,
)

from app.data.case_data import CaseDataAccess
from app.features.downloads.workers import DownloadsListWorker
from app.features.downloads.helpers import (
    TLS_NOT_VERIFIED_COLOR,
    TLS_NOT_VERIFIED_TOOLTIP,
    get_downloads_folder,
)
from app.services import thumbnailer
from app.services.query_loader import wait_or_retire
from core.logging import get_logger
from core.phash import phash_to_int

logger = get_logger(__name__)


# The text of the placeholder of a download without a thumbnail, as the
# report modules have it
NO_PREVIEW = "No Preview"

# Why a download has no thumbnail, by the failure the thumbnailer gives
_NO_PREVIEW_REASONS = {
    thumbnailer.SOURCE_MISSING: "the file is missing",
    thumbnailer.SOURCE_NOT_READ: "the file could not be read",
    thumbnailer.NOT_A_PICTURE: "the file could not be shown as a picture",
    thumbnailer.NOT_WRITTEN: "the thumbnail could not be written to the thumbnail folder",
    thumbnailer.NOT_MADE: "no thumbnail could be made",
}
# Failures whose reason names the error of the operating system
_REASONS_WITH_ERROR = {thumbnailer.SOURCE_NOT_READ, thumbnailer.NOT_WRITTEN, thumbnailer.NOT_MADE}
NO_FILE_RECORDED = "no file is recorded for this download"
NO_THUMBNAIL_FOLDER = "the thumbnail folder of the evidence could not be determined"


def _no_preview_reason(outcome: "thumbnailer.ThumbnailOutcome") -> str:
    """The reason of the tooltip for a thumbnailer outcome without a thumbnail."""
    reason = _NO_PREVIEW_REASONS.get(outcome.failure, _NO_PREVIEW_REASONS[thumbnailer.NOT_MADE])
    if outcome.failure in _REASONS_WITH_ERROR and outcome.error:
        reason += f" ({outcome.error})"
    return reason


def _download_name(download: Dict[str, Any]) -> str:
    """The name of a download in the Find Similar result: as Export names one without a file."""
    return download.get("filename") or download.get("url") or "download"


class DownloadThumbnailDelegate(QStyledItemDelegate):
    """Delegate for downloaded image thumbnails with checkbox."""

    CHECKBOX_SIZE = 20
    CHECKBOX_MARGIN = 4

    def paint(self, painter: QPainter, option: QStyleOptionViewItem, index: QModelIndex) -> None:
        opt = QStyleOptionViewItem(option)
        opt.features &= ~QStyleOptionViewItem.HasCheckIndicator
        super().paint(painter, opt, index)

        # Only draw checkbox if item has a check state AND has an icon (a
        # thumbnail or the placeholder of a download without one)
        check_state = index.data(Qt.CheckStateRole)
        if check_state is None:
            return

        # Skip checkbox for items without icons (no valid thumbnail)
        icon = index.data(Qt.DecorationRole)
        if icon is None or (hasattr(icon, 'isNull') and icon.isNull()):
            return

        checkbox_rect = QRect(
            option.rect.left() + self.CHECKBOX_MARGIN,
            option.rect.top() + self.CHECKBOX_MARGIN,
            self.CHECKBOX_SIZE,
            self.CHECKBOX_SIZE,
        )

        style = option.widget.style() if option.widget else QApplication.style()
        checkbox_option = QStyleOptionButton()
        checkbox_option.rect = checkbox_rect
        checkbox_option.state = QStyle.State_Enabled

        if check_state == Qt.Checked:
            checkbox_option.state |= QStyle.State_On
        else:
            checkbox_option.state |= QStyle.State_Off

        painter.save()
        painter.setBrush(Qt.white)
        painter.setPen(Qt.NoPen)
        painter.setOpacity(0.7)
        painter.drawRoundedRect(checkbox_rect.adjusted(-2, -2, 2, 2), 3, 3)
        painter.restore()

        style.drawControl(QStyle.CE_CheckBox, checkbox_option, painter)

    def editorEvent(self, event, model, option, index) -> bool:
        from PySide6.QtCore import QEvent
        from PySide6.QtGui import QMouseEvent

        if event.type() != QEvent.MouseButtonRelease:
            return super().editorEvent(event, model, option, index)

        # Skip checkbox interaction for items without icons
        icon = index.data(Qt.DecorationRole)
        if icon is None or (hasattr(icon, 'isNull') and icon.isNull()):
            return super().editorEvent(event, model, option, index)

        checkbox_rect = QRect(
            option.rect.left() + self.CHECKBOX_MARGIN,
            option.rect.top() + self.CHECKBOX_MARGIN,
            self.CHECKBOX_SIZE,
            self.CHECKBOX_SIZE,
        )

        if isinstance(event, QMouseEvent) and checkbox_rect.contains(event.pos()):
            current_state = index.data(Qt.CheckStateRole)
            if current_state is not None:
                new_state = Qt.Unchecked if current_state == Qt.Checked else Qt.Checked
                model.setData(index, new_state, Qt.CheckStateRole)
                return True

        return super().editorEvent(event, model, option, index)


class DownloadedImagesPanel(QWidget):
    """Panel for viewing downloaded images with thumbnails."""

    def __init__(
        self,
        evidence_id: int,
        case_data: Optional[CaseDataAccess] = None,
        case_folder: Optional[Path] = None,
        parent: Optional[QWidget] = None,
    ):
        super().__init__(parent)
        self.evidence_id = evidence_id
        self.case_data = case_data
        self.case_folder = case_folder
        self.case_db_path = case_data.db_path if case_data else None

        self._downloads: List[Dict[str, Any]] = []
        self._total_count = 0
        self._selected_ids: Set[int] = set()
        # Download id -> why its item shows the placeholder (no thumbnail)
        self._no_preview: Dict[Any, str] = {}
        self._worker: Optional[DownloadsListWorker] = None
        self._pending_workers: List[DownloadsListWorker] = []  # Keep old workers alive until finished
        self._worker_generation = 0  # Track worker generation to ignore stale results

        # Guards against re-entrant calls
        self._refresh_pending = False
        self._filter_timer = QTimer(self)
        self._filter_timer.setSingleShot(True)
        self._filter_timer.timeout.connect(self.refresh)
        # Set by shutdown(): from then on the panel starts no load
        self._shut_down = False

        self._setup_ui()

    def _setup_ui(self):
        layout = QVBoxLayout(self)
        layout.setContentsMargins(8, 8, 8, 8)

        # Filters
        filter_layout = QHBoxLayout()

        filter_layout.addWidget(PlainLabel("Domain:"))
        self.domain_filter = QComboBox()
        self.domain_filter.addItem("All", "")
        self.domain_filter.currentIndexChanged.connect(self._on_filter_changed)
        filter_layout.addWidget(self.domain_filter)

        filter_layout.addWidget(PlainLabel("Search:"))
        self.search_edit = QLineEdit()
        self.search_edit.setPlaceholderText("Filter by filename...")
        self.search_edit.setClearButtonEnabled(True)
        self.search_edit.textChanged.connect(self._on_filter_changed)
        filter_layout.addWidget(self.search_edit, 1)

        filter_layout.addStretch()
        layout.addLayout(filter_layout)

        # Thumbnail grid (using QListView in icon mode)
        self.list_view = QListView()
        self.list_view.setViewMode(QListView.IconMode)
        self.list_view.setIconSize(QSize(150, 150))
        self.list_view.setSpacing(8)
        self.list_view.setResizeMode(QListView.Adjust)
        self.list_view.setWrapping(True)
        self.list_view.setSelectionMode(QAbstractItemView.ExtendedSelection)
        self.list_view.setMovement(QListView.Static)
        self.list_view.doubleClicked.connect(self._on_item_double_clicked)
        self.list_view.setContextMenuPolicy(Qt.CustomContextMenu)
        self.list_view.customContextMenuRequested.connect(self._show_context_menu)

        # Use custom delegate for checkbox
        self.list_view.setItemDelegate(DownloadThumbnailDelegate(self.list_view))

        layout.addWidget(self.list_view, 1)

        # Actions bar
        actions_layout = QHBoxLayout()

        self.tag_btn = QPushButton("Tag Selected")
        self.tag_btn.clicked.connect(self._on_tag_clicked)
        actions_layout.addWidget(self.tag_btn)

        self.export_btn = QPushButton("Export")
        self.export_btn.clicked.connect(self._on_export_clicked)
        actions_layout.addWidget(self.export_btn)

        self.hash_btn = QPushButton("Check Hashes")
        self.hash_btn.clicked.connect(self._on_hash_check_clicked)
        actions_layout.addWidget(self.hash_btn)

        self.similar_btn = QPushButton("Find Similar")
        self.similar_btn.clicked.connect(self._on_find_similar_clicked)
        actions_layout.addWidget(self.similar_btn)

        actions_layout.addStretch()

        self.open_folder_btn = QPushButton("Open Folder")
        self.open_folder_btn.clicked.connect(self._on_open_folder_clicked)
        actions_layout.addWidget(self.open_folder_btn)

        layout.addLayout(actions_layout)

        # Status
        self.status_label = PlainLabel("0 images downloaded")
        layout.addWidget(self.status_label)

    def _on_filter_changed(self):
        """Handle filter change.

        Added debounce to prevent rapid worker creation.
        """
        self._filter_timer.start(150)

    def refresh(self):
        """Refresh the downloads list.

        Added guard to prevent re-entrant calls.
        """
        if self._shut_down:
            return
        if not self.case_data or not self.case_folder or not self.case_db_path:
            return

        # Coalesce rapid refresh calls
        if self._refresh_pending:
            return
        self._refresh_pending = True

        try:
            # Increment generation - any in-flight workers with old generation will be ignored
            self._worker_generation += 1
            current_gen = self._worker_generation

            # Keep old worker alive until it finishes (prevents QThread crash)
            if self._worker and self._worker.isRunning():
                self._pending_workers.append(self._worker)

            # Clean up finished workers from pending list
            self._pending_workers = [w for w in self._pending_workers if w.isRunning()]

            domain = self.domain_filter.currentData()

            self._worker = DownloadsListWorker(
                self.case_folder,
                self.case_db_path,
                self.evidence_id,
                file_type="image",
                status_filter="completed",
                domain_filter=domain if domain else None,
                search_text=self.search_edit.text() or None,
            )
            # Use lambda to capture generation for staleness check
            self._worker.finished.connect(
                lambda rows, count, gen=current_gen: self._on_data_loaded(rows, count, gen)
            )
            self._worker.error.connect(
                lambda err, gen=current_gen: self._on_load_error(err, gen)
            )
            self._worker.start()
        finally:
            self._refresh_pending = False

    def _on_data_loaded(self, rows: List[Dict], total: int, generation: int = 0):
        """Handle data loaded."""
        if self._shut_down:
            return
        # Ignore stale results from old workers
        if generation != self._worker_generation:
            logger.debug("Ignoring stale DownloadsListWorker result (gen %d vs current %d)", generation, self._worker_generation)
            return

        self._downloads = rows
        self._total_count = total
        self._populate_grid()
        # The items of the grid (one per row loaded) and, when the filters or
        # the limit of the list leave rows out, the completed image downloads
        # of the evidence
        shown = len(rows)
        if shown >= total:
            self.status_label.setText(f"{shown:d} images downloaded")
        else:
            self.status_label.setText(f"Showing {shown:d} of {total:d} images downloaded")

        # Load domains for filter
        self._load_domains()

    def _on_load_error(self, error: str, generation: int = 0):
        """Handle load error."""
        if self._shut_down:
            return
        # Ignore errors from stale workers
        if generation != self._worker_generation:
            return

        self.status_label.setText(f"Error: {error}")

    def _load_domains(self):
        """Load unique domains for filter dropdown."""
        if not self.case_data:
            return

        try:
            domains = self.case_data.list_download_domains(self.evidence_id)
            current = self.domain_filter.currentData()
            # Refilling the combo box is not a filter change: with its
            # signals on, every load started the next one through
            # _on_filter_changed, without end.
            was_blocked = self.domain_filter.blockSignals(True)
            try:
                self.domain_filter.clear()
                self.domain_filter.addItem("All", "")
                for domain in domains:
                    self.domain_filter.addItem(shown_text(domain), domain)

                # Restore selection
                selection_kept = not current
                if current:
                    idx = self.domain_filter.findData(current)
                    if idx >= 0:
                        self.domain_filter.setCurrentIndex(idx)
                        selection_kept = True
            finally:
                self.domain_filter.blockSignals(was_blocked)
            if not selection_kept:
                # The selected domain has no downloads any more and the
                # filter is back at "All": load the list for it.
                self._on_filter_changed()
        except Exception as e:
            logger.warning("Failed to load domains: %s", e)

    def _thumbnail(self, download: Dict[str, Any], thumb_dir: Optional[Path]) -> tuple:
        """The thumbnail of a download, or None and why there is none."""
        dest_path = download.get("dest_path")
        if not dest_path:
            return None, NO_FILE_RECORDED
        if thumb_dir is None:
            return None, NO_THUMBNAIL_FOLDER
        full_path = self.case_folder / dest_path
        try:
            full_path.stat()
        except (FileNotFoundError, NotADirectoryError):
            return None, _NO_PREVIEW_REASONS[thumbnailer.SOURCE_MISSING]
        except OSError:
            # Not known whether the file is there: the thumbnailer says
            # what opening it gives
            pass
        try:
            outcome = thumbnailer.make_thumbnail(full_path, thumb_dir)
        except OSError as exc:
            # The thumbnail folder could not be made
            outcome = thumbnailer.ThumbnailOutcome(
                None, thumbnailer.NOT_WRITTEN, exc.strerror or str(exc)
            )
        except Exception as exc:
            logger.warning("No thumbnail for download %s: %s", download.get("id"), exc, exc_info=True)
            outcome = thumbnailer.ThumbnailOutcome(None, thumbnailer.NOT_MADE)
        if outcome.path is None:
            return None, _no_preview_reason(outcome)
        pixmap = QPixmap(str(outcome.path))
        if pixmap.isNull():
            # The thumbnail file was written but Qt cannot load it
            return None, _NO_PREVIEW_REASONS[thumbnailer.NOT_MADE]
        return pixmap, ""

    def _placeholder_icon(self) -> QIcon:
        """The picture of a download without a thumbnail: a frame with "No Preview"."""
        size = self.list_view.iconSize()
        palette = self.list_view.palette()
        pixmap = QPixmap(size)
        pixmap.fill(palette.color(QPalette.AlternateBase))
        painter = QPainter(pixmap)
        try:
            painter.setPen(QPen(palette.color(QPalette.Mid), 1, Qt.DashLine))
            painter.drawRect(pixmap.rect().adjusted(0, 0, -1, -1))
            painter.setPen(palette.color(QPalette.PlaceholderText))
            painter.drawText(pixmap.rect(), Qt.AlignCenter, NO_PREVIEW)
        finally:
            painter.end()
        return QIcon(pixmap)

    def _populate_grid(self):
        """Populate thumbnail grid: one item per download, a placeholder where there is no thumbnail."""
        from PySide6.QtGui import QStandardItemModel, QStandardItem

        model = QStandardItemModel()
        self._no_preview = {}
        placeholder: Optional[QIcon] = None
        # Thumbnails stored inside _downloads/thumbnails/ folder; looked up once
        thumb_dir: Optional[Path] = None
        if self.case_folder and any(download.get("dest_path") for download in self._downloads):
            downloads_folder = get_downloads_folder(
                self.case_folder, self.evidence_id, self.case_db_path
            )
            if downloads_folder:
                thumb_dir = downloads_folder / "thumbnails"

        for download in self._downloads:
            pixmap, reason = self._thumbnail(download, thumb_dir)

            item = QStandardItem()
            item.setData(download, Qt.UserRole)
            # No editor opens on the item (F2, double click), so its text
            # cannot be changed through the grid
            item.setEditable(False)
            item.setCheckable(True)
            item.setCheckState(Qt.Unchecked)
            if pixmap is not None:
                item.setIcon(QIcon(pixmap))
            else:
                if placeholder is None:
                    placeholder = self._placeholder_icon()
                item.setIcon(placeholder)
                self._no_preview[download.get("id")] = reason

            # A download whose run did not verify TLS certificates is marked
            # with a text under its thumbnail, as in Other Files (#198); a
            # verified one, or one without a value, has no text
            tls_not_verified = download.get("tls_verified") == 0
            if tls_not_verified:
                shown_item(item, tls_state_text(download.get("tls_verified")))
                item.setForeground(QColor(TLS_NOT_VERIFIED_COLOR))

            # Set tooltip; a placeholder first says why there is no thumbnail
            tooltip = ""
            if pixmap is None:
                tooltip += f"{NO_PREVIEW}: {reason}\n"
                if download.get("dest_path"):
                    tooltip += f"File: {download['dest_path']}\n"
            tooltip += f"URL: {download.get('url', '')}\n"
            if tls_not_verified:
                tooltip += f"TLS: {tls_state_text(download.get('tls_verified'))}\n"
                tooltip += f"{TLS_NOT_VERIFIED_TOOLTIP}\n"
            # A row without a recorded size gets "–" (_format_size raised
            # TypeError for it)
            size_bytes = download.get("size_bytes")
            tooltip += f"Size: {'–' if size_bytes is None else self._format_size(size_bytes)}\n"
            if download.get("sha256"):
                tooltip += f"SHA256: {download['sha256'][:16]}..."
            item.setToolTip(plain_text(tooltip))

            model.appendRow(item)

        self.list_view.setModel(model)

    @staticmethod
    def _format_size(size_bytes: int) -> str:
        """Format file size for display."""
        if size_bytes <= 0:
            return "0 B"
        units = ["B", "KB", "MB", "GB"]
        size = float(size_bytes)
        idx = 0
        while size >= 1024 and idx < len(units) - 1:
            size /= 1024
            idx += 1
        return f"{size:.1f} {units[idx]}"

    def _get_selected_downloads(self) -> List[Dict[str, Any]]:
        """Get selected download items."""
        model = self.list_view.model()
        if not model:
            return []

        selected = []
        for i in range(model.rowCount()):
            item = model.item(i)
            if item and item.checkState() == Qt.Checked:
                data = item.data(Qt.UserRole)
                if data:
                    selected.append(data)

        return selected

    def _on_item_double_clicked(self, index: QModelIndex):
        """Handle double-click on image."""
        model = self.list_view.model()
        if not model:
            return

        item = model.itemFromIndex(index)
        if not item:
            return

        download = item.data(Qt.UserRole)
        if download:
            self._open_download(download)

    def _show_context_menu(self, pos):
        """Show context menu for image."""
        index = self.list_view.indexAt(pos)
        if not index.isValid():
            return

        model = self.list_view.model()
        item = model.itemFromIndex(index)
        if not item:
            return

        download = item.data(Qt.UserRole)
        if not download:
            return

        menu = QMenu(self)

        open_action = menu.addAction("Open Image")
        open_action.triggered.connect(lambda: self._open_download(download))

        folder_action = menu.addAction("Open Containing Folder")
        folder_action.triggered.connect(lambda: self._open_containing_folder(download))

        menu.addSeparator()

        copy_url = menu.addAction("Copy Source URL")
        copy_url.triggered.connect(lambda: QApplication.clipboard().setText(download.get("url", "")))

        if download.get("sha256"):
            copy_sha = menu.addAction("Copy SHA256")
            copy_sha.triggered.connect(lambda: QApplication.clipboard().setText(download.get("sha256", "")))

        menu.exec_(self.list_view.mapToGlobal(pos))

    def _open_download(self, download: Dict[str, Any]):
        """Open a downloaded image, if its type is one that is shown or played.

        On an item with the placeholder nothing is opened: a message says
        that no preview could be made of the download, and why.
        """
        if not self.case_folder:
            return
        reason = self._no_preview.get(download.get("id"))
        if reason is not None:
            QMessageBox.information(
                self,
                "Open Image",
                plain_text(f"This download is not opened: no preview could be made of it ({reason})."),
            )
            return
        dest_path = download.get("dest_path")
        if dest_path:
            full_path = self.case_folder / dest_path
            if full_path.exists():
                open_file_or_explain(self, full_path, "Open Image")

    def _open_containing_folder(self, download: Dict[str, Any]):
        """Open folder containing the file; a message says when there is no file."""
        if not self.case_folder:
            return
        title = "Open Containing Folder"
        dest_path = download.get("dest_path")
        if not dest_path:
            QMessageBox.information(self, title, "No file is recorded for this download.")
            return
        full_path = self.case_folder / dest_path
        try:
            full_path.stat()
        except (FileNotFoundError, NotADirectoryError):
            QMessageBox.information(
                self, title, plain_text(f"The file of this download is missing:\n{dest_path}")
            )
            return
        except OSError as exc:
            QMessageBox.information(
                self,
                title,
                plain_text(
                    f"The file of this download could not be checked ({exc.strerror or exc}):\n{dest_path}"
                ),
            )
            return
        open_folder(full_path.parent)

    def _on_tag_clicked(self):
        """Tag selected downloaded images."""
        selected = self._get_selected_downloads()
        if not selected:
            QMessageBox.information(self, "No Selection", "Select images to tag.")
            return

        if not self.case_data or not self.evidence_id:
            QMessageBox.warning(self, "Error", "No case data available.")
            return

        from app.common.dialogs import TagArtifactsDialog

        # Get download IDs
        artifact_ids = [d["id"] for d in selected]

        dialog = TagArtifactsDialog(
            case_data=self.case_data,
            evidence_id=self.evidence_id,
            artifact_type="download",
            artifact_ids=artifact_ids,
            parent=self,
        )
        dialog.tags_changed.connect(self.refresh)
        dialog.exec()

    def _on_export_clicked(self):
        """Export selected images."""
        selected = self._get_selected_downloads()
        if not selected:
            QMessageBox.information(self, "No Selection", "Select images to export.")
            return

        # export_files asks is_file(), which raises for an error other than
        # "no such file" (a folder without search permission): such files
        # are named and nothing is exported
        unchecked = []
        for download in selected:
            dest_path = download.get("dest_path")
            if dest_path and self.case_folder:
                try:
                    (self.case_folder / dest_path).stat()
                except (FileNotFoundError, NotADirectoryError):
                    pass
                except OSError as exc:
                    unchecked.append(f"{dest_path} ({exc.strerror or exc})")
        if unchecked:
            lines = [f"{len(unchecked):d} of the selected files could not be checked, so nothing was exported:"]
            lines.extend(unchecked[:LISTED_NAMES])
            if len(unchecked) > LISTED_NAMES:
                lines.append(f"and {len(unchecked) - LISTED_NAMES:d} more")
            QMessageBox.warning(self, "Export", plain_text("\n".join(lines)))
            return

        folder = QFileDialog.getExistingDirectory(self, "Export to Folder")
        if not folder:
            return

        items = []
        for download in selected:
            dest_path = download.get("dest_path")
            if dest_path and self.case_folder:
                src = self.case_folder / dest_path
                items.append(ExportItem(src, src.name, dest_path))
            else:
                label = download.get("filename") or download.get("url") or "download"
                items.append(ExportItem(None, label, label))
        result = export_files(items, Path(folder))
        show_export_result(self, result, "image", "images")

    def _on_hash_check_clicked(self):
        """Check selected downloaded images against hash lists."""
        selected = self._get_selected_downloads()
        if not selected:
            QMessageBox.information(self, "No Selection", "Select images to check.")
            return

        if not self.case_data or not self.evidence_id:
            QMessageBox.warning(self, "Error", "No case data available.")
            return

        from core.matching import ReferenceListManager
        from app.common.dialogs import HashListSelectorDialog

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
        from PySide6.QtWidgets import QDialog
        dialog = HashListSelectorDialog(available_hashlists, self)
        if dialog.exec() != QDialog.Accepted:
            return

        selected_lists = dialog.get_selected_lists()
        if not selected_lists:
            return

        # Check selected downloads against hash lists
        matched = 0
        for download in selected:
            sha256 = download.get("sha256", "").lower()
            md5 = download.get("md5", "").lower()

            for list_name in selected_lists:
                try:
                    hashes = ref_manager.load_hashlist(list_name)
                    if (sha256 and sha256 in hashes) or (md5 and md5 in hashes):
                        matched += 1
                        break
                except Exception as e:
                    logger.warning("Failed to load hash list %s: %s", list_name, e)

        QMessageBox.information(
            self,
            "Hash Check Complete",
            plain_text(f"Checked {len(selected)} images.\n"
            f"Found {matched} matching hash list entries.")
        )

    def _on_find_similar_clicked(self):
        """Find similar images using pHash."""
        selected = self._get_selected_downloads()
        if not selected:
            QMessageBox.information(self, "No Selection", "Select an image to find similar.")
            return

        if len(selected) > 1:
            QMessageBox.information(
                self,
                "Single Selection Required",
                "Please select only one image to use as the reference for similarity search."
            )
            return

        if not self.case_data or not self.evidence_id:
            QMessageBox.warning(self, "Error", "No case data available.")
            return

        target = selected[0]
        reason = self._no_preview.get(target.get("id"))
        if reason is not None:
            QMessageBox.information(
                self,
                "Find Similar",
                plain_text(f"This download is not compared: no preview could be made of it ({reason})."),
            )
            return
        target_phash = target.get("phash")

        if not target_phash:
            QMessageBox.warning(
                self,
                "No pHash",
                "The selected image does not have a perceptual hash.\n"
                "Only images processed after download have pHash computed."
            )
            return

        # The other completed image downloads of the evidence with a valid
        # hash are compared, exact copies too (#165)
        threshold = 10  # Default Hamming distance threshold
        search = self.case_data.find_similar_downloads(self.evidence_id, int(target["id"]), threshold=threshold)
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

        count_line = similar_count_line(
            search.compared,
            search.without_phash,
            search.not_valid,
            singular="downloaded image",
            plural="downloaded images",
        )
        if not search.matches:
            QMessageBox.information(
                self,
                "No Similar Images",
                plain_text(f"No similar images found (threshold: {threshold} bits).\n\n{count_line}"),
            )
            return

        # The same dialog as Find Similar of the Images tab
        rows = [
            (_download_name(found), found["hamming_distance"], describe_similarity(found["hamming_distance"]))
            for found in search.matches
        ]
        reference = SimilarReference(
            name=_download_name(search.reference),
            details=(("URL", search.reference.get("url") or ""), ("Path", search.reference.get("dest_path") or "")),
            phash=str(search.reference.get("phash") or ""),
        )
        dialog = SimilarImagesDialog(rows, threshold, parent=self, reference=reference, count_line=count_line)
        dialog.exec()
        # It holds one table row per result: not kept until the panel is deleted
        dialog.deleteLater()

    def _on_open_folder_clicked(self):
        """Open downloads folder."""
        if not self.case_folder:
            return

        downloads_folder = get_downloads_folder(
            self.case_folder, self.evidence_id, self.case_db_path
        )
        if downloads_folder and downloads_folder.exists():
            open_folder(downloads_folder)
        else:
            QMessageBox.information(self, "No Downloads", "Downloads folder does not exist yet.")

    def set_case_data(self, case_data: CaseDataAccess, case_folder: Optional[Path] = None):
        """Update case data reference."""
        self.case_data = case_data
        self.case_db_path = case_data.db_path if case_data else None
        if case_folder:
            self.case_folder = case_folder

    def showEvent(self, event):
        """Refresh when panel becomes visible."""
        super().showEvent(event)
        if self.case_data and self.case_folder and not self._downloads:
            self.refresh()

    def shutdown(self) -> None:
        """Gracefully stop all background workers before widget destruction.

        The panel starts no load afterwards: a closed evidence tab is taken
        out of the tab bar but lives on, and its filter timer used to fire.
        """
        self._shut_down = True
        self._filter_timer.stop()

        # Stop current worker
        if self._worker is not None:
            # Disconnect signals first to prevent callbacks during shutdown
            try:
                self._worker.finished.disconnect()
                self._worker.error.disconnect()
            except (RuntimeError, TypeError):
                pass
            # The workers read through database connections: one that does
            # not stop in time is kept until it has ended (``wait_or_retire``),
            # not terminated, where a change of case and Remove Evidence wait
            # for it (issue #185)
            if self._worker.isRunning():
                self._worker.requestInterruption()
                self._worker.quit()
                wait_or_retire(self._worker, 2000, "DownloadsListWorker")
            self._worker = None

        # Stop all pending workers
        for worker in self._pending_workers:
            try:
                worker.finished.disconnect()
                worker.error.disconnect()
            except (RuntimeError, TypeError):
                pass
            if worker.isRunning():
                worker.requestInterruption()
                worker.quit()
                wait_or_retire(worker, 1000, "Pending DownloadsListWorker")
        self._pending_workers.clear()

        logger.debug("DownloadedImagesPanel shutdown complete")
