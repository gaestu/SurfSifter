"""
Image preview dialog with metadata display.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from PySide6.QtCore import Qt, QThread, Signal, QSize
from PySide6.QtGui import QPixmap
from PySide6.QtWidgets import (
    QApplication,
    QDialog,
    QHBoxLayout,
    QMessageBox,
    QPushButton,
    QScrollArea,
    QSizePolicy,
    QSplitter,
    QTextEdit,
    QVBoxLayout,
    QWidget,
)
from app.common.gui_text import PlainLabel, RichLabel, markup, plain_text
from app.common.local_files import open_file_or_explain

from app.common.screen_fit import limit_to_screen
from core.database.helpers.image_names import (
    CACHE_URL_SOURCES,
    NAME_FROM_CACHE_URL,
    NAME_FROM_CARVER,
    NAME_FROM_FILE_SYSTEM,
    NAME_OF_COPY,
)
from core.database.helpers.image_times import file_time_text, image_time_label


# Where the name shown comes from, after the name (issue #158)
_NAME_ORIGINS = {
    NAME_FROM_FILE_SYSTEM: "name on the file system",
    NAME_FROM_CACHE_URL: "file name of the cache URL",
    NAME_FROM_CARVER: "name given by the carver",
    NAME_OF_COPY: "name of the copy in the case folder",
}

# Maximum file size (in bytes) before requiring confirmation
MAX_IMAGE_AUTO_LOAD_SIZE = 50 * 1024 * 1024  # 50 MB


class ImageLoaderThread(QThread):
    """Async thread for loading full-size images."""

    loaded = Signal(object)  # QPixmap
    error = Signal(str)

    def __init__(self, image_path: Path, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self.image_path = image_path

    def run(self) -> None:
        try:
            if not self.image_path.exists():
                self.error.emit("Image file not found on disk.")
                return

            pixmap = QPixmap(str(self.image_path))
            if pixmap.isNull():
                self.error.emit("Failed to load image. File may be corrupted.")
                return

            self.loaded.emit(pixmap)
        except Exception as exc:
            self.error.emit(f"Error loading image: {exc}")


class ImagePreviewDialog(QDialog):
    """
    Dialog for displaying large image preview with metadata.

    Features:
    - Shows cached thumbnail immediately
    - Async loads full-size image on demand
    - Displays all image metadata (filename, path, hashes, EXIF, tags)
    - Shows all discovery sources with provenance
    - Open in external viewer button
    - Copy hash values to clipboard
    """

    def __init__(
        self,
        image_data: Dict[str, Any],
        thumbnail_path: Optional[Path],
        full_image_path: Optional[Path],
        parent: Optional[QWidget] = None,
        *,
        discoveries: Optional[List[Dict[str, Any]]] = None,
        hash_matches: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        """
        Initialize image preview dialog.

        Args:
            image_data: Image metadata from images table
            thumbnail_path: Path to cached thumbnail
            full_image_path: Path to full-size image
            parent: Parent widget
            discoveries: Optional list of discovery records (from image_discoveries table)
            hash_matches: Optional list of hash match records (from hash_matches table)
        """
        super().__init__(parent)
        self.image_data = image_data
        self.thumbnail_path = thumbnail_path
        self.full_image_path = full_image_path
        self.discoveries = discoveries or []
        self.hash_matches = hash_matches or []
        self._loader_thread: Optional[ImageLoaderThread] = None
        self._full_pixmap = None

        self.setWindowTitle("Image Preview")
        self.setMinimumSize(900, 450)

        self._setup_ui()
        limit_to_screen(self, 1100, 750)
        self._load_thumbnail()

    def _setup_ui(self) -> None:
        """Build the dialog UI."""
        layout = QVBoxLayout()

        # Main splitter: image on left, metadata on right
        splitter = QSplitter(Qt.Horizontal)

        # Left side: Image preview area
        image_container = QWidget()
        image_layout = QVBoxLayout()
        image_layout.setContentsMargins(0, 0, 0, 0)

        # Scroll area for image
        self.scroll_area = QScrollArea()
        self.scroll_area.setWidgetResizable(True)
        self.scroll_area.setAlignment(Qt.AlignCenter)

        # Image label
        self.image_label = PlainLabel()
        self.image_label.setAlignment(Qt.AlignCenter)
        self.image_label.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Expanding)
        self.image_label.setStyleSheet("background-color: #2d2d2d;")
        self.scroll_area.setWidget(self.image_label)

        image_layout.addWidget(self.scroll_area)

        # Status bar for image loading
        self.status_label = PlainLabel("Loading thumbnail...")
        self.status_label.setAlignment(Qt.AlignCenter)
        self.status_label.setStyleSheet("color: gray; font-style: italic;")
        image_layout.addWidget(self.status_label)

        # Image action buttons
        image_buttons = QHBoxLayout()

        self.load_full_button = QPushButton("Load Full Size")
        self.load_full_button.clicked.connect(self._load_full_image)
        self.load_full_button.setEnabled(False)
        image_buttons.addWidget(self.load_full_button)

        self.open_external_button = QPushButton("Open in External Viewer")
        self.open_external_button.clicked.connect(self._open_external)
        image_buttons.addWidget(self.open_external_button)

        image_buttons.addStretch()
        image_layout.addLayout(image_buttons)

        image_container.setLayout(image_layout)
        splitter.addWidget(image_container)

        # Right side: Metadata panel
        metadata_container = QWidget()
        metadata_layout = QVBoxLayout()

        metadata_label = RichLabel(markup("<b>Image Details</b>"))
        metadata_layout.addWidget(metadata_label)

        self.metadata_display = QTextEdit()
        self.metadata_display.setReadOnly(True)
        self._populate_metadata()
        metadata_layout.addWidget(self.metadata_display)

        # Hash copy buttons
        hash_buttons = QHBoxLayout()

        md5_button = QPushButton("Copy MD5")
        md5_button.clicked.connect(lambda: self._copy_to_clipboard("md5"))
        hash_buttons.addWidget(md5_button)

        sha256_button = QPushButton("Copy SHA256")
        sha256_button.clicked.connect(lambda: self._copy_to_clipboard("sha256"))
        hash_buttons.addWidget(sha256_button)

        phash_button = QPushButton("Copy pHash")
        phash_button.clicked.connect(lambda: self._copy_to_clipboard("phash"))
        hash_buttons.addWidget(phash_button)

        metadata_layout.addLayout(hash_buttons)

        metadata_container.setLayout(metadata_layout)
        splitter.addWidget(metadata_container)

        # Set splitter sizes (70% image, 30% metadata)
        splitter.setSizes([700, 300])

        layout.addWidget(splitter)

        # Dialog buttons
        button_layout = QHBoxLayout()
        button_layout.addStretch()

        close_button = QPushButton("Close")
        close_button.clicked.connect(self.accept)
        button_layout.addWidget(close_button)

        layout.addLayout(button_layout)

        self.setLayout(layout)

    def _populate_metadata(self) -> None:
        """Fill metadata display with image information."""
        lines = []

        # Aggregate all discovery data
        all_sources = []
        all_offsets = []
        all_fs_paths = []
        all_cache_urls = []
        all_cache_keys = []
        all_fs_timestamps = []  # (path, mtime, crtime, atime, inode, partition)
        cache_times: Dict[str, List[str]] = {}  # cache URL -> times of its entries
        # One entry per path and partition: the same path on two partitions
        # is two files (#122)
        seen_fs_locations = set()

        if self.discoveries:
            for disc in self.discoveries:
                src = disc.get('discovered_by', 'unknown')
                if src and src not in all_sources:
                    all_sources.append(src)

                # Collect offsets
                offset = disc.get('carved_offset_bytes')
                if offset is not None and offset not in all_offsets:
                    all_offsets.append(offset)

                # Collect filesystem paths with timestamps
                fs_path = disc.get('fs_path')
                partition = disc.get('partition_index')
                if fs_path and (fs_path, partition) not in seen_fs_locations:
                    seen_fs_locations.add((fs_path, partition))
                    all_fs_paths.append(fs_path)
                    # The extractors store the times as Unix time
                    # (``*_epoch``); the text columns are not written. The
                    # modified time is written as the time of the picture
                    # is (#193)
                    all_fs_timestamps.append({
                        'path': fs_path,
                        'mtime': disc.get('fs_mtime') or file_time_text(disc.get('fs_mtime_epoch')),
                        'crtime': disc.get('fs_crtime') or file_time_text(disc.get('fs_crtime_epoch')),
                        'atime': disc.get('fs_atime') or file_time_text(disc.get('fs_atime_epoch')),
                        'inode': disc.get('fs_inode'),
                        'partition': partition,
                    })

                # Collect cache URLs with the times of their cache entries
                # (the time of the picture is the earliest of them, #193)
                cache_url = disc.get('cache_url')
                if cache_url and cache_url not in all_cache_urls:
                    all_cache_urls.append(cache_url)
                cache_time = disc.get('cache_response_time')
                if cache_url and src in CACHE_URL_SOURCES and cache_time:
                    times = cache_times.setdefault(cache_url, [])
                    if cache_time not in times:
                        times.append(cache_time)

                # Collect cache keys
                cache_key = disc.get('cache_key')
                if cache_key and cache_key not in all_cache_keys:
                    all_cache_keys.append(cache_key)

        # Fallback to legacy field or view columns if no discoveries
        if not all_sources:
            # Try sources from v_image_sources view first
            sources_str = self.image_data.get('sources', '')
            if sources_str:
                all_sources.extend(s.strip() for s in sources_str.split(',') if s.strip())
            else:
                first_source = self.image_data.get('first_discovered_by') or self.image_data.get('discovered_by', '')
                if first_source:
                    all_sources.append(first_source)

        # Also get fs_path from view if not in discoveries
        if not all_fs_paths:
            view_fs_path = self.image_data.get('fs_path')
            if view_fs_path:
                all_fs_paths.append(view_fs_path)
                all_fs_timestamps.append({'path': view_fs_path, 'mtime': None, 'crtime': None, 'atime': None, 'inode': None})

        # === HEADER SECTION ===
        # The name shown, worked out from the finds (issue #158); the copy
        # keeps its name in the Output Path below
        name = self.image_data.get('display_name') or self.image_data.get('filename') or 'N/A'
        origin = _NAME_ORIGINS.get(self.image_data.get('display_name_kind') or "")
        if origin:
            lines.append(markup("<b>Filename:</b> {} <small>({})</small>", name, origin))
        else:
            lines.append(markup("<b>Filename:</b> {}", name))
        lines.append("")

        # === DISCOVERED BY (with source count) ===
        source_count = len(all_sources)
        if all_sources:
            sources_formatted = [self._format_source(s) for s in all_sources]
            if source_count > 1:
                lines.append(markup("<b>Discovered by ({} sources):</b>", source_count))
            else:
                lines.append(markup("<b>Discovered by:</b>"))
            for src_fmt in sources_formatted:
                lines.append(markup("&nbsp;&nbsp;• {}", src_fmt))
        else:
            lines.append(markup("<b>Discovered by:</b> Unknown"))
        lines.append("")

        # === OFFSETS (if any) ===
        if all_offsets:
            lines.append(markup("<b>Offset:</b>"))
            for offset in sorted(all_offsets):
                lines.append(markup("&nbsp;&nbsp;• {} bytes (0x{})", f"{offset:,}", f"{offset:X}"))
            lines.append("")

        # === FILESYSTEM PATHS (if any) ===
        if all_fs_paths:
            lines.append(markup("<b>Filesystem Path:</b>"))
            for ts_info in all_fs_timestamps:
                path = ts_info['path']
                lines.append(markup("&nbsp;&nbsp;📁 <code>{}</code>", path))
                # Show timestamps inline if available
                ts_parts = []
                if ts_info.get('mtime'):
                    ts_parts.append(f"Modified: {ts_info['mtime']}")
                if ts_info.get('crtime'):
                    ts_parts.append(f"Created: {ts_info['crtime']}")
                if ts_info.get('atime'):
                    ts_parts.append(f"Accessed: {ts_info['atime']}")
                if ts_info.get('inode') is not None:
                    ts_parts.append(f"Inode: {ts_info['inode']}")
                # Not recorded before #122, and not by carvers or caches
                if ts_info.get('partition') is not None:
                    ts_parts.append(f"Partition: {ts_info['partition']}")
                if ts_parts:
                    lines.append(markup("&nbsp;&nbsp;&nbsp;&nbsp;<small>{}</small>", ' | '.join(ts_parts)))
            lines.append("")

        # === CACHE URLs (if any) ===
        if all_cache_urls:
            lines.append(markup("<b>Cache URL:</b>"))
            for url in all_cache_urls:
                url_display = url[:100] + '...' if len(url) > 100 else url
                lines.append(markup("&nbsp;&nbsp;🌐 <code>{}</code>", url_display))
                for cache_time in sorted(cache_times.get(url, [])):
                    lines.append(markup(
                        "&nbsp;&nbsp;&nbsp;&nbsp;<small>Cache entry time: {}</small>", cache_time
                    ))
            lines.append("")

        # === CACHE KEYS (if different from URLs) ===
        cache_keys_unique = [k for k in all_cache_keys if k not in all_cache_urls]
        if cache_keys_unique:
            lines.append(markup("<b>Cache Key:</b>"))
            for key in cache_keys_unique:
                key_display = key[:80] + '...' if len(key) > 80 else key
                lines.append(markup("&nbsp;&nbsp;🔑 <code>{}</code>", key_display))
            lines.append("")

        # === OUTPUT PATH (where the extracted file is stored) ===
        rel_path = self.image_data.get('rel_path')
        if rel_path:
            lines.append(markup("<b>Output Path:</b> <code>{}</code>", rel_path))
            lines.append("")

        # === HASHES ===
        lines.append(markup("<b>MD5:</b> <code>{}</code>", self.image_data.get('md5', 'N/A')))
        sha256 = self.image_data.get('sha256', 'N/A')
        lines.append(markup("<b>SHA256:</b> <code>{}</code>", sha256 if sha256 else 'N/A'))
        phash = self.image_data.get('phash')
        lines.append(markup("<b>pHash:</b> <code>{}</code>", phash if phash else 'N/A'))
        lines.append("")

        # === HASH MATCHES ===
        if self.hash_matches:
            lines.append(markup("<b>Hash Matches ({}):</b>", len(self.hash_matches)))
            for match in self.hash_matches:
                list_name = match.get("list_name") or match.get("db_name", "Unknown")
                matched_at = match.get("matched_at_utc", "")
                note = match.get("note", "")
                parts = [f"🔒 {list_name}"]
                if matched_at:
                    parts.append(f"matched {matched_at}")
                line = markup("{}", " — ".join(parts))
                if note:
                    line = markup("{} <small>({})</small>", line, note)
                lines.append(markup("&nbsp;&nbsp;{}", line))
        else:
            lines.append(markup("<b>Hash Matches:</b> None"))
        lines.append("")

        # Size info
        size_bytes = self.image_data.get('size_bytes')
        if size_bytes:
            if size_bytes < 1024:
                size_str = f"{size_bytes} bytes"
            elif size_bytes < 1024 * 1024:
                size_str = f"{size_bytes / 1024:.1f} KB"
            else:
                size_str = f"{size_bytes / (1024 * 1024):.1f} MB"
            lines.append(markup("<b>Size:</b> {}", size_str))

        # Timestamp (worked out from the finds, with its kind; issue #193) and tags
        ts_utc = self.image_data.get('ts_utc')
        ts_label = image_time_label(self.image_data.get('ts_kind'))
        if not ts_utc:
            lines.append(markup("<b>Timestamp:</b> {}", "None"))
        elif ts_label:
            lines.append(markup("<b>Timestamp:</b> {} ({})", ts_utc, ts_label))
        else:
            lines.append(markup("<b>Timestamp:</b> {}", ts_utc))
        tags = self.image_data.get('tags', '')
        lines.append(markup("<b>Tags:</b> {}", tags if tags else 'None'))
        lines.append("")

        # EXIF data
        exif_json = self.image_data.get('exif_json')
        if exif_json:
            lines.append(markup("<b>EXIF Data:</b>"))
            try:
                exif = json.loads(exif_json)
                for key, value in exif.items():
                    if value is not None:
                        lines.append(markup("&nbsp;&nbsp;{}: {}", key, value))
            except json.JSONDecodeError:
                lines.append(markup("&nbsp;&nbsp;(invalid EXIF data)"))
        else:
            lines.append(markup("<b>EXIF Data:</b> None"))

        # Notes
        notes = self.image_data.get('notes', '')
        if notes:
            lines.append("")
            lines.append(markup("<b>Notes:</b>"))
            lines.append(notes)

        self.metadata_display.setHtml(markup("<br/>").join(lines))

    def _get_source_icon(self, source: str) -> str:
        """Get icon for discovery source type."""
        if not source:
            return "❓"
        # Added browser cache/storage icons
        return {
            # Carving tools. Read side for a case of an earlier version:
            # Foremost Carver and Scalpel were removed (issue #242)
            "foremost_carver": "🔨",
            "scalpel": "✂️",
            "bulk_extractor:images": "🔍",
            "bulk_extractor_images": "🔍",
            "image_carving": "🖼️",
            # Filesystem
            "filesystem_images": "📂",
            # Browser cache/storage
            "cache_simple": "🌐",
            "cache_blockfile": "🌐",
            "cache_firefox": "🦊",
            "browser_storage_indexeddb": "💾",
            "safari": "🧭",
            "browser_cache": "🌐",  # Legacy
        }.get(source, "📁")

    def _format_source(self, source: str) -> str:
        """Format source with icon."""
        if not source:
            return "Unknown"
        icon = self._get_source_icon(source)
        return f"{icon} {source}"

    def _load_thumbnail(self) -> None:
        """Load and display cached thumbnail."""
        if self.thumbnail_path and self.thumbnail_path.exists():
            pixmap = QPixmap(str(self.thumbnail_path))
            if not pixmap.isNull():
                # Scale up thumbnail for display
                scaled = pixmap.scaled(
                    QSize(400, 400),
                    Qt.KeepAspectRatio,
                    Qt.SmoothTransformation,
                )
                self.image_label.setPixmap(scaled)
                self.status_label.setText(
                    "Showing thumbnail. Click 'Load Full Size' for original image."
                )
                self.load_full_button.setEnabled(self.full_image_path is not None)
                return

        # No thumbnail available
        self.image_label.setText("No preview available")
        self.status_label.setText("Thumbnail not found.")
        self.load_full_button.setEnabled(self.full_image_path is not None)

    def _load_full_image(self) -> None:
        """Start async loading of full-size image."""
        if not self.full_image_path:
            QMessageBox.warning(
                self,
                "Image Not Found",
                "The original image file path is not available.",
            )
            return

        if not self.full_image_path.exists():
            QMessageBox.warning(
                self,
                "Image Not Found",
                "The original image file no longer exists on disk.",
            )
            return

        # Check file size
        try:
            file_size = self.full_image_path.stat().st_size
            if file_size > MAX_IMAGE_AUTO_LOAD_SIZE:
                size_mb = file_size / (1024 * 1024)
                reply = QMessageBox.question(
                    self,
                    "Large Image",
                    plain_text(f"This image is {size_mb:.1f} MB. Loading large images may "
                    "take time and memory.\n\nContinue?"),
                    QMessageBox.Yes | QMessageBox.No,
                    QMessageBox.No,
                )
                if reply != QMessageBox.Yes:
                    return
        except OSError:
            pass  # Continue anyway

        self.load_full_button.setEnabled(False)
        self.status_label.setText("Loading full-size image...")

        self._loader_thread = ImageLoaderThread(self.full_image_path, self)
        self._loader_thread.loaded.connect(self._on_image_loaded)
        self._loader_thread.error.connect(self._on_image_error)
        self._loader_thread.start()

    def _on_image_loaded(self, pixmap) -> None:
        """Handle successful image load."""
        self._full_pixmap = pixmap

        # Scale to fit scroll area while maintaining aspect ratio
        available_size = self.scroll_area.size()
        scaled = pixmap.scaled(
            available_size,
            Qt.KeepAspectRatio,
            Qt.SmoothTransformation,
        )
        self.image_label.setPixmap(scaled)

        # Update status
        self.status_label.setText(
            f"Full image loaded ({pixmap.width()}×{pixmap.height()} pixels)"
        )
        self.load_full_button.setText("Reload Full Size")
        self.load_full_button.setEnabled(True)

    def _on_image_error(self, message: str) -> None:
        """Handle image load error."""
        self.status_label.setText(f"Error: {message}")
        self.load_full_button.setEnabled(True)

        QMessageBox.warning(
            self,
            "Image Load Error",
            plain_text(message),
        )

    def _open_external(self) -> None:
        """Open image in system default viewer."""
        if not self.full_image_path:
            QMessageBox.warning(
                self,
                "Image Not Found",
                "The original image file path is not available.",
            )
            return

        if not self.full_image_path.exists():
            QMessageBox.warning(
                self,
                "Image Not Found",
                "The original image file no longer exists on disk.",
            )
            return

        open_file_or_explain(self, self.full_image_path, "Open Image")

    def _copy_to_clipboard(self, hash_type: str) -> None:
        """Copy hash value to clipboard."""
        value = self.image_data.get(hash_type, "")
        if value:
            QApplication.clipboard().setText(value)
            self.status_label.setText(
                f"{hash_type.upper()} copied to clipboard."
            )
        else:
            self.status_label.setText(
                f"No {hash_type.upper()} value available."
            )

    def closeEvent(self, event) -> None:
        """Clean up loader thread on close."""
        if self._loader_thread and self._loader_thread.isRunning():
            self._loader_thread.quit()
            self._loader_thread.wait(1000)
        super().closeEvent(event)
