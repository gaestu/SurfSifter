"""Media playback details dialog."""
from __future__ import annotations

from PySide6.QtWidgets import (
    QApplication,
    QDialog,
    QFormLayout,
    QHBoxLayout,
    QPushButton,
    QTextEdit,
)
from app.common.gui_text import PlainLabel, shown_text

from app.common.screen_fit import limit_to_screen
from app.common.web_links import connect_open_url_button
from app.common.widgets import add_dialog_body

from .model import MediaHistoryTableModel


class MediaDetailsDialog(QDialog):
    """Dialog showing full details for a media playback record."""

    def __init__(self, row_data: dict, parent=None):
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Media Playback Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 550, 400)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))
        form.addRow("", PlainLabel(""))

        seconds = self.row_data.get("watch_time_seconds") or 0
        time_str = MediaHistoryTableModel.format_watch_time(seconds)
        form.addRow("Watch Time:", PlainLabel(f"{time_str} ({seconds:,} seconds)"))
        form.addRow("Has Video:", PlainLabel("Yes" if self.row_data.get("has_video") else "No"))
        form.addRow("Has Audio:", PlainLabel("Yes" if self.row_data.get("has_audio") else "No"))
        form.addRow("", PlainLabel(""))
        form.addRow("Last Updated:", PlainLabel(self.row_data.get("last_updated") or "N/A"))
        form.addRow("Origin ID:", PlainLabel(str(self.row_data.get("origin_id") or "N/A")))

        layout.addLayout(form)

        layout.addWidget(PlainLabel("URL:"))
        url_text = QTextEdit()
        url_text.setReadOnly(True)
        url_text.setMaximumHeight(80)
        url_text.setPlainText(shown_text(self.row_data.get("url", ""), several_lines=True))
        layout.addWidget(url_text)

        button_layout = QHBoxLayout()
        url = self.row_data.get("url", "")
        open_btn = QPushButton("Open URL")
        connect_open_url_button(open_btn, url)
        button_layout.addWidget(open_btn)
        copy_btn = QPushButton("Copy URL")
        copy_btn.setEnabled(bool(url))
        copy_btn.clicked.connect(lambda: QApplication.clipboard().setText(url))
        button_layout.addWidget(copy_btn)
        button_layout.addStretch()
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)
        self.layout().addLayout(button_layout)
