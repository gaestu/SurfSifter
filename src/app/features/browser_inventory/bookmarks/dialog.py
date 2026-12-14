"""Bookmark details dialog."""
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


class BookmarkDetailsDialog(QDialog):
    """Dialog showing full details for a bookmark."""

    def __init__(self, row_data: dict, parent=None):
        """
        Initialize bookmark details dialog.

        Args:
            row_data: Bookmark data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Bookmark Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 550, 400)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Form layout for fields
        form = QFormLayout()

        # Basic info
        form.addRow("Title:", PlainLabel(self.row_data.get("title") or "N/A"))
        form.addRow("Folder:", PlainLabel(self.row_data.get("folder_path") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Browser info
        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Timestamps
        form.addRow("Date Added:", PlainLabel(self.row_data.get("date_added_utc") or "N/A"))
        form.addRow("Date Modified:", PlainLabel(self.row_data.get("date_modified_utc") or "N/A"))

        layout.addLayout(form)

        # URL section
        layout.addWidget(PlainLabel("URL:"))
        url_text = QTextEdit()
        url_text.setReadOnly(True)
        url_text.setMaximumHeight(60)
        url_text.setPlainText(shown_text(self.row_data.get("url", ""), several_lines=True))
        layout.addWidget(url_text)

        # Buttons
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
