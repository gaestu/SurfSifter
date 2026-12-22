"""Closed tab details dialog."""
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


class ClosedTabDetailsDialog(QDialog):
    """Dialog showing full details for a recently closed tab."""

    def __init__(self, row_data: dict, parent=None):
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Closed Tab Details")
        self.setModal(True)
        self._setup_ui()
        limit_to_screen(self, 600, 400)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()
        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))
        if self.row_data.get("user_context_id") is not None:
            form.addRow("Container:", PlainLabel(self.row_data.get("container") or "None"))
        form.addRow("", PlainLabel(""))

        closed_at = self.row_data.get("closed_at_utc") or "N/A"
        form.addRow("Closed At:", PlainLabel(closed_at))

        window_id = self.row_data.get("original_window_id")
        form.addRow("Window ID:", PlainLabel("N/A" if window_id is None else str(window_id)))

        tab_index = self.row_data.get("original_tab_index")
        form.addRow("Tab Index:", PlainLabel("N/A" if tab_index is None else str(tab_index)))

        form.addRow("", PlainLabel(""))

        source_path = self.row_data.get("source_path") or self.row_data.get("logical_path")
        if source_path:
            form.addRow("Source File:", PlainLabel(source_path))

        run_id = self.row_data.get("run_id")
        if run_id:
            form.addRow("Run ID:", PlainLabel(run_id))

        layout.addLayout(form)

        # Title
        layout.addWidget(PlainLabel("Title:"))
        title_text = QTextEdit()
        title_text.setReadOnly(True)
        title_text.setMaximumHeight(40)
        title_text.setPlainText(shown_text(self.row_data.get("title", ""), several_lines=True))
        layout.addWidget(title_text)

        # URL
        layout.addWidget(PlainLabel("URL:"))
        url_text = QTextEdit()
        url_text.setReadOnly(True)
        url_text.setMaximumHeight(60)
        url_text.setPlainText(shown_text(self.row_data.get("url", ""), several_lines=True))
        layout.addWidget(url_text)

        layout.addStretch()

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
