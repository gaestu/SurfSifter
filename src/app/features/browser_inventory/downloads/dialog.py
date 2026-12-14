"""Browser download details dialog."""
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
from app.common.widgets import add_dialog_body

from .model import BrowserDownloadsTableModel


class BrowserDownloadDetailsDialog(QDialog):
    """Dialog showing full details for a browser download."""

    def __init__(self, row_data: dict, parent=None):
        """
        Initialize browser download details dialog.

        Args:
            row_data: Download data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Browser Download Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 500)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Form layout for fields
        form = QFormLayout()

        # File info
        form.addRow("Filename:", PlainLabel(self.row_data.get("filename") or "N/A"))
        form.addRow("Target Path:", PlainLabel(self.row_data.get("target_path") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Browser info
        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # State info
        state = self.row_data.get("state") or ""
        form.addRow("State:", PlainLabel(state.replace("_", " ").title()))

        danger = self.row_data.get("danger_type") or "not_dangerous"
        danger_explanations = {
            "not_dangerous": "No known risk",
            "dangerous_file": "File type is potentially dangerous",
            "dangerous_url": "URL is known to be dangerous",
            "dangerous_content": "Content flagged as dangerous",
            "uncommon_content": "Content is uncommon/suspicious",
            "user_validated": "User validated as safe",
        }
        danger_display = danger.replace("_", " ").title()
        danger_explain = danger_explanations.get(danger, "")
        form.addRow("Danger Type:", PlainLabel(f"{danger_display} ({danger_explain})"))

        form.addRow("Opened:", PlainLabel("Yes" if self.row_data.get("opened") else "No"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Size info
        total_bytes = self.row_data.get("total_bytes") or 0
        received_bytes = self.row_data.get("received_bytes") or 0
        form.addRow("Total Size:", PlainLabel(BrowserDownloadsTableModel.format_bytes(total_bytes)))
        form.addRow("Received:", PlainLabel(BrowserDownloadsTableModel.format_bytes(received_bytes)))
        form.addRow("MIME Type:", PlainLabel(self.row_data.get("mime_type") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Timestamps
        form.addRow("Start Time:", PlainLabel(self.row_data.get("start_time_utc") or "N/A"))
        form.addRow("End Time:", PlainLabel(self.row_data.get("end_time_utc") or "N/A"))

        layout.addLayout(form)

        # URL section
        layout.addWidget(PlainLabel("URL:"))
        url_text = QTextEdit()
        url_text.setReadOnly(True)
        url_text.setMaximumHeight(60)
        url_text.setPlainText(shown_text(self.row_data.get("url", ""), several_lines=True))
        layout.addWidget(url_text)

        # Referrer section
        referrer = self.row_data.get("referrer")
        if referrer:
            layout.addWidget(PlainLabel("Referrer:"))
            ref_text = QTextEdit()
            ref_text.setReadOnly(True)
            ref_text.setMaximumHeight(40)
            ref_text.setPlainText(shown_text(referrer, several_lines=True))
            layout.addWidget(ref_text)

        # Buttons
        button_layout = QHBoxLayout()

        url = self.row_data.get("url", "")

        copy_btn = QPushButton("Copy URL")
        copy_btn.setEnabled(bool(url))
        copy_btn.clicked.connect(lambda: QApplication.clipboard().setText(url))
        button_layout.addWidget(copy_btn)

        button_layout.addStretch()

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)
