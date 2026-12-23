"""Cookie details dialog."""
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

from .model import no_expiry_text


class CookieDetailsDialog(QDialog):
    """Dialog showing full details for a cookie."""

    def __init__(self, row_data: dict, parent=None):
        """
        Initialize cookie details dialog.

        Args:
            row_data: Cookie data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Cookie Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 550, 450)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Form layout for fields
        form = QFormLayout()

        # Basic info
        form.addRow("Domain:", PlainLabel(self.row_data.get("domain", "N/A")))
        form.addRow("Name:", PlainLabel(self.row_data.get("name", "N/A")))
        # An empty path is the whole site; none at all could not be read (#258)
        path = self.row_data.get("path")
        form.addRow("Path:", PlainLabel("Unknown" if path is None else path or "/"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Browser info
        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))
        if self.row_data.get("user_context_id") is not None:
            form.addRow("Container:", PlainLabel(self.row_data.get("container") or "None"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Security flags
        form.addRow("Secure:", PlainLabel("Yes" if self.row_data.get("is_secure") else "No"))
        form.addRow("HttpOnly:", PlainLabel("Yes" if self.row_data.get("is_httponly") else "No"))
        form.addRow("SameSite:", PlainLabel(self.row_data.get("samesite") or "unset"))
        form.addRow("Encrypted:", PlainLabel("Yes" if self.row_data.get("encrypted") else "No"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Timestamps
        form.addRow("Created:", PlainLabel(self.row_data.get("creation_utc") or "N/A"))
        form.addRow("Last Access:", PlainLabel(self.row_data.get("last_access_utc") or "N/A"))
        form.addRow("Expires:", PlainLabel(self.row_data.get("expires_utc") or no_expiry_text(self.row_data)))

        layout.addLayout(form)

        # Value section
        layout.addWidget(PlainLabel("Value:"))
        value_text = QTextEdit()
        value_text.setReadOnly(True)
        value_text.setMaximumHeight(80)
        value = self.row_data.get("value", "")
        if self.row_data.get("encrypted") and not value:
            value_text.setPlainText("[Encrypted - no plaintext value]")
        else:
            value_text.setPlainText(shown_text(value, several_lines=True))
        layout.addWidget(value_text)

        # Encrypted value section (if encrypted)
        encrypted_value = self.row_data.get("encrypted_value")
        if encrypted_value and isinstance(encrypted_value, bytes):
            layout.addWidget(PlainLabel("Encrypted Value (hex):"))
            enc_text = QTextEdit()
            enc_text.setReadOnly(True)
            enc_text.setMaximumHeight(80)
            enc_text.setPlainText(shown_text(encrypted_value.hex(), several_lines=True))
            layout.addWidget(enc_text)

        # Buttons
        button_layout = QHBoxLayout()

        copy_value_btn = QPushButton("Copy Value")
        copy_value_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(self.row_data.get("value", ""))
        )
        button_layout.addWidget(copy_value_btn)

        button_layout.addStretch()

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)
