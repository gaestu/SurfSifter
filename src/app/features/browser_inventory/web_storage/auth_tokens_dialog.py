"""Storage token details dialog."""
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


class StorageTokenDetailsDialog(QDialog):
    """Dialog showing full details for a storage token."""

    def __init__(self, row_data: dict, parent=None):
        """
        Initialize storage token details dialog.

        Args:
            row_data: Token data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Storage Token Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 500)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Form layout for fields
        form = QFormLayout()

        # Token type and risk
        token_type = (self.row_data.get("token_type") or "unknown").replace("_", " ").title()
        risk = (self.row_data.get("risk_level") or "medium").upper()
        form.addRow("Token Type:", PlainLabel(token_type))
        form.addRow("Risk Level:", PlainLabel(risk))

        form.addRow("", PlainLabel(""))  # Spacer

        # Origin and key
        form.addRow("Origin:", PlainLabel(self.row_data.get("origin") or "N/A"))
        form.addRow("Storage Key:", PlainLabel(self.row_data.get("storage_key") or "N/A"))
        form.addRow("Storage Type:", PlainLabel(self.row_data.get("storage_type") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Browser info
        form.addRow("Browser:", PlainLabel((self.row_data.get("browser") or "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # JWT-specific fields
        issuer = self.row_data.get("issuer")
        subject = self.row_data.get("subject")
        if issuer:
            form.addRow("Issuer (iss):", PlainLabel(issuer))
        if subject:
            form.addRow("Subject (sub):", PlainLabel(subject))

        # Associated email
        email = self.row_data.get("associated_email")
        if email:
            form.addRow("Email:", PlainLabel(email))

        form.addRow("", PlainLabel(""))  # Spacer

        # Expiration
        form.addRow("Expires:", PlainLabel(self.row_data.get("expires_at_utc") or "Unknown"))
        form.addRow("Expired:", PlainLabel("Yes" if self.row_data.get("is_expired") else "No"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Timestamps
        form.addRow("Created:", PlainLabel(self.row_data.get("created_at") or "N/A"))

        layout.addLayout(form)

        # Token value section
        layout.addWidget(PlainLabel("Token Value:"))
        token_text = QTextEdit()
        token_text.setReadOnly(True)
        token_text.setMaximumHeight(100)
        token_value = self.row_data.get("token_value", "")
        token_text.setPlainText(shown_text(token_value, several_lines=True))
        layout.addWidget(token_text)

        # Hash
        token_hash = self.row_data.get("token_hash")
        if token_hash:
            layout.addWidget(PlainLabel(f"Token Hash (SHA256): {token_hash}"))

        # Says for example that the value above was cut: the hash is that of
        # the whole token
        notes = self.row_data.get("notes")
        if notes:
            notes_label = PlainLabel(f"Notes: {notes}")
            notes_label.setWordWrap(True)
            layout.addWidget(notes_label)

        # Buttons
        button_layout = QHBoxLayout()

        copy_btn = QPushButton("Copy Token")
        copy_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(token_value)
        )
        button_layout.addWidget(copy_btn)

        copy_origin_btn = QPushButton("Copy Origin")
        copy_origin_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(self.row_data.get("origin", ""))
        )
        button_layout.addWidget(copy_origin_btn)

        button_layout.addStretch()
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)
        self.layout().addLayout(button_layout)
