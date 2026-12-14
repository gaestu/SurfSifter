"""Credentials details dialog."""
from __future__ import annotations

from PySide6.QtWidgets import (
    QApplication,
    QDialog,
    QFormLayout,
    QHBoxLayout,
    QPushButton,
    QTextEdit,
)
from app.common.gui_text import PlainLabel, RichLabel, markup, shown_text

from app.common.screen_fit import limit_to_screen
from app.common.widgets import add_dialog_body


class CredentialsDetailsDialog(QDialog):
    """Dialog showing full details for a saved credential.

    Fixed bug checking 'encrypted' instead of 'password_value_encrypted'.
    Added display of new security fields (is_insecure, is_breached, password_notes).
    Shows full hex representation of encrypted password blob.
    """

    def __init__(self, row_data: dict, parent=None):
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Credential Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 550)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))
        form.addRow("", PlainLabel(""))
        form.addRow("Username Field:", PlainLabel(self.row_data.get("username_element") or "N/A"))
        form.addRow("Username:", PlainLabel(self.row_data.get("username_value") or "N/A"))
        form.addRow("Password Field:", PlainLabel(self.row_data.get("password_element") or "N/A"))

        # Fix: Check password_value_encrypted (BLOB) not 'encrypted'
        encrypted_blob = self.row_data.get("password_value_encrypted")
        has_encrypted = encrypted_blob is not None and len(encrypted_blob) > 0 if isinstance(encrypted_blob, (bytes, bytearray)) else bool(encrypted_blob)
        form.addRow("Has Password:", PlainLabel("Yes" if has_encrypted else "No"))

        # Security indicators
        form.addRow("", PlainLabel(""))
        is_insecure = self.row_data.get("is_insecure")
        is_breached = self.row_data.get("is_breached")
        if is_insecure is not None or is_breached is not None:
            form.addRow(RichLabel(markup("<b>Security Status:</b>")), PlainLabel(""))
            if is_insecure:
                label = PlainLabel("⚠️ INSECURE (reused or weak password)")
                label.setStyleSheet("QLabel { color: orange; }")
                form.addRow("Insecure:", label)
            if is_breached:
                label = PlainLabel("🚨 BREACHED (found in data breach)")
                label.setStyleSheet("QLabel { color: red; }")
                form.addRow("Breached:", label)

        form.addRow("", PlainLabel(""))
        form.addRow("Created:", PlainLabel(self.row_data.get("date_created_utc") or "N/A"))
        form.addRow("Last Used:", PlainLabel(self.row_data.get("date_last_used_utc") or "N/A"))
        form.addRow("Times Used:", PlainLabel(str(self.row_data.get("times_used") or 0)))

        layout.addLayout(form)

        layout.addWidget(PlainLabel("Origin URL:"))
        url_text = QTextEdit()
        url_text.setReadOnly(True)
        url_text.setMaximumHeight(60)
        url_text.setPlainText(shown_text(self.row_data.get("origin_url", ""), several_lines=True))
        layout.addWidget(url_text)

        # Password notes if present
        password_notes = self.row_data.get("password_notes")
        if password_notes:
            layout.addWidget(PlainLabel("Password Notes:"))
            notes_text = QTextEdit()
            notes_text.setReadOnly(True)
            notes_text.setMaximumHeight(60)
            notes_text.setPlainText(shown_text(password_notes, several_lines=True))
            layout.addWidget(notes_text)

        # Decrypted password
        decrypted_pw = self.row_data.get("password_value_decrypted")
        decrypt_status = self.row_data.get("decrypt_status") or ""
        if decrypt_status:
            layout.addWidget(PlainLabel(f"Decrypt Status: {decrypt_status}"))
        if decrypted_pw:
            layout.addWidget(PlainLabel("Decrypted Password:"))
            pw_text = QTextEdit()
            pw_text.setReadOnly(True)
            pw_text.setMaximumHeight(60)
            pw_text.setPlainText(shown_text(decrypted_pw, several_lines=True))
            pw_text.setStyleSheet("QTextEdit { font-family: monospace; font-size: 10pt; }")
            layout.addWidget(pw_text)

        # Encrypted password hex - show full hex in scrollable area
        if has_encrypted and isinstance(encrypted_blob, (bytes, bytearray)):
            layout.addWidget(PlainLabel("Encrypted Password (Hex):"))
            hex_text = QTextEdit()
            hex_text.setReadOnly(True)
            hex_text.setMaximumHeight(80)
            hex_text.setPlainText(shown_text(encrypted_blob.hex(), several_lines=True))
            hex_text.setStyleSheet("QTextEdit { font-family: monospace; font-size: 10pt; }")
            layout.addWidget(hex_text)

        button_layout = QHBoxLayout()
        url = self.row_data.get("origin_url", "")
        copy_btn = QPushButton("Copy URL")
        copy_btn.setEnabled(bool(url))
        copy_btn.clicked.connect(lambda: QApplication.clipboard().setText(url))
        button_layout.addWidget(copy_btn)
        if decrypted_pw:
            copy_pw_btn = QPushButton("Copy Password")
            copy_pw_btn.clicked.connect(lambda: QApplication.clipboard().setText(decrypted_pw))
            button_layout.addWidget(copy_pw_btn)
        button_layout.addStretch()
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)
        self.layout().addLayout(button_layout)
