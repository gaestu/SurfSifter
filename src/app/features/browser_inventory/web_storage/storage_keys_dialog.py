"""Storage key details dialog."""
from __future__ import annotations

from PySide6.QtCore import Qt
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

from .storage_keys_model import unread_value_note


class StorageKeyDetailsDialog(QDialog):
    """Dialog showing full details for a storage key-value pair."""

    def __init__(self, row_data: dict, parent=None):
        """
        Initialize storage key details dialog.

        Args:
            row_data: Storage key data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Storage Key Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 650, 500)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Origin header
        origin = self.row_data.get("origin", "Unknown")
        origin_label = RichLabel(markup("<b>{}</b>", origin))
        origin_label.setWordWrap(True)
        layout.addWidget(origin_label)

        layout.addWidget(PlainLabel(""))  # Spacer

        # Form layout for metadata
        form = QFormLayout()

        # Storage type
        storage_type = self.row_data.get("storage_type", "unknown")
        type_label = PlainLabel(storage_type.capitalize())
        if storage_type == "session":
            type_label.setStyleSheet("color: orange; font-weight: bold;")
        else:
            type_label.setStyleSheet("color: blue; font-weight: bold;")
        form.addRow("Storage Type:", type_label)

        # Key name
        key = self.row_data.get("key", "")
        key_label = PlainLabel(key)
        key_label.setWordWrap(True)
        key_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        form.addRow("Key:", key_label)

        form.addRow("", PlainLabel(""))  # Spacer

        # Browser info
        browser = self.row_data.get("browser", "unknown")
        form.addRow("Browser:", PlainLabel(browser.capitalize()))

        profile = self.row_data.get("profile") or "Default"
        form.addRow("Profile:", PlainLabel(profile))
        if self.row_data.get("user_context_id") is not None:
            form.addRow("Container:", PlainLabel(self.row_data.get("container") or "None"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Value size
        value = self.row_data.get("value") or ""
        not_read = unread_value_note(self.row_data)
        value_size = self.row_data.get("value_size") or len(value)
        size_known = value_size or not not_read
        form.addRow("Value Size:", PlainLabel(f"{value_size:,} bytes" if size_known else "not known"))

        value_type = self.row_data.get("value_type") or ("not read" if not_read else "string")
        form.addRow("Value Type:", PlainLabel(value_type))
        notes = self.row_data.get("notes")
        if notes:
            notes_label = PlainLabel(notes)
            notes_label.setWordWrap(True)
            form.addRow("Notes:", notes_label)

        form.addRow("", PlainLabel(""))  # Spacer

        # Forensic provenance
        source_path = self.row_data.get("source_path") or "N/A"
        source_label = PlainLabel(source_path)
        source_label.setWordWrap(True)
        source_label.setStyleSheet("color: gray; font-size: 10px;")
        form.addRow("Source Path:", source_label)

        layout.addLayout(form)

        # Value section with scrollable text area
        layout.addWidget(PlainLabel("Value:"))

        value_text = QTextEdit()
        value_text.setReadOnly(True)
        value_text.setPlainText(shown_text(value, several_lines=True))
        value_text.setMinimumHeight(150)

        # Try to format as JSON if possible
        if value.startswith("{") or value.startswith("["):
            try:
                import json
                parsed = json.loads(value)
                formatted = json.dumps(parsed, indent=2)
                value_text.setPlainText(shown_text(formatted, several_lines=True))
            except (json.JSONDecodeError, TypeError):
                pass  # Keep original value

        layout.addWidget(value_text)

        # Buttons
        button_layout = QHBoxLayout()

        copy_key_btn = QPushButton("Copy Key")
        copy_key_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(key)
        )
        button_layout.addWidget(copy_key_btn)

        copy_value_btn = QPushButton("Copy Value")
        copy_value_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(value)
        )
        button_layout.addWidget(copy_value_btn)

        copy_all_btn = QPushButton("Copy Key=Value")
        copy_all_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(f"{key}={value}")
        )
        button_layout.addWidget(copy_all_btn)

        button_layout.addStretch()
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)
        self.layout().addLayout(button_layout)
