"""Permission details dialog."""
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


class PermissionDetailsDialog(QDialog):
    """Dialog showing full details for a site permission."""

    def __init__(self, row_data: dict, parent=None):
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Permission Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 500, 350)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))
        form.addRow("", PlainLabel(""))
        perm_type = self.row_data.get("permission_type", "")
        form.addRow("Permission:", PlainLabel(perm_type.replace("_", " ").title()))
        decision = self.row_data.get("decision", "")
        form.addRow("Decision:", PlainLabel(decision.replace("_", " ").title()))
        form.addRow("", PlainLabel(""))
        form.addRow("Granted:", PlainLabel(self.row_data.get("granted_at") or "N/A"))
        form.addRow("Expires:", PlainLabel(self.row_data.get("expires_at") or "Never"))
        form.addRow("Is Default:", PlainLabel("Yes" if self.row_data.get("is_default") else "No"))

        layout.addLayout(form)

        layout.addWidget(PlainLabel("Origin:"))
        origin_text = QTextEdit()
        origin_text.setReadOnly(True)
        origin_text.setMaximumHeight(40)
        origin_text.setPlainText(shown_text(self.row_data.get("origin", ""), several_lines=True))
        layout.addWidget(origin_text)

        secondary = self.row_data.get("secondary_origin")
        if secondary:
            layout.addWidget(PlainLabel("Secondary Origin:"))
            sec_text = QTextEdit()
            sec_text.setReadOnly(True)
            sec_text.setMaximumHeight(40)
            sec_text.setPlainText(shown_text(secondary, several_lines=True))
            layout.addWidget(sec_text)

        button_layout = QHBoxLayout()
        origin = self.row_data.get("origin", "")
        copy_btn = QPushButton("Copy Origin")
        copy_btn.setEnabled(bool(origin))
        copy_btn.clicked.connect(lambda: QApplication.clipboard().setText(origin))
        button_layout.addWidget(copy_btn)
        button_layout.addStretch()
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)
        self.layout().addLayout(button_layout)
