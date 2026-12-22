"""Extension details dialog."""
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
from app.common.gui_text import PlainLabel, shown_text

from app.common.screen_fit import limit_to_screen
from app.common.web_links import connect_open_url_button
from app.common.widgets import add_dialog_body


class ExtensionDetailsDialog(QDialog):
    """Dialog showing full details for a browser extension."""

    def __init__(self, row_data: dict, parent=None):
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Extension Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 650, 550)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        # Basic info
        form.addRow("Name:", PlainLabel(self.row_data.get("name", "N/A")))
        form.addRow("Extension ID:", PlainLabel(self.row_data.get("extension_id", "N/A")))
        form.addRow("Version:", PlainLabel(self.row_data.get("version") or "N/A"))
        form.addRow("Author:", PlainLabel(self.row_data.get("author") or "N/A"))
        homepage = self.row_data.get("homepage_url") or ""
        if homepage:
            # Shown as plain text that can be selected: the button below
            # opens only a web address
            homepage_label = PlainLabel()
            homepage_label.setText(homepage)
            homepage_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
            homepage_label.setWordWrap(True)
            form.addRow("Homepage:", homepage_label)
        form.addRow("", PlainLabel(""))

        # Browser/Profile
        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))
        # What tells the same extension of two profiles with one name apart (#246)
        source_path_label = PlainLabel(self.row_data.get("source_path") or "N/A")
        source_path_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        source_path_label.setWordWrap(True)
        form.addRow("Source Path:", source_path_label)
        partition = self.row_data.get("partition_index")
        form.addRow("Partition:", PlainLabel(str(partition) if partition is not None else "N/A"))
        form.addRow("", PlainLabel(""))

        # Status
        enabled = self.row_data.get("enabled")
        enabled_str = "Yes" if enabled else "No" if enabled is not None else "Unknown"
        form.addRow("Enabled:", PlainLabel(enabled_str))

        # Install info
        install_loc = self.row_data.get("install_location_text") or "Unknown"
        form.addRow("Install Source:", PlainLabel(install_loc))

        from_webstore = self.row_data.get("from_webstore")
        webstore_str = "Yes" if from_webstore else "No" if from_webstore is not None else "Unknown"
        form.addRow("From Web Store:", PlainLabel(webstore_str))

        form.addRow("Install Time:", PlainLabel(self.row_data.get("install_time") or "N/A"))
        form.addRow("Update Time:", PlainLabel(self.row_data.get("update_time") or "N/A"))
        # The Secure Preferences or Preferences file the state came from (#160)
        state_source = self.row_data.get("state_source_path") or ""
        state_source_label = PlainLabel(state_source or "N/A")
        state_source_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        state_source_label.setWordWrap(True)
        form.addRow("State Source:", state_source_label)
        form.addRow("", PlainLabel(""))

        # Risk info
        risk_score = self.row_data.get("risk_score") or 0
        risk_label = PlainLabel(f"{risk_score}")
        if risk_score >= 80:
            risk_label.setStyleSheet("color: red; font-weight: bold;")
        elif risk_score >= 60:
            risk_label.setStyleSheet("color: orange; font-weight: bold;")
        elif risk_score >= 40:
            risk_label.setStyleSheet("color: #B8860B;")  # Dark goldenrod
        form.addRow("Risk Score:", risk_label)

        category = self.row_data.get("known_category")
        if category:
            form.addRow("Category:", PlainLabel(category.replace("_", " ").title()))

        layout.addLayout(form)

        # Risk factors
        risk_factors = self.row_data.get("risk_factors", "")
        if risk_factors:
            layout.addWidget(PlainLabel("Risk Factors:"))
            rf_text = QTextEdit()
            rf_text.setReadOnly(True)
            rf_text.setMaximumHeight(60)
            rf_text.setPlainText(shown_text(risk_factors, several_lines=True))
            layout.addWidget(rf_text)

        # Description
        description = self.row_data.get("description", "")
        if description:
            layout.addWidget(PlainLabel("Description:"))
            desc_text = QTextEdit()
            desc_text.setReadOnly(True)
            desc_text.setMaximumHeight(60)
            desc_text.setPlainText(shown_text(description, several_lines=True))
            layout.addWidget(desc_text)

        # Permissions
        permissions = self.row_data.get("permissions", "")
        if permissions:
            layout.addWidget(PlainLabel("Permissions:"))
            perm_text = QTextEdit()
            perm_text.setReadOnly(True)
            perm_text.setMaximumHeight(80)
            perm_text.setPlainText(shown_text(permissions, several_lines=True))
            layout.addWidget(perm_text)

        # Host permissions
        host_perms = self.row_data.get("host_permissions", "")
        if host_perms:
            layout.addWidget(PlainLabel("Host Permissions:"))
            host_text = QTextEdit()
            host_text.setReadOnly(True)
            host_text.setMaximumHeight(60)
            host_text.setPlainText(shown_text(host_perms, several_lines=True))
            layout.addWidget(host_text)

        # Buttons
        button_layout = QHBoxLayout()

        ext_id = self.row_data.get("extension_id", "")
        copy_id_btn = QPushButton("Copy Extension ID")
        copy_id_btn.setEnabled(bool(ext_id))
        copy_id_btn.clicked.connect(lambda: QApplication.clipboard().setText(ext_id))
        button_layout.addWidget(copy_id_btn)

        if homepage:
            open_btn = QPushButton("Open Homepage")
            connect_open_url_button(open_btn, homepage)
            button_layout.addWidget(open_btn)

        button_layout.addStretch()
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)
        self.layout().addLayout(button_layout)
