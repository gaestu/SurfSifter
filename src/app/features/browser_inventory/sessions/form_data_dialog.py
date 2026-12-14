"""Session form data details dialog."""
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


class SessionFormDataDetailsDialog(QDialog):
    """Dialog showing full details for a session form data entry.

    Initial implementation for Firefox session form data.
    Displays form field data captured from session restore files including
    field name, value, type, and associated page URL.
    """

    def __init__(self, row_data: dict, parent=None):
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Session Form Data Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 480)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        # Browser/Profile info
        browser = self.row_data.get("browser") or "N/A"
        form.addRow("Browser:", PlainLabel(browser.capitalize() if browser != "N/A" else browser))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Form field info
        field_name = self.row_data.get("field_name") or "N/A"
        field_name_label = PlainLabel(field_name)
        field_name_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        form.addRow("Field Name:", field_name_label)

        field_type = self.row_data.get("field_type") or "text"
        form.addRow("Field Type:", PlainLabel(field_type))

        # Window/Tab context from session
        window_index = self.row_data.get("window_index")
        if window_index is not None:
            form.addRow("Window Index:", PlainLabel(str(window_index)))

        tab_index = self.row_data.get("tab_index")
        if tab_index is not None:
            form.addRow("Tab Index:", PlainLabel(str(tab_index)))

        form.addRow("", PlainLabel(""))  # Spacer

        # Source info
        form.addRow("Source Path:", PlainLabel(self.row_data.get("source_path") or "N/A"))
        form.addRow("Run ID:", PlainLabel(self.row_data.get("run_id") or "N/A"))

        partition = self.row_data.get("partition_index")
        if partition is not None:
            form.addRow("Partition:", PlainLabel(str(partition)))

        layout.addLayout(form)

        # URL section
        url = self.row_data.get("url", "")
        if url:
            layout.addWidget(PlainLabel("Page URL:"))
            url_text = QTextEdit()
            url_text.setReadOnly(True)
            url_text.setMaximumHeight(60)
            url_text.setPlainText(shown_text(url, several_lines=True))
            layout.addWidget(url_text)

        # Value section
        layout.addWidget(PlainLabel("Field Value:"))
        value_text = QTextEdit()
        value_text.setReadOnly(True)
        value_text.setMaximumHeight(100)
        value_text.setPlainText(shown_text(self.row_data.get("field_value", ""), several_lines=True))
        layout.addWidget(value_text)

        # Buttons
        button_layout = QHBoxLayout()

        copy_name_btn = QPushButton("Copy Field Name")
        copy_name_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(self.row_data.get("field_name", ""))
        )
        button_layout.addWidget(copy_name_btn)

        copy_value_btn = QPushButton("Copy Value")
        copy_value_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(self.row_data.get("field_value", ""))
        )
        button_layout.addWidget(copy_value_btn)

        if url:
            copy_url_btn = QPushButton("Copy URL")
            copy_url_btn.clicked.connect(
                lambda: QApplication.clipboard().setText(url)
            )
            button_layout.addWidget(copy_url_btn)

            open_url_btn = QPushButton("Open URL")
            connect_open_url_button(open_url_btn, url)
            button_layout.addWidget(open_url_btn)

        button_layout.addStretch()

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)
