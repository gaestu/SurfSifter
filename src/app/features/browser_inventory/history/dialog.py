"""Browser history details dialog."""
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


class HistoryDetailsDialog(QDialog):
    """Dialog showing full details for a browser history record."""

    def __init__(self, row_data: dict, parent=None):
        """
        Initialize history details dialog.

        Args:
            row_data: History record data dictionary (from BrowserHistoryTableModel)
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("History Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 500)

    def _format_duration(self, duration_ms) -> str:
        """Format duration in milliseconds to human-readable format."""
        if duration_ms is None or duration_ms <= 0:
            return "N/A"
        seconds = duration_ms // 1000
        if seconds < 60:
            return f"{seconds}s"
        minutes = seconds // 60
        remaining_seconds = seconds % 60
        if minutes < 60:
            return f"{minutes}m {remaining_seconds}s"
        hours = minutes // 60
        remaining_minutes = minutes % 60
        return f"{hours}h {remaining_minutes}m"

    # Chromium writes -1 second into total_foreground_duration when it did
    # not record the foreground time; stored converted to milliseconds
    _FOREGROUND_NOT_RECORDED_MS = -1000

    def _format_foreground_duration(self, duration_ms) -> str:
        """Format the foreground time of a visit, in milliseconds."""
        if duration_ms is None:
            return "N/A"
        if duration_ms == self._FOREGROUND_NOT_RECORDED_MS:
            return f"Not recorded (stored as {duration_ms} ms)"
        if duration_ms < 1000:
            return f"{duration_ms} ms"
        return f"{self._format_duration(duration_ms)} ({duration_ms} ms)"

    @staticmethod
    def _format_page_end_reason(code, name) -> str:
        """Format a page end reason as its name and its code."""
        if code is None:
            return "N/A"
        if name:
            return f"{name} ({code})"
        return str(code)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Form layout for fields
        form = QFormLayout()

        # Basic info
        form.addRow("Title:", PlainLabel(self.row_data.get("title") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Browser info
        browser = self.row_data.get("browser", "N/A")
        form.addRow("Browser:", PlainLabel(browser.capitalize() if browser else "N/A"))
        form.addRow("Profile:", PlainLabel(str(self.row_data.get("profile") or "N/A")))

        form.addRow("", PlainLabel(""))  # Spacer

        # Visit info - ts_utc is the column name in browser_history table
        visit_time = self.row_data.get("ts_utc") or self.row_data.get("visit_time") or "N/A"
        form.addRow("Visit Time:", PlainLabel(str(visit_time)))
        form.addRow("Visit Count:", PlainLabel(str(self.row_data.get("visit_count") or "None")))
        form.addRow("Typed Count:", PlainLabel(str(self.row_data.get("typed_count") or "None")))

        # Visit type uses transition_type column (Chromium) or visit_type_label enriched by model
        visit_type_label = self.row_data.get("visit_type_label")
        if not visit_type_label:
            # Fallback: compute from transition_type if present
            transition = self.row_data.get("transition_type")
            if transition is not None:
                from .model import get_transition_label
                visit_type_label = get_transition_label(transition)
        form.addRow("Visit Type:", PlainLabel(visit_type_label or "N/A"))

        # Duration stores visit_duration_ms
        duration_ms = self.row_data.get("visit_duration_ms")
        duration_str = self._format_duration(duration_ms)
        form.addRow("Duration:", PlainLabel(duration_str))

        # Chromium context_annotations of the visit (issue #9)
        form.addRow(
            "Foreground Duration:",
            PlainLabel(self._format_foreground_duration(self.row_data.get("foreground_duration_ms"))),
        )
        form.addRow(
            "Page End Reason:",
            PlainLabel(self._format_page_end_reason(
                self.row_data.get("page_end_reason"),
                self.row_data.get("page_end_reason_name"),
            )),
        )

        # Hidden flag stores hidden as integer column
        hidden = self.row_data.get("hidden")
        if hidden is not None:
            hidden_str = "Yes" if hidden else "No"
        else:
            hidden_str = "N/A"
        form.addRow("Hidden:", PlainLabel(hidden_str))

        # From visit (navigation chain) stores from_visit column
        from_visit = self.row_data.get("from_visit")
        if from_visit is not None and from_visit > 0:
            form.addRow("From Visit ID:", PlainLabel(str(from_visit)))

        form.addRow("", PlainLabel(""))  # Spacer

        # Source info
        form.addRow("Source Path:", PlainLabel(self.row_data.get("source_path") or "N/A"))
        form.addRow("Run ID:", PlainLabel(self.row_data.get("run_id") or "N/A"))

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

        copy_url_btn = QPushButton("Copy URL")
        copy_url_btn.clicked.connect(
            lambda: QApplication.clipboard().setText(self.row_data.get("url", ""))
        )
        button_layout.addWidget(copy_url_btn)

        open_url_btn = QPushButton("Open URL")
        connect_open_url_button(open_url_btn, self.row_data.get("url", ""))
        button_layout.addWidget(open_url_btn)

        button_layout.addStretch()

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)
