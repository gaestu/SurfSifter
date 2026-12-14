"""Site engagement details dialog."""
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


class SiteEngagementDetailsDialog(QDialog):
    """Dialog showing full details for a site engagement record."""

    def __init__(self, row_data: dict, parent=None):
        super().__init__(parent)
        self.row_data = row_data

        engagement_type = row_data.get("engagement_type", "site_engagement")
        title = "Site Engagement Details" if engagement_type == "site_engagement" else "Media Engagement Details"
        self.setWindowTitle(shown_text(title))
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 550, 450)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        # Basic info
        form.addRow("Browser:", PlainLabel(self.row_data.get("browser", "N/A").capitalize()))
        form.addRow("Profile:", PlainLabel(self.row_data.get("profile") or "N/A"))
        form.addRow("", PlainLabel(""))

        # Engagement type
        engagement_type = self.row_data.get("engagement_type", "")
        type_label = "Site Engagement" if engagement_type == "site_engagement" else "Media Engagement"
        form.addRow("Type:", PlainLabel(type_label))
        form.addRow("", PlainLabel(""))

        # Site engagement specific
        if engagement_type == "site_engagement":
            score = self.row_data.get("raw_score")
            score_str = f"{score:.4f}" if score is not None else "N/A"
            form.addRow("Engagement Score:", PlainLabel(score_str))

            points = self.row_data.get("points_added_today")
            points_str = f"{points:.2f}" if points is not None else "N/A"
            form.addRow("Points Added Today:", PlainLabel(points_str))

            has_high = self.row_data.get("has_high_score")
            high_str = "Yes" if has_high else "No" if has_high is not None else "N/A"
            form.addRow("Has High Score:", PlainLabel(high_str))

            form.addRow("Last Engagement:", PlainLabel(self.row_data.get("last_engagement_time_utc") or "N/A"))
            form.addRow("Last Shortcut Launch:", PlainLabel(self.row_data.get("last_shortcut_launch_time_utc") or "N/A"))

        # Media engagement specific
        else:
            visits = self.row_data.get("visits")
            form.addRow("Visits:", PlainLabel(str(visits) if visits is not None else "N/A"))

            playbacks = self.row_data.get("media_playbacks")
            form.addRow("Media Playbacks:", PlainLabel(str(playbacks) if playbacks is not None else "N/A"))

            has_high = self.row_data.get("has_high_score")
            high_str = "Yes" if has_high else "No" if has_high is not None else "N/A"
            form.addRow("Has High Score:", PlainLabel(high_str))

            form.addRow("Last Playback:", PlainLabel(self.row_data.get("last_media_playback_time_utc") or "N/A"))

        form.addRow("", PlainLabel(""))

        # Common metadata
        form.addRow("Last Modified:", PlainLabel(str(self.row_data.get("last_modified_webkit") or "N/A")))
        form.addRow("Expiration:", PlainLabel(self.row_data.get("expiration") or "N/A"))
        form.addRow("Model:", PlainLabel(str(self.row_data.get("model") or "N/A")))

        layout.addLayout(form)

        # Origin
        layout.addWidget(PlainLabel("Origin:"))
        origin_text = QTextEdit()
        origin_text.setReadOnly(True)
        origin_text.setMaximumHeight(60)
        origin_text.setPlainText(shown_text(self.row_data.get("origin", ""), several_lines=True))
        layout.addWidget(origin_text)

        # Forensic info
        layout.addWidget(PlainLabel("Source Path:"))
        source_text = QTextEdit()
        source_text.setReadOnly(True)
        source_text.setMaximumHeight(60)
        source_text.setPlainText(shown_text(self.row_data.get("source_path") or self.row_data.get("logical_path") or "N/A", several_lines=True))
        layout.addWidget(source_text)

        # Buttons
        button_layout = QHBoxLayout()

        origin = self.row_data.get("origin", "")
        # Clean origin for URL opening (remove trailing comma patterns)
        clean_origin = origin.split(",")[0] if "," in origin else origin

        open_btn = QPushButton("Open Origin")
        connect_open_url_button(open_btn, clean_origin)
        button_layout.addWidget(open_btn)

        copy_btn = QPushButton("Copy Origin")
        copy_btn.setEnabled(bool(origin))
        copy_btn.clicked.connect(lambda: QApplication.clipboard().setText(origin))
        button_layout.addWidget(copy_btn)

        button_layout.addStretch()

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)
