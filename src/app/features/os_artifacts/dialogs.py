"""
OS Artifacts Dialogs

Dialog windows for OS artifacts details display.
"""
from __future__ import annotations

from typing import Dict, Any, Optional

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QDialog,
    QHBoxLayout,
    QFormLayout,
    QTextEdit,
    QPushButton,
)
from app.common.gui_text import PlainLabel, RichLabel, markup, shown_text

from app.common.screen_fit import limit_to_screen
from app.common.web_links import open_web_url, web_url
from app.common.widgets import add_dialog_body


def _partition_text(row_data: Dict[str, Any]) -> str:
    """Partition the row's hive or plist was read from (issue #93).

    "N/A" for a row written before the partition was recorded.
    """
    partition = row_data.get("partition_index")
    return "N/A" if partition is None else str(partition)


class JumpListDetailsDialog(QDialog):
    """Dialog showing full details for a Windows Jump List entry."""

    def __init__(self, row_data: Dict[str, Any], parent=None):
        """
        Initialize Jump List details dialog.

        Args:
            row_data: Jump List entry data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Jump List Entry Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 500)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Form layout for fields
        form = QFormLayout()

        # Browser info
        browser = self.row_data.get("browser") or "Unknown"
        form.addRow("Browser:", PlainLabel(browser))

        appid = self.row_data.get("appid") or "N/A"
        form.addRow("App ID:", PlainLabel(appid))

        form.addRow("", PlainLabel(""))  # Spacer

        # URL and Title
        url = self.row_data.get("url") or ""
        url_label = PlainLabel(url or "[No URL]")
        url_label.setWordWrap(True)
        url_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        form.addRow("URL:", url_label)

        title = self.row_data.get("title") or ""
        title_label = PlainLabel(title or "[No Title]")
        title_label.setWordWrap(True)
        form.addRow("Title:", title_label)

        form.addRow("", PlainLabel(""))  # Spacer

        # LNK Timestamps (forensically important)
        form.addRow("Access Time:", PlainLabel(self.row_data.get("lnk_access_time") or "N/A"))
        form.addRow("Creation Time:", PlainLabel(self.row_data.get("lnk_creation_time") or "N/A"))
        form.addRow("Modification Time:", PlainLabel(self.row_data.get("lnk_modification_time") or "N/A"))

        form.addRow("", PlainLabel(""))  # Spacer

        # Access metadata
        access_count = self.row_data.get("access_count")
        form.addRow("Access Count:", PlainLabel(str(access_count) if access_count is not None else "N/A"))

        pin_status = (self.row_data.get("pin_status") or "recent").title()
        form.addRow("Pin Status:", PlainLabel(pin_status))

        form.addRow("", PlainLabel(""))  # Spacer

        # Target info
        target_path = self.row_data.get("target_path") or ""
        if target_path:
            target_label = PlainLabel(target_path)
            target_label.setWordWrap(True)
            form.addRow("Target Path:", target_label)

        arguments = self.row_data.get("arguments") or ""
        if arguments:
            args_label = PlainLabel(arguments)
            args_label.setWordWrap(True)
            form.addRow("Arguments:", args_label)

        form.addRow("", PlainLabel(""))  # Spacer

        # Provenance
        form.addRow("Run ID:", PlainLabel(self.row_data.get("run_id") or "N/A"))
        form.addRow("Discovered By:", PlainLabel(self.row_data.get("discovered_by") or "N/A"))

        layout.addLayout(form)

        # Jump List Path section
        layout.addWidget(PlainLabel("Jump List File:"))
        jl_path_text = QTextEdit()
        jl_path_text.setReadOnly(True)
        jl_path_text.setMaximumHeight(60)
        jl_path_text.setPlainText(shown_text(self.row_data.get("jumplist_path") or "N/A", several_lines=True))
        layout.addWidget(jl_path_text)

        # Source path if different
        source_path = self.row_data.get("source_path") or ""
        if source_path and source_path != self.row_data.get("jumplist_path"):
            layout.addWidget(PlainLabel("Source Path:"))
            source_text = QTextEdit()
            source_text.setReadOnly(True)
            source_text.setMaximumHeight(60)
            source_text.setPlainText(shown_text(source_path, several_lines=True))
            layout.addWidget(source_text)

        # Buttons
        layout.addStretch()
        button_layout = QHBoxLayout()
        button_layout.addStretch()

        # Copy URL button (if URL exists)
        if url:
            copy_url_btn = QPushButton("Copy URL")
            copy_url_btn.clicked.connect(self._copy_url)
            button_layout.addWidget(copy_url_btn)

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.accept)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)

    def _copy_url(self) -> None:
        """Copy URL to clipboard."""
        from PySide6.QtWidgets import QApplication
        url = self.row_data.get("url", "")
        if url:
            clipboard = QApplication.clipboard()
            clipboard.setText(url)


class SoftwareDetailsDialog(QDialog):
    """Dialog showing full details for an installed software entry."""

    def __init__(self, row_data: Dict[str, Any], parent=None):
        """
        Initialize Installed Software details dialog.

        Args:
            row_data: Software entry data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Installed Software Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 550)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        # Form layout for fields
        form = QFormLayout()

        # Software name (large, bold)
        name = self.row_data.get("name") or "Unknown"
        name_label = RichLabel(markup("<b>{}</b>", name))
        name_label.setStyleSheet("font-size: 14px;")
        form.addRow("Software:", name_label)

        # Publisher
        publisher = self.row_data.get("publisher") or "N/A"
        form.addRow("Publisher:", PlainLabel(publisher))

        # Version
        version = self.row_data.get("version") or "N/A"
        form.addRow("Version:", PlainLabel(version))

        form.addRow("", PlainLabel(""))  # Spacer

        # Install info
        install_date = self.row_data.get("install_date") or "N/A"
        form.addRow("Install Date:", PlainLabel(install_date))

        install_location = self.row_data.get("install_location") or "N/A"
        loc_label = PlainLabel(install_location)
        loc_label.setWordWrap(True)
        form.addRow("Install Location:", loc_label)

        install_source = self.row_data.get("install_source") or ""
        if install_source:
            source_label = PlainLabel(install_source)
            source_label.setWordWrap(True)
            form.addRow("Install Source:", source_label)

        # Size
        size_kb = self.row_data.get("size_kb")
        if size_kb:
            size_mb = int(size_kb) / 1024
            form.addRow("Size:", PlainLabel(f"{int(size_kb):,} KB ({size_mb:.1f} MB)"))

        # Architecture
        architecture = self.row_data.get("architecture") or ""
        if architecture:
            form.addRow("Architecture:", PlainLabel(architecture))

        form.addRow("", PlainLabel(""))  # Spacer

        # Forensic interest section
        if self.row_data.get("forensic_interest"):
            forensic_label = PlainLabel("FORENSIC INTEREST")
            forensic_label.setStyleSheet("color: red; font-weight: bold;")
            form.addRow("", forensic_label)

            category = self.row_data.get("forensic_category") or "unknown"
            category_display = {
                "system_restore": "System Restore / Reboot-to-Restore Software",
                "anti_forensic": "Anti-Forensic / Privacy Tool",
                "forensic_interest": "Forensically Interesting Software",
            }.get(category, category.title())
            form.addRow("Category:", PlainLabel(category_display))

            form.addRow("", PlainLabel(""))  # Spacer

        # URL
        url = self.row_data.get("url") or ""
        if url:
            # Text from the registry of the evidence: a link only for a web
            # address, opened through the one check; any other text is shown
            # as plain text
            if web_url(url) is not None:
                url_label = RichLabel(markup('<a href="{}">{}</a>', url, url))
                # The link holds the address with marks (markup() applies
                # shown_text to its values); it opens the stored address
                url_label.linkActivated.connect(
                    lambda link, url=url: open_web_url(url) if link == shown_text(url, several_lines=True) else False
                )
            else:
                url_label = PlainLabel(url)
                url_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
            url_label.setWordWrap(True)
            form.addRow("Website:", url_label)

        # Comments
        comments = self.row_data.get("comments") or ""
        if comments:
            comments_label = PlainLabel(comments)
            comments_label.setWordWrap(True)
            form.addRow("Comments:", comments_label)

        layout.addLayout(form)

        # Registry info section
        layout.addWidget(RichLabel(markup("<b>Registry Information</b>")))

        registry_text = QTextEdit()
        registry_text.setReadOnly(True)
        registry_text.setMaximumHeight(100)

        registry_info = []
        registry_key = self.row_data.get("registry_key") or ""
        if registry_key:
            registry_info.append(f"Key Name: {registry_key}")

        path = self.row_data.get("path") or ""
        if path:
            registry_info.append(f"Full Path: {path}")

        hive = self.row_data.get("hive") or ""
        if hive:
            registry_info.append(f"Hive: {hive}")

        registry_info.append(f"Partition: {_partition_text(self.row_data)}")

        registry_text.setPlainText(shown_text("\n".join(registry_info), several_lines=True))
        layout.addWidget(registry_text)

        # Uninstall command
        uninstall = self.row_data.get("uninstall_command") or ""
        if uninstall:
            layout.addWidget(RichLabel(markup("<b>Uninstall Command</b>")))
            uninstall_text = QTextEdit()
            uninstall_text.setReadOnly(True)
            uninstall_text.setMaximumHeight(60)
            uninstall_text.setPlainText(shown_text(uninstall, several_lines=True))
            layout.addWidget(uninstall_text)

        # Buttons
        layout.addStretch()
        button_layout = QHBoxLayout()
        button_layout.addStretch()

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.accept)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)


class AppExecutionDetailsDialog(QDialog):
    """Dialog showing full details for an application execution (UserAssist) entry."""

    def __init__(self, row_data: Dict[str, Any], parent=None):
        """
        Initialize Application Execution details dialog.

        Args:
            row_data: UserAssist entry data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("Application Execution Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 500)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        # Decoded path (large, bold)
        decoded_path = self.row_data.get("decoded_path") or "Unknown"
        path_label = RichLabel(markup("<b>{}</b>", decoded_path))
        path_label.setStyleSheet("font-size: 13px;")
        path_label.setWordWrap(True)
        path_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        form.addRow("Application:", path_label)

        form.addRow("", PlainLabel(""))  # Spacer

        # Execution stats
        run_count = self.row_data.get("run_count")
        form.addRow("Run Count:", PlainLabel(str(run_count) if run_count is not None else "N/A"))

        focus_count = self.row_data.get("focus_count")
        form.addRow("Focus Count:", PlainLabel(str(focus_count) if focus_count is not None else "N/A"))

        focus_time_ms = self.row_data.get("focus_time_ms")
        if focus_time_ms is not None:
            from app.features.os_artifacts.models.app_execution_model import _format_focus_time
            form.addRow("Focus Time:", PlainLabel(_format_focus_time(focus_time_ms)))

        last_run = self.row_data.get("last_run_utc") or "N/A"
        if last_run != "N/A":
            last_run = last_run.replace("T", " ").split("+")[0]
        form.addRow("Last Run (UTC):", PlainLabel(last_run))

        form.addRow("", PlainLabel(""))  # Spacer

        # Forensic interest section
        if self.row_data.get("forensic_interest"):
            forensic_label = PlainLabel("FORENSIC INTEREST")
            forensic_label.setStyleSheet("color: red; font-weight: bold;")
            form.addRow("", forensic_label)

            category = self.row_data.get("forensic_category") or "unknown"
            category_display = {
                "browser": "Web Browser",
                "wiping_tool": "Data Wiping / Anti-Forensic Tool",
                "tor": "Tor / Anonymization",
                "encryption": "Encryption Software",
                "privacy": "Privacy / VPN Tool",
                "file_sharing": "File Sharing / P2P",
            }.get(category, category.title())
            form.addRow("Category:", PlainLabel(category_display))

            form.addRow("", PlainLabel(""))  # Spacer

        layout.addLayout(form)

        # Registry info section
        layout.addWidget(RichLabel(markup("<b>Registry Information</b>")))

        registry_text = QTextEdit()
        registry_text.setReadOnly(True)
        registry_text.setMaximumHeight(120)

        registry_info = []
        hive = self.row_data.get("hive") or ""
        if hive:
            registry_info.append(f"Hive: {hive}")

        registry_info.append(f"Partition: {_partition_text(self.row_data)}")

        path = self.row_data.get("path") or ""
        if path:
            registry_info.append(f"Registry Path: {path}")

        rot13_name = self.row_data.get("rot13_name") or ""
        if rot13_name:
            registry_info.append(f"Original ROT13 Name: {rot13_name}")

        registry_text.setPlainText(shown_text("\n".join(registry_info), several_lines=True))
        layout.addWidget(registry_text)

        # Buttons
        layout.addStretch()
        button_layout = QHBoxLayout()
        button_layout.addStretch()

        # Copy path button
        copy_path_btn = QPushButton("Copy Path")
        copy_path_btn.clicked.connect(self._copy_path)
        button_layout.addWidget(copy_path_btn)

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.accept)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)

    def _copy_path(self) -> None:
        """Copy decoded path to clipboard."""
        from PySide6.QtWidgets import QApplication
        path = self.row_data.get("decoded_path", "")
        if path:
            clipboard = QApplication.clipboard()
            clipboard.setText(path)


class UserActivityDetailsDialog(QDialog):
    """Dialog showing full details for a user activity indicator."""

    def __init__(self, row_data: Dict[str, Any], parent=None):
        """
        Initialize User Activity details dialog.

        Args:
            row_data: User activity entry data dictionary
            parent: Parent widget
        """
        super().__init__(parent)
        self.row_data = row_data

        self.setWindowTitle("User Activity Details")
        self.setModal(True)

        self._setup_ui()
        limit_to_screen(self, 600, 500)

    def _setup_ui(self) -> None:
        """Create UI layout."""
        layout = add_dialog_body(self, read_only=True)

        form = QFormLayout()

        # Activity type (bold header)
        activity_type = self.row_data.get("activity_type") or "Unknown"
        type_label = RichLabel(markup("<b>{}</b>", activity_type))
        type_label.setStyleSheet("font-size: 14px;")
        form.addRow("Activity Type:", type_label)

        # Indicator type (raw)
        raw_type = self.row_data.get("type") or ""
        if raw_type:
            form.addRow("Indicator Type:", PlainLabel(raw_type))

        form.addRow("", PlainLabel(""))  # Spacer

        # Name
        name = self.row_data.get("name") or ""
        name_label = PlainLabel(name)
        name_label.setWordWrap(True)
        name_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        form.addRow("Name:", name_label)

        # Value
        value = self.row_data.get("value") or ""
        value_label = PlainLabel(value)
        value_label.setWordWrap(True)
        value_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
        form.addRow("Value:", value_label)

        form.addRow("", PlainLabel(""))  # Spacer

        # Timestamp
        timestamp = self.row_data.get("detected_at_utc") or "N/A"
        if timestamp != "N/A":
            timestamp = timestamp.replace("T", " ").split("+")[0]
        form.addRow("Timestamp (UTC):", PlainLabel(timestamp))

        # OS
        os_source = self.row_data.get("os_source") or "N/A"
        form.addRow("Operating System:", PlainLabel(os_source))

        # Confidence
        confidence = self.row_data.get("confidence") or "N/A"
        form.addRow("Confidence:", PlainLabel(confidence))

        form.addRow("", PlainLabel(""))  # Spacer

        # Source path
        source_path = self.row_data.get("path") or ""
        if source_path:
            path_label = PlainLabel(source_path)
            path_label.setWordWrap(True)
            path_label.setTextInteractionFlags(Qt.TextSelectableByMouse)
            form.addRow("Source Path:", path_label)

        # Partition of the source file
        partition_label = PlainLabel(_partition_text(self.row_data))
        form.addRow("Partition:", partition_label)

        # Provenance
        provenance = self.row_data.get("provenance") or "N/A"
        form.addRow("Provenance:", PlainLabel(provenance))

        layout.addLayout(form)

        # Extra JSON section
        extra = self.row_data.get("extra", {})
        if extra:
            layout.addWidget(RichLabel(markup("<b>Additional Details</b>")))
            extra_text = QTextEdit()
            extra_text.setReadOnly(True)
            extra_text.setMaximumHeight(150)

            import json
            extra_text.setPlainText(shown_text(json.dumps(extra, indent=2, default=str), several_lines=True))
            layout.addWidget(extra_text)

        # Buttons
        layout.addStretch()
        button_layout = QHBoxLayout()
        button_layout.addStretch()

        # Copy value button
        if value:
            copy_btn = QPushButton("Copy Value")
            copy_btn.clicked.connect(self._copy_value)
            button_layout.addWidget(copy_btn)

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.accept)
        button_layout.addWidget(close_btn)

        self.layout().addLayout(button_layout)

    def _copy_value(self) -> None:
        """Copy value to clipboard."""
        from PySide6.QtWidgets import QApplication
        value = self.row_data.get("value", "")
        if value:
            clipboard = QApplication.clipboard()
            clipboard.setText(value)
