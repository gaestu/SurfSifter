"""Details dialogs of the Profiles subtab."""
from __future__ import annotations

import json
from typing import Any, Callable, Dict, List, Tuple

from PySide6.QtCore import Qt
from PySide6.QtWidgets import QApplication, QDialog, QFormLayout, QHBoxLayout, QPushButton

from app.common.gui_text import PlainLabel, shown_text
from app.common.screen_fit import limit_to_screen
from app.common.widgets import add_dialog_body
from .model import (
    browser_text,
    container_name_text,
    folder_state_text,
    internal_text,
    limited,
    sites_text,
    text_of,
    yes_no,
)

# A line of the dialog: its label and its text for a row
Field = Tuple[str, Callable[[Dict[str, Any]], str]]

_SOURCE_FIELDS: List[Field] = [
    ("Source Path:", text_of("source_path")),
    ("Partition:", text_of("partition_index")),
    ("Filesystem Type:", text_of("fs_type")),
    ("Forensic Path:", text_of("forensic_path")),
    ("Run ID:", text_of("run_id")),
    ("Notes:", text_of("notes")),
]

PROFILE_FIELDS: List[Field] = [
    ("Browser:", browser_text),
    ("Profile:", text_of("profile")),
    ("Name:", text_of("profile_name")),
    ("Folder State:", folder_state_text),
    ("Folder:", text_of("folder_path")),
    ("Partition of the Folder:", text_of("folder_partition")),
    ("In profiles.ini:", yes_no("in_profiles_ini", "Not known")),
    ("Section:", text_of("section")),
    ("Path in profiles.ini:", text_of("path_written")),
    ("Path is Relative:", yes_no("is_relative")),
    ("Default of Installations:", text_of("default_of_installs")),
    ("Default=1:", yes_no("is_default")),
    ("Start With Last Profile:", yes_no("start_with_last")),
    ("Profile Group (StoreID):", text_of("store_id")),
    ("Show Profile Selector:", yes_no("show_selector")),
    ("Last Version:", text_of("last_version")),
    ("Application Build ID:", text_of("app_build_id")),
    ("Platform Build ID:", text_of("platform_build_id")),
    ("Operating System ABI:", text_of("os_abi")),
    ("Platform Folder:", text_of("platform_dir")),
    ("Application Folder:", text_of("app_dir")),
    ("Encrypted Databases:", yes_no("encrypted_databases")),
    ("compatibility.ini:", text_of("compatibility_path")),
    *_SOURCE_FIELDS,
]

INSTALL_FIELDS: List[Field] = [
    ("Browser:", browser_text),
    ("Installation:", text_of("install_hash")),
    ("Default Profile:", text_of("default_profile")),
    ("Path of the Profile:", text_of("default_path")),
    ("Reserved for this Installation:", yes_no("is_locked")),
    *_SOURCE_FIELDS,
]

CONTAINER_FIELDS: List[Field] = [
    ("Browser:", browser_text),
    ("Profile:", text_of("profile")),
    ("Number:", text_of("user_context_id")),
    ("Name:", container_name_text),
    ("Name in the File:", text_of("name")),
    ("Text ID (l10nId):", text_of("l10n_id")),
    ("Icon:", text_of("icon")),
    ("Color:", text_of("color")),
    ("Internal:", internal_text),
    ("Made by a Policy:", yes_no("is_policy")),
    ("Policy ID:", text_of("policy_id")),
    ("Access Key:", text_of("access_key")),
    ("Telemetry ID:", text_of("telemetry_id")),
    ("Sites:", sites_text),
    ("Highest Number Given:", text_of("last_user_context_id")),
    ("Version of the File:", text_of("file_version")),
    *_SOURCE_FIELDS,
]


class _FirefoxRowDialog(QDialog):
    """All values of one row. Subclasses give the title and the lines."""

    TITLE = ""
    FIELDS: List[Field] = []

    def __init__(self, row_data: Dict[str, Any], parent=None) -> None:
        super().__init__(parent)
        self.row_data = row_data
        self.setWindowTitle(shown_text(self.TITLE))
        self.setModal(True)
        self._setup_ui()
        limit_to_screen(self, 700, 620)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self, read_only=True)
        form = QFormLayout()
        for label, text in self.FIELDS:
            value = PlainLabel(limited(text(self.row_data)) or "N/A")
            value.setWordWrap(True)
            value.setTextInteractionFlags(Qt.TextSelectableByMouse)
            form.addRow(PlainLabel(label), value)
        layout.addLayout(form)
        layout.addStretch()

        buttons = QHBoxLayout()
        copy_record = QPushButton("Copy Record")
        copy_record.clicked.connect(self._copy_record)
        buttons.addWidget(copy_record)
        buttons.addStretch()
        close = QPushButton("Close")
        close.clicked.connect(self.reject)
        buttons.addWidget(close)
        self.layout().addLayout(buttons)

    def _copy_record(self) -> None:
        QApplication.clipboard().setText(json.dumps(self.row_data, indent=2, sort_keys=True, default=str))


class ProfileDetailsDialog(_FirefoxRowDialog):
    """All values of a profile."""

    TITLE = "Firefox Profile Details"
    FIELDS = PROFILE_FIELDS


class InstallDetailsDialog(_FirefoxRowDialog):
    """All values of an installation."""

    TITLE = "Firefox Installation Details"
    FIELDS = INSTALL_FIELDS


class ContainerDetailsDialog(_FirefoxRowDialog):
    """All values of a container."""

    TITLE = "Firefox Container Details"
    FIELDS = CONTAINER_FIELDS
