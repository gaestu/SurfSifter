"""The three lists of the Profiles subtab: profiles, installations, containers."""
from __future__ import annotations

from typing import List, Optional, Tuple, Type

from PySide6.QtWidgets import QApplication, QDialog, QHBoxLayout, QMenu

from app.features.browser_inventory._base import BaseArtifactSubtab
from .dialog import ContainerDetailsDialog, InstallDetailsDialog, ProfileDetailsDialog
from .model import (
    ContainersModel,
    FirefoxListModel,
    FOLDER_STATES,
    InstallsModel,
    ProfilesModel,
    count_states,
    internal_text,
)


class FirefoxListSubtab(BaseArtifactSubtab):
    """A list with a browser filter and a details dialog. Subclasses name the parts."""

    MODEL: Type[FirefoxListModel]
    NOUN = ""
    DIALOG: Type[QDialog]
    # Menu entries: (text, database column)
    COPY_ACTIONS: List[Tuple[str, str]] = []

    _model: Optional[FirefoxListModel]

    def _default_status_text(self) -> str:
        return f"0 {self.NOUN}s"

    def _setup_filters(self, filter_layout: QHBoxLayout) -> None:
        self.browser_filter = self._add_browser_filter(filter_layout)

    def _create_model(self) -> FirefoxListModel:
        return self.MODEL(
            self.ctx.db_manager, self.ctx.evidence_id, self.ctx.get_evidence_label(), parent=self,
        )

    def _configure_table(self) -> None:
        for index, column in enumerate(self.MODEL.COLUMNS):
            self.table.setColumnWidth(index, column.width)

    def _reload_rows(self, first_load: bool) -> None:
        """Read the rows again: the browsers of the filter are those of the
        new rows, and a selected one that is gone falls back to All."""
        selected = self.browser_filter.currentData() or ""
        self._model.load(selected)
        self._set_combo_options(
            self.browser_filter,
            [(browser.capitalize(), browser) for browser in self._model.get_available_browsers()],
        )
        if (self.browser_filter.currentData() or "") != selected:
            self._model.load()
        self._update_status()

    def _apply_filters(self) -> None:
        if self._model is None:
            return
        self._model.load(self.browser_filter.currentData() or "")
        self._update_status()

    def _update_status(self) -> None:
        if self._model is None:
            return
        count = self._model.rowCount()
        parts = [f"{count:d} {self.NOUN}{'' if count == 1 else 's'}", *self._status_parts(self._model.rows())]
        self.status_label.setText(" | ".join(parts))

    def _status_parts(self, rows: List[dict]) -> List[str]:
        """Override: more texts for the status line."""
        return []

    def _view_details(self, index) -> None:
        if self._model is None:
            return
        row_data = self._model.get_row_data(index)
        if row_data:
            self.DIALOG(row_data, parent=self).exec()

    def _build_context_menu(self, menu: QMenu, index, row_data: dict) -> None:
        menu.addAction("View Details").triggered.connect(lambda: self._view_details(index))
        menu.addSeparator()
        for text, key in self.COPY_ACTIONS:
            value = row_data.get(key)
            if value:
                menu.addAction(text).triggered.connect(
                    lambda _checked=False, value=value: QApplication.clipboard().setText(str(value))
                )


class ProfileListSubtab(FirefoxListSubtab):
    """The profiles of Firefox and where they are."""

    MODEL = ProfilesModel
    NOUN = "profile"
    DIALOG = ProfileDetailsDialog
    COPY_ACTIONS = [
        ("Copy Folder", "folder_path"),
        ("Copy Path in profiles.ini", "path_written"),
        ("Copy Source Path", "source_path"),
    ]

    def _status_parts(self, rows: List[dict]) -> List[str]:
        counts = count_states(rows)
        return [
            f"{text}: {counts[state]:d}"
            for state, text in FOLDER_STATES.items() if state != "default" and counts.get(state)
        ]


class InstallListSubtab(FirefoxListSubtab):
    """The installations of Firefox and their default profile."""

    MODEL = InstallsModel
    NOUN = "installation"
    DIALOG = InstallDetailsDialog
    COPY_ACTIONS = [
        ("Copy Installation", "install_hash"),
        ("Copy Path of the Profile", "default_path"),
        ("Copy Source Path", "source_path"),
    ]


class ContainerListSubtab(FirefoxListSubtab):
    """The containers of every profile."""

    MODEL = ContainersModel
    NOUN = "container"
    DIALOG = ContainerDetailsDialog
    COPY_ACTIONS = [
        ("Copy Name", "name"),
        ("Copy Source Path", "source_path"),
    ]

    def _status_parts(self, rows: List[dict]) -> List[str]:
        internal = sum(internal_text(row) == "Yes" for row in rows)
        return [f"Internal: {internal:d}"] if internal else []
