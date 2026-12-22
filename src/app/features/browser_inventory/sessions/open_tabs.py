"""Open Tabs subtab widget for session restore data."""
from __future__ import annotations

from PySide6.QtWidgets import (
    QApplication,
    QHBoxLayout,
    QMenu,
)

from app.common import add_sandbox_url_actions
from app.features.browser_inventory._base import BaseArtifactSubtab, SubtabContext
from .dialog import SessionDetailsDialog
from .model import SessionTabsTableModel
from core.logging import get_logger

logger = get_logger(__name__)


class OpenTabsSubtab(BaseArtifactSubtab):
    """Browser session tabs with browser filtering."""

    def _default_status_text(self):
        return "0 session tabs"

    def _setup_filters(self, fl: QHBoxLayout):
        self.browser_filter = self._add_browser_filter(fl)

    def _create_model(self):
        return SessionTabsTableModel(
            self.ctx.db_manager,
            self.ctx.evidence_id,
            self.ctx.get_evidence_label(),
            case_data=self.ctx.case_data,
            parent=self,
        )

    def _configure_table(self):
        t = self.table
        t.setColumnWidth(0, 250)   # URL
        t.setColumnWidth(1, 200)   # Title
        t.setColumnWidth(2, 80)    # Browser
        t.setColumnWidth(3, 80)    # Profile
        t.setColumnWidth(4, 100)   # Container
        t.setColumnWidth(5, 80)    # Window
        t.setColumnWidth(6, 60)    # Tab
        t.setColumnWidth(7, 50)    # Pinned
        t.setColumnWidth(8, 60)    # History
        t.setColumnWidth(9, 120)   # Last Accessed
        t.setColumnWidth(10, 140)  # Tags

    def _populate_filter_options(self):
        self._add_browser_options(self.browser_filter, self._model.get_available_browsers())

    def _apply_filters(self):
        if self._model is None:
            return
        browser = self.browser_filter.currentData() or ""
        self._model.load(browser_filter=browser)
        self._update_status()

    def _update_status(self):
        if self._model is None:
            return
        count = self._model.rowCount()
        windows = self._model.get_window_count()
        pinned = self._model.get_pinned_count()
        self.status_label.setText(
            f"{count} tabs in {windows} windows ({pinned} pinned)"
        )

    def _artifact_type_for_tagging(self):
        return "session_tab"

    def _view_details(self, index):
        if self._model is None:
            return
        row_data = self._get_row_data(index)
        if not row_data:
            return

        dialog = SessionDetailsDialog(
            row_data,
            db_manager=self.ctx.db_manager,
            evidence_id=self.ctx.evidence_id,
            evidence_label=self.ctx.get_evidence_label(),
            parent=self,
        )
        dialog.exec()

    def _build_context_menu(self, menu: QMenu, index, row_data: dict):
        view_action = menu.addAction("View Details")
        view_action.triggered.connect(lambda: self._view_details(index))

        menu.addSeparator()

        url = row_data.get("url", "")
        if url:
            add_sandbox_url_actions(
                menu,
                url,
                self,
                self.ctx.evidence_id,
                evidence_label=self.ctx.get_evidence_label(),
                workspace_path=self.ctx.case_folder,
                case_data=self.ctx.case_data,
            )
            menu.addSeparator()

            copy_url_action = menu.addAction("📋 Copy URL")
            copy_url_action.triggered.connect(
                lambda: QApplication.clipboard().setText(url)
            )
            menu.addSeparator()

        tag_action = menu.addAction("🏷️ Tag Selected…")
        tag_action.triggered.connect(self._tag_selected)
