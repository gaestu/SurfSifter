"""Profiles container with nested subtabs for Profiles, Installations and Containers."""
from __future__ import annotations

from PySide6.QtWidgets import QTabWidget, QVBoxLayout, QWidget
from app.common.gui_text import RichLabel, markup

from app.features.browser_inventory._base import SubtabContext
from .widget import ContainerListSubtab, InstallListSubtab, ProfileListSubtab


class ProfilesContainer(QWidget):
    """Container with nested tabs for what Firefox keeps about its profiles."""

    def __init__(self, ctx: SubtabContext, parent=None) -> None:
        super().__init__(parent)
        self.ctx = ctx
        self._setup_ui()

    def _setup_ui(self) -> None:
        layout = QVBoxLayout(self)

        desc_label = RichLabel(markup(
            "<b>Firefox profiles:</b> Profiles shows the profiles of Firefox, Tor Browser and "
            "the Firefox forks, where their folders are and which version used them last. "
            "Installations shows which profile each installation starts with. Containers shows "
            "the containers of a profile (Personal, Work, …), which keep the cookies and logins "
            "of websites apart."
        ))
        desc_label.setWordWrap(True)
        desc_label.setStyleSheet(
            "QLabel { padding: 4px; background-color: #f0f0f0; "
            "border-radius: 4px; margin: 2px; }"
        )
        layout.addWidget(desc_label)

        self.nested_tabs = QTabWidget()
        self._profiles = ProfileListSubtab(self.ctx, parent=self)
        self._installs = InstallListSubtab(self.ctx, parent=self)
        self._containers = ContainerListSubtab(self.ctx, parent=self)
        self._subtabs = [self._profiles, self._installs, self._containers]
        self.nested_tabs.addTab(self._profiles, "Profiles")
        self.nested_tabs.addTab(self._installs, "Installations")
        self.nested_tabs.addTab(self._containers, "Containers")
        # Connected after the tabs are added: adding the first tab must not
        # load anything before the container is shown (issue #63)
        self.nested_tabs.currentChanged.connect(self._load_nested_tab)
        layout.addWidget(self.nested_tabs)

    def load(self) -> None:
        """Load the currently visible nested subtab."""
        self._load_nested_tab(self.nested_tabs.currentIndex())

    def mark_needs_reload(self) -> None:
        """Mark all nested subtabs as needing reload."""
        for subtab in self._subtabs:
            subtab.mark_needs_reload()

    @property
    def is_loaded(self) -> bool:
        """True if any nested subtab has been loaded."""
        return any(subtab.is_loaded for subtab in self._subtabs)

    def _load_nested_tab(self, index: int) -> None:
        subtab = self._subtabs[index]
        if not subtab.is_loaded:
            subtab.load()
