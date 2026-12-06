"""
Browser Selection Widget

Configuration widgets for browser artifact extractors.
Provides checkboxes for selecting which browsers to extract from.

There is no option to limit extraction to one partition.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Any, List, Optional, Sequence, Tuple

from PySide6.QtWidgets import (
    QWidget,
    QVBoxLayout,
    QHBoxLayout,
    QCheckBox,
    QGroupBox,
    QPushButton,
)
from PySide6.QtCore import Signal
from extractors._shared.gui_text import RichLabel, markup, plain_text

from .browser_patterns import BROWSER_PATTERNS, get_browser_display_name


@dataclass(frozen=True)
class BrowserChoice:
    """One checkbox of the browser selection.

    Attributes:
        key: Browser key of the checkbox
        label: Text of the checkbox
        selects: Browser keys the checkbox selects: ``key``, then the
            label-only browsers that belong to it (``firefox_esr`` for
            ``firefox``)
        tooltip: Tooltip of the checkbox ("" for none)
    """

    key: str
    label: str
    selects: Tuple[str, ...]
    tooltip: str = ""


def _family_browsers() -> Tuple[Dict[str, Tuple[str, str]], Dict[str, str]]:
    """
    Name and engine of every browser of the Chromium and Firefox families,
    and the label-only browsers with the browser they belong to.

    Imported here and not at module level: the family packages import their
    extractors, which import this module.
    """
    from .browser.chromium._patterns import CHROMIUM_BROWSERS
    from .browser.firefox._patterns import FIREFOX_BROWSERS, LABEL_ONLY_BROWSERS

    names: Dict[str, Tuple[str, str]] = {}
    for key, info in CHROMIUM_BROWSERS.items():
        names[key] = (info["display_name"], "chromium")
    for key, info in FIREFOX_BROWSERS.items():
        names[key] = (info["display_name"], "gecko")
    return names, dict(LABEL_ONLY_BROWSERS)


def browser_choices(supported_browsers: Optional[Sequence[str]] = None) -> List[BrowserChoice]:
    """
    The checkboxes of a browser selection, in the order of the supported
    browsers (#142).

    Every supported browser can be selected: one that is not in
    ``BROWSER_PATTERNS`` (``chrome_beta``, ``opera_gx``, ...) gets the name of
    its family patterns. A label-only browser (``firefox_esr``) gets no
    checkbox of its own when the browser it belongs to is supported: the
    checkbox of that browser selects it too.

    Args:
        supported_browsers: Browser keys to offer (None or empty = all keys
            of BROWSER_PATTERNS)

    Returns:
        One BrowserChoice per checkbox
    """
    keys = list(dict.fromkeys(supported_browsers or BROWSER_PATTERNS.keys()))
    family_names, label_only = _family_browsers()

    def name_and_engine(key: str) -> Tuple[str, str]:
        if key in BROWSER_PATTERNS:
            return get_browser_display_name(key), BROWSER_PATTERNS[key]["engine"]
        if key in family_names:
            return family_names[key]
        return get_browser_display_name(key), ""

    # Label-only browser -> the supported browser whose checkbox selects it
    owner_of = {
        key: label_only[key]
        for key in keys
        if label_only.get(key, key) != key and label_only[key] in keys
    }
    included: Dict[str, List[str]] = {}
    for key, owner in owner_of.items():
        included.setdefault(owner, []).append(key)

    choices: List[BrowserChoice] = []
    for key in keys:
        if key in owner_of:
            continue  # selected by the checkbox of its owner
        name, engine = name_and_engine(key)
        extra = included.get(key, [])
        extra_names = ", ".join(name_and_engine(k)[0] for k in extra)
        label = f"{name}, incl. {extra_names}" if extra else name
        if engine:
            label = f"{label} ({engine})"
        tooltip = ""
        if extra:
            tooltip = (
                f"Also selects {extra_names}. {extra_names} has no folders of its "
                f"own: its files are found in the folders of {name} and "
                f"recognised by their path (for example a profile name with "
                f"'-esr')."
            )
        choices.append(BrowserChoice(key, label, (key, *extra), tooltip))
    return choices


class BrowserSelectionWidget(QWidget):
    """
    Widget for selecting browsers to extract artifacts from.

    Provides:
    - Checkboxes for each supported browser
    - Select All / Deselect All buttons
    - get_config() method for integration with extraction UI

    Usage:
        widget = BrowserSelectionWidget(parent)
        # ... user interacts with checkboxes ...
        config = widget.get_config()
        # config = {"browsers": ["chrome", "edge", "firefox"]}

    For cookies extractor (limits to browsers with cookie patterns):
        widget = BrowserSelectionWidget(parent, supported_browsers=["chrome", "edge", "firefox"])
    """

    # Signal emitted when selection changes
    selection_changed = Signal()

    def __init__(
        self,
        parent: Optional[QWidget] = None,
        default_browsers: Optional[List[str]] = None,
        show_all_buttons: bool = True,
        supported_browsers: Optional[List[str]] = None,
    ):
        """
        Initialize the browser selection widget.

        Args:
            parent: Parent widget
            default_browsers: List of browser keys to select by default (None = all supported)
            show_all_buttons: Whether to show Select All / Deselect All buttons
            supported_browsers: List of browser keys to offer (None = all from
                BROWSER_PATTERNS); see browser_choices() for the checkboxes
        """
        super().__init__(parent)

        self._checkboxes: Dict[str, QCheckBox] = {}
        # Browser keys each checkbox selects (its own key first)
        self._selects: Dict[str, Tuple[str, ...]] = {}
        self._supported_browsers = list(
            dict.fromkeys(supported_browsers or BROWSER_PATTERNS.keys())
        )
        self._default_browsers = default_browsers or self._supported_browsers

        self._setup_ui(show_all_buttons)

    def _setup_ui(self, show_all_buttons: bool) -> None:
        """Set up the widget UI."""
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        # Browser selection group
        group = QGroupBox("Browsers to Extract")
        group_layout = QVBoxLayout(group)

        # Browser checkboxes (in two columns)
        browsers_layout = QHBoxLayout()

        # Left column
        left_col = QVBoxLayout()
        # Right column
        right_col = QVBoxLayout()

        # A checkbox for every supported browser (#142)
        choices = browser_choices(self._supported_browsers)
        mid = (len(choices) + 1) // 2

        for i, choice in enumerate(choices):
            checkbox = QCheckBox(choice.label)
            checkbox.setObjectName(f"browser_{choice.key}")
            if choice.tooltip:
                checkbox.setToolTip(plain_text(choice.tooltip))
            checkbox.setChecked(any(b in self._default_browsers for b in choice.selects))
            checkbox.stateChanged.connect(self._on_selection_changed)

            self._checkboxes[choice.key] = checkbox
            self._selects[choice.key] = choice.selects

            if i < mid:
                left_col.addWidget(checkbox)
            else:
                right_col.addWidget(checkbox)

        browsers_layout.addLayout(left_col)
        browsers_layout.addLayout(right_col)
        group_layout.addLayout(browsers_layout)

        # Select All / Deselect All buttons
        if show_all_buttons:
            buttons_layout = QHBoxLayout()

            select_all_btn = QPushButton("Select All")
            select_all_btn.clicked.connect(self._select_all)
            buttons_layout.addWidget(select_all_btn)

            deselect_all_btn = QPushButton("Deselect All")
            deselect_all_btn.clicked.connect(self._deselect_all)
            buttons_layout.addWidget(deselect_all_btn)

            buttons_layout.addStretch()
            group_layout.addLayout(buttons_layout)

        layout.addWidget(group)

        # Info label
        info_label = RichLabel(markup(
            "<small>Select which browsers to scan for artifacts. "
            "Chromium-based browsers (Chrome, Edge, Opera, Brave) share similar formats.</small>"
        ))
        info_label.setWordWrap(True)
        info_label.setStyleSheet("color: #666; margin-top: 5px;")
        layout.addWidget(info_label)

    def _on_selection_changed(self) -> None:
        """Handle checkbox state change."""
        self.selection_changed.emit()

    def _select_all(self) -> None:
        """Select all browsers."""
        for checkbox in self._checkboxes.values():
            checkbox.setChecked(True)

    def _deselect_all(self) -> None:
        """Deselect all browsers."""
        for checkbox in self._checkboxes.values():
            checkbox.setChecked(False)

    def get_config(self) -> Dict[str, Any]:
        """
        Get current configuration.

        Returns:
            Dict with "browsers" key containing list of selected browser keys,
            in the order of the supported browsers. A checkbox adds the
            label-only browsers it selects (Firefox adds ``firefox_esr``), so
            with every checkbox checked the list holds all supported browsers.
        """
        selected = {
            browser_key
            for checkbox_key, checkbox in self._checkboxes.items()
            if checkbox.isChecked()
            for browser_key in self._selects[checkbox_key]
        }
        return {"browsers": [b for b in self._supported_browsers if b in selected]}

    def set_config(self, config: Dict[str, Any]) -> None:
        """
        Set configuration from dict.

        A checkbox is checked when any browser it selects is in the config.

        Args:
            config: Dict with "browsers" key (or "selected_browsers" for backward compat)
        """
        # Accept both "browsers" and "selected_browsers" keys
        browsers = config.get("browsers") or config.get("selected_browsers", [])

        for checkbox_key, checkbox in self._checkboxes.items():
            checkbox.setChecked(any(b in browsers for b in self._selects[checkbox_key]))

    def get_selected_browsers(self) -> List[str]:
        """
        Get list of selected browser keys.

        Returns:
            List of browser keys that are checked
        """
        return self.get_config()["browsers"]

    def set_selected_browsers(self, browsers: List[str]) -> None:
        """
        Set selected browsers.

        Args:
            browsers: List of browser keys to select
        """
        self.set_config({"browsers": browsers})


class BrowserConfigWidget(QWidget):
    """
    Browser extraction configuration: which browsers to extract from.

    Usage:
        widget = BrowserConfigWidget(parent)
        config = widget.get_config()
        # config = {"browsers": ["chrome", "firefox"]}
    """

    config_changed = Signal()

    def __init__(
        self,
        parent: Optional[QWidget] = None,
        default_browsers: Optional[List[str]] = None,
        supported_browsers: Optional[List[str]] = None,
    ):
        """
        Initialize the browser config widget.

        Args:
            parent: Parent widget
            default_browsers: List of browser keys to select by default
            supported_browsers: List of browser keys to show
        """
        super().__init__(parent)

        self._setup_ui(default_browsers, supported_browsers)

    def _setup_ui(
        self,
        default_browsers: Optional[List[str]],
        supported_browsers: Optional[List[str]],
    ) -> None:
        """Set up the widget UI."""
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        # Browser selection
        self._browser_widget = BrowserSelectionWidget(
            parent=self,
            default_browsers=default_browsers,
            supported_browsers=supported_browsers,
        )
        self._browser_widget.selection_changed.connect(self._on_config_changed)
        layout.addWidget(self._browser_widget)

    def _on_config_changed(self) -> None:
        """Handle configuration change."""
        self.config_changed.emit()

    def get_config(self) -> Dict[str, Any]:
        """
        Get configuration.

        Returns:
            Dict with "browsers" key
        """
        return self._browser_widget.get_config()

    def set_config(self, config: Dict[str, Any]) -> None:
        """
        Set configuration from dict.

        Args:
            config: Dict with "browsers" key
        """
        self._browser_widget.set_config(config)

    def get_selected_browsers(self) -> List[str]:
        """Get list of selected browser keys."""
        return self._browser_widget.get_selected_browsers()


class ESEStatusWidget(QWidget):
    """
    Widget showing ESE library status for IE/Edge extractors.

    Displays whether the ESE library is installed and available
    for parsing WebCacheV01.dat files.

    Usage:
        widget = ESEStatusWidget(parent)
        config = widget.get_config()  # Always returns {}
    """

    def __init__(
        self,
        parent: Optional[QWidget] = None,
        show_install_hint: bool = True,
    ):
        """
        Initialize the ESE status widget.

        Args:
            parent: Parent widget
            show_install_hint: Whether to show installation instructions
        """
        super().__init__(parent)
        self._show_install_hint = show_install_hint
        self._setup_ui()

    def _setup_ui(self) -> None:
        """Set up the widget UI."""
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        # Check ESE availability
        try:
            from .browser.ie_legacy._ese_reader import check_ese_available, ESE_LIBRARY
            ese_ok, ese_info = check_ese_available()
        except ImportError:
            ese_ok = False
            ese_info = "ESE module not found"

        # Status group
        group = QGroupBox("ESE Library Status")
        group_layout = QVBoxLayout(group)

        if ese_ok:
            status_label = RichLabel(markup("✅ ESE library available: <b>{}</b>", ese_info))
            status_label.setStyleSheet("color: #2e7d32;")  # Green
        else:
            status_label = RichLabel(markup("⚠️ ESE library <b>not installed</b>"))
            status_label.setStyleSheet("color: #d84315;")  # Orange-red

        group_layout.addWidget(status_label)

        if not ese_ok and self._show_install_hint:
            hint_label = RichLabel(markup(
                "<small>Install with: <code>pip install libesedb-python</code><br>"
                "Or: <code>pip install dissect.esedb</code></small>"
            ))
            hint_label.setStyleSheet("color: #666; margin-top: 5px;")
            hint_label.setWordWrap(True)
            group_layout.addWidget(hint_label)

        # Info about what ESE is used for
        info_label = RichLabel(markup(
            "<small>The ESE library is required to parse Internet Explorer and "
            "Legacy Edge WebCacheV01.dat database files.</small>"
        ))
        info_label.setStyleSheet("color: #666; margin-top: 5px;")
        info_label.setWordWrap(True)
        group_layout.addWidget(info_label)

        layout.addWidget(group)

    def get_config(self) -> Dict[str, Any]:
        """
        Get configuration (empty for status widget).

        Returns:
            Empty dict (no configuration)
        """
        return {}

    def set_config(self, config: Dict[str, Any]) -> None:
        """Set configuration (no-op for status widget)."""
        pass

    def is_ese_available(self) -> bool:
        """Check if ESE library is available."""
        try:
            from .browser.ie_legacy._ese_reader import check_ese_available
            ese_ok, _ = check_ese_available()
            return ese_ok
        except ImportError:
            return False
