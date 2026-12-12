"""Configure works for every registered extractor (issues #76, #78, #162).

Since #162 only the extractors with real settings have a configuration
(``has_configuration``): Filesystem Images, Browser Carver, bulk_extractor,
SwiftBeaver and DPAPI Decrypt. The browser extractors (and IE History, IE
Cookies, IE Downloads, IE Cache Metadata and macOS Plist, whose dialogs had
no setting) have none: no Configure button on their card, Configure
Selected... disabled for them in the case-wide dialog, and no message box
if a path is reached anyway.
"""

from __future__ import annotations

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QCheckBox, QDialog, QMessageBox, QPushButton, QSpinBox, QWidget

from app.common.dialogs.extraction import CaseWideExtractIngestDialog
from app.common.gui_text import PlainMessageBox
from app.features.extraction import ExtractionTab
from extractors import ExtractorRegistry

pytestmark = pytest.mark.gui_offscreen

# The extractors with a configuration (#162); the others run with the maximum
CONFIGURABLE = {
    "filesystem_images",
    "browser_carver",
    "bulk_extractor",
    "swiftbeaver",
    "system_dpapi_decrypt",
}

# Extractors whose Configure dialog failed with a TypeError before issue #76.
# Their only option was "Scan all partitions", removed with issue #78.
IE_LEGACY_NO_OPTION_EXTRACTORS = [
    "edge_legacy_container",
    "edge_reading_list",
    "ie_classic_history",
    "ie_dom_storage",
    "ie_favorites",
    "ie_inetcookies",
    "ie_tab_recovery",
    "ie_typed_urls",
    "ie_webcache",
]

# Cards of extractors without a configuration, one of each kind: Chromium,
# Chromium Cache (had a widget without get_config), Firefox Browser Storage
# (had options), an IE extractor and macOS Plist (dialogs without a setting)
WITHOUT_CONFIGURATION = [
    "chromium_history",
    "cache_simple",
    "firefox_browser_storage",
    "ie_history",
    "system_macos_plist",
]


@pytest.fixture
def configure_outcomes(monkeypatch):
    """Replace modal dialogs and message boxes; record what Configure shows."""
    outcomes = []

    def fake_exec(dialog):
        outcomes.append(("dialog", dialog.windowTitle()))
        return QDialog.Rejected

    def fake_information(parent, title, text, *args, **kwargs):  # noqa: ARG001
        outcomes.append(("information", text))
        return QMessageBox.Ok

    monkeypatch.setattr(QDialog, "exec", fake_exec)
    monkeypatch.setattr(QMessageBox, "information", fake_information)
    return outcomes


def _accept_with_spin_value(monkeypatch, value):
    """Make the configuration dialog set its first spin box to ``value`` and return OK."""

    def fake_exec(dialog):
        dialog.show()
        dialog.findChildren(QSpinBox)[0].setValue(value)
        dialog.hide()
        return QDialog.Accepted

    monkeypatch.setattr(QDialog, "exec", fake_exec)


def _select_entry(dialog, name):
    items = [dialog.extractor_list.item(i) for i in range(dialog.extractor_list.count())]
    item = next(i for i in items if i.data(Qt.UserRole) == name)
    dialog.extractor_list.setCurrentItem(item)
    return item


# ---------------------------------------------------------------------------
# The registry: has_configuration agrees with the widget
# ---------------------------------------------------------------------------


def test_has_configuration_agrees_with_the_widget_of_every_extractor(qtbot):
    """A widget exactly for the extractors with ``has_configuration``, and
    those are the five with real settings (#162)."""
    parent = QWidget()
    qtbot.addWidget(parent)
    disagree = []
    configurable = set()
    for extractor in ExtractorRegistry().get_all():
        name = extractor.metadata.name
        widget = extractor.get_config_widget(parent)
        if extractor.has_configuration != (widget is not None):
            disagree.append(f"{name}: has_configuration={extractor.has_configuration}, widget={widget!r}")
        if extractor.has_configuration:
            configurable.add(name)
        if widget is not None:
            assert isinstance(widget.get_config(), dict), name

    assert disagree == []
    assert configurable == CONFIGURABLE


def test_every_registered_extractor_builds_its_config_widget(qtbot):
    # Own registry: some extractors keep their widgets, which die with parent.
    extractor_registry = ExtractorRegistry()
    parent = QWidget()
    qtbot.addWidget(parent)
    names = extractor_registry.list_names()
    assert set(IE_LEGACY_NO_OPTION_EXTRACTORS) <= set(names)

    failures = []
    for name in names:
        try:
            widget = extractor_registry.get(name).get_config_widget(parent)
        except Exception as exc:
            failures.append(f"{name}: {type(exc).__name__}: {exc}")
            continue
        if widget is not None and not isinstance(widget, QWidget):
            failures.append(f"{name}: returned {type(widget).__name__}")

    assert not failures, "\n".join(failures)


def test_no_extractor_offers_a_partition_option(qtbot):
    """No option limits extraction to one partition (issue #78)."""
    extractor_registry = ExtractorRegistry()
    parent = QWidget()
    qtbot.addWidget(parent)

    offenders = []
    for name in extractor_registry.list_names():
        extractor = extractor_registry.get(name)
        widget = extractor.get_config_widget(parent)
        if widget is None:
            continue
        if widget.findChild(QCheckBox, "scan_all_partitions") is not None:
            offenders.append(f"{name}: shows the checkbox")
        partition_options = [
            box.text() for box in widget.findChildren(QCheckBox) if "partition" in box.text().lower()
        ]
        if partition_options:
            offenders.append(f"{name}: {partition_options}")
        # The key would be written to the evidence log with the run's config.
        if "scan_all_partitions" in widget.get_config():
            offenders.append(f"{name}: get_config() returns scan_all_partitions")

    assert not offenders, "\n".join(offenders)


# ---------------------------------------------------------------------------
# Extraction tab: the cards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", WITHOUT_CONFIGURATION)
def test_card_without_configuration_has_no_configure_button(qtbot, name):
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)

    assert tab.findChild(QPushButton, f"configure_{name}") is None


def test_only_the_cards_with_configuration_have_a_configure_button(qtbot):
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)

    configure_buttons = [b for b in tab.findChildren(QPushButton) if "Configure" in b.text()]

    assert sorted(b.objectName() for b in configure_buttons) == sorted(
        f"configure_{name}" for name in CONFIGURABLE
    )


@pytest.mark.parametrize("name", sorted(CONFIGURABLE))
def test_card_with_configuration_has_a_configure_button_that_opens_the_dialog(
    qtbot, configure_outcomes, name
):
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)
    button = tab.findChild(QPushButton, f"configure_{name}")
    assert button is not None

    button.click()

    display_name = tab.registry.get(name).metadata.display_name
    assert configure_outcomes == [("dialog", f"{display_name} - Configuration")]


def test_configure_of_an_extractor_without_configuration_shows_nothing(
    qtbot, configure_outcomes
):
    """No dialog and no message box "... has no configuration options." (#162)."""
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)
    without = [e for e in tab.registry.get_all() if not e.has_configuration]
    assert len(without) > 50

    for extractor in without:
        tab._show_config_dialog(extractor)

    assert configure_outcomes == []
    assert not any(hasattr(extractor, "_config") for extractor in without)


def test_cancel_in_the_extractors_tab_keeps_no_settings(qtbot, configure_outcomes):
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)
    extractor = tab.registry.get("filesystem_images")

    tab._show_config_dialog(extractor)

    assert configure_outcomes == [("dialog", f"{extractor.metadata.display_name} - Configuration")]
    assert not hasattr(extractor, "_config")


# OK in the Extraction tab stores get_config(): test_configuration_is_read_after_ok
# in tests/gui/app/test_small_screen_dialogs.py


# ---------------------------------------------------------------------------
# Case-wide dialog: Configure Selected...
# ---------------------------------------------------------------------------


def test_configure_selected_is_enabled_only_for_an_extractor_with_configuration(qtbot):
    dialog = CaseWideExtractIngestDialog([{"id": 1, "label": "ev"}])
    qtbot.addWidget(dialog)

    # The IE extractors of WITHOUT_CONFIGURATION cannot extract, so they are not listed
    for name in ("chromium_history", "cache_simple", "firefox_browser_storage", "system_macos_plist"):
        _select_entry(dialog, name)
        assert not dialog.configure_btn.isEnabled(), name
    for name in sorted(CONFIGURABLE):
        _select_entry(dialog, name)
        assert dialog.configure_btn.isEnabled(), name
    # Back to a browser extractor, then to a section header
    _select_entry(dialog, "chromium_cookies")
    assert not dialog.configure_btn.isEnabled()
    _select_entry(dialog, "bulk_extractor")
    assert dialog.configure_btn.isEnabled()
    headers = [
        dialog.extractor_list.item(i) for i in range(dialog.extractor_list.count())
        if not dialog.extractor_list.item(i).flags() & Qt.ItemIsUserCheckable
    ]
    assert headers
    dialog.extractor_list.setCurrentItem(headers[0])
    assert not dialog.configure_btn.isEnabled()


def test_configure_selected_without_configuration_shows_nothing(qtbot, configure_outcomes):
    """Reached without the button (the button is disabled): nothing happens."""
    dialog = CaseWideExtractIngestDialog([{"id": 1, "label": "ev"}])
    qtbot.addWidget(dialog)

    for row in range(dialog.extractor_list.count()):
        item = dialog.extractor_list.item(row)
        if item.data(Qt.UserRole) in CONFIGURABLE:
            continue
        dialog.extractor_list.setCurrentRow(row)
        dialog._configure_selected_extractor()

    assert configure_outcomes == []
    assert dialog.get_extractor_configs() == {}


def test_configure_selected_cancel_keeps_no_settings(qtbot, configure_outcomes):
    dialog = CaseWideExtractIngestDialog([{"id": 1, "label": "ev"}])
    qtbot.addWidget(dialog)
    _select_entry(dialog, "filesystem_images")
    extractor = dialog._extractor_by_name["filesystem_images"]

    dialog.configure_btn.click()

    assert configure_outcomes == [("dialog", f"{extractor.metadata.display_name} - Configuration")]
    assert dialog.get_extractor_configs() == {}
    assert not hasattr(extractor, "_config")


def test_configure_selected_ok_stores_the_settings(qtbot, monkeypatch):
    dialog = CaseWideExtractIngestDialog([{"id": 1, "label": "ev"}])
    qtbot.addWidget(dialog)
    _select_entry(dialog, "filesystem_images")
    extractor = dialog._extractor_by_name["filesystem_images"]
    _accept_with_spin_value(monkeypatch, 17)

    dialog.configure_btn.click()

    config = dialog.get_extractor_configs()["filesystem_images"]
    assert 17 in config.values() or 17 * 1024 in config.values()
    assert extractor._config == config


# ---------------------------------------------------------------------------
# Run All of a section
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("section,names_settings", [
    ("Chromium Browsers", False),
    ("Carvers", True),
])
def test_run_all_names_the_settings_only_for_a_section_with_configuration(
    qtbot, monkeypatch, section, names_settings
):
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)
    tab.current_case = object()
    tab.current_evidence = object()
    shown = []

    def fake_exec(box):
        shown.append(box.informativeText())
        return QMessageBox.Cancel

    monkeypatch.setattr(PlainMessageBox, "exec", fake_exec)
    monkeypatch.setattr(tab, "_run_all", lambda *args: pytest.fail("Run All was started"))

    tab._on_run_all_section(section)

    [text] = shown
    assert ("current settings of the extractors with a configuration" in text) is names_settings
