"""The browser selection of the Configure dialog offers every supported browser (#142).

Before #142 the widget showed a checkbox only for the keys of
``BROWSER_PATTERNS``: after Configure -> OK without a change, a Firefox
extractor left out profiles labelled ``firefox_esr``, and a Chromium
extractor did not search Chrome Beta/Dev/Canary, Chromium, Edge
Beta/Dev/Canary, Brave Beta/Nightly or Opera GX.
"""
from __future__ import annotations

import pytest
from PySide6.QtWidgets import QDialog, QWidget

from app.features.extraction import ExtractionTab
from extractors import ExtractorRegistry
from extractors.browser.chromium._patterns import get_all_browsers as chromium_browsers
from extractors.browser.chromium.cache.extractor import get_default_browsers
from extractors.browser.firefox._patterns import get_all_browsers as firefox_browsers
from extractors.widgets import BrowserConfigWidget, BrowserSelectionWidget
from tests.fixtures.firefox_extractor_runs import EXTRACTOR_FILES, found_profiles, run_extractor

pytestmark = pytest.mark.gui_offscreen

ESR_FOLDER = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abcd1234.default-esr"


@pytest.fixture
def accept_dialogs(monkeypatch):
    """Configure -> OK without a change: every modal dialog is accepted."""
    monkeypatch.setattr(QDialog, "exec", lambda dialog: QDialog.Accepted)


def _selection(widget: QWidget) -> BrowserSelectionWidget:
    found = widget.findChildren(BrowserSelectionWidget)
    assert len(found) == 1
    return found[0]


def test_firefox_widget_has_one_checkbox_that_includes_firefox_esr(qtbot) -> None:
    widget = BrowserConfigWidget(None, supported_browsers=firefox_browsers())
    qtbot.addWidget(widget)
    checkboxes = widget._browser_widget._checkboxes

    assert list(checkboxes) == ["firefox", "tor"]
    assert checkboxes["firefox"].text() == "Mozilla Firefox, incl. Firefox ESR (gecko)"
    assert "Firefox ESR" in checkboxes["firefox"].toolTip()
    assert widget.get_config() == {"browsers": ["firefox", "firefox_esr", "tor"]}

    checkboxes["firefox"].setChecked(False)
    assert widget.get_config() == {"browsers": ["tor"]}

    checkboxes["firefox"].setChecked(True)
    checkboxes["tor"].setChecked(False)
    assert widget.get_config() == {"browsers": ["firefox", "firefox_esr"]}


def test_firefox_widget_set_config_checks_the_checkbox_of_firefox_esr(qtbot) -> None:
    widget = BrowserConfigWidget(None, supported_browsers=firefox_browsers())
    qtbot.addWidget(widget)

    widget.set_config({"browsers": ["firefox_esr"]})
    assert widget.get_config() == {"browsers": ["firefox", "firefox_esr"]}

    widget.set_config({"browsers": ["tor"]})
    assert widget.get_config() == {"browsers": ["tor"]}


def test_chromium_widget_has_a_checkbox_for_every_browser(qtbot) -> None:
    widget = BrowserConfigWidget(None, supported_browsers=chromium_browsers())
    qtbot.addWidget(widget)

    assert list(widget._browser_widget._checkboxes) == chromium_browsers()
    assert widget.get_config() == {"browsers": chromium_browsers()}


def test_ok_without_a_change_selects_every_supported_browser(qtbot) -> None:
    """For every registered extractor with a browser selection. Chromium Cache
    checks its default selection (the stable channels, Vivaldi Snapshot, Opera
    Beta and Opera Developer), which is also what it searches unconfigured."""
    registry = ExtractorRegistry()  # own registry: widgets die with parent
    parent = QWidget()
    qtbot.addWidget(parent)

    checked = []
    for name in registry.list_names():
        widget = registry.get(name).get_config_widget(parent)
        if widget is None or not widget.findChildren(BrowserSelectionWidget):
            continue
        selection = _selection(widget)
        supported = selection._supported_browsers
        selectable = {key for keys in selection._selects.values() for key in keys}
        assert selectable == set(supported), name
        expected = get_default_browsers() if name == "cache_simple" else supported
        assert selection.get_config()["browsers"] == expected, name
        checked.append(name)

    assert {"firefox_history", "firefox_browser_storage", "chromium_history", "cache_simple"} <= set(checked)


@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_configure_ok_then_run_finds_an_esr_profile(
    name, qtbot, accept_dialogs, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Configure -> OK in the Extraction tab, then a run with that config."""
    registry = ExtractorRegistry()  # own registry: _config is set on the instance
    extractor = registry.get(name)
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)

    tab._show_config_dialog(extractor)

    config = extractor._config
    assert config["browsers"] == ["firefox", "firefox_esr", "tor"]
    manifest = run_extractor(
        name, config["browsers"], registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{ESR_FOLDER}/{EXTRACTOR_FILES[name]}"], extra_config=config,
    )
    assert manifest["status"] == "ok"
    assert [(label, path) for label, _, path in found_profiles(manifest)] == [
        ("firefox_esr", ESR_FOLDER)
    ]
