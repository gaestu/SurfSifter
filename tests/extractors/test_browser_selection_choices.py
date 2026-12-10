"""Every supported browser can be selected in the Configure dialog (#142).

The browser selection showed a checkbox only for the keys of
``BROWSER_PATTERNS``. Firefox ESR had no checkbox, and ten of the fourteen
Chromium browsers (Chrome Beta/Dev/Canary, Chromium, Edge Beta/Dev/Canary,
Brave Beta/Nightly, Opera GX) had none either: after Configure -> OK without
a change, they were left out of every run.

These tests use ``browser_choices()``, the checkboxes the widget builds, and
need no display. The widget itself is tested in
``tests/gui/extractors/test_browser_selection_widget.py``.
"""
from __future__ import annotations

import pytest

from extractors.browser.chromium import _patterns as chromium_patterns
from extractors.browser.chromium._patterns import get_stable_browsers
from extractors.browser.firefox import _patterns as firefox_patterns
from extractors.browser_patterns import BROWSER_PATTERNS
from extractors.widgets import browser_choices
from tests.fixtures.firefox_extractor_runs import EXTRACTOR_FILES, found_profiles, run_extractor

FIREFOX_BROWSERS = firefox_patterns.get_all_browsers()
CHROMIUM_BROWSERS = chromium_patterns.get_all_browsers()


def _selection_with_all_checked(supported):
    """The selection of a dialog with every checkbox checked, as the widget
    builds it: the keys the checkboxes select, in the supported order."""
    selected = {key for choice in browser_choices(supported) for key in choice.selects}
    return [key for key in supported if key in selected]


def test_firefox_has_one_checkbox_that_includes_firefox_esr() -> None:
    choices = browser_choices(FIREFOX_BROWSERS)
    assert [c.key for c in choices] == ["firefox", "tor"]
    firefox = choices[0]
    assert firefox.selects == ("firefox", "firefox_esr")
    assert firefox.label == "Mozilla Firefox, incl. Firefox ESR (gecko)"
    assert "Firefox ESR" in firefox.tooltip
    assert choices[1].selects == ("tor",)
    assert choices[1].label == "Tor Browser (gecko)"
    assert choices[1].tooltip == ""


def test_firefox_selection_with_all_checked_is_the_default_selection() -> None:
    assert _selection_with_all_checked(FIREFOX_BROWSERS) == ["firefox", "firefox_esr", "tor"]


def test_firefox_esr_alone_gets_a_checkbox_of_its_own() -> None:
    """Without Firefox in the list nothing else could select it."""
    choices = browser_choices(["firefox_esr"])
    assert [(c.key, c.selects, c.label) for c in choices] == [
        ("firefox_esr", ("firefox_esr",), "Firefox ESR (gecko)")
    ]


def test_every_chromium_browser_has_a_checkbox() -> None:
    choices = browser_choices(CHROMIUM_BROWSERS)
    assert [c.key for c in choices] == CHROMIUM_BROWSERS
    assert all(c.selects == (c.key,) for c in choices)
    labels = {c.key: c.label for c in choices}
    # Names of BROWSER_PATTERNS are kept; the others come from chromium/_patterns
    assert labels["chrome"] == "Google Chrome (chromium)"
    assert labels["opera_gx"] == "Opera GX (chromium)"
    assert labels["chrome_canary"] == "Google Chrome Canary (chromium)"
    assert labels["chromium"] == "Chromium (chromium)"


def test_without_supported_browsers_the_keys_of_browser_patterns_are_shown() -> None:
    choices = browser_choices(None)
    assert [c.key for c in choices] == list(BROWSER_PATTERNS)
    assert all(c.selects == (c.key,) for c in choices)


def test_a_key_is_shown_once_and_an_unknown_key_gets_its_name() -> None:
    choices = browser_choices(["tor", "tor", "my_browser"])
    assert [(c.key, c.label) for c in choices] == [
        ("tor", "Tor Browser (gecko)"),
        ("my_browser", "My_Browser"),
    ]


def test_label_only_browsers_use_the_roots_of_their_browser() -> None:
    """One table for both meanings: the search (#136) and the checkbox (#142)."""
    assert firefox_patterns.LABEL_ONLY_BROWSERS == {"firefox_esr": "firefox"}
    assert firefox_patterns._ROOTS_OF is firefox_patterns.LABEL_ONLY_BROWSERS


def test_every_registered_browser_selection_offers_every_supported_browser(
    extractor_registry,
) -> None:
    """Generated from the registry: every extractor that lists its supported
    browsers can select each of them."""
    checked = []
    for name in extractor_registry.list_names():
        supported = getattr(extractor_registry.get(name), "SUPPORTED_BROWSERS", None)
        if not supported:
            continue
        selectable = {key for choice in browser_choices(supported) for key in choice.selects}
        assert selectable == set(supported), name
        checked.append(name)
    assert "firefox_sessions" in checked and "chromium_autofill" in checked


def test_chromium_cache_without_configuration_uses_the_dialog_default() -> None:
    """An unconfigured run searched Chrome, Edge, Opera and Brave only, the
    dialog checks the stable channels (and since #13 Vivaldi Snapshot, Opera
    Beta and Opera Developer)."""
    from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor, get_default_browsers

    extra = ["vivaldi_snapshot", "opera_beta", "opera_developer"]
    assert sorted(get_default_browsers()) == sorted(get_stable_browsers() + extra)
    assert get_default_browsers() == [key for key in CHROMIUM_BROWSERS if key in get_default_browsers()]
    assert CacheSimpleExtractor()._get_config_from_widget()["browsers"] == get_default_browsers()


@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_selection_with_all_checked_finds_an_esr_profile(
    name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    folder = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abcd1234.default-esr"
    manifest = run_extractor(
        name, _selection_with_all_checked(FIREFOX_BROWSERS), extractor_registry, case_context,
        evidence_db, tmp_path, monkeypatch, [f"{folder}/{EXTRACTOR_FILES[name]}"],
    )
    assert manifest["status"] == "ok"
    assert [(label, path) for label, _, path in found_profiles(manifest)] == [("firefox_esr", folder)]
