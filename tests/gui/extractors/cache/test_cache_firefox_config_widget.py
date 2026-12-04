"""Firefox Cache config widget: worker count and hash mode, no resume option.

Ported from ``tests/gui/extractors/cache/test_cache_firefox_extractor.py``
(issue #80). The tests that do not need Qt are in
``tests/extractors/browser/firefox/test_cache_extractor.py``.
"""
from __future__ import annotations

from PySide6.QtWidgets import QCheckBox

from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache.extractor import DEFAULT_WORKERS


def make_widget(qtbot):
    extractor = CacheFirefoxExtractor()
    widget = extractor.get_config_widget(None)
    qtbot.addWidget(widget)
    return extractor, widget


def test_hash_mode_defaults_to_during_ingestion(qtbot):
    extractor, _ = make_widget(qtbot)

    assert extractor._hash_combo.currentText() == "During Ingestion (Recommended)"
    assert extractor._get_config_from_widget()["hash_mode"] == "ingestion"


def test_hash_mode_choices_map_to_config_values(qtbot):
    extractor, _ = make_widget(qtbot)

    modes = []
    for index in range(extractor._hash_combo.count()):
        extractor._hash_combo.setCurrentIndex(index)
        modes.append(extractor._get_config_from_widget()["hash_mode"])

    assert modes == ["extraction", "ingestion", "disabled"]


def test_widget_has_no_resume_option(qtbot):
    """Resume was removed: the widget has no checkbox and the config no resume_enabled."""
    extractor, widget = make_widget(qtbot)

    assert widget.findChildren(QCheckBox) == []
    assert extractor._get_config_from_widget() == {
        "worker_count": DEFAULT_WORKERS,
        "hash_mode": "ingestion",
    }
