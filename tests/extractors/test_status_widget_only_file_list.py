"""Only File List has a status row on its card (issue #147).

The other extractors had a ``get_status_widget()`` that the Extraction tab
never asked for. They are removed: ``BaseExtractor.get_status_widget`` has a
default that returns no widget, and File List is the only extractor that
overrides it.
"""
from __future__ import annotations

from pathlib import Path

from app.features.extraction.tab import STATUS_ROW_EXTRACTORS
from extractors import ExtractorRegistry
from extractors.base import BaseExtractor

SRC_EXTRACTORS = Path(__file__).resolve().parents[2] / "src" / "extractors"


def _overrides_status_widget(extractor: BaseExtractor) -> bool:
    return type(extractor).get_status_widget is not BaseExtractor.get_status_widget


def test_status_widget_is_not_required_of_an_extractor():
    assert "get_status_widget" not in BaseExtractor.__abstractmethods__
    assert not getattr(BaseExtractor.get_status_widget, "__isabstractmethod__", False)


def test_only_file_list_overrides_the_status_widget():
    extractors = ExtractorRegistry().get_all()
    # The registry leaves out a module that does not import, with a warning
    # only. The scan of the source files below does not depend on it.
    assert len(extractors) > 60

    overriding = {e.metadata.name for e in extractors if _overrides_status_widget(e)}

    assert overriding == {"file_list"}
    # Every status widget that exists is one the Extraction tab shows
    assert overriding == set(STATUS_ROW_EXTRACTORS)


def test_the_default_gives_no_widget(tmp_path):
    extractor = next(e for e in ExtractorRegistry().get_all() if not _overrides_status_widget(e))

    assert extractor.get_status_widget(None, tmp_path, None, 1) is None


def test_no_class_outside_the_registry_defines_one():
    """Shared base classes and helpers too: the method is written in two files only."""
    defining = sorted(
        str(path.relative_to(SRC_EXTRACTORS))
        for path in SRC_EXTRACTORS.rglob("*.py")
        if "def get_status_widget" in path.read_text(encoding="utf-8")
    )

    assert defining == ["base.py", str(Path("system") / "file_list" / "extractor.py")]

