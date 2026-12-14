"""Global pytest configuration: fixtures and plugins for all tests.

The Qt modal dialog guard (tests/fixtures/qt_modal_guard.py) is active only
once PySide6 is loaded; GUI-specific fixtures live in tests/gui/conftest.py.
tests/fixtures/parallel_report_text.py keeps a run with ``-n`` alive when a
test report holds a lone surrogate. tests/fixtures/qt_threads_at_exit.py
waits for Qt threads that still run when a test process ends.
"""

import pytest

pytest_plugins = [
    "tests.fixtures.db",
    "tests.fixtures.qt_modal_guard",
    "tests.fixtures.parallel_report_text",
    "tests.fixtures.qt_threads_at_exit",
]


@pytest.fixture(autouse=True)
def _clear_tool_version_cache():
    """Tool version probes are cached per process; isolate tests (issue #70)."""
    from core.tool_discovery import clear_tool_version_cache

    clear_tool_version_cache()
    yield
    clear_tool_version_cache()


def _build_extractor_registry():
    from extractors.extractor_registry import ExtractorRegistry
    return ExtractorRegistry()


def _extract_registry_names(extractors):
    return [extractor.metadata.name for extractor in extractors]


@pytest.fixture(scope="session")
def extractor_registry():
    """Session-wide extractor registry to avoid repeated discovery cost."""
    return _build_extractor_registry()


@pytest.fixture(scope="session")
def extractor_registry_all(extractor_registry):
    """Cached list of all extractors from the registry."""
    return extractor_registry.get_all()


@pytest.fixture(scope="session")
def extractor_registry_names(extractor_registry_all):
    """Cached extractor names for quick membership checks."""
    return _extract_registry_names(extractor_registry_all)
