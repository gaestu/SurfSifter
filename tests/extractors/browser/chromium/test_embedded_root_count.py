"""Every Chromium extractor discovers the embedded roots once per run (issue #100).

Some extractors search several artifacts (Config, Favicons, Storage,
Extensions) or need the roots twice (Cache, Extensions). They discover the
roots once and pass them on, so the root query runs once per run and the
number of roots is logged once in the evidence log, with a warning above
``EMBEDDED_ROOT_WARNING_LIMIT``.

The extractors are found by their source (tests/fixtures/embedded_roots.py),
so a new extractor that uses the helper is covered without a change here.
"""
from __future__ import annotations

from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors.browser.chromium import _embedded_discovery as embedded
from tests.fixtures.embedded_roots import EXTRACTORS, SHORT_ROOT, add_root, run_extractor
from tests.fixtures.file_list_discovery import add_to_file_list

# Both the count line and the warning
COUNT_TEXTS = ("embedded Chromium root", "in the file list")


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def root_queries(monkeypatch):
    """Counts the root queries (the file list search for root signals)."""
    calls = []
    original = embedded.discover_from_file_list

    def counting(*args, **kwargs):
        if kwargs.get("path_patterns") == embedded._SIGNAL_PATH_PATTERNS:
            calls.append(kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(embedded, "discover_from_file_list", counting)
    return calls


def _count_lines(callbacks):
    return [
        (str(call.args[0]), call.args[1] if len(call.args) > 1 else call.kwargs.get("level"))
        for call in callbacks.on_log.call_args_list
        if all(text in str(call.args[0]) for text in COUNT_TEXTS)
    ]


def _add_roots(conn, evidence_id: int, count: int) -> None:
    for index in range(count):
        add_root(conn, evidence_id, SHORT_ROOT.replace("/App/", f"/App{index}/"))


@pytest.mark.parametrize("name", EXTRACTORS)
def test_roots_are_discovered_once_per_run(
    name, extractor_registry, case_context, evidence_db, tmp_path, collector, root_queries,
):
    _add_roots(evidence_db, case_context.evidence_id, 3)

    ok, manifest, callbacks, _ = run_extractor(extractor_registry, name, case_context, evidence_db, tmp_path)

    assert ok is True, manifest["notes"]
    assert len(root_queries) == 1
    assert _count_lines(callbacks) == [
        ("Found 3 embedded Chromium root(s) in the file list", "info"),
    ]


@pytest.mark.parametrize("name", EXTRACTORS)
def test_many_roots_give_one_warning_per_run(
    name, extractor_registry, case_context, evidence_db, tmp_path, collector, monkeypatch,
):
    monkeypatch.setattr(embedded, "EMBEDDED_ROOT_WARNING_LIMIT", 2)
    _add_roots(evidence_db, case_context.evidence_id, 3)

    ok, manifest, callbacks, _ = run_extractor(extractor_registry, name, case_context, evidence_db, tmp_path)

    assert ok is True, manifest["notes"]
    lines = _count_lines(callbacks)
    assert len(lines) == 1, lines
    message, level = lines[0]
    assert level == "warning"
    assert message.startswith("3 embedded Chromium roots found in the file list (more than 2)")
    # A warning in the log, not a part of the search left out
    assert not any(COUNT_TEXTS[0] in note for note in manifest["notes"]), manifest["notes"]


@pytest.mark.parametrize("name", EXTRACTORS)
def test_no_count_line_without_roots(
    name, extractor_registry, case_context, evidence_db, tmp_path, collector, root_queries,
):
    add_to_file_list(evidence_db, case_context.evidence_id, "/Data/readme.txt", 1)

    _, _, callbacks, _ = run_extractor(extractor_registry, name, case_context, evidence_db, tmp_path)

    # At most once: an extractor that finds no artifact may stop before
    assert len(root_queries) <= 1
    assert _count_lines(callbacks) == []
