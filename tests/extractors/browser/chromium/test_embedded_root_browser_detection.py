"""Chromium extractors find the browser of a file without a loop over all
embedded roots (issue #130).

After the file list search, each file's browser is found with
``detect_browser_from_path``. The callers build the root paths of each
partition once per discovery (``EmbeddedRootPathIndex``) and pass an
``EmbeddedRootPaths``. That is a set lookup per folder level of the path.
Before, they passed a list, which was normalised and compared root by root
for every file.

The test runs every extractor twice, with 3 and then 9 roots, and counts the
``EmbeddedRootPaths`` built. An extractor that passed a list would build one
per file, so the count would grow with the files. The extractors are found by
their source (tests/fixtures/embedded_roots.py), so a new extractor that uses
the helper is covered without a change here.
"""
from __future__ import annotations

from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors.browser.chromium._patterns import EmbeddedRootPaths
from tests.fixtures.embedded_roots import EXTRACTORS, SHORT_ROOT, add_root, run_extractor

# No browser detection per file: Cache and Extensions search each root on
# its partition, Embedded Artifacts copies debug.log by root
NO_PER_FILE_DETECTION = {"cache_simple", "chromium_extensions", "chromium_embedded_artifacts"}


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def root_sets(monkeypatch):
    """Counts the EmbeddedRootPaths built and the paths looked up in them."""
    counts = {"built": 0, "lookups": 0}
    original_init = EmbeddedRootPaths.__init__
    original_contains = EmbeddedRootPaths.contains_path

    def counting_init(self, root_paths=()):
        counts["built"] += 1
        original_init(self, root_paths)

    def counting_contains(self, normalized_path):
        counts["lookups"] += 1
        return original_contains(self, normalized_path)

    monkeypatch.setattr(EmbeddedRootPaths, "__init__", counting_init)
    monkeypatch.setattr(EmbeddedRootPaths, "contains_path", counting_contains)
    return counts


def _add_roots(conn, evidence_id: int, first: int, count: int) -> None:
    for index in range(first, first + count):
        add_root(conn, evidence_id, SHORT_ROOT.replace("/App/", f"/App{index}/"))


def _run(extractor_registry, name, case_context, conn, tmp_path, root_sets):
    tmp_path.mkdir()
    root_sets.update(built=0, lookups=0)
    ok, manifest, _, _ = run_extractor(extractor_registry, name, case_context, conn, tmp_path)
    assert ok is True, manifest["notes"]
    return dict(root_sets)


@pytest.mark.parametrize("name", EXTRACTORS)
def test_root_paths_are_built_once_per_discovery(
    name, extractor_registry, case_context, evidence_db, tmp_path, collector, root_sets,
):
    _add_roots(evidence_db, case_context.evidence_id, 0, 3)
    few = _run(extractor_registry, name, case_context, evidence_db, tmp_path / "few", root_sets)

    _add_roots(evidence_db, case_context.evidence_id, 3, 6)
    many = _run(extractor_registry, name, case_context, evidence_db, tmp_path / "many", root_sets)

    # Three times the roots and their files, the same number of root sets
    assert many["built"] == few["built"], (few, many)
    if name in NO_PER_FILE_DETECTION:
        assert many["lookups"] == few["lookups"] == 0
    else:
        # The run looks up the files below the roots
        assert few["lookups"] > 0
        assert many["lookups"] > few["lookups"]
