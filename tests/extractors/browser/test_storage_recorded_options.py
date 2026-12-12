"""Browser Storage ingestion of a run whose manifest records other options (#162).

Before #162 the Configure dialog set the excerpt size (and, for Chromium,
deleted records and images); the manifest of such a run records them. The
ingestion now uses the fixed values and says so in one info line of the run
log when a recorded value differs; nothing when they agree.
"""

from __future__ import annotations

import json

import pytest

from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import registry
from tests.fixtures.file_list_discovery import mock_callbacks


def ingest(name, tmp_path, evidence_db, case_context, monkeypatch, recorded):
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    FIXTURES[name].build(output_dir, monkeypatch)
    manifest_path = next(output_dir.rglob("manifest.json"))
    manifest = json.loads(manifest_path.read_text())
    manifest["config"].update(recorded)
    manifest_path.write_text(json.dumps(manifest))
    callbacks = mock_callbacks()
    type(registry().get(name))().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, callbacks,
    )
    return [c.args for c in callbacks.on_log.call_args_list if "records other options" in str(c.args[0])]


@pytest.mark.parametrize("name, recorded, line", [
    ("chromium_browser_storage", {"excerpt_size": 1024, "include_deleted": False},
     "The manifest of the run records other options than this version uses: "
     "excerpt_size 1024 (used: 4096), include_deleted False (used: True)"),
    ("firefox_browser_storage", {"excerpt_size": 1024},
     "The manifest of the run records other options than this version uses: "
     "excerpt_size 1024 (used: 4096)"),
], ids=["chromium", "firefox"])
def test_other_recorded_options_give_one_info_line(
    name, recorded, line, tmp_path, evidence_db, case_context, monkeypatch
):
    assert ingest(name, tmp_path, evidence_db, case_context, monkeypatch, recorded) == [(line, "info")]


@pytest.mark.parametrize("name", ["chromium_browser_storage", "firefox_browser_storage"])
def test_recorded_options_like_the_fixed_ones_give_no_line(name, tmp_path, evidence_db, case_context, monkeypatch):
    assert ingest(name, tmp_path, evidence_db, case_context, monkeypatch, {}) == []
