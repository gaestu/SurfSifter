"""The pictures of a resumed Chromium Cache run are carved into its folder (issue #168).

A resumed run has a run id of its own and keeps the folder of the run it
resumed. The ingestion carves into that folder, not into a new folder named
by the new id: such a folder has no manifest.json, and Run All would never
reuse the output again (a later run folder without a manifest).
"""
from __future__ import annotations

import json
from unittest.mock import MagicMock

from extractors._shared.output_reuse import output_reuse_decision
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.extractors.reingest_fixtures._base import RUN_ID
from tests.extractors.reingest_fixtures.chromium import cache

RESUMED_RUN_ID = "20261211T080000_aaaaaaaa"


def test_a_resumed_run_carves_its_pictures_into_its_folder(case_context, tmp_path, monkeypatch):
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    cache(output_dir, monkeypatch)
    # The run resumed the run RUN_ID: its folder, an id of its own
    manifest_path = output_dir / RUN_ID / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["run_id"] = RESUMED_RUN_ID
    manifest_path.write_text(json.dumps(manifest))

    extractor = CacheSimpleExtractor()
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    try:
        extractor.run_ingestion(
            output_dir, conn, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label, "run_id": RESUMED_RUN_ID}, callbacks,
        )
        conn.commit()
        paths = [row[0] for row in conn.execute("SELECT rel_path FROM images")]
    finally:
        conn.close()

    assert paths, "the fixture's picture was not carved"
    carved = output_dir / RUN_ID / "carved_images"
    assert [path.name for path in carved.iterdir()] == [path.rsplit("/", 1)[-1] for path in paths]
    assert not (output_dir / RESUMED_RUN_ID).exists()
    assert sorted(path.name for path in output_dir.iterdir()) == [RUN_ID]
    # The output stays reusable
    assert output_reuse_decision(extractor, output_dir).reuse
