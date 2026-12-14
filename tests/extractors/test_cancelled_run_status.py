"""A cancelled run says so in its manifest (issue #96).

The output of a run whose ``manifest.json`` says ``cancelled`` is not reused
by Run All and not ingested (``extractors._shared.output_reuse``). Three
extractors did not record a cancel there: IE WebCache and Chromium Cache wrote
``ok``, Filesystem Images wrote no status (only ``was_cancelled``). Their
incomplete output was reused and ingested as if complete.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.evidence_fs import MountedFS
from extractors._shared.output_reuse import has_reusable_output, last_run_manifest
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

JPEG = b"\xff\xd8\xff\xe0" + b"\x00" * 3000
WEBCACHE = "Users/{user}/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat"
CACHE_DIR = "Users/alice/AppData/Local/Google/Chrome/User Data/Default/Cache/Cache_Data"


def cancel_after(calls: int) -> Mock:
    """is_cancelled() that answers True from call ``calls + 1`` on."""
    counter = {"n": 0}

    def is_cancelled():
        counter["n"] += 1
        return counter["n"] > calls

    return Mock(side_effect=is_cancelled)


def manifest_of(output_dir: Path) -> dict:
    return json.loads(last_run_manifest(output_dir).read_text())


@pytest.fixture
def config(case_context, evidence_db):
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


# ---------------------------------------------------------------------------
# IE WebCache
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("cancelled, status", [(True, "cancelled"), (False, "ok")])
def test_ie_webcache(extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, cancelled, status):
    roots = make_partition_roots(tmp_path)
    patch_open_ewf_partition(monkeypatch, roots)
    for user in ("alice", "bob"):
        path = WEBCACHE.format(user=user)
        write_file(roots[1], path, b"webcache " + user.encode())
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)
    callbacks = mock_callbacks()
    if cancelled:
        callbacks.is_cancelled = cancel_after(1)  # after the first file
    extractor = extractor_registry.get("ie_webcache")
    output_dir = tmp_path / "output"

    extractor.run_extraction(PartitionFS(roots[1], 1, EWF_PATHS), output_dir, config, callbacks)

    manifest = manifest_of(output_dir)
    assert manifest["status"] == status
    assert has_reusable_output(extractor, output_dir) is not cancelled
    if cancelled:
        assert len([f for f in manifest["files"] if f.get("file_type") != "log"]) == 1
        assert "Extraction cancelled after 1 of 2 file(s)" in manifest["notes"]


# ---------------------------------------------------------------------------
# Chromium Cache
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("cancelled, status", [(True, "cancelled"), (False, "ok")])
def test_chromium_cache(evidence_db, case_context, config, tmp_path, monkeypatch, cancelled, status):
    # The cache is Chrome's; the subject is the cancel, not the browser coverage
    search_only(monkeypatch, "cache_simple", ("chrome",))
    roots = make_partition_roots(tmp_path)
    patch_open_ewf_partition(monkeypatch, roots)
    for name in ("index", "f_000001"):
        write_file(roots[1], f"{CACHE_DIR}/{name}", b"cache " + name.encode())
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{CACHE_DIR}/{name}", 1)
    callbacks = mock_callbacks()

    def copy(self, *args, **kwargs):  # noqa: ARG001
        # The user cancels while the files are copied
        if cancelled:
            callbacks.is_cancelled.return_value = True

    monkeypatch.setattr(CacheSimpleExtractor, "_run_concurrent_extraction", copy)
    monkeypatch.setattr(CacheSimpleExtractor, "_run_sequential_extraction", copy)
    extractor = CacheSimpleExtractor()
    output_dir = tmp_path / "output"

    ok = extractor.run_extraction(PartitionFS(roots[1], 1, EWF_PATHS), output_dir, config, callbacks)

    assert ok is True
    manifest = manifest_of(output_dir)
    assert manifest["status"] == status
    assert has_reusable_output(extractor, output_dir) is not cancelled
    if cancelled:
        assert "Extraction cancelled: 0 file(s) copied before the cancel" in manifest["notes"]


# ---------------------------------------------------------------------------
# Filesystem Images
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("cancelled, status", [(True, "cancelled"), (False, "ok")])
def test_filesystem_images(extractor_registry, evidence_db, case_context, config, tmp_path, cancelled, status):
    root = tmp_path / "evidence"
    root.mkdir()
    for index in range(3):
        write_file(root, f"img/a{index}.jpg", JPEG)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/img/a{index}.jpg", 0)
    evidence_db.commit()
    callbacks = mock_callbacks()
    if cancelled:
        callbacks.is_cancelled = cancel_after(3)  # after discovery
    extractor = extractor_registry.get("filesystem_images")
    output_dir = tmp_path / "output"

    extractor.run_extraction(
        MountedFS(root),
        output_dir,
        {**config, "db_manager": case_context.manager, "min_size_bytes": 0, "parallel_workers": 1},
        callbacks,
    )

    manifest = manifest_of(output_dir)
    assert manifest["status"] == status
    assert manifest["was_cancelled"] is cancelled
    assert has_reusable_output(extractor, output_dir) is not cancelled
