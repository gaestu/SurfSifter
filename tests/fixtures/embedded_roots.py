"""Helpers for tests that run every Chromium extractor that searches embedded
Chromium roots (issues #109, #100)."""
from __future__ import annotations

import inspect
import json
from functools import lru_cache
from pathlib import Path

from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
)

SHORT_ROOT = "/ProgramData/App/User Data"

# Files of every Chromium artifact, below an embedded root
ROOT_FILES = [
    "Default/History",
    "Default/Cookies",
    "Default/Network/Cookies",
    "Default/Sessions/Session_1",
    "Default/Preferences",
    "Default/Web Data",
    "Default/Login Data",
    "Default/Favicons",
    "Default/Top Sites",
    "Default/Bookmarks",
    "Default/Media History",
    "Default/Network/TransportSecurity",
    "Default/Local Storage/leveldb/CURRENT",
    "Default/Extensions/abcdefghijklmnopabcdefghijklmnop/1.0/manifest.json",
    "Default/Cache/Cache_Data/index",
    "debug.log",
]

# Extractors whose package uses the helper; the source scan must find at
# least these
KNOWN_EMBEDDED_ROOT_EXTRACTORS = {
    "chromium_autofill", "chromium_bookmarks", "cache_simple", "chromium_config",
    "chromium_cookies", "chromium_downloads", "chromium_extensions",
    "chromium_favicons", "chromium_history", "media_history", "chromium_permissions",
    "chromium_sessions", "chromium_site_engagement", "chromium_browser_storage",
    "chromium_sync_data", "chromium_transport_security",
}

# Builds its own patterns from the roots (#109)
EMBEDDED_ARTIFACTS = "chromium_embedded_artifacts"


@lru_cache(maxsize=1)
def embedded_root_extractor_names() -> tuple[str, ...]:
    """Names of the registered extractors whose package uses the helper."""
    from extractors.extractor_registry import ExtractorRegistry

    names = []
    for extractor in ExtractorRegistry().get_all():
        package_dir = Path(inspect.getfile(type(extractor))).parent
        if any(
            "discover_artifacts_with_embedded_roots" in path.read_text(encoding="utf-8")
            for path in package_dir.rglob("*.py")
        ):
            names.append(extractor.metadata.name)
    return tuple(sorted(names))


EXTRACTORS = sorted(set(embedded_root_extractor_names()) | {EMBEDDED_ARTIFACTS})


def add_root(conn, evidence_id: int, root: str, partition_index: int = 1) -> None:
    for rel_path in ROOT_FILES:
        add_to_file_list(conn, evidence_id, f"{root}/{rel_path}", partition_index)


def run_extractor(extractor_registry, name, case_context, conn, tmp_path):
    root = tmp_path / "partition1"
    root.mkdir(exist_ok=True)
    fs = PartitionFS(root, 1, EWF_PATHS)
    output_dir = tmp_path / "output" / name
    output_dir.mkdir(parents=True)
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
    }
    ok = extractor_registry.get(name).run_extraction(fs, output_dir, config, callbacks)
    # Extensions copies the manifest.json of each extension into its folder
    manifests = [output_dir / "manifest.json"]
    if not manifests[0].exists():
        manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    return ok, json.loads(manifests[0].read_text()), callbacks, fs
