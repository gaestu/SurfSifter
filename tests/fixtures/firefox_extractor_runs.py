"""Run the Firefox profile extractors on a file list of profile files.

Shared by the tests of the Tor Browser paths (#98) and of the profile roots
(#136), and usable for the Chromium extractors too: each extractor is run on one partition (a directory) whose file list
holds the given files, and the files it found are read from its manifest.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import List, Optional, Sequence, Tuple

from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

# Extractor -> a file of a profile that it copies. Firefox Cache searches for
# ``cache2`` folders, not for files of a profile; Tor State copies the files of
# the Tor data folder beside the profile folder, not profile files (its
# folders come from the Tor Browser profile roots, see tor_state/_patterns.py
# and test_tor_state_data_folders.py).
EXTRACTOR_FILES = {
    "firefox_autofill": "formhistory.sqlite",
    "firefox_bookmarks": "places.sqlite",
    "firefox_browser_storage": "webappsstore.sqlite",
    "firefox_config": "prefs.js",
    "firefox_cookies": "cookies.sqlite",
    "firefox_downloads": "places.sqlite",
    "firefox_extensions": "extensions.json",
    "firefox_favicons": "favicons.sqlite",
    "firefox_history": "places.sqlite",
    "firefox_permissions": "permissions.sqlite",
    "firefox_profiles": "compatibility.ini",
    "firefox_sessions": "sessionstore.jsonlz4",
    "firefox_sync_data": "signedInUser.json",
    "firefox_transport_security": "SiteSecurityServiceState.txt",
}


def run_extractor(
    name: str,
    extractor_registry,
    case_context,
    evidence_db,
    tmp_path: Path,
    monkeypatch,
    paths: Sequence[str],
    extra_config: Optional[dict] = None,
    leading_slash: bool = True,
) -> dict:
    """Run one extractor on partition 1 holding ``paths`` (relative, listed
    with a leading ``/``, or without one if ``leading_slash`` is False) and
    return its manifest.

    A run searches every browser of the family (#162); the config holds the
    run context only. ``extra_config`` is added to it: only a test that
    proves that a key is ignored passes one."""
    root = tmp_path / "partition1"
    root.mkdir()
    patch_open_ewf_partition(monkeypatch, {1: root})
    for path in paths:
        write_file(root, path, b"x" * 64)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}" if leading_slash else path, 1)
    output_dir = tmp_path / "output"
    config = {
        **(extra_config or {}),
        "evidence_conn": evidence_db,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
    }
    extractor_registry.get(name).run_extraction(
        PartitionFS(root, 1, EWF_PATHS), output_dir, config, mock_callbacks()
    )
    return json.loads((output_dir / "manifest.json").read_text())


def found_profiles(manifest: dict) -> List[Tuple[str, str, str]]:
    """(browser, profile, profile folder) of every file in a manifest."""
    entries = manifest.get("files") or manifest.get("storage_locations") or []
    return sorted(
        (entry["browser"], entry["profile"], str(Path(entry["logical_path"]).parent).lstrip("/"))
        for entry in entries
    )
