"""Chromium Extensions: a manifest that two patterns find is read once.

The search patterns of a browser come in two forms, with and without a
leading ``/``, and both find the same ``manifest.json``. The manifest was
parsed for each: the extension was logged twice, and every warning about it
(an unknown key, a file that does not parse) was recorded twice.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from extractors.browser.chromium.extensions._discovery import discover_extensions
from tests.fixtures.file_list_discovery import EWF_PATHS, PartitionFS, mock_callbacks, write_file
from tests.fixtures.tsk_stand_in import tsk_fs

EXTENSIONS = "Users/alice/AppData/Local/Google/Chrome/User Data/Default/Extensions"
MANIFEST = f"{EXTENSIONS}/aaaabbbbccccddddeeeeffffgggghhhh/1.0_0/manifest.json"
BROKEN = f"{EXTENSIONS}/bbbbccccddddeeeeffffgggghhhhiiii/2.0_0/manifest.json"


class Warnings:
    """Keeps what the discovery reports."""

    def __init__(self) -> None:
        self.unknown_keys: list[tuple[str, str]] = []
        self.parse_errors: list[str] = []

    def add_warning(self, **fields) -> None:
        self.unknown_keys.append((fields["source_file"], fields["item_name"]))

    def add_json_parse_error(self, filename: str, error: str) -> None:
        self.parse_errors.append(filename)


@pytest.fixture(params=["directory", "partition", "tsk"])
def fs(request, tmp_path):
    write_file(tmp_path, MANIFEST, json.dumps({
        "name": "Example", "version": "1.0", "manifest_version": 3, "a_key_nobody_knows": 1,
    }).encode())
    write_file(tmp_path, BROKEN, b"{ not json")
    if request.param == "directory":
        return MountedFS(tmp_path)
    if request.param == "partition":
        return PartitionFS(tmp_path, 2, EWF_PATHS)
    return tsk_fs(tmp_path)


def test_an_extension_is_found_logged_and_checked_once(fs):
    callbacks = mock_callbacks()
    warnings = Warnings()

    extensions = discover_extensions(fs, ["chrome"], callbacks, warning_collector=warnings)

    assert [e["source_path"] for e in extensions] == [MANIFEST]
    assert warnings.unknown_keys == [(MANIFEST, "a_key_nobody_knows")]
    assert warnings.parse_errors == [BROKEN]
    found_lines = [
        call.args[0] for call in callbacks.on_log.call_args_list
        if call.args[0].startswith("Found chrome extension")
    ]
    assert found_lines == ["Found chrome extension: Example"]


def test_a_manifest_below_an_embedded_root_and_a_browser_is_kept_for_both(tmp_path):
    # The same file is one extension of each of the two: only the repeat
    # within one browser is left out
    write_file(tmp_path, MANIFEST, json.dumps({"name": "Example", "version": "1.0"}).encode())
    root = str(Path(EXTENSIONS).parent.parent)

    extensions = discover_extensions(
        MountedFS(tmp_path), ["chrome"], mock_callbacks(), embedded_roots=[f"/{root}"],
    )

    assert sorted((e["browser"], e["source_path"]) for e in extensions) == [
        ("chrome", MANIFEST), ("chromium_embedded", MANIFEST),
    ]
