"""Foremost and Scalpel write the paths of their manifest relative to the output folder (#174).

Both run an external tool, so ``tests/extractors/test_manifest_paths_relative.py``
does not run them. Here ``create_manifest`` (which both use) runs on carved
files made by the test. The command line of the tool (``tool.arguments``,
``process.command``) is the record of the call as it was made and stays as
it is.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from extractors._shared.carving.common import create_manifest
from extractors._shared.carving.ingestion import carved_dir_of, carving_stored_paths

COMMAND_KEYS = {"tool", "process"}


def _strings(node):
    if isinstance(node, dict):
        for value in node.values():
            yield from _strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from _strings(value)
    elif isinstance(node, str):
        yield node


def _manifest(output_dir: Path) -> dict:
    carved = output_dir / "carved" / "jpg" / "00000001.jpg"
    carved.parent.mkdir(parents=True)
    carved.write_bytes(b"\xff\xd8\xff\xe0 jpeg")
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return create_manifest(
        extractor_name="foremost_carver", tool_name="foremost", tool_version="1.5.7",
        tool_path=Path("/usr/bin/foremost"),
        command=["foremost", "-o", str(output_dir / "carved"), "/e01"],
        run_id="r1", start_time=now, end_time=now,
        input_info={"source": "/e01", "source_type": "ewf", "evidence_id": 1, "context": {}},
        output_dir=output_dir, file_types={}, carved_files=[carved],
        returncode=0, stdout="", stderr="",
    )


def test_the_manifest_names_its_files_relative_to_the_output_folder(tmp_path):
    output_dir = tmp_path / "case" / "evidences" / "e1" / "foremost_carver"
    manifest = _manifest(output_dir)

    assert manifest["output"] == {"root": ".", "carved_dir": "carved", "manifest_path": "manifest.json"}
    assert [entry["rel_path"] for entry in manifest["carved_files"]] == ["carved/jpg/00000001.jpg"]
    rest = {key: value for key, value in manifest.items() if key not in COMMAND_KEYS}
    assert [value for value in _strings(rest) if str(output_dir) in value] == []


def test_the_ingestion_finds_the_carved_folder_after_a_move(tmp_path):
    output_dir = tmp_path / "case" / "evidences" / "e1" / "foremost_carver"
    manifest = _manifest(output_dir)
    moved = tmp_path / "moved" / "evidences" / "e1" / "foremost_carver"

    assert carved_dir_of(manifest, moved) == moved / "carved"
    # The absolute form of a manifest written before #174
    old = dict(manifest, output={"root": str(output_dir), "carved_dir": str(output_dir / "carved")})
    assert carved_dir_of(old, moved) == moved / "carved"
    assert carving_stored_paths(manifest) == ["carved", "carved/jpg/00000001.jpg"]
