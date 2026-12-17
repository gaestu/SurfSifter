"""Cancel ends bulk_extractor and SwiftBeaver while they write nothing (issue #190).

The programs are shell scripts that write part of an output and then run
silently until they are ended (``exec sleep``, so that the process that is
ended is the one that runs). A cancel ends them within seconds, the
extractor waits for the program, and bulk_extractor writes a
``manifest.json`` that says ``cancelled``, so that its incomplete output is
neither reused nor ingested.
"""
from __future__ import annotations

import json
import stat
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from core.tool_discovery import ToolInfo
from extractors._shared import tool_calls
from extractors._shared.output_reuse import has_reusable_output, unusable_run_status

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the programs are shell scripts")

RUN_ID = "20261217T120000_0a1b2c3d"

SILENT_BULK_EXTRACTOR = """#!/bin/sh
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift ;;
  esac
  shift
done
mkdir -p "$out"
printf '0\\thttps://half.example/\\n' > "$out/url.txt"
exec sleep 60
"""

SILENT_SWIFTBEAVER = """#!/bin/sh
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    --output) out="$2"; shift ;;
  esac
  shift
done
mkdir -p "$out/20261217_120000/metadata" "$out/20261217_120000/carved"
exec sleep 60
"""


def _program(folder: Path, name: str, script: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text(script)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def _callbacks_cancelled_after(seconds: float) -> MagicMock:
    deadline = time.monotonic() + seconds
    callbacks = MagicMock()
    callbacks.is_cancelled.side_effect = lambda: time.monotonic() >= deadline
    return callbacks


def _config(case_context, evidence_db) -> dict:
    return {
        "evidence_conn": evidence_db,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "run_id": RUN_ID,
    }


@pytest.fixture
def started(monkeypatch) -> list:
    """The processes the extractors start through ``run_streamed``."""
    processes: list = []
    real_popen = subprocess.Popen

    class RecordingPopen(real_popen):  # type: ignore[misc, valid-type]
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            processes.append(self)

    monkeypatch.setattr(tool_calls.subprocess, "Popen", RecordingPopen)
    yield processes
    for process in processes:
        if process.poll() is None:
            process.kill()
            process.wait()


def _tool(monkeypatch, module, tmp_path: Path, name: str, script: str) -> Path:
    program = _program(tmp_path / "tools", name, script)
    monkeypatch.setattr(module, "discover_tools", lambda **kwargs: {
        name: ToolInfo(name=name, path=program, version=f"{name} 1.0"),
    })
    image = tmp_path / "image.E01"
    image.write_bytes(b"")
    return image


def test_bulk_extractor_is_ended_waited_for_and_its_manifest_says_cancelled(
    monkeypatch, tmp_path, case_context, evidence_db, started
):
    from extractors.carvers.bulk_extractor import extractor as module

    image = _tool(monkeypatch, module, tmp_path, "bulk_extractor", SILENT_BULK_EXTRACTOR)
    extractor = module.BulkExtractorExtractor()
    output_dir = tmp_path / "case" / "bulk_extractor"
    begin = time.monotonic()

    ok = extractor.run_extraction(
        image, output_dir, _config(case_context, evidence_db), _callbacks_cancelled_after(0.5)
    )

    assert ok is False
    assert time.monotonic() - begin < 10
    # The program has ended when the extractor returns
    (process,) = started
    assert process.poll() is not None

    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert (manifest["extractor"], manifest["run_id"], manifest["status"]) == (
        "bulk_extractor", RUN_ID, "cancelled",
    )
    assert manifest["notes"] == ["bulk_extractor was ended after Cancel; its output files are incomplete"]
    # The record of the call is in extraction_info.json
    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert (info["run_id"], info["tool_call"]["status"]) == (RUN_ID, "cancelled")
    # The half-written url.txt is neither reused nor ingested
    assert (output_dir / "url.txt").exists()
    assert unusable_run_status(output_dir) == "cancelled"
    assert has_reusable_output(extractor, output_dir) is False


def test_swiftbeaver_is_ended_and_waited_for(monkeypatch, tmp_path, case_context, evidence_db, started):
    from extractors.carvers.swiftbeaver import extractor as module

    image = _tool(monkeypatch, module, tmp_path, "swiftbeaver", SILENT_SWIFTBEAVER)
    extractor = module.SwiftbeaverExtractor()
    output_dir = tmp_path / "case" / "swiftbeaver"
    begin = time.monotonic()

    ok = extractor.run_extraction(
        image, output_dir, _config(case_context, evidence_db), _callbacks_cancelled_after(0.5)
    )

    assert ok is False
    assert time.monotonic() - begin < 10
    (process,) = started
    assert process.poll() is not None
    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert info["tool_call"]["status"] == "cancelled"
