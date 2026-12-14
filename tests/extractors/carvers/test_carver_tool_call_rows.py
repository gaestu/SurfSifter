"""The tool calls of bulk_extractor, SwiftBeaver and Browser Carver have
process_log rows (issue #126).

Each extraction writes one row for its program call before the program
starts: task = the tool, the exact command, the run id,
``<extractor>:<tool>``, the run folder, exit code, stderr, status, and the
path and version of the program in ``warnings_json``. bulk_extractor and
SwiftBeaver keep the record of the call in ``extraction_info.json``; the
image manifest made at ingestion takes ``tool`` and ``process`` from it
(no hard-coded values). Browser Carver names the call in manifest.json,
which is now also written when the run config holds the database
connection.

The programs are shell scripts; no real tool runs.
"""
from __future__ import annotations

import json
import shlex
import sqlite3
import stat
import sys
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from core.manifest import validate_image_carving_manifest
from core.tool_discovery import ToolInfo
from extractors._shared.tool_calls import STDERR_LIMIT

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the programs are shell scripts")

RUN_ID = "20261211T120000_0a1b2c3d"
OLD_RUN_ID = "20261201T090000_0a1b2c3e"

# bulk_extractor: makes the folder given with -o, writes url.txt, a line on
# stdout and one on stderr; exit code and stderr size from files beside it
FAKE_BULK_EXTRACTOR = """#!/bin/sh
dir="$(dirname "$0")"
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift ;;
  esac
  shift
done
if [ -f "$dir/big_stderr" ]; then head -c 300000 /dev/zero | tr '\\0' 'x' >&2; fi
echo "bulk_extractor warning: no jpeg scanner" >&2
mkdir -p "$out"
printf '0\\thttps://example.com/\\n' > "$out/url.txt"
echo "Offset 0MB (100.00%) Done"
if [ -f "$dir/exit" ]; then exit "$(cat "$dir/exit")"; fi
exit 0
"""

FAKE_SWIFTBEAVER = """#!/bin/sh
dir="$(dirname "$0")"
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    --output) out="$2"; shift ;;
  esac
  shift
done
mkdir -p "$out/20261211_120000/metadata" "$out/20261211_120000/carved"
echo "swiftbeaver: 0 images" >&2
echo '{"message": "done", "level": "info"}'
if [ -f "$dir/exit" ]; then exit "$(cat "$dir/exit")"; fi
exit 0
"""

FAKE_FOREMOST = """#!/bin/sh
dir="$(dirname "$0")"
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift ;;
  esac
  shift
done
if [ -f "$dir/write_file" ]; then mkdir -p "$out/sqlite"; printf 'x' > "$out/sqlite/00000001.sqlite"; fi
if [ -f "$dir/sleep" ]; then sleep "$(cat "$dir/sleep")"; fi
echo "foremost: no files carved" >&2
if [ -f "$dir/exit" ]; then exit "$(cat "$dir/exit")"; fi
exit 0
"""


def _program(folder: Path, name: str, script: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text(script)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def _callbacks(cancelled: bool = False) -> MagicMock:
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = cancelled
    return callbacks


def _rows(conn, task: str) -> list[dict]:
    conn.row_factory = sqlite3.Row
    return [
        dict(row) for row in conn.execute(
            "SELECT * FROM process_log WHERE task = ? ORDER BY id", (task,)
        )
    ]


def _config(case_context, evidence_db, **more) -> dict:
    return {
        "evidence_conn": evidence_db,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "run_id": RUN_ID,
        **more,
    }


# -- bulk_extractor ----------------------------------------------------------

@pytest.fixture
def bulk(monkeypatch, tmp_path):
    from extractors.carvers.bulk_extractor import extractor as module

    program = _program(tmp_path / "tools", "bulk_extractor", FAKE_BULK_EXTRACTOR)
    monkeypatch.setattr(module, "discover_tools", lambda **kwargs: {
        "bulk_extractor": ToolInfo(name="bulk_extractor", path=program, version="bulk_extractor 2.1.1"),
    })
    image = tmp_path / "image.E01"
    image.write_bytes(b"")
    return module.BulkExtractorExtractor(), program, image


def test_bulk_extractor_call_has_a_row_and_its_record_in_extraction_info(
    bulk, case_context, evidence_db, tmp_path
):
    extractor, program, image = bulk
    output_dir = tmp_path / "case" / "bulk_extractor"

    ok = extractor.run_extraction(image, output_dir, _config(case_context, evidence_db), _callbacks())

    assert ok is True
    (row,) = _rows(evidence_db, "bulk_extractor")
    command = shlex.split(row["command"])
    assert command[0] == str(program) and command[-1] == str(image)
    assert row["run_id"] == RUN_ID
    assert row["extractor_name"] == "bulk_extractor:bulk_extractor"
    assert row["extractor_version"] == extractor.metadata.version
    assert row["log_file_path"] == str(output_dir)
    assert (row["exit_code"], row["status"]) == (0, "success")
    assert row["stderr"] == "bulk_extractor warning: no jpeg scanner\n"
    details = json.loads(row["warnings_json"])
    assert (details["path"], details["version"]) == (str(program), "bulk_extractor 2.1.1")
    assert details["arguments"] == command

    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert info["run_id"] == RUN_ID
    assert info["tool_call"]["process_log_id"] == row["id"]
    assert info["tool_call"]["exit_code"] == 0
    assert info["tool_call"]["arguments"] == command


def test_bulk_extractor_image_manifest_takes_tool_and_process_from_the_record(
    bulk, case_context, evidence_db, tmp_path
):
    extractor, program, image = bulk
    output_dir = tmp_path / "case" / "bulk_extractor"
    extractor.run_extraction(image, output_dir, _config(case_context, evidence_db), _callbacks())
    tool_call = json.loads((output_dir / "extraction_info.json").read_text())["tool_call"]

    manifest = extractor._build_image_manifest(RUN_ID, output_dir, [], 0, 0, 0, tool_call=tool_call)

    validate_image_carving_manifest(manifest)
    assert manifest["tool"] == {
        "name": "bulk_extractor",
        "version": "bulk_extractor 2.1.1",
        "path": str(program),
        "arguments": tool_call["arguments"],
    }
    assert manifest["process"] == {
        "command": tool_call["arguments"],
        "returncode": 0,
        "stderr": "bulk_extractor warning: no jpeg scanner\n",
    }
    assert manifest["tool_calls"] == [tool_call]
    assert manifest["notes"] == []


def test_bulk_extractor_image_manifest_of_old_output_says_the_call_is_not_recorded(bulk, tmp_path):
    extractor, _program_path, _image = bulk

    manifest = extractor._build_image_manifest(RUN_ID, tmp_path, [], 0, 0, 0, tool_call=None)

    validate_image_carving_manifest(manifest)
    assert "process" not in manifest
    assert manifest["tool"] == {"name": "bulk_extractor", "version": None, "path": None, "arguments": None}
    assert len(manifest["notes"]) == 1 and "not recorded" in manifest["notes"][0]


def test_bulk_extractor_failure_has_its_exit_code_and_stderr_in_the_row(
    bulk, case_context, evidence_db, tmp_path
):
    extractor, program, image = bulk
    (program.parent / "exit").write_text("3\n")

    ok = extractor.run_extraction(
        image, tmp_path / "out", _config(case_context, evidence_db), _callbacks()
    )

    assert ok is False
    (row,) = _rows(evidence_db, "bulk_extractor")
    assert (row["exit_code"], row["status"]) == (3, "error")
    assert "no jpeg scanner" in row["stderr"]


def test_bulk_extractor_failure_writes_the_record_of_the_call(bulk, case_context, evidence_db, tmp_path):
    extractor, program, image = bulk
    (program.parent / "exit").write_text("3\n")
    output_dir = tmp_path / "out"

    extractor.run_extraction(image, output_dir, _config(case_context, evidence_db), _callbacks())

    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert (info["tool_call"]["exit_code"], info["tool_call"]["status"]) == (3, "error")


def test_bulk_extractor_that_cannot_be_started_has_a_row(bulk, case_context, evidence_db, tmp_path):
    extractor, program, image = bulk
    program.chmod(0o644)

    ok = extractor.run_extraction(image, tmp_path / "out", _config(case_context, evidence_db), _callbacks())

    assert ok is False
    (row,) = _rows(evidence_db, "bulk_extractor")
    assert (row["exit_code"], row["status"]) == (None, "error")
    assert row["stderr"].startswith("PermissionError")
    assert row["finished_at_utc"] is not None


def test_bulk_extractor_cancel_finishes_the_row_as_cancelled(bulk, case_context, evidence_db, tmp_path):
    extractor, _program_path, image = bulk

    ok = extractor.run_extraction(
        image, tmp_path / "out", _config(case_context, evidence_db), _callbacks(cancelled=True)
    )

    assert ok is False
    (row,) = _rows(evidence_db, "bulk_extractor")
    assert row["status"] == "cancelled"
    assert row["finished_at_utc"] is not None
    assert json.loads(row["warnings_json"])["stopped"] == "terminated after Cancel"


def test_bulk_extractor_much_stderr_does_not_stop_the_run(bulk, case_context, evidence_db, tmp_path):
    """stderr is read beside stdout: 300 KB on stderr do not fill the pipe."""
    extractor, program, image = bulk
    (program.parent / "big_stderr").write_text("")
    outcome = {}

    def run():
        outcome["ok"] = extractor.run_extraction(
            image, tmp_path / "out", {"run_id": RUN_ID}, _callbacks()
        )

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout=60)

    assert not thread.is_alive(), "bulk_extractor blocked on a full stderr pipe"
    assert outcome["ok"] is True
    info = json.loads((tmp_path / "out" / "extraction_info.json").read_text())
    # The record holds stderr up to the limit, and says how long it was
    assert len(info["tool_call"]["stderr"]) == STDERR_LIMIT
    assert info["tool_call"]["stderr_characters"] > 300_000


# -- SwiftBeaver -------------------------------------------------------------

@pytest.fixture
def swift(monkeypatch, tmp_path):
    from extractors.carvers.swiftbeaver import extractor as module

    program = _program(tmp_path / "tools", "swiftbeaver", FAKE_SWIFTBEAVER)
    monkeypatch.setattr(module, "discover_tools", lambda **kwargs: {
        "swiftbeaver": ToolInfo(name="swiftbeaver", path=program, version="swiftbeaver 0.4.0"),
    })
    image = tmp_path / "image.E01"
    image.write_bytes(b"")
    return module.SwiftbeaverExtractor(), program, image


def test_swiftbeaver_call_has_a_row_at_the_extraction(swift, case_context, evidence_db, tmp_path):
    extractor, program, image = swift
    output_dir = tmp_path / "case" / "swiftbeaver"

    ok = extractor.run_extraction(image, output_dir, _config(case_context, evidence_db), _callbacks())

    assert ok is True
    (row,) = _rows(evidence_db, "swiftbeaver")
    assert shlex.split(row["command"])[0] == str(program)
    assert row["extractor_name"] == "swiftbeaver:swiftbeaver"
    assert (row["run_id"], row["exit_code"], row["status"]) == (RUN_ID, 0, "success")
    assert row["stderr"] == "swiftbeaver: 0 images\n"
    assert json.loads(row["warnings_json"])["version"] == "swiftbeaver 0.4.0"
    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert info["tool_call"]["process_log_id"] == row["id"]


def test_swiftbeaver_failure_has_a_row(swift, case_context, evidence_db, tmp_path):
    extractor, program, image = swift
    (program.parent / "exit").write_text("2\n")

    ok = extractor.run_extraction(image, tmp_path / "out", _config(case_context, evidence_db), _callbacks())

    assert ok is False
    (row,) = _rows(evidence_db, "swiftbeaver")
    assert (row["exit_code"], row["status"]) == (2, "error")


def test_swiftbeaver_cancel_finishes_the_row_as_cancelled(swift, case_context, evidence_db, tmp_path):
    extractor, _program_path, image = swift
    output_dir = tmp_path / "out"

    ok = extractor.run_extraction(
        image, output_dir, _config(case_context, evidence_db), _callbacks(cancelled=True)
    )

    assert ok is False
    (row,) = _rows(evidence_db, "swiftbeaver")
    assert row["status"] == "cancelled"
    assert json.loads(row["warnings_json"])["stopped"] == "terminated after Cancel"
    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert info["tool_call"]["status"] == "cancelled"


def test_swiftbeaver_that_cannot_be_started_has_a_row(swift, case_context, evidence_db, tmp_path):
    extractor, program, image = swift
    program.chmod(0o644)

    ok = extractor.run_extraction(image, tmp_path / "out", _config(case_context, evidence_db), _callbacks())

    assert ok is False
    (row,) = _rows(evidence_db, "swiftbeaver")
    assert (row["exit_code"], row["status"]) == (None, "error")
    assert row["stderr"].startswith("PermissionError")


def test_swiftbeaver_record_belongs_to_the_run_folder_its_call_made(swift, case_context, evidence_db, tmp_path):
    """The record of a call is kept for the run folder it made; the run id
    of a folder made by an earlier version stays with that folder."""
    extractor, _program_path, image = swift
    output_dir = tmp_path / "case" / "swiftbeaver"
    old_run = output_dir / "20261201_090000"
    (old_run / "metadata").mkdir(parents=True)
    (output_dir / "extraction_info.json").write_text(json.dumps({
        "command": ["/usr/bin/swiftbeaver"], "exit_code": 0, "run_id": OLD_RUN_ID,
    }))

    extractor.run_extraction(
        image, output_dir, _config(case_context, evidence_db, output_reuse_policy="overwrite"), _callbacks()
    )

    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert info["run_dir"] == "20261211_120000"
    (row,) = _rows(evidence_db, "swiftbeaver")
    assert info["runs"]["20261211_120000"]["tool_call"]["process_log_id"] == row["id"]
    assert info["runs"]["20261201_090000"] == {
        "run_id": OLD_RUN_ID, "command": ["/usr/bin/swiftbeaver"], "exit_code": 0,
    }
    assert extractor._extraction_tool_call(output_dir / "20261211_120000")["process_log_id"] == row["id"]
    assert extractor._extraction_tool_call(old_run) is None
    assert extractor._read_extraction_run_id(output_dir) == RUN_ID


def test_swiftbeaver_call_that_makes_no_run_folder_leaves_the_record_of_the_earlier_one(
    swift, case_context, evidence_db, tmp_path
):
    """A later call that fails before SwiftBeaver makes a folder does not
    give its run id to the output of the earlier call."""
    extractor, program, image = swift
    output_dir = tmp_path / "case" / "swiftbeaver"
    extractor.run_extraction(image, output_dir, _config(case_context, evidence_db), _callbacks())
    (first,) = _rows(evidence_db, "swiftbeaver")
    program.chmod(0o644)

    extractor.run_extraction(
        image, output_dir,
        _config(case_context, evidence_db, run_id=OLD_RUN_ID, output_reuse_policy="overwrite"),
        _callbacks(),
    )

    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert (info["run_dir"], info["tool_call"]["status"]) == (None, "error")
    assert extractor._read_extraction_run_id(output_dir) == RUN_ID
    assert extractor.output_run_id(output_dir) == RUN_ID
    run_dir = output_dir / "20261211_120000"
    assert extractor._extraction_tool_call(run_dir)["process_log_id"] == first["id"]


def test_swiftbeaver_failed_call_has_its_record_but_names_no_run_folder_it_did_not_make(
    swift, case_context, evidence_db, tmp_path
):
    extractor, program, image = swift
    program.chmod(0o644)
    output_dir = tmp_path / "case" / "swiftbeaver"
    old_run = output_dir / "20261201_090000"
    (old_run / "metadata").mkdir(parents=True)

    extractor.run_extraction(
        image, output_dir, _config(case_context, evidence_db, output_reuse_policy="overwrite"), _callbacks()
    )

    info = json.loads((output_dir / "extraction_info.json").read_text())
    assert info["run_dir"] is None
    assert info["tool_call"]["status"] == "error"
    assert info["runs"] == {}
    assert extractor._extraction_tool_call(old_run) is None
    assert extractor._read_extraction_run_id(output_dir) is None


def _ingest(extractor, output_dir, evidence_db, case_context):
    extractor.run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label, "run_id": RUN_ID}, _callbacks(),
    )


def test_swiftbeaver_ingestion_does_not_record_the_call_again(swift, case_context, evidence_db, tmp_path):
    extractor, _program_path, image = swift
    output_dir = tmp_path / "case" / "swiftbeaver"
    extractor.run_extraction(image, output_dir, _config(case_context, evidence_db), _callbacks())

    _ingest(extractor, output_dir, evidence_db, case_context)
    _ingest(extractor, output_dir, evidence_db, case_context)

    names = [row["extractor_name"] for row in _rows(evidence_db, "swiftbeaver")]
    assert names.count("swiftbeaver:swiftbeaver") == 1
    assert "swiftbeaver:tool" not in names


def test_swiftbeaver_output_of_an_earlier_version_gets_the_row_of_its_call_at_ingestion(
    swift, case_context, evidence_db, tmp_path
):
    extractor, _program_path, _image = swift
    output_dir = tmp_path / "case" / "swiftbeaver"
    (output_dir / "20261201_090000" / "metadata").mkdir(parents=True)
    (output_dir / "extraction_info.json").write_text(json.dumps({
        "command": ["/usr/bin/swiftbeaver", "--input", "/e.E01"],
        "exit_code": 0,
        "run_id": RUN_ID,
    }))

    _ingest(extractor, output_dir, evidence_db, case_context)

    (row,) = [r for r in _rows(evidence_db, "swiftbeaver") if r["extractor_name"] == "swiftbeaver:tool"]
    assert row["command"] == "/usr/bin/swiftbeaver --input /e.E01"
    assert extractor._extraction_tool_call(output_dir / "20261201_090000") is None


def test_swiftbeaver_output_of_an_earlier_version_keeps_its_call_after_a_call_without_folder(
    swift, case_context, evidence_db, tmp_path
):
    extractor, program, image = swift
    output_dir = tmp_path / "case" / "swiftbeaver"
    (output_dir / "20261201_090000" / "metadata").mkdir(parents=True)
    (output_dir / "extraction_info.json").write_text(json.dumps({
        "command": ["/usr/bin/swiftbeaver", "--input", "/e.E01"], "exit_code": 0, "run_id": OLD_RUN_ID,
    }))
    program.chmod(0o644)
    extractor.run_extraction(
        image, output_dir, _config(case_context, evidence_db, output_reuse_policy="overwrite"), _callbacks()
    )

    _ingest(extractor, output_dir, evidence_db, case_context)

    (row,) = [r for r in _rows(evidence_db, "swiftbeaver") if r["extractor_name"] == "swiftbeaver:tool"]
    assert row["command"] == "/usr/bin/swiftbeaver --input /e.E01"
    assert row["run_id"] == OLD_RUN_ID


def test_swiftbeaver_image_manifest_takes_tool_and_process_from_the_record(swift, tmp_path):
    extractor, _program_path, _image = swift
    run_dir = tmp_path / "out" / "20261211_120000"
    run_dir.mkdir(parents=True)
    tool_call = {
        "tool": "swiftbeaver", "path": "/opt/swiftbeaver", "version": "swiftbeaver 0.4.0",
        "arguments": ["/opt/swiftbeaver", "--input", "/e.E01"], "command": "/opt/swiftbeaver --input /e.E01",
        "exit_code": 0, "status": "success", "stderr": None, "process_log_id": 7,
    }

    manifest = extractor._build_image_manifest(RUN_ID, run_dir, [], 0, 0, 0, tool_call=tool_call)
    old = extractor._build_image_manifest(RUN_ID, run_dir, [], 0, 0, 0)

    validate_image_carving_manifest(manifest)
    validate_image_carving_manifest(old)
    assert manifest["tool"]["version"] == "swiftbeaver 0.4.0"
    assert manifest["process"] == {"command": tool_call["arguments"], "returncode": 0, "stderr": ""}
    assert manifest["tool_calls"] == [tool_call]
    assert "process" not in old and old["tool"]["path"] is None and old["notes"]


# -- Browser Carver ----------------------------------------------------------

def test_browser_carver_records_its_tool_call_and_writes_its_manifest(
    monkeypatch, case_context, evidence_db, tmp_path
):
    from extractors.carvers.browser_carver import extractor as module

    program = _program(tmp_path / "tools", "foremost", FAKE_FOREMOST)
    monkeypatch.setattr(module, "discover_tools", lambda **kwargs: {
        "foremost": ToolInfo(name="foremost", path=program, version="foremost 1.5.7"),
    })
    image = tmp_path / "image.dd"
    image.write_bytes(b"\0" * 512)
    evidence_fs = MagicMock(source_path=image)
    output_dir = tmp_path / "case" / "browser_carver"
    extractor = module.BrowserCarverExtractor()
    # The config of a run in the application holds the database connection
    # and the database manager: the manifest was never written with them
    config = _config(case_context, evidence_db, db_manager=case_context.manager, raw_url_scan=False)

    ok = extractor.run_extraction(evidence_fs, output_dir, config, _callbacks())

    assert ok is True
    (row,) = _rows(evidence_db, "foremost")
    assert shlex.split(row["command"])[:3] == [str(program), "-i", str(image)]
    assert row["extractor_name"] == "browser_carver:foremost"
    assert (row["run_id"], row["exit_code"], row["status"]) == (RUN_ID, 0, "success")
    assert row["stderr"] == "foremost: no files carved\n"
    assert json.loads(row["warnings_json"])["version"] == "foremost 1.5.7"

    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert [call["process_log_id"] for call in manifest["tool_calls"]] == [row["id"]]
    assert "evidence_conn" not in manifest["config"]
    assert "db_manager" not in manifest["config"]
    assert manifest["config"]["raw_url_scan"] is False
    assert manifest["config"]["run_id"] == RUN_ID


# Browser Carver: the call itself (_run_carving_tool)

@pytest.fixture
def browser_carver(monkeypatch, tmp_path):
    from extractors.carvers.browser_carver import extractor as module

    program = _program(tmp_path / "tools", "foremost", FAKE_FOREMOST)
    monkeypatch.setattr(module, "discover_tools", lambda **kwargs: {
        "foremost": ToolInfo(name="foremost", path=program, version="foremost 1.5.7"),
    })
    image = tmp_path / "image.dd"
    image.write_bytes(b"\0" * 512)
    return module.BrowserCarverExtractor(), program, image


def _carve_browser(extractor, image, output_dir, conn, callbacks, max_files=50000):
    from extractors._shared.tool_calls import ToolCallLog

    output_dir.mkdir(parents=True, exist_ok=True)
    log = ToolCallLog(
        lambda: (conn, False), evidence_id=1, run_id=RUN_ID, extractor_name="browser_carver",
        extractor_version="1", run_dir=output_dir,
    )
    outcome = extractor._run_carving_tool(
        "foremost", image, output_dir, {}, callbacks,
        max_size_mb=10000, max_files=max_files, tool_calls=log,
    )
    return outcome, log


def test_browser_carver_failed_tool_has_its_exit_code_in_the_row(browser_carver, evidence_db, tmp_path):
    extractor, program, image = browser_carver
    (program.parent / "exit").write_text("1\n")

    (success, _files, _notes), _log = _carve_browser(extractor, image, tmp_path / "out", evidence_db, _callbacks())

    assert success is False
    (row,) = _rows(evidence_db, "foremost")
    assert (row["exit_code"], row["status"]) == (1, "error")
    assert row["stderr"] == "foremost: no files carved\n"


def test_browser_carver_cancel_finishes_the_row_as_cancelled(browser_carver, evidence_db, tmp_path):
    extractor, program, image = browser_carver
    (program.parent / "sleep").write_text("30\n")

    _outcome, _log = _carve_browser(
        extractor, image, tmp_path / "out", evidence_db, _callbacks(cancelled=True)
    )

    (row,) = _rows(evidence_db, "foremost")
    assert row["status"] == "cancelled"
    assert json.loads(row["warnings_json"])["stopped"] == "terminated after Cancel"


def test_browser_carver_tool_stopped_by_a_limit_has_a_partial_row(browser_carver, evidence_db, tmp_path):
    extractor, program, image = browser_carver
    (program.parent / "write_file").write_text("")
    (program.parent / "sleep").write_text("30\n")

    (success, _files, notes), _log = _carve_browser(
        extractor, image, tmp_path / "out", evidence_db, _callbacks(), max_files=0
    )

    assert success is False
    (row,) = _rows(evidence_db, "foremost")
    assert row["status"] == "partial"
    assert json.loads(row["warnings_json"])["stopped"].startswith("terminated: File count (1) exceeded")
    assert any(note.startswith("Carving terminated:") for note in notes)


def test_browser_carver_tool_that_cannot_be_started_has_a_row(browser_carver, evidence_db, tmp_path):
    extractor, program, image = browser_carver
    program.chmod(0o644)

    (success, _files, _notes), _log = _carve_browser(extractor, image, tmp_path / "out", evidence_db, _callbacks())

    assert success is False
    (row,) = _rows(evidence_db, "foremost")
    assert (row["exit_code"], row["status"]) == (None, "error")
    assert row["stderr"].startswith("PermissionError")


def test_browser_carver_error_while_the_tool_runs_stops_it(browser_carver, evidence_db, tmp_path, monkeypatch):
    extractor, program, image = browser_carver
    (program.parent / "sleep").write_text("30\n")

    def broken_check(*args, **kwargs):
        raise OSError("output folder gone")

    monkeypatch.setattr(extractor, "_check_carve_limits", broken_check)

    (success, _files, _notes), _log = _carve_browser(extractor, image, tmp_path / "out", evidence_db, _callbacks())

    assert success is False
    (row,) = _rows(evidence_db, "foremost")
    assert row["status"] == "error"
    assert row["exit_code"] is not None  # the program was ended, not left running
    assert json.loads(row["warnings_json"])["stopped"] == (
        "terminated after an error (OSError: output folder gone)"
    )
