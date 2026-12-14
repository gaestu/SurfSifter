"""The program calls of a Foremost or Scalpel run have process_log rows (issue #126).

The carving worker mounts an E01 with ewfmount, runs the carver on the raw
image and unmounts with fusermount. Each of the three calls gets a row
(``<extractor>:ewfmount``, ``:foremost`` or ``:scalpel``, ``:fusermount``)
with command, exit code, stderr, status, path and version; the manifest
names every call with the id of its row. From the list of #169: a failed
unmount is logged and recorded, nothing is unmounted when the mount failed,
ewfmount has a timeout, and an error of the carving code while the image is
mounted is passed on (after the unmount), not taken for a failed mount.

The programs are shell scripts; no image is mounted.
"""
from __future__ import annotations

import errno
import json
import shlex
import sqlite3
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from core.manifest import validate_image_carving_manifest
from core.tool_discovery import ToolInfo
from extractors._shared.carving import worker
from extractors._shared.tool_calls import ToolCallLog

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the programs are shell scripts")

RUN_ID = "20261211T120000_0a1b2c3d"

# ewfmount <image> <mount dir>: "mounts" by writing ewf1 into the folder
FAKE_EWFMOUNT = """#!/bin/sh
dir="$(dirname "$0")"
if [ "$1" = "-V" ]; then echo "ewfmount 20140816"; exit 0; fi
if [ -f "$dir/ewfmount_sleep" ]; then sleep "$(cat "$dir/ewfmount_sleep")"; fi
if [ -f "$dir/ewfmount_exit" ]; then echo "ewfmount: unable to open image" >&2; exit "$(cat "$dir/ewfmount_exit")"; fi
printf 'raw' > "$2/ewf1"
exit 0
"""

# fusermount -u <mount dir>: "unmounts" by removing ewf1
FAKE_FUSERMOUNT = """#!/bin/sh
dir="$(dirname "$0")"
if [ "$1" = "-V" ]; then echo "fusermount3 version: 3.14.0"; exit 0; fi
if [ -f "$dir/fusermount_exit" ]; then echo "fusermount3: entry not found" >&2; exit "$(cat "$dir/fusermount_exit")"; fi
rm -f "$2/ewf1"
exit 0
"""

FAKE_CARVER = """#!/bin/sh
dir="$(dirname "$0")"
if [ -f "$dir/carver_sleep" ]; then sleep "$(cat "$dir/carver_sleep")"; fi
echo "carver: done" >&2
echo "Processing: done"
if [ -f "$dir/carver_exit" ]; then exit "$(cat "$dir/carver_exit")"; fi
exit 0
"""


def _program(folder: Path, name: str, script: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text(script)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


@pytest.fixture
def programs(tmp_path, monkeypatch):
    folder = tmp_path / "tools"
    found = {
        "ewfmount": str(_program(folder, "ewfmount", FAKE_EWFMOUNT)),
        "fusermount": str(_program(folder, "fusermount3", FAKE_FUSERMOUNT)),
    }
    monkeypatch.setattr(worker, "find_tool", lambda name: found.get(name))
    carver = _program(folder, "foremost", FAKE_CARVER)
    return SimpleNamespace(folder=folder, carver=carver, **found)


def _log(conn, run_dir, extractor="foremost_carver") -> ToolCallLog:
    return ToolCallLog(
        lambda: (conn, False), evidence_id=1, run_id=RUN_ID, extractor_name=extractor,
        extractor_version="1.0", run_dir=run_dir,
    )


def _rows(conn) -> list[dict]:
    conn.row_factory = sqlite3.Row
    return [dict(row) for row in conn.execute("SELECT * FROM process_log ORDER BY id")]


def _e01(tmp_path) -> SimpleNamespace:
    image = tmp_path / "image.E01"
    image.write_bytes(b"")
    return SimpleNamespace(mount_point=None, ewf_paths=[str(image)])


def _carve(evidence_fs, output_dir, carver, tool_calls, timeout=None):
    callbacks = MagicMock()
    return worker.run_carving_extraction(
        evidence_fs=evidence_fs,
        output_dir=output_dir,
        carving_tool="foremost",
        tool_path=carver,
        callbacks=callbacks,
        file_types={"jpg": {"header": "\\xff\\xd8", "footer": "\\xff\\xd9", "extension": "jpg"}},
        tool_calls=tool_calls,
        carver_version="foremost 1.5.7",
        timeout=timeout,
    )


def test_mount_carve_and_unmount_have_one_row_each(programs, evidence_db, tmp_path):
    output_dir = tmp_path / "out"

    result = _carve(_e01(tmp_path), output_dir, programs.carver, _log(evidence_db, output_dir))

    rows = _rows(evidence_db)
    assert [row["task"] for row in rows] == ["ewfmount", "foremost", "fusermount"]
    assert [row["extractor_name"] for row in rows] == [
        "foremost_carver:ewfmount", "foremost_carver:foremost", "foremost_carver:fusermount",
    ]
    assert {row["run_id"] for row in rows} == {RUN_ID}
    assert {row["log_file_path"] for row in rows} == {str(output_dir)}
    assert [(row["exit_code"], row["status"]) for row in rows] == [(0, "success")] * 3
    mount = shlex.split(rows[0]["command"])
    assert mount[:2] == [programs.ewfmount, str(tmp_path / "image.E01")]
    assert shlex.split(rows[1]["command"])[-1] == str(Path(mount[2]) / "ewf1")
    assert shlex.split(rows[2]["command"]) == [programs.fusermount, "-u", mount[2]]
    assert rows[1]["stderr"] == "carver: done\n"
    versions = [json.loads(row["warnings_json"])["version"] for row in rows]
    assert versions == ["20140816", "foremost 1.5.7", "3.14.0"]

    assert result.input_type == "ewf_mount"
    assert [call["process_log_id"] for call in result.tool_calls] == [row["id"] for row in rows]
    assert result.notes == []
    assert not Path(mount[2]).exists()


def test_a_failed_mount_is_recorded_and_nothing_is_unmounted(programs, evidence_db, tmp_path):
    (programs.folder / "ewfmount_exit").write_text("1\n")

    result = _carve(_e01(tmp_path), tmp_path / "out", programs.carver, _log(evidence_db, tmp_path))

    rows = _rows(evidence_db)
    assert [row["task"] for row in rows] == ["ewfmount", "foremost"]
    assert (rows[0]["exit_code"], rows[0]["status"]) == (1, "error")
    assert rows[0]["stderr"] == "ewfmount: unable to open image\n"
    # The E01 is read directly
    assert result.input_type == "ewf"
    assert shlex.split(rows[1]["command"])[-1] == str(tmp_path / "image.E01")


def test_an_ewfmount_that_does_not_end_is_stopped_and_recorded(programs, evidence_db, tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "EWFMOUNT_TIMEOUT", 1)
    (programs.folder / "ewfmount_sleep").write_text("10\n")

    with worker._resolve_input_source(_e01(tmp_path), _log(evidence_db, tmp_path)) as (path, kind):
        pass

    assert (path, kind) == (str(tmp_path / "image.E01"), "ewf")
    (row,) = _rows(evidence_db)
    assert (row["task"], row["exit_code"], row["status"]) == ("ewfmount", None, "error")
    assert "did not end within 1 s" in json.loads(row["warnings_json"])["stopped"]


def test_a_failed_unmount_is_logged_and_recorded(programs, evidence_db, tmp_path, caplog):
    (programs.folder / "fusermount_exit").write_text("1\n")

    with worker._resolve_input_source(_e01(tmp_path), _log(evidence_db, tmp_path)) as (path, kind):
        mount_dir = Path(path).parent

    (row,) = [row for row in _rows(evidence_db) if row["task"] == "fusermount"]
    assert (row["exit_code"], row["status"]) == (1, "error")
    assert row["stderr"] == "fusermount3: entry not found\n"
    assert f"Unmounting {mount_dir} with {programs.fusermount} failed (exit code 1)" in caplog.text
    assert "it stays mounted" in caplog.text
    # Clean up what the fake mount left
    (mount_dir / "ewf1").unlink()
    mount_dir.rmdir()


def test_an_error_of_the_carving_code_while_mounted_is_passed_on_after_the_unmount(
    programs, evidence_db, tmp_path
):
    with pytest.raises(subprocess.CalledProcessError):
        with worker._resolve_input_source(_e01(tmp_path), _log(evidence_db, tmp_path)) as (path, kind):
            assert kind == "ewf_mount"
            mount_dir = Path(path).parent
            raise subprocess.CalledProcessError(1, ["carver"])

    assert [row["task"] for row in _rows(evidence_db)] == ["ewfmount", "fusermount"]
    assert not mount_dir.exists()


def test_a_carver_that_fails_has_its_exit_code_and_stderr_in_its_row(programs, evidence_db, tmp_path):
    (programs.folder / "carver_exit").write_text("2\n")

    result = _carve(_e01(tmp_path), tmp_path / "out", programs.carver, _log(evidence_db, tmp_path))

    rows = _rows(evidence_db)
    assert [row["task"] for row in rows] == ["ewfmount", "foremost", "fusermount"]
    assert (rows[1]["exit_code"], rows[1]["status"], rows[1]["stderr"]) == (2, "error", "carver: done\n")
    assert result.returncode == 2
    assert result.tool_calls[1]["status"] == "error"


def test_a_carver_that_cannot_be_started_has_a_row_and_the_image_is_unmounted(
    programs, evidence_db, tmp_path
):
    programs.carver.chmod(0o644)

    with pytest.raises(OSError):
        _carve(_e01(tmp_path), tmp_path / "out", programs.carver, _log(evidence_db, tmp_path))

    rows = _rows(evidence_db)
    assert [row["task"] for row in rows] == ["ewfmount", "foremost", "fusermount"]
    assert (rows[1]["exit_code"], rows[1]["status"]) == (None, "error")
    assert rows[1]["stderr"].startswith("PermissionError")
    assert rows[1]["finished_at_utc"] is not None


def test_a_carver_that_does_not_end_is_stopped_and_recorded(programs, evidence_db, tmp_path):
    (programs.folder / "carver_sleep").write_text("10\n")

    with pytest.raises(RuntimeError, match="timed out"):
        _carve(_e01(tmp_path), tmp_path / "out", programs.carver, _log(evidence_db, tmp_path), timeout=1)

    rows = _rows(evidence_db)
    assert [row["task"] for row in rows] == ["ewfmount", "foremost", "fusermount"]
    assert (rows[1]["exit_code"], rows[1]["status"]) == (None, "error")
    assert json.loads(rows[1]["warnings_json"])["stopped"] == "did not end within 1 s and was stopped"


def test_an_ewfmount_that_cannot_be_started_is_recorded_and_the_e01_read_directly(
    programs, evidence_db, tmp_path
):
    Path(programs.ewfmount).chmod(0o644)

    with worker._resolve_input_source(_e01(tmp_path), _log(evidence_db, tmp_path)) as (path, kind):
        pass

    assert (path, kind) == (str(tmp_path / "image.E01"), "ewf")
    (row,) = _rows(evidence_db)
    assert (row["task"], row["exit_code"], row["status"]) == ("ewfmount", None, "error")
    assert row["stderr"].startswith("PermissionError")


@pytest.mark.parametrize("code", [errno.EBUSY, errno.ENOTCONN])
def test_a_mount_folder_that_is_still_busy_is_unmounted_before_it_is_removed(
    code, programs, evidence_db, tmp_path
):
    """A FUSE mount left behind (an ewfmount that was stopped) is not seen
    by os.path.ismount once its process is gone; the rmdir error says it."""
    class MountDir:
        def __init__(self):
            self.attempts = 0

        def rmdir(self):
            self.attempts += 1
            if self.attempts == 1:
                raise OSError(code, "busy")

        def __str__(self):
            return str(tmp_path / "waba_ewf_x")

    mount_dir = MountDir()
    log = _log(evidence_db, tmp_path)

    worker._remove_mount_dir(programs.fusermount, mount_dir, log, unmounted=False)

    assert mount_dir.attempts == 2
    (row,) = _rows(evidence_db)
    assert shlex.split(row["command"]) == [programs.fusermount, "-u", str(mount_dir)]


def test_a_mount_folder_is_not_unmounted_twice(programs, evidence_db, tmp_path):
    class MountDir:
        def rmdir(self):
            raise OSError(errno.EBUSY, "busy")

        def __str__(self):
            return str(tmp_path / "waba_ewf_x")

    worker._remove_mount_dir(programs.fusermount, MountDir(), _log(evidence_db, tmp_path), unmounted=True)

    assert _rows(evidence_db) == []


def test_the_mount_log_line_names_the_program(programs, tmp_path, caplog):
    caplog.set_level("INFO")
    with worker._resolve_input_source(_e01(tmp_path)):
        pass

    assert f"Mounting E01 for carving with {programs.ewfmount}:" in caplog.text


@pytest.mark.parametrize("name", ["foremost", "scalpel"])
def test_the_carver_extractor_writes_the_rows_and_names_them_in_its_manifest(
    name, programs, case_context, evidence_db, tmp_path, monkeypatch
):
    if name == "foremost":
        from extractors.media.foremost_carver import extractor as module
        extractor = module.ForemostCarverExtractor()
    else:
        from extractors.media.scalpel import extractor as module
        extractor = module.ScalpelExtractor()
    carver = _program(tmp_path / "carver", name, FAKE_CARVER)
    monkeypatch.setattr(module, "discover_tools", lambda **kwargs: {
        name: ToolInfo(name=name, path=carver, version=f"{name} 1.0"),
    })
    output_dir = tmp_path / "case" / extractor.metadata.name
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False

    ok = extractor.run_extraction(_e01(tmp_path), output_dir, {
        "evidence_conn": evidence_db,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "run_id": RUN_ID,
    }, callbacks)

    assert ok is True
    rows = _rows(evidence_db)
    assert [row["extractor_name"] for row in rows] == [
        f"{extractor.metadata.name}:ewfmount",
        f"{extractor.metadata.name}:{name}",
        f"{extractor.metadata.name}:fusermount",
    ]
    assert {row["run_id"] for row in rows} == {RUN_ID}
    assert json.loads(rows[1]["warnings_json"])["version"] == f"{name} 1.0"
    manifest = json.loads((output_dir / "manifest.json").read_text())
    validate_image_carving_manifest(manifest)
    assert [call["process_log_id"] for call in manifest["tool_calls"]] == [row["id"] for row in rows]
    assert [call["tool"] for call in manifest["tool_calls"]] == ["ewfmount", name, "fusermount"]
    assert manifest["notes"] == []
