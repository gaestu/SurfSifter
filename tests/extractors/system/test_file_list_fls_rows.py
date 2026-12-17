"""Every fls call of a File List run has a process_log row (issue #126).

fls runs twice per partition (allocated, then deleted entries); each pass
gets a row of its own: task ``fls``, the exact command, the run id,
``file_list:fls``, the run folder, the exit code and stderr of that pass,
and the fls path and version, the partition and the pass in
``warnings_json``. manifest.json names every call with the id of its row.

The detection is replaced and fls is a script (``tests.fixtures.fake_fls``).
"""
from __future__ import annotations

import json
import shlex
import sqlite3
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import extractors.system.file_list.extractor as extractor_module
import extractors.system.file_list.sleuthkit_generator as generator_module
from core.evidence_fs import PyEwfTskFS
from extractors._shared.tool_calls import ToolCallLog
from extractors.system.file_list.extractor import SystemFileListExtractor
from extractors.system.file_list.sleuthkit_generator import (
    GenerationCancelled,
    SleuthKitFileListGenerator,
)
from tests.fixtures.fake_fls import FAKE_FLS_VERSION, FakeFls, partition

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the fake fls is a shell script")

EWF_PATHS = [Path("/evidence/image.E01")]
EFI, WINDOWS = 2048, 239616
RUN_ID = "20261211T120000_0a1b2c3d"


@pytest.fixture
def fake_fls(tmp_path, monkeypatch) -> FakeFls:
    fls = FakeFls(tmp_path / "sleuthkit")
    monkeypatch.setattr(generator_module, "get_sleuthkit_bin", lambda name: str(fls.path))
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: str(fls.path))
    return fls


@pytest.fixture
def detected(monkeypatch):
    partitions: list = []
    monkeypatch.setattr(generator_module, "list_ewf_partitions", lambda ewf_paths: partitions)
    return partitions


def _tool_calls(conn, run_dir) -> ToolCallLog:
    return ToolCallLog(
        lambda: (conn, False), evidence_id=1, run_id=RUN_ID, extractor_name="file_list",
        extractor_version="1.0", run_dir=run_dir,
    )


def _fls_rows(conn) -> list[dict]:
    conn.row_factory = sqlite3.Row
    return [
        dict(row) for row in conn.execute(
            "SELECT * FROM process_log WHERE task = 'fls' ORDER BY id"
        )
    ]


def test_every_pass_has_a_row_with_its_command_exit_code_and_stderr(
    case_context, evidence_db, fake_fls, detected, tmp_path
):
    detected[:] = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI, allocated=["/a.txt", "/b.txt"], deleted=["/c.txt"])
    fake_fls.set_failure(WINDOWS, exit_code=1, stderr="Cannot determine file system type")
    generator = SleuthKitFileListGenerator(
        evidence_db, case_context.evidence_id, EWF_PATHS,
        tool_calls=_tool_calls(evidence_db, tmp_path / "run"),
    )

    result = generator.generate()

    rows = _fls_rows(evidence_db)
    assert len(rows) == 4
    # The commands of the rows are the commands that ran
    assert [shlex.split(row["command"])[1:] for row in rows] == fake_fls.calls()
    assert {shlex.split(row["command"])[0] for row in rows} == {str(fake_fls.path)}
    assert {row["run_id"] for row in rows} == {RUN_ID}
    assert {row["extractor_name"] for row in rows} == {"file_list:fls"}
    assert {row["log_file_path"] for row in rows} == {str(tmp_path / "run")}
    assert [row["exit_code"] for row in rows] == [0, 0, 1, 1]
    assert [row["status"] for row in rows] == ["success", "success", "error", "error"]
    assert [row["stderr"] for row in rows] == [
        None, None, "Cannot determine file system type", "Cannot determine file system type",
    ]
    details = [json.loads(row["warnings_json"]) for row in rows]
    assert [(d["partition"], d["pass_type"]) for d in details] == [
        (1, "allocated"), (1, "deleted"), (2, "allocated"), (2, "deleted"),
    ]
    assert [d.get("entries_added") for d in details] == [2, 1, 0, 0]
    assert {d["tool"] for d in details} == {"fls"}
    assert {d["path"] for d in details} == {str(fake_fls.path)}
    assert {d["version"] for d in details} == {FAKE_FLS_VERSION}

    # The result names every call with the id of its row
    assert [call["process_log_id"] for call in result.fls_calls] == [row["id"] for row in rows]
    assert [call["exit_code"] for call in result.fls_calls] == [0, 0, 1, 1]
    assert result.notes == []


def test_a_pass_stopped_by_cancel_has_a_cancelled_row(
    case_context, evidence_db, fake_fls, detected, tmp_path, monkeypatch
):
    detected[:] = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=["/a.txt", "/b.txt", "/c.txt"])
    monkeypatch.setattr(SleuthKitFileListGenerator, "BATCH_SIZE", 1)
    generator = SleuthKitFileListGenerator(
        evidence_db, case_context.evidence_id, EWF_PATHS,
        tool_calls=_tool_calls(evidence_db, tmp_path),
    )

    def progress(files, partition_index, message):
        if "records parsed" in message:
            raise InterruptedError("cancelled")

    with pytest.raises(GenerationCancelled) as raised:
        generator.generate(progress_callback=progress)

    (row,) = _fls_rows(evidence_db)
    assert row["status"] == "cancelled"
    assert row["finished_at_utc"] is not None
    assert json.loads(row["warnings_json"])["stopped"] == "terminated after Cancel"
    assert raised.value.result.fls_calls[0]["process_log_id"] == row["id"]


def test_an_fls_that_cannot_be_started_has_an_error_row(
    case_context, evidence_db, fake_fls, detected, tmp_path
):
    detected[:] = [partition(1, EFI)]
    fake_fls.path.chmod(0o644)
    generator = SleuthKitFileListGenerator(
        evidence_db, case_context.evidence_id, EWF_PATHS,
        tool_calls=_tool_calls(evidence_db, tmp_path),
    )

    result = generator.generate()

    assert result.success is False
    (row,) = _fls_rows(evidence_db)
    assert row["exit_code"] is None
    assert row["status"] == "error"
    assert row["stderr"].startswith("PermissionError")


def test_the_file_list_run_writes_the_rows_and_names_them_in_its_manifest(
    case_context, evidence_db, fake_fls, detected, tmp_path
):
    detected[:] = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    evidence_fs = PyEwfTskFS.__new__(PyEwfTskFS)
    evidence_fs.ewf_paths = EWF_PATHS
    output_dir = tmp_path / "file_list"
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    extractor = SystemFileListExtractor()

    ok = extractor.run_extraction(evidence_fs, output_dir, {
        "evidence_conn": evidence_db,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "run_id": RUN_ID,
    }, callbacks)

    assert ok is True
    rows = _fls_rows(evidence_db)
    assert len(rows) == 2
    assert {row["extractor_name"] for row in rows} == {f"{extractor.metadata.name}:fls"}
    assert {row["extractor_version"] for row in rows} == {extractor.metadata.version}
    assert {row["run_id"] for row in rows} == {RUN_ID}
    assert {row["log_file_path"] for row in rows} == {str(output_dir)}
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["run_id"] == RUN_ID
    assert [call["process_log_id"] for call in manifest["fls_calls"]] == [row["id"] for row in rows]
    assert [call["pass_type"] for call in manifest["fls_calls"]] == ["allocated", "deleted"]
    assert manifest["notes"] == []


# fls that writes nothing until it is ended (``exec``: the process that is
# ended is the one that runs), #190
SILENT_FLS = """#!/bin/sh
if [ "$1" = "-V" ]; then echo "The Sleuth Kit ver 4.12.1"; exit 0; fi
exec sleep 60
"""


def test_a_cancel_ends_fls_while_it_writes_nothing(
    case_context, evidence_db, detected, tmp_path, monkeypatch
):
    import stat
    import subprocess
    import time

    program = tmp_path / "bin" / "fls"
    program.parent.mkdir()
    program.write_text(SILENT_FLS)
    program.chmod(program.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setattr(generator_module, "get_sleuthkit_bin", lambda name: str(program))
    started: list = []
    real_popen = subprocess.Popen

    class RecordingPopen(real_popen):  # type: ignore[misc, valid-type]
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            started.append(self)

    monkeypatch.setattr(generator_module.subprocess, "Popen", RecordingPopen)
    detected[:] = [partition(1, EFI)]
    deadline = time.monotonic() + 0.5
    generator = SleuthKitFileListGenerator(
        evidence_db, case_context.evidence_id, EWF_PATHS,
        tool_calls=_tool_calls(evidence_db, tmp_path),
        is_cancelled=lambda: time.monotonic() >= deadline,
    )
    begin = time.monotonic()

    try:
        with pytest.raises(GenerationCancelled):
            generator.generate()

        assert time.monotonic() - begin < 10
        # No fls is left running
        assert started and all(process.poll() is not None for process in started)
        (row,) = _fls_rows(evidence_db)
        assert row["status"] == "cancelled"
        assert json.loads(row["warnings_json"])["stopped"] == "terminated after Cancel"
    finally:
        for process in started:
            if process.poll() is None:
                process.kill()
                process.wait()
