"""The process_log rows of external program calls (issue #126).

``extractors._shared.tool_calls`` writes one row per call, in the form of
the icat row of Firefox Cache (#120): the tool as task, the command line,
the run id, ``<extractor>:<tool>`` as extractor name, the run folder, the
exit code, stderr, status and the tool record (path, version, arguments)
in ``warnings_json``. The row is committed before the program starts and
finished once; a row that cannot be written never fails the run.
"""
from __future__ import annotations

import json
import shlex
import sqlite3
import stat
import sys
from pathlib import Path

import pytest

from core.process_log_service import get_last_successful_extraction
from core.tool_registry import tool_version
from extractors._shared.tool_calls import (
    CANCELLED,
    ERROR,
    STDERR_LIMIT,
    SUCCESS,
    ToolCallLog,
    evidence_connection_source,
)

RUN_ID = "20261211T120000_0a1b2c3d"


def _log(conn, run_dir, extractor="bulk_extractor") -> ToolCallLog:
    return ToolCallLog(
        lambda: (conn, False),
        evidence_id=1,
        run_id=RUN_ID,
        extractor_name=extractor,
        extractor_version="2.0.0",
        run_dir=run_dir,
    )


def _rows(conn) -> list[dict]:
    conn.row_factory = sqlite3.Row
    return [dict(row) for row in conn.execute("SELECT * FROM process_log ORDER BY id")]


def test_a_call_has_one_row_with_command_tool_record_exit_code_and_stderr(evidence_db, tmp_path):
    log = _log(evidence_db, tmp_path / "run")
    command = ["/opt/tools/bulk_extractor", "-o", "/case/out dir", "/evidence/image.E01"]

    call = log.start("bulk_extractor", command, path="/opt/tools/bulk_extractor", version="bulk_extractor 2.1.1")
    started = _rows(evidence_db)
    call.finish(exit_code=2, stderr="cannot open image", details={"duration_seconds": 1.5})

    # The row is there before the program runs, without an end, with the
    # tool record
    assert len(started) == 1 and started[0]["finished_at_utc"] is None
    assert json.loads(started[0]["warnings_json"])["version"] == "bulk_extractor 2.1.1"
    (row,) = _rows(evidence_db)
    assert row["id"] == call.process_log_id
    assert row["task"] == "bulk_extractor"
    assert row["command"] == shlex.join(command)
    assert row["run_id"] == RUN_ID
    assert row["extractor_name"] == "bulk_extractor:bulk_extractor"
    assert row["extractor_version"] == "2.0.0"
    assert row["log_file_path"] == str(tmp_path / "run")
    assert row["exit_code"] == 2
    assert row["stderr"] == "cannot open image"
    assert row["status"] == ERROR
    assert row["finished_at_utc"] is not None
    assert json.loads(row["warnings_json"]) == {
        "tool": "bulk_extractor",
        "path": "/opt/tools/bulk_extractor",
        "version": "bulk_extractor 2.1.1",
        "arguments": command,
        "duration_seconds": 1.5,
    }


def test_exit_code_zero_is_success_and_the_record_names_the_row(evidence_db, tmp_path):
    log = _log(evidence_db, tmp_path)

    call = log.start("fls", ["/usr/bin/fls", "-r", "img"], path="/usr/bin/fls", version="4.12")
    call.finish(exit_code=0, stderr="")

    (row,) = _rows(evidence_db)
    assert row["status"] == SUCCESS and row["stderr"] is None
    assert log.records() == [{
        "tool": "fls",
        "path": "/usr/bin/fls",
        "version": "4.12",
        "arguments": ["/usr/bin/fls", "-r", "img"],
        "command": "/usr/bin/fls -r img",
        "exit_code": 0,
        "status": SUCCESS,
        "stderr": None,
        "process_log_id": row["id"],
    }]


def test_a_row_is_finished_once(evidence_db, tmp_path):
    call = _log(evidence_db, tmp_path).start("fls", ["fls"], path="fls", version=None)

    call.finish(exit_code=-15, stderr="", status=CANCELLED)
    call.finish(exit_code=0, stderr="later")

    (row,) = _rows(evidence_db)
    assert (row["exit_code"], row["status"], row["stderr"]) == (-15, CANCELLED, None)


def test_a_tool_row_is_not_taken_for_a_run_of_the_extractor(case_context, evidence_db, tmp_path):
    call = _log(evidence_db, tmp_path, extractor="file_list").start("fls", ["fls"], path="fls", version=None)
    call.finish(exit_code=0, stderr=None)

    db_path = case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    assert get_last_successful_extraction(db_path, "file_list", 1) is None


def test_long_stderr_is_cut_in_the_row_and_in_the_record(evidence_db, tmp_path):
    log = _log(evidence_db, tmp_path)
    stderr = "e" * (STDERR_LIMIT + 10)

    call = log.start("swiftbeaver", ["swiftbeaver"], path="swiftbeaver", version=None)
    call.finish(exit_code=1, stderr=stderr)

    (row,) = _rows(evidence_db)
    assert len(row["stderr"]) == STDERR_LIMIT
    details = json.loads(row["warnings_json"])
    assert details["stderr_truncated"] is True
    assert details["stderr_characters"] == STDERR_LIMIT + 10
    record = log.records()[0]
    assert record["stderr"] == stderr[:STDERR_LIMIT]
    assert (record["stderr_truncated"], record["stderr_characters"]) == (True, STDERR_LIMIT + 10)


def test_without_a_connection_the_call_is_recorded_only_for_the_manifest(tmp_path):
    log = ToolCallLog(
        lambda: (None, False), evidence_id=1, run_id=RUN_ID, extractor_name="x",
        extractor_version="1", run_dir=tmp_path,
    )

    call = log.start("fls", ["fls"], path="fls", version=None)
    call.finish(exit_code=0, stderr=None)
    log.start("fls", ["fls", "-d"], path="fls", version=None).finish(exit_code=0, stderr=None)

    assert call.process_log_id is None
    assert [record["status"] for record in log.records()] == [SUCCESS, SUCCESS]
    # Said once in the notes of the manifest
    assert len(log.notes) == 1 and "only in the manifest" in log.notes[0]


def test_a_row_that_cannot_be_written_leaves_a_note_and_the_run_goes_on(tmp_path):
    conn = sqlite3.connect(":memory:")  # no process_log table
    log = _log(conn, tmp_path)

    call = log.start("fls", ["fls"], path="fls", version=None)
    call.finish(exit_code=0, stderr=None)

    assert call.process_log_id is None
    assert log.records()[0]["status"] == SUCCESS
    assert len(log.notes) == 1
    assert log.notes[0].startswith("The process_log row of the fls call could not be created: OperationalError")


def test_a_failed_write_on_a_shared_connection_is_taken_back(evidence_db, tmp_path):
    class FailingFinish:
        """The connection of the run; the finish of the row fails before its commit."""

        def __init__(self, conn):
            self.conn = conn
            self.fail = False

        def execute(self, sql, params=()):
            cursor = self.conn.execute(sql, params)
            if self.fail and sql.lstrip().startswith("UPDATE"):
                raise sqlite3.OperationalError("disk I/O error")
            return cursor

        def commit(self):
            self.conn.commit()

        def rollback(self):
            self.conn.rollback()

    shared = FailingFinish(evidence_db)
    log = _log(shared, tmp_path)
    call = log.start("fls", ["fls"], path="fls", version=None)
    shared.fail = True

    call.finish(exit_code=0, stderr=None)
    evidence_db.commit()  # a later commit of the run

    (row,) = _rows(evidence_db)
    assert row["finished_at_utc"] is None  # the failed update was not committed later
    assert "could not be finished" in log.notes[0]


def test_connection_the_db_manager_keeps_is_used_and_left_open(case_context, evidence_db, tmp_path):
    # evidence_db: the evidence database exists, with its schema
    opened = []
    manager = case_context.manager

    class Manager:
        def get_evidence_conn(self, evidence_id, label):
            conn = sqlite3.connect(manager.evidence_db_path(evidence_id, label))
            opened.append(conn)
            return conn

    source = evidence_connection_source({
        "db_manager": Manager(),
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
    })
    log = ToolCallLog(
        source, evidence_id=case_context.evidence_id, run_id=RUN_ID,
        extractor_name="bulk_extractor", extractor_version="1", run_dir=tmp_path,
    )

    log.start("bulk_extractor", ["be"], path="be", version=None).finish(exit_code=0, stderr=None)

    assert len(opened) == 2
    (row,) = _rows(evidence_db)
    assert row["status"] == SUCCESS
    # The manager owns the connections it keeps: they stay open
    for conn in opened:
        conn.execute("SELECT 1")
        conn.close()


def test_the_evidence_connection_of_the_config_is_used_and_kept_open(evidence_db):
    source = evidence_connection_source({"evidence_conn": evidence_db, "db_manager": object()})

    assert source() == (evidence_db, False)
    assert evidence_connection_source({})() == (None, False)


@pytest.mark.skipif(sys.platform == "win32", reason="the program is a shell script")
def test_tool_version_runs_the_version_command_of_the_registry(tmp_path):
    program = tmp_path / "ewfmount"
    program.write_text('#!/bin/sh\n[ "$1" = "-V" ] && echo "ewfmount 20140816" && exit 0\nexit 1\n')
    program.chmod(program.stat().st_mode | stat.S_IXUSR)

    assert tool_version("ewfmount", program) == "20140816"
    assert tool_version("not-a-tool", program) is None
    assert tool_version("ewfmount", tmp_path / "missing") is None
