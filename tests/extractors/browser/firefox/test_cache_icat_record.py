"""Firefox Cache: the icat calls of a run are recorded (issue #120).

icat runs once per cache file. The calls used to be written only to the
Python logger: no command, exit code, icat version or full stderr was kept.
Now:

- one ``process_log`` row per run that uses icat (task ``icat``): the
  command with the real icat path and image, the run, the icat version and
  the number of calls in ``warnings_json``, exit code 0 when every call
  exited 0 (otherwise 1), the failed calls in ``stderr``;
- ``manifest.json`` (and ``manifest.partial.json``) has an ``icat`` block for
  the run with the id of that row, and the entry of every file icat was run
  on has an ``icat`` record: the exact argument list, the offset, the exit
  code and the stderr;
- a cache file that could not be copied is stored in ``extracted_files``
  with status ``error`` (it was ``ok``), and its ``icat`` record is in
  ``metadata_json``.
"""
from __future__ import annotations

import json
import sqlite3
import subprocess
import threading
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.extracted_files_audit import record_browser_files
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache import icat_audit
from extractors.browser.firefox.cache.strategies import (
    IcatExtractionStrategy,
    SequentialExtractionStrategy,
)
from extractors.browser.firefox.cache.strategies import icat as icat_module
from extractors.browser.firefox.cache.strategies.base import ExtractionResult
from extractors.browser.firefox.cache.strategies.icat import STDERR_LIMIT
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

RUN_ID = "20260101_000000"
ICAT = "/usr/bin/icat"
VERSION = "The Sleuth Kit ver 4.12.1"
IMAGE = str(EWF_PATHS[0])
CACHE_DIR = (
    "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/"
    "cache2/entries"
)
# Sector offset of partition 1 (1 MiB)
PARTITION_1_SECTORS = 2048
FAILED_STDERR = "icat: Error reading image file (tsk_fs_attr_read: Invalid address)\nmore\n"


def entry_path(number: int) -> str:
    return f"{CACHE_DIR}/{number:040d}"


@pytest.fixture
def collector(monkeypatch):
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def output_dir(case_context):
    evidence_dir = case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent
    return evidence_dir / "cache_firefox"


@pytest.fixture
def icat_tool(monkeypatch):
    """icat is available at ICAT, partition 1 starts at PARTITION_1_SECTORS."""
    monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
    monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: ICAT)
    monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: VERSION)
    monkeypatch.setattr(
        "core.evidence_fs.list_ewf_partitions",
        lambda ewf_paths: [{"index": 1, "offset": PARTITION_1_SECTORS * 512}],
    )


def fake_subprocess(monkeypatch, failing=(), timing_out=(), on_call=None):
    """Replace subprocess.run in the icat strategy. icat writes the inode to
    stdout; the inodes in ``failing`` exit 1 with FAILED_STDERR, those in
    ``timing_out`` time out. Gives the argument lists of the calls."""
    calls = []
    lock = threading.Lock()

    def run(cmd, stdout=None, stderr=None, timeout=None, env=None):
        inode = cmd[-1]
        with lock:
            calls.append(list(cmd))
        if on_call:
            on_call(len(calls))
        if inode in timing_out:
            raise subprocess.TimeoutExpired(cmd, timeout, stderr=b"icat: still reading")
        if inode in failing:
            return subprocess.CompletedProcess(cmd, 1, stderr=FAILED_STDERR.encode())
        stdout.write(f"inode {inode}".encode())
        return subprocess.CompletedProcess(cmd, 0, stderr=b"")

    monkeypatch.setattr(icat_module.subprocess, "run", run)
    return calls


def add_entries(tmp_path, conn, evidence_id, inodes, partition_index=1):
    """Cache entries with these inodes on a partition (all have an inode, so
    icat is selected)."""
    root = tmp_path / f"partition{partition_index}"
    paths = {}
    for inode in inodes:
        path = entry_path(inode)
        write_file(root, path.lstrip("/"), f"entry {inode}".encode())
        add_to_file_list(conn, evidence_id, path, partition_index, inode=str(inode))
        paths[str(inode)] = path.lstrip("/")
    return root, paths


def run(evidence_fs, output_dir, case_context, *, evidence_conn=None, callbacks=None,
        worker_count=2):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
    }
    if evidence_conn is not None:
        config["evidence_conn"] = evidence_conn
    callbacks = callbacks or mock_callbacks()
    # The worker count is a constant of the extractor, no option (#162)
    with patch.object(cache_extractor, "DEFAULT_WORKERS", worker_count):
        ok = CacheFirefoxExtractor().run_extraction(evidence_fs, output_dir, config, callbacks)
    return ok, callbacks


def read_manifest(output_dir, name="manifest.json"):
    return json.loads((output_dir / RUN_ID / name).read_text())


def icat_rows(conn):
    conn.row_factory = sqlite3.Row
    return [
        dict(row) for row in conn.execute(
            "SELECT * FROM process_log WHERE task = 'icat' ORDER BY id"
        )
    ]


def entries_by_inode(manifest):
    return {str(e["inode"]): e for e in manifest["files"] if "inode" in e}


# ---------------------------------------------------------------------------
# One icat call
# ---------------------------------------------------------------------------


class TestRunIcatSingle:
    @pytest.fixture
    def strategy(self):
        strategy = IcatExtractionStrategy()
        strategy._icat_path = ICAT
        return strategy

    def test_success_keeps_command_and_exit_code(self, strategy, tmp_path, monkeypatch):
        calls = fake_subprocess(monkeypatch)
        result = strategy._run_icat_single(IMAGE, 101, tmp_path / "out", offset=2048)

        assert result.success
        assert result.command == [ICAT, "-o", "2048", IMAGE, "101"] == calls[0]
        assert result.exit_code == 0
        assert result.stderr is None
        assert not result.timed_out

    def test_offset_zero_has_no_offset_option(self, strategy, tmp_path, monkeypatch):
        fake_subprocess(monkeypatch)
        result = strategy._run_icat_single(IMAGE, 101, tmp_path / "out")
        assert result.command == [ICAT, IMAGE, "101"]

    def test_failure_keeps_exit_code_and_whole_stderr(self, strategy, tmp_path, monkeypatch):
        fake_subprocess(monkeypatch, failing={"101"})
        output = tmp_path / "out"
        result = strategy._run_icat_single(IMAGE, 101, output)

        assert not result.success
        assert result.exit_code == 1
        assert result.stderr == FAILED_STDERR
        assert not result.stderr_truncated
        # The short error text is unchanged
        assert result.error == FAILED_STDERR[:200]
        assert not output.exists()

    def test_stderr_is_cut_in_bytes(self, strategy, tmp_path, monkeypatch):
        """The cap counts bytes: a stderr of replacement characters is not
        three times as large."""
        def run(cmd, stdout=None, stderr=None, timeout=None, env=None):
            return subprocess.CompletedProcess(cmd, 1, stderr=b"\xff" * (STDERR_LIMIT + 10))

        monkeypatch.setattr(icat_module.subprocess, "run", run)
        result = strategy._run_icat_single(IMAGE, 101, tmp_path / "out")

        assert result.stderr == "\ufffd" * STDERR_LIMIT
        assert result.stderr_truncated

    def test_long_stderr_is_cut(self, strategy, tmp_path, monkeypatch):
        def run(cmd, stdout=None, stderr=None, timeout=None, env=None):
            return subprocess.CompletedProcess(cmd, 2, stderr=b"x" * (STDERR_LIMIT + 10))

        monkeypatch.setattr(icat_module.subprocess, "run", run)
        result = strategy._run_icat_single(IMAGE, 101, tmp_path / "out")

        assert result.exit_code == 2
        assert result.stderr == "x" * STDERR_LIMIT
        assert result.stderr_truncated

    def test_timeout_has_no_exit_code(self, strategy, tmp_path, monkeypatch):
        fake_subprocess(monkeypatch, timing_out={"101"})
        result = strategy._run_icat_single(IMAGE, 101, tmp_path / "out")

        assert not result.success
        assert result.timed_out
        assert result.exit_code is None
        assert result.stderr == "icat: still reading"
        assert result.command == [ICAT, IMAGE, "101"]

    def test_call_that_cannot_start_keeps_its_command(self, strategy, tmp_path, monkeypatch):
        calls = fake_subprocess(monkeypatch)
        # The output folder does not exist: icat is never started
        result = strategy._run_icat_single(IMAGE, 101, tmp_path / "missing" / "out")

        assert not result.success
        assert result.exit_code is None
        assert result.command == [ICAT, IMAGE, "101"]
        assert calls == []


# ---------------------------------------------------------------------------
# A run with icat
# ---------------------------------------------------------------------------


class TestIcatRun:
    def test_every_call_is_recorded(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """Command, offset, exit code and stderr of each call; one process_log row."""
        root, paths = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101, 102, 103])
        fake_subprocess(monkeypatch, failing={"102"})

        ok, _ = run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context,
                    evidence_conn=evidence_db)

        manifest = read_manifest(output_dir)
        assert manifest["extraction_mode"] == "icat"
        assert manifest["status"] == "partial"
        [row] = icat_rows(evidence_db)

        # The run's block, linked to the process_log row
        assert manifest["icat"] == {
            "path": ICAT,
            "version": VERSION,
            "image": IMAGE,
            "command_template": "icat [-o <offset>] <image> <inode>",
            "calls": 3,
            "failed_calls": 1,
            "timed_out_calls": 0,
            "copied": 2,
            "process_log_id": row["id"],
        }

        entries = entries_by_inode(manifest)
        for inode in ("101", "103"):
            assert entries[inode]["success"] is True
            assert entries[inode]["copy_status"] == "ok"
            assert entries[inode]["icat"] == {
                "command": [ICAT, "-o", str(PARTITION_1_SECTORS), IMAGE, inode],
                "offset_sectors": PARTITION_1_SECTORS,
                "exit_code": 0,
            }
        failed = entries["102"]
        assert failed["success"] is False
        assert failed["copy_status"] == "error"
        assert failed["icat"] == {
            "command": [ICAT, "-o", str(PARTITION_1_SECTORS), IMAGE, "102"],
            "offset_sectors": PARTITION_1_SECTORS,
            "exit_code": 1,
            "stderr": FAILED_STDERR,
        }

        # The process_log row
        assert row["evidence_id"] == case_context.evidence_id
        assert row["command"] == f"{ICAT} [-o <offset>] {IMAGE} <inode>"
        assert row["run_id"] == RUN_ID
        # Its own extractor name, as ingestion rows have <name>:ingest
        assert row["extractor_name"] == "cache_firefox:icat"
        assert row["extractor_version"] == CacheFirefoxExtractor().metadata.version
        assert row["log_file_path"] == str(output_dir / RUN_ID)
        assert row["started_at_utc"] and row["finished_at_utc"]
        assert row["exit_code"] == 1
        assert row["records_extracted"] == 2
        assert row["stderr"] == (
            f"inode 102 (partition 1, offset {PARTITION_1_SECTORS}): exit code 1: "
            f"{FAILED_STDERR.splitlines()[0]!r}"
        )
        assert json.loads(row["warnings_json"]) == {
            "tool": "icat",
            "path": ICAT,
            "version": VERSION,
            "image": IMAGE,
            "command_template": "icat [-o <offset>] <image> <inode>",
            "calls": 3,
            "failed_calls": 1,
            "timed_out_calls": 0,
            "copied": 2,
            "run_status": "partial",
            "manifest": "manifest.json",
        }

    def test_command_of_each_file_from_the_case_records(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """extracted_files gives each file's icat call; failed copies have status error."""
        root, paths = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101, 102])
        calls = fake_subprocess(monkeypatch, failing={"102"})

        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context, evidence_conn=evidence_db)

        evidence_db.row_factory = sqlite3.Row
        rows = {
            row["source_inode"]: dict(row) for row in evidence_db.execute(
                "SELECT * FROM extracted_files WHERE extractor_name = 'cache_firefox' "
                "AND run_id = ?", (RUN_ID,)
            )
        }
        assert set(rows) == {"101", "102"}
        assert rows["101"]["status"] == "ok"
        assert rows["102"]["status"] == "error"
        assert rows["102"]["error_message"] == FAILED_STDERR[:200]
        recorded = sorted(
            json.loads(row["metadata_json"])["icat"]["command"] for row in rows.values()
        )
        assert recorded == sorted(calls)
        assert json.loads(rows["102"]["metadata_json"])["icat"]["exit_code"] == 1
        assert json.loads(rows["102"]["metadata_json"])["icat"]["stderr"] == FAILED_STDERR

    def test_all_calls_succeed(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101, 102])
        fake_subprocess(monkeypatch)

        ok, _ = run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        assert ok
        manifest = read_manifest(output_dir)
        assert manifest["status"] == "ok"
        assert manifest["icat"]["failed_calls"] == 0
        # Without a connection in the config the run opens its own
        [row] = icat_rows(evidence_db)
        assert row["exit_code"] == 0
        assert row["stderr"] is None
        assert row["records_extracted"] == 2
        assert json.loads(row["warnings_json"])["run_status"] == "ok"

    def test_timeout_is_recorded(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101])
        fake_subprocess(monkeypatch, timing_out={"101"})

        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        manifest = read_manifest(output_dir)
        [entry] = manifest["files"]
        assert entry["icat"]["exit_code"] is None
        assert entry["icat"]["timed_out"] is True
        assert entry["icat"]["stderr"] == "icat: still reading"
        assert manifest["icat"]["timed_out_calls"] == 1
        [row] = icat_rows(evidence_db)
        assert row["exit_code"] == 1
        assert "inode 101 (partition 1, offset 2048): timed out" in row["stderr"]

    def test_failure_summary_is_limited(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """The row lists at most FAILURE_SUMMARY_LIMIT calls, the first ones in
        the order of partition and inode, whatever order they ended in; the
        manifest has all."""
        monkeypatch.setattr(icat_audit, "FAILURE_SUMMARY_LIMIT", 2)
        inodes = [104, 102, 103, 101]
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, inodes)
        fake_subprocess(monkeypatch, failing={str(i) for i in inodes})

        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context, worker_count=4)

        [row] = icat_rows(evidence_db)
        lines = row["stderr"].splitlines()
        assert len(lines) == 3
        assert lines[0].startswith("inode 101 ")
        assert lines[1].startswith("inode 102 ")
        assert lines[-1].startswith("... and 2 more failed call(s)")
        manifest = read_manifest(output_dir)
        assert all(e["icat"]["exit_code"] == 1 for e in manifest["files"])

    def test_stderr_control_characters_are_escaped_in_the_summary(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101])

        def run_icat(cmd, stdout=None, stderr=None, timeout=None, env=None):
            return subprocess.CompletedProcess(cmd, 1, stderr=b"bad\x1b[31m name\r")

        monkeypatch.setattr(icat_module.subprocess, "run", run_icat)
        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        [row] = icat_rows(evidence_db)
        assert "\x1b" not in row["stderr"] and "\r" not in row["stderr"]
        # The manifest keeps the stderr as icat wrote it
        [entry] = read_manifest(output_dir)["files"]
        assert entry["icat"]["stderr"] == "bad\x1b[31m name\r"

    def test_cancelled_run(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """The row is finished and manifest.partial.json has the block."""
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, list(range(101, 111)))
        cancel = threading.Event()
        fake_subprocess(monkeypatch, on_call=lambda n: cancel.set())
        callbacks = mock_callbacks()
        callbacks.is_cancelled = Mock(side_effect=cancel.is_set)

        ok, _ = run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context,
                    callbacks=callbacks, worker_count=1)

        assert not ok
        assert not (output_dir / RUN_ID / "manifest.json").exists()
        partial = read_manifest(output_dir, "manifest.partial.json")
        assert partial["status"] == "cancelled"
        [row] = icat_rows(evidence_db)
        assert partial["icat"]["process_log_id"] == row["id"]
        assert partial["icat"]["calls"] == len(partial["files"]) >= 1
        assert all("icat" in e for e in partial["files"])
        details = json.loads(row["warnings_json"])
        assert details["run_status"] == "cancelled"
        assert details["manifest"] == "manifest.partial.json"
        assert row["finished_at_utc"]

    def test_error_during_the_copy(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101, 102])
        fake_subprocess(monkeypatch)
        original = IcatExtractionStrategy.run

        def run_then_fail(self, files, context):
            original(self, files, context)
            raise RuntimeError("boom")

        monkeypatch.setattr(IcatExtractionStrategy, "run", run_then_fail)

        ok, _ = run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        assert not ok
        partial = read_manifest(output_dir, "manifest.partial.json")
        assert partial["status"] == "error"
        assert partial["icat"]["calls"] == 2
        [row] = icat_rows(evidence_db)
        assert row["exit_code"] == 0
        assert row["records_extracted"] == 2
        assert json.loads(row["warnings_json"])["run_status"] == "error"

    def test_row_that_cannot_be_written(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """The run goes on; a note says so; the manifest keeps the record."""
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101])
        fake_subprocess(monkeypatch)

        def locked(*args, **kwargs):
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(icat_audit, "create_process_log_enhanced", locked)

        ok, callbacks = run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        assert ok
        manifest = read_manifest(output_dir)
        assert manifest["status"] == "ok"
        note = (
            "The process_log row of the icat calls could not be created: "
            "OperationalError: database is locked; the manifest has the record of every call"
        )
        assert manifest["notes"] == [note]
        assert manifest["icat"]["process_log_id"] is None
        assert manifest["icat"]["calls"] == 1
        assert manifest["files"][0]["icat"]["exit_code"] == 0
        assert icat_rows(evidence_db) == []
        callbacks.on_log.assert_any_call(note, level="warning")

    def test_row_that_cannot_be_finished(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101])
        fake_subprocess(monkeypatch)

        def locked(*args, **kwargs):
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(icat_audit, "finalize_process_log_enhanced", locked)

        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        manifest = read_manifest(output_dir)
        assert manifest["status"] == "ok"
        assert manifest["notes"] == [
            "The process_log row of the icat calls could not be finished: "
            "OperationalError: database is locked; the manifest has the record of every call"
        ]
        [row] = icat_rows(evidence_db)
        assert manifest["icat"]["process_log_id"] == row["id"]
        assert row["finished_at_utc"] is None


    def test_copy_that_cannot_be_recorded_is_removed(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """icat exited 0, but the hash failed: the copy is removed, the entry
        has the error and the call's record; icat itself did not fail."""
        root, paths = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101, 102])
        fake_subprocess(monkeypatch)
        real_hashes = icat_module.compute_file_hashes

        def hashes(path):
            if path.name == Path(paths["101"]).name:
                raise OSError("read error")
            return real_hashes(path)

        monkeypatch.setattr(icat_module, "compute_file_hashes", hashes)

        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        manifest = read_manifest(output_dir)
        assert manifest["status"] == "partial"
        entries = entries_by_inode(manifest)
        failed = entries["101"]
        assert failed["success"] is False
        assert failed["error"] == "read error"
        assert failed["icat"]["exit_code"] == 0
        assert "extracted_path" not in failed
        assert not (output_dir / RUN_ID / Path(paths["101"]).name).exists()
        assert (output_dir / RUN_ID / entries["102"]["extracted_path"]).exists()
        assert manifest["icat"]["calls"] == 2
        assert manifest["icat"]["failed_calls"] == 0
        assert manifest["icat"]["copied"] == 1
        [row] = icat_rows(evidence_db)
        assert row["exit_code"] == 0
        assert row["stderr"] is None
        assert row["records_extracted"] == 1

    def test_row_is_not_a_successful_extraction(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """A cancelled run whose calls all exited 0 is not the last successful
        extraction of Firefox Cache (the row has its own extractor name)."""
        from core.process_log_service import get_last_successful_extraction

        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101, 102])
        cancel = threading.Event()
        fake_subprocess(monkeypatch, on_call=lambda n: cancel.set())
        callbacks = mock_callbacks()
        callbacks.is_cancelled = Mock(side_effect=cancel.is_set)

        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context,
            callbacks=callbacks, worker_count=1)

        [row] = icat_rows(evidence_db)
        assert row["exit_code"] == 0
        db_path = case_context.manager.evidence_db_path(
            case_context.evidence_id, case_context.evidence_label
        )
        assert get_last_successful_extraction(
            db_path, "cache_firefox", case_context.evidence_id
        ) is None

    def test_row_whose_commit_fails_is_not_kept(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_tool,
        monkeypatch,
    ):
        """A row that could not be committed is rolled back on the run's
        connection and not named in the manifest."""
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101])
        fake_subprocess(monkeypatch)

        class CommitFails:
            def __init__(self, conn):
                self._conn = conn

            def commit(self):
                raise sqlite3.OperationalError("disk I/O error")

            def __getattr__(self, name):
                return getattr(self._conn, name)

        run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context,
            evidence_conn=CommitFails(evidence_db))

        manifest = read_manifest(output_dir)
        assert manifest["icat"]["process_log_id"] is None
        assert manifest["notes"] == [
            "The process_log row of the icat calls could not be created: "
            "OperationalError: disk I/O error; the manifest has the record of every call"
        ]
        evidence_db.commit()
        assert icat_rows(evidence_db) == []


# ---------------------------------------------------------------------------
# Runs without icat
# ---------------------------------------------------------------------------


class TestWithoutIcat:
    def test_sequential_run_has_no_icat_record(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        monkeypatch.setattr(cache_extractor, "icat_available", lambda: False)
        root, _ = add_entries(tmp_path, evidence_db, case_context.evidence_id, [101])
        monkeypatch.setattr(
            CacheFirefoxExtractor, "_select_strategy",
            lambda self, evidence_fs, files, worker_count: SequentialExtractionStrategy(),
        )

        ok, _ = run(PartitionFS(root, 1, EWF_PATHS), output_dir, case_context)

        assert ok
        manifest = read_manifest(output_dir)
        assert "icat" not in manifest
        [entry] = manifest["files"]
        assert entry["copy_status"] == "ok"
        assert "icat" not in entry
        assert icat_rows(evidence_db) == []


# ---------------------------------------------------------------------------
# extracted_files
# ---------------------------------------------------------------------------


class TestExtractedFilesStatus:
    def test_failed_entry_is_stored_as_error(self, evidence_db, case_context):
        entries = [
            ExtractionResult(success=True, source_path="a/ok", extracted_path="ok",
                             partition_index=1, inode=7).to_dict(),
            ExtractionResult(success=False, source_path="a/failed", error="read error",
                             partition_index=1).to_dict(),
        ]
        record_browser_files(
            evidence_conn=evidence_db,
            evidence_id=case_context.evidence_id,
            run_id=RUN_ID,
            extractor_name="cache_firefox",
            extractor_version="test",
            manifest_data={"files": entries},
            callbacks=mock_callbacks(),
        )
        evidence_db.row_factory = sqlite3.Row
        rows = {
            row["source_path"]: dict(row) for row in evidence_db.execute(
                "SELECT source_path, status, error_message, metadata_json FROM extracted_files"
            )
        }
        assert rows["/a/ok"]["status"] == "ok"
        failed = rows["/a/failed"]
        assert failed["status"] == "error"
        assert failed["error_message"] == "read error"
        assert failed["metadata_json"] is None

    def test_manifest_without_copy_status_is_unchanged(self, evidence_db, case_context):
        """Manifests of earlier versions: entries without copy_status stay ok."""
        record_browser_files(
            evidence_conn=evidence_db,
            evidence_id=case_context.evidence_id,
            run_id=RUN_ID,
            extractor_name="cache_firefox",
            extractor_version="test",
            manifest_data={"files": [{"source_path": "a/old", "success": False, "error": "x"}]},
            callbacks=mock_callbacks(),
        )
        [status] = evidence_db.execute("SELECT status FROM extracted_files").fetchone()
        assert status == "ok"
