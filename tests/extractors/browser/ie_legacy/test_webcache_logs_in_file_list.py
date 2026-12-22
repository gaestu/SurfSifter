"""IE / Edge WebCache: the log files of a database come from the file list (issue #163).

The ESE log and journal files beside a ``WebCacheV01.dat`` were read by
fixed names and searched with ``iter_paths`` on the partition: a search of
the file system, not a lookup in the file list. A log that could not be read
was passed over without a note, and the numbered logs and the reserved
journal files were recorded without the leading ``/`` of the database path.

Now:

- the log and journal files are looked up in the file list, in the folder of
  the database and on its partition (on a folder evidence the rows without a
  partition number, 0, -1 or no value, are the one file system); the
  extractor makes no ``iter_paths`` call and copies no file that the file
  list does not have;
- every listed log is copied and recorded with size and hashes, its path in
  the form of the database path;
- a listed log that cannot be copied is a failed copy: an entry and a note
  that name it, the run ends ``partial``, the database and the other logs are
  copied;
- the logs of a database that cannot be copied are named as failed copies,
  those of a partition that cannot be read as skipped files;
- a database that was copied and has no logs in the file list runs ``ok``
  with a note;
- a failed query of the logs ends the run with an error, as a failed search
  for the databases does.
"""
from __future__ import annotations

import hashlib
import json
import logging
import posixpath
from unittest.mock import Mock

from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import has_reusable_output
from extractors.browser.ie_legacy.webcache import IEWebCacheExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    FileListFailure,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

FOLDER = "Users/alice/AppData/Local/Microsoft/Windows/WebCache"
DATABASE = f"/{FOLDER}/WebCacheV01.dat"
# Each kind of file the extractor copies, with the artifact type of its entry
LOGS = {
    "V01.log": "webcache_log",
    "V01.chk": "webcache_log",
    "V01tmp.log": "webcache_log",
    "WebCacheV01.jfm": "webcache_log",
    "V0100001.log": "webcache_log",
    "V0100002.log": "webcache_log",
    "V01res00001.jrs": "webcache_reserved_log",
    "V01res00002.jrs": "webcache_reserved_log",
}


class NoSearchFS(PartitionFS):
    """A partition that fails the test when it is searched."""

    def iter_paths(self, glob_pattern: str):
        pytest.fail(f"iter_paths called with {glob_pattern!r}")

    def walk_directory(self, dir_path: str):
        pytest.fail(f"walk_directory called with {dir_path!r}")


class NoSearchDirectory(MountedFS):
    """Folder evidence (no EWF paths) that fails the test when it is searched."""

    def iter_paths(self, glob_pattern: str):
        pytest.fail(f"iter_paths called with {glob_pattern!r}")

    def walk_directory(self, dir_path: str):
        pytest.fail(f"walk_directory called with {dir_path!r}")


class FailingReadFS(NoSearchFS):
    """A partition on which reading some paths raises ``errors[path]``
    (the listed read of #227 reads through ``open_for_stream``)."""

    errors: dict = {}

    def open_for_stream(self, path: str, *args, **kwargs):
        error = self.errors.get(path)
        if error is not None:
            raise error
        return super().open_for_stream(path, *args, **kwargs)


def content(name: str, label: str = "partition 1") -> bytes:
    return f"{name} of {label}".encode()


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def evidence(tmp_path, monkeypatch):
    """Partitions 1 and 2 of an image, partition 1 open; each fails the test when searched.

    Returns the roots, the open partition and the dict of the partitions the
    run opens (by index).
    """
    roots = make_partition_roots(tmp_path)
    opened = patch_open_ewf_partition(monkeypatch, roots, fs_class=FailingReadFS)
    monkeypatch.setattr(FailingReadFS, "errors", {})
    return roots, FailingReadFS(roots[1], 1, EWF_PATHS), opened


def write_folder(root, names, label="partition 1", folder=FOLDER):
    write_file(root, f"{folder}/WebCacheV01.dat", content("WebCacheV01.dat", label))
    for name in names:
        write_file(root, f"{folder}/{name}", content(name, label))


def list_files(conn, evidence_id, names, partition=1, folder=FOLDER):
    for name in names:
        add_to_file_list(conn, evidence_id, f"/{folder}/{name}", partition)


def run(evidence, conn, case_context, tmp_path, callbacks=None, fs=None):
    fs = fs or evidence[1]
    output_dir = tmp_path / "output"
    callbacks = callbacks or mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
    }
    extractor = IEWebCacheExtractor()
    ok = extractor.run_extraction(fs, output_dir, config, callbacks)
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return ok, manifest, output_dir, callbacks, extractor


def entries_by_path(manifest):
    return {entry["logical_path"]: entry for entry in manifest["files"]}


def test_logs_found_through_the_file_list_are_copied(
    evidence, evidence_db, case_context, tmp_path, collector
):
    roots, open_fs, opened = evidence
    write_folder(roots[1], LOGS)
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", *LOGS])

    ok, manifest, output_dir, _, _ = run(evidence, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "ok"
    assert not [note for note in manifest["notes"] if "listed" in note]
    entries = entries_by_path(manifest)
    database = entries[DATABASE]
    assert database["file_type"] == "database"
    # Each kind once, with the path in the form of the database path
    assert sorted(entries) == sorted([DATABASE, *(f"/{FOLDER}/{name}" for name in LOGS)])
    for name, artifact_type in LOGS.items():
        entry = entries[f"/{FOLDER}/{name}"]
        assert posixpath.dirname(entry["logical_path"]) == posixpath.dirname(database["logical_path"])
        assert entry["copy_status"] == "ok"
        assert entry["artifact_type"] == artifact_type
        assert entry["file_type"] == "log"
        assert entry["partition_index"] == 1
        assert entry["user"] == "alice"
        copy = (output_dir / entry["extracted_path"]).read_bytes()
        assert copy == content(name)
        assert entry["size_bytes"] == len(copy)
        assert entry["md5"] == hashlib.md5(copy).hexdigest()
        assert entry["sha256"] == hashlib.sha256(copy).hexdigest()
    # The fixed names first, then the numbered logs, then the journals
    assert [entry["logical_path"].rsplit("/", 1)[1] for entry in manifest["files"]] == [
        "WebCacheV01.dat", "V01.log", "V01.chk", "V01tmp.log", "WebCacheV01.jfm",
        "V0100001.log", "V0100002.log", "V01res00001.jrs", "V01res00002.jrs",
    ]
    collector.report_discovered.assert_any_call(
        case_context.evidence_id, "ie_webcache", log_files=len(LOGS)
    )
    collector.report_failed.assert_not_called()
    # Read by the paths of the file list, without a search
    assert sorted(open_fs.read_paths) == sorted(
        [DATABASE, *(f"/{FOLDER}/{name}" for name in LOGS)]
    )


@pytest.mark.parametrize(
    "error, unexpected",
    [(OSError("I/O error"), False), (RuntimeError("bad attribute"), True)],
    ids=["read-error", "unexpected-error"],
)
def test_log_that_cannot_be_read_is_a_failed_copy(
    error, unexpected, evidence, evidence_db, case_context, tmp_path, collector, caplog
):
    roots, _, _ = evidence
    names = ["V01.log", "V0100001.log", "V01res00001.jrs"]
    write_folder(roots[1], names)
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", *names])
    failing = f"/{FOLDER}/V0100001.log"
    FailingReadFS.errors = {failing: error}

    with caplog.at_level(logging.WARNING):
        ok, manifest, output_dir, callbacks, extractor = run(
            evidence, evidence_db, case_context, tmp_path
        )

    assert ok is True
    assert manifest["status"] == "partial"
    entries = entries_by_path(manifest)
    # The file is named in the manifest, with its own path ...
    failed = entries[failing]
    assert failed["copy_status"] == "error"
    assert failed["error"] == str(error)
    assert failed["file_type"] == "log"
    assert failed["partition_index"] == 1
    assert "extracted_path" not in failed
    assert f"Failed to copy {failing} (partition 1): {error}" in manifest["notes"]
    assert not [note for note in manifest["notes"] if DATABASE + " (" in note]
    # ... and the database and the other logs are copied
    for path in (DATABASE, f"/{FOLDER}/V01.log", f"/{FOLDER}/V01res00001.jrs"):
        assert entries[path]["copy_status"] == "ok"
        assert (output_dir / entries[path]["extracted_path"]).exists()
    collector.report_failed.assert_called_once_with(
        case_context.evidence_id, "ie_webcache", log_files=1
    )
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "ie_webcache", status="partial"
    )
    # An unexpected error is logged with its traceback, not in the message
    with_traceback = [record for record in caplog.records if record.exc_info]
    if unexpected:
        assert [record.exc_info[1] for record in with_traceback] == [error]
        assert "Traceback" not in with_traceback[0].getMessage()
    else:
        assert with_traceback == []
    # The failed log is not one the ingestion looks for
    ingest_callbacks = mock_callbacks()
    extractor.run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, ingest_callbacks,
    )
    ingest_callbacks.on_error.assert_not_called()


def test_database_without_logs_in_the_file_list_runs_ok_with_a_note(
    evidence, evidence_db, case_context, tmp_path, collector
):
    roots, _, _ = evidence
    write_folder(roots[1], [])
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat"])

    ok, manifest, _, _, _ = run(evidence, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "ok"
    assert [entry["logical_path"] for entry in manifest["files"]] == [DATABASE]
    assert manifest["notes"] == [
        f"No log or journal files of {DATABASE} (partition 1) are listed in the file list"
    ]


def test_log_that_is_not_in_the_file_list_is_not_copied(
    evidence, evidence_db, case_context, tmp_path, collector
):
    """On the partition, but not in the file list (or only as deleted): not copied."""
    roots, open_fs, opened = evidence
    write_folder(roots[1], LOGS)
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", "V01.chk", "V01.log"])
    # V01.log is listed as deleted only
    evidence_db.execute(
        "UPDATE file_list SET deleted = 1 WHERE file_name = 'V01.log' AND evidence_id = ?",
        (case_context.evidence_id,),
    )
    evidence_db.commit()

    ok, manifest, _, _, _ = run(evidence, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "ok"
    assert [entry["logical_path"] for entry in manifest["files"]] == [
        DATABASE, f"/{FOLDER}/V01.chk",
    ]
    assert sorted(open_fs.read_paths) == sorted([DATABASE, f"/{FOLDER}/V01.chk"])


def test_logs_of_another_folder_or_partition_are_not_taken(
    evidence, evidence_db, case_context, tmp_path, collector
):
    roots, open_fs, opened = evidence
    write_folder(roots[1], ["V01.log", "V0100001.log"])
    write_folder(roots[1], ["V0100009.log"], folder=f"{FOLDER}/V01old")
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", "V01.log"])
    # A folder below, and the same folder on partition 2 (without a database)
    list_files(evidence_db, case_context.evidence_id, ["V0100009.log"], folder=f"{FOLDER}/V01old")
    list_files(evidence_db, case_context.evidence_id, ["V0100001.log"], partition=2)

    ok, manifest, _, _, _ = run(evidence, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "ok"
    assert [entry["logical_path"] for entry in manifest["files"]] == [
        DATABASE, f"/{FOLDER}/V01.log",
    ]
    assert 2 not in opened


def test_logs_are_read_from_the_partition_of_their_database(
    evidence, evidence_db, case_context, tmp_path, collector
):
    roots, open_fs, opened = evidence
    write_folder(roots[1], ["V01.log"], label="partition 1")
    write_folder(roots[2], ["V01.log"], label="partition 2")
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", "V01.log"], partition=2)

    ok, manifest, output_dir, _, _ = run(evidence, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "ok"
    log = entries_by_path(manifest)[f"/{FOLDER}/V01.log"]
    assert log["partition_index"] == 2
    assert (output_dir / log["extracted_path"]).read_bytes() == content("V01.log", "partition 2")
    assert opened[2].read_paths == [DATABASE, f"/{FOLDER}/V01.log"]


def test_failed_query_of_the_logs_ends_the_run_with_error(
    evidence, evidence_db, case_context, tmp_path, collector
):
    """No silent "no logs": the run ends as a failed search for the databases does."""
    roots, open_fs, opened = evidence
    write_folder(roots[1], ["V01.log"])
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", "V01.log"])
    conn = FileListFailure(evidence_db, fail=lambda sql: "file_name LIKE" in sql)

    ok, manifest, _, callbacks, _ = run(evidence, conn, case_context, tmp_path)

    assert conn.raised
    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["files"] == []
    assert manifest["notes"] == [
        "File list discovery for WebCache log files failed (database error): database is locked"
    ]
    callbacks.on_error.assert_called_once()
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "ie_webcache", status="error"
    )
    assert opened == {}


def test_cancel_while_the_logs_are_copied(
    evidence, evidence_db, case_context, tmp_path, collector
):
    roots, _, _ = evidence
    write_folder(roots[1], LOGS)
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", *LOGS])
    callbacks = mock_callbacks()
    answers = iter([False, False, False])  # the database, the first two logs
    callbacks.is_cancelled = Mock(side_effect=lambda: next(answers, True))

    ok, manifest, output_dir, _, extractor = run(
        evidence, evidence_db, case_context, tmp_path, callbacks=callbacks
    )

    assert manifest["status"] == "cancelled"
    assert f"Extraction cancelled while copying the log files of {DATABASE}" in manifest["notes"]
    assert [entry["logical_path"].rsplit("/", 1)[1] for entry in manifest["files"]] == [
        "WebCacheV01.dat", "V01.log", "V01.chk",
    ]
    assert has_reusable_output(extractor, output_dir) is False
    collector.finish_run.assert_called_once_with(
        case_context.evidence_id, "ie_webcache", status="cancelled"
    )


# -- folder evidence: rows without a partition number are one file system ------

@pytest.mark.parametrize(
    "database_partition, log_rows",
    [
        (0, [("V01.log", -1), ("V01.chk", -1)]),
        (None, [("V01.log", -1), ("V01.chk", -1)]),
        (0, [("V01.log", 0), ("V0100001.log", -1)]),
        (-1, [("V01.log", 0), ("V01.chk", None)]),
        # The same file listed twice is copied once
        (0, [("V01.log", 0), ("V01.log", -1)]),
    ],
    ids=["db-0-logs-minus-1", "db-null-logs-minus-1", "mixed-0-and-minus-1",
         "db-minus-1-logs-0-and-null", "one-file-listed-twice"],
)
def test_folder_evidence_pairs_rows_without_a_partition_number(
    database_partition, log_rows, evidence, evidence_db, case_context, tmp_path, collector
):
    folder_root = tmp_path / "folder"
    names = sorted({name for name, _ in log_rows})
    write_folder(folder_root, names, label="the folder")
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat"], partition=database_partition)
    for name, partition in log_rows:
        list_files(evidence_db, case_context.evidence_id, [name], partition=partition)

    ok, manifest, output_dir, _, _ = run(
        evidence, evidence_db, case_context, tmp_path, fs=NoSearchDirectory(folder_root)
    )

    assert ok is True
    assert manifest["status"] == "ok"
    assert not [note for note in manifest["notes"] if "listed" in note]
    expected_partition = 0 if database_partition is None else database_partition
    logs = [entry for entry in manifest["files"] if entry["file_type"] == "log"]
    assert sorted(entry["logical_path"] for entry in logs) == [f"/{FOLDER}/{name}" for name in names]
    for entry in logs:
        assert entry["copy_status"] == "ok"
        # The partition of the database
        assert entry["partition_index"] == expected_partition
        name = entry["logical_path"].rsplit("/", 1)[1]
        assert (output_dir / entry["extracted_path"]).read_bytes() == content(name, "the folder")


def test_image_keeps_partition_0_and_minus_1_apart(
    evidence_db, case_context, tmp_path, monkeypatch, collector
):
    """On an image, 0 and -1 are two partition numbers: a log at -1 is not one of partition 0."""
    roots = {0: tmp_path / "partition0", -1: tmp_path / "partition-1"}
    for root in roots.values():
        root.mkdir()
    opened = patch_open_ewf_partition(monkeypatch, roots, fs_class=FailingReadFS)
    monkeypatch.setattr(FailingReadFS, "errors", {})
    write_folder(roots[0], ["V01.log"])
    write_folder(roots[-1], ["V01.log"])
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat"], partition=0)
    list_files(evidence_db, case_context.evidence_id, ["V01.log"], partition=-1)
    open_fs = FailingReadFS(roots[0], 0, EWF_PATHS)

    ok, manifest, _, _, _ = run(
        (roots, open_fs, opened), evidence_db, case_context, tmp_path
    )

    assert ok is True
    assert manifest["status"] == "ok"
    assert [entry["logical_path"] for entry in manifest["files"]] == [DATABASE]
    assert manifest["notes"] == [
        f"No log or journal files of {DATABASE} (partition 0) are listed in the file list"
    ]
    assert open_fs.read_paths == [DATABASE]
    assert opened == {}


# -- logs of a database that is not copied ---------------------------------------

def test_logs_of_a_database_that_cannot_be_copied_are_failed_copies(
    evidence, evidence_db, case_context, tmp_path, collector
):
    roots, open_fs, _ = evidence
    names = ["V01.log", "V0100001.log"]
    write_folder(roots[1], names)
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", *names])
    FailingReadFS.errors = {DATABASE: OSError("I/O error")}

    ok, manifest, _, _, _ = run(evidence, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "partial"
    assert manifest["files"] == []
    reason = "the database they belong to could not be copied"
    assert manifest["failed_files"] == [
        {"logical_path": f"/{FOLDER}/{name}", "partition_index": 1, "reason": reason}
        for name in names
    ]
    assert (
        f"Failed to copy 2 WebCache log or journal file(s) on partition 1: {reason}"
        in manifest["notes"]
    )
    assert f"Failed to copy {DATABASE} (partition 1): I/O error" in manifest["notes"]
    # The logs are not read
    assert open_fs.read_paths == []
    collector.report_failed.assert_any_call(case_context.evidence_id, "ie_webcache", files=1)
    collector.report_failed.assert_any_call(case_context.evidence_id, "ie_webcache", log_files=2)
    assert collector.report_failed.call_count == 2


def test_logs_of_a_partition_that_cannot_be_read_are_skipped(
    evidence_db, case_context, tmp_path, collector
):
    """Folder evidence with rows of partition 2: the partition cannot be opened."""
    folder_root = tmp_path / "folder"
    names = ["V01.log", "V01res00001.jrs"]
    write_folder(folder_root, names, label="the folder")
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", *names], partition=2)
    directory = NoSearchDirectory(folder_root)

    ok, manifest, _, _, _ = run(
        None, evidence_db, case_context, tmp_path, fs=directory
    )

    assert ok is True
    assert manifest["status"] == "partial"
    assert manifest["files"] == []
    skipped = {entry["logical_path"]: entry for entry in manifest["skipped_files"]}
    assert sorted(skipped) == sorted([DATABASE, *(f"/{FOLDER}/{name}" for name in names)])
    assert all(entry["partition_index"] == 2 for entry in skipped.values())
    assert any(
        note.startswith("Skipped 2 WebCache log or journal file(s) on partition 2: ")
        for note in manifest["notes"]
    )
    assert any(
        note.startswith("Skipped 1 WebCache database(s) on partition 2: ")
        for note in manifest["notes"]
    )
    collector.report_failed.assert_not_called()


# -- a failed write --------------------------------------------------------------

def test_failed_write_of_a_log_leaves_no_file_and_frees_its_name(
    evidence, evidence_db, case_context, tmp_path, monkeypatch, collector
):
    """The copy of V0100001.log fails while it is written. Its partial file is
    removed and its name given free: v0100001.log, whose copy has the same
    name without regard to case, gets that name and not a numbered one."""
    roots, _, _ = evidence
    names = ["V0100001.log", "v0100001.log"]
    write_folder(roots[1], names)
    list_files(evidence_db, case_context.evidence_id, ["WebCacheV01.dat", *names])
    write_bytes = Path.write_bytes

    def failing_write(path, data):
        if path.name.endswith("_V0100001.log"):
            write_bytes(path, data[:3])
            raise OSError("No space left on device")
        return write_bytes(path, data)

    monkeypatch.setattr(Path, "write_bytes", failing_write)

    ok, manifest, output_dir, _, _ = run(evidence, evidence_db, case_context, tmp_path)

    assert ok is True
    assert manifest["status"] == "partial"
    entries = entries_by_path(manifest)
    failed = entries[f"/{FOLDER}/V0100001.log"]
    assert failed["copy_status"] == "error"
    assert failed["error"] == "No space left on device"
    assert not [path for path in output_dir.iterdir() if path.name.endswith("_V0100001.log")]
    copied = entries[f"/{FOLDER}/v0100001.log"]
    assert copied["copy_status"] == "ok"
    assert Path(copied["extracted_path"]).name.endswith("_v0100001.log")
    assert (output_dir / copied["extracted_path"]).read_bytes() == content("v0100001.log")


def test_webcache_is_extract_only():
    """The files it copies are ingested by the four IE/Edge Legacy extractors that read them."""
    from extractors.browser.ie_legacy.webcache.extractor import IEWebCacheExtractor

    metadata = IEWebCacheExtractor().metadata

    assert metadata.can_extract is True
    assert metadata.can_ingest is False
