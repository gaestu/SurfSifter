"""File list of directory evidence, made by a folder walk (issue #146).

``fls`` reads a disk image, not a folder. For a folder the File List
extractor walks the folder and writes one row per regular file, with the
columns of an fls row. The extractors that use the file list then read a
folder as they read an image.

- rows: path with a leading ``/``, name, extension, size, no partition
  number (-1), ``import_source`` ``folder``, not deleted, no inode, no hash;
- file times: stored only when the folder was added with the statement that
  its times are the original times (``folder_evidence_options``); else, and
  for a folder without that record, they are empty;
- the accessed time: stored only on top of that, for a folder that was on a
  read-only file system when it was added and is on one at the run
  (elsewhere reading updates it);
- a repeated run adds only new files; rows that are there stay;
- links are not followed; they and special files are named in the run log
  and in ``manifest.json`` and do not change the status;
- an unreadable folder or a name that cannot be stored makes the run
  ``partial`` (statistics and ``manifest.json``);
- a failed walk ends as ``error``, a cancelled one as ``cancelled``; the rows
  written before stay;
- SleuthKit is not needed for a folder;
- Cancel also works in a tree with few files (checked when a folder is
  entered);
- a file that an older version listed with partition 0 is not listed again;
- ``manifest.json`` names the folder the path resolves to, and a run on a
  folder that is no longer the one that was added says so;
- the texts for the status row and the dialog name what could not be read.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

import extractors.system.file_list.extractor as extractor_module
import extractors.system.file_list.folder_generator as folder_module
from core.database import get_folder_evidence_options, set_folder_evidence_options
from core.evidence_fs import MountedFS
from extractors.system.file_list import (
    FolderFileListGenerator,
    FolderGenerationResult,
    SystemFileListExtractor,
)
from extractors.system.file_list.run_status import (
    FOLDER_SOURCE,
    folder_incomplete_text,
    incomplete_cause_text,
    is_folder_manifest,
    last_run_text,
    left_out_text,
)
from extractors.system.file_list.sleuthkit_generator import FILE_LIST_INDEXES, GenerationCancelled

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="POSIX file system features")
not_root = pytest.mark.skipif(
    hasattr(os, "geteuid") and os.geteuid() == 0, reason="root reads every folder"
)

RECORDED = "2026-12-05T10:00:00Z"
MTIME = 1_500_000_000  # 2017-07-14T02:40:00Z
ATIME = 1_600_000_000  # 2020-09-13T12:26:40Z


class RecordingCallbacks:
    def __init__(self, cancel_after_steps: int | None = None) -> None:
        self.errors: list[tuple[str, str]] = []
        self.logs: list[tuple[str, str]] = []
        self.steps: list[str] = []
        self._cancel_after_steps = cancel_after_steps

    def on_step(self, step_name):
        self.steps.append(step_name)

    def on_progress(self, current, total, message=""):  # noqa: ARG002
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error, details=""):
        self.errors.append((error, details))

    def is_cancelled(self):
        return self._cancel_after_steps is not None and len(self.steps) >= self._cancel_after_steps

    def text(self) -> str:
        return "\n".join(message for _level, message in self.logs)

    def warnings(self) -> list[str]:
        return [message for level, message in self.logs if level == "warning"]


def write(root: Path, rel_path: str, content: bytes = b"x") -> Path:
    path = root / rel_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    os.utime(path, (ATIME, MTIME))
    return path


def rows(conn, columns: str = "file_path") -> list[tuple]:
    return [tuple(row) for row in conn.execute(f"SELECT {columns} FROM file_list ORDER BY file_path")]


def index_names(conn) -> set[str]:
    return {
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='file_list'"
        )
    }


@pytest.fixture
def root(tmp_path) -> Path:
    folder = tmp_path / "folder evidence"
    folder.mkdir()
    return folder


@pytest.fixture
def folder_fs(root) -> MountedFS:
    write(root, "Users/alice/AppData/Local/Google/Chrome/User Data/Default/History", b"12345")
    write(root, "Users/alice/NTUSER.DAT", b"regf")
    write(root, "Windows/System32/config/SOFTWARE", b"regf-software")
    write(root, "readme.TXT", b"")
    return MountedFS(root)


@pytest.fixture
def extractor():
    return SystemFileListExtractor()


@pytest.fixture
def collector(monkeypatch):
    stub = Mock()
    monkeypatch.setattr(SystemFileListExtractor, "_get_statistics_collector", lambda self: stub)
    return stub


@pytest.fixture
def no_sleuthkit(monkeypatch):
    """SleuthKit is not installed; a folder does not need it."""
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: None)


@pytest.fixture
def config(case_context, evidence_db):
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


@pytest.fixture
def run(extractor, collector, no_sleuthkit, config, tmp_path):
    """Run the File List extractor on a folder; returns (returned, callbacks, manifest or None)."""
    output_dir = tmp_path / "output" / "file_list"

    def _run(evidence_fs, callbacks=None):
        callbacks = callbacks or RecordingCallbacks()
        returned = extractor.run_extraction(evidence_fs, output_dir, config, callbacks)
        manifest_path = output_dir / "manifest.json"
        manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else None
        return returned, callbacks, manifest

    return _run


# ---------------------------------------------------------------------------
# The generator
# ---------------------------------------------------------------------------

def test_rows_have_the_columns_of_an_fls_row(folder_fs, evidence_db, case_context):
    evidence_id = case_context.evidence_id

    result = FolderFileListGenerator(evidence_db, evidence_id, folder_fs).generate()

    assert result.success is True
    assert (result.files_seen, result.total_files, result.entries) == (4, 4, 4)
    assert result.file_times == "not_stored"
    assert rows(
        evidence_db,
        "evidence_id, file_path, file_name, extension, size_bytes, partition_index, "
        "import_source, deleted, inode, md5_hash, sha1_hash, sha256_hash, "
        "created_ts, modified_ts, accessed_ts",
    ) == [
        (evidence_id, "/Users/alice/AppData/Local/Google/Chrome/User Data/Default/History",
         "History", None, 5, -1, "folder", 0, None, None, None, None, None, None, None),
        (evidence_id, "/Users/alice/NTUSER.DAT",
         "NTUSER.DAT", ".dat", 4, -1, "folder", 0, None, None, None, None, None, None, None),
        (evidence_id, "/Windows/System32/config/SOFTWARE",
         "SOFTWARE", None, 13, -1, "folder", 0, None, None, None, None, None, None, None),
        (evidence_id, "/readme.TXT",
         "readme.TXT", ".txt", 0, -1, "folder", 0, None, None, None, None, None, None, None),
    ]
    [timestamp] = {row[0] for row in rows(evidence_db, "import_timestamp")}
    assert timestamp.endswith("Z") and len(timestamp) == 20


def test_file_times_are_stored_only_when_asked(folder_fs, evidence_db, case_context):
    result = FolderFileListGenerator(
        evidence_db, case_context.evidence_id, folder_fs,
        store_file_times=True, store_accessed_time=True,
    ).generate()
    assert (result.file_times, result.accessed_time) == ("stored", "stored")

    times = dict(
        (row[0], row[1:]) for row in rows(evidence_db, "file_name, modified_ts, accessed_ts, created_ts")
    )
    modified, accessed, created = times["NTUSER.DAT"]
    assert modified == "2017-07-14T02:40:00Z"
    assert accessed == "2020-09-13T12:26:40Z"
    # The created time only where the platform reports one for a file
    assert created is None or (created.endswith("Z") and len(created) == 20)


def test_accessed_time_is_left_empty_unless_asked(folder_fs, evidence_db, case_context):
    result = FolderFileListGenerator(
        evidence_db, case_context.evidence_id, folder_fs, store_file_times=True
    ).generate()

    assert (result.file_times, result.accessed_time) == ("stored", "not_stored")
    assert {row for row in rows(evidence_db, "modified_ts, accessed_ts")} == {("2017-07-14T02:40:00Z", None)}


def test_accessed_time_is_never_stored_without_the_other_times(folder_fs, evidence_db, case_context):
    result = FolderFileListGenerator(
        evidence_db, case_context.evidence_id, folder_fs,
        store_file_times=False, store_accessed_time=True,
    ).generate()

    assert (result.file_times, result.accessed_time) == ("not_stored", "not_stored")
    assert {row for row in rows(evidence_db, "modified_ts, accessed_ts, created_ts")} == {(None, None, None)}


def test_a_repeated_run_adds_only_new_files_and_keeps_the_rows(folder_fs, root, evidence_db, case_context):
    generator = FolderFileListGenerator(evidence_db, case_context.evidence_id, folder_fs)
    generator.generate()
    evidence_db.execute("UPDATE file_list SET md5_hash = 'kept' WHERE file_name = 'NTUSER.DAT'")
    evidence_db.commit()
    before = rows(evidence_db, "id, file_path")

    write(root, "Users/bob/NTUSER.DAT")
    result = generator.generate()

    assert (result.files_seen, result.total_files, result.entries) == (5, 1, 5)
    after = rows(evidence_db, "id, file_path")
    assert [row for row in after if row in before] == before
    assert len(after) == 5
    assert rows(evidence_db, "md5_hash")[1] == ("kept",)


def test_rows_of_other_partitions_and_evidences_stay(folder_fs, evidence_db, case_context):
    evidence_db.executemany(
        "INSERT INTO file_list (evidence_id, file_path, file_name, import_source, import_timestamp, "
        "partition_index) VALUES (?, ?, 'x', 'fls', ?, ?)",
        [
            (case_context.evidence_id, "/readme.TXT", RECORDED, 2),
            (case_context.evidence_id + 1, "/other", RECORDED, -1),
        ],
    )
    evidence_db.commit()

    result = FolderFileListGenerator(evidence_db, case_context.evidence_id, folder_fs).generate()

    # entries counts the folder's rows of this evidence only
    assert (result.total_files, result.entries) == (4, 4)
    assert evidence_db.execute("SELECT COUNT(*) FROM file_list").fetchone()[0] == 6


def test_indexes_are_there_after_the_walk(folder_fs, evidence_db, case_context):
    FolderFileListGenerator(evidence_db, case_context.evidence_id, folder_fs).generate()

    names = index_names(evidence_db)
    # The unique key of #159; the former path-only index is gone
    assert "idx_file_list_unique_entry" in names
    assert "idx_file_list_unique_path" not in names
    assert set(FILE_LIST_INDEXES) <= names


def test_batches_and_progress(root, evidence_db, case_context, monkeypatch):
    for number in range(25):
        write(root, f"dir/file_{number:02d}.bin")
    monkeypatch.setattr(FolderFileListGenerator, "BATCH_SIZE", 10)
    monkeypatch.setattr(FolderFileListGenerator, "PROGRESS_EVERY", 5)
    progress: list[int] = []

    result = FolderFileListGenerator(evidence_db, case_context.evidence_id, MountedFS(root)).generate(
        progress_callback=lambda files, message: progress.append(files)
    )

    assert result.entries == 25
    assert progress == [0, 5, 10, 15, 20, 25]


def test_cancel_keeps_the_rows_written_and_recreates_the_indexes(root, evidence_db, case_context, monkeypatch):
    for number in range(25):
        write(root, f"dir/file_{number:02d}.bin")
    monkeypatch.setattr(FolderFileListGenerator, "BATCH_SIZE", 10)
    monkeypatch.setattr(FolderFileListGenerator, "PROGRESS_EVERY", 5)

    def progress(files, message):
        if files >= 15:
            raise InterruptedError("cancelled")

    with pytest.raises(GenerationCancelled) as raised:
        FolderFileListGenerator(evidence_db, case_context.evidence_id, MountedFS(root)).generate(
            progress_callback=progress
        )

    result = raised.value.result
    assert result.cancelled is True and result.success is False
    assert result.entries == 10 == len(rows(evidence_db))
    assert set(FILE_LIST_INDEXES) <= index_names(evidence_db)


def test_an_error_in_the_walk_is_a_failed_result(folder_fs, evidence_db, case_context, monkeypatch):
    def broken(self, on_left_out=None, on_folder=None):
        yield from ()
        raise RuntimeError("the folder went away\nsecond line")

    monkeypatch.setattr(MountedFS, "walk_files", broken)

    result = FolderFileListGenerator(evidence_db, case_context.evidence_id, folder_fs).generate()

    assert result.success is False and result.cancelled is False
    assert "the folder went away" in result.error_message
    assert "\n" not in result.error_message


def test_cancel_is_checked_when_a_folder_is_entered(root, evidence_db, case_context, monkeypatch):
    """A tree with few files: the file count alone would never reach a progress report."""
    for number in range(30):
        (root / f"dir_{number:02d}" / "sub").mkdir(parents=True)
    write(root, "dir_00/file.bin")
    monkeypatch.setattr(FolderFileListGenerator, "PROGRESS_SECONDS", 0)
    reports: list[int] = []

    def progress(files, message):
        reports.append(files)
        if len(reports) > 10:
            raise InterruptedError("cancelled")

    with pytest.raises(GenerationCancelled) as raised:
        FolderFileListGenerator(evidence_db, case_context.evidence_id, MountedFS(root)).generate(
            progress_callback=progress
        )

    assert raised.value.result.cancelled is True
    assert len(reports) == 11


def test_progress_per_folder_is_limited_by_time(root, evidence_db, case_context):
    for number in range(30):
        (root / f"dir_{number:02d}").mkdir()
    reports: list[int] = []

    FolderFileListGenerator(evidence_db, case_context.evidence_id, MountedFS(root)).generate(
        progress_callback=lambda files, message: reports.append(files)
    )

    # Before the walk only: 31 folders are entered in far less than PROGRESS_SECONDS
    assert reports == [0]


def test_a_file_listed_with_partition_0_by_an_older_version_is_not_listed_again(
    folder_fs, evidence_db, case_context
):
    evidence_db.executemany(
        "INSERT INTO file_list (evidence_id, file_path, file_name, import_source, import_timestamp, "
        "partition_index) VALUES (?, ?, 'x', 'ftk', ?, ?)",
        [
            (case_context.evidence_id, "/Users/alice/NTUSER.DAT", RECORDED, 0),
            (case_context.evidence_id, "/gone.txt", RECORDED, 0),
            # Another evidence and a numbered partition do not count
            (case_context.evidence_id + 1, "/readme.TXT", RECORDED, 0),
            (case_context.evidence_id, "/readme.TXT", RECORDED, 2),
        ],
    )
    evidence_db.commit()
    logs: list[str] = []

    result = FolderFileListGenerator(evidence_db, case_context.evidence_id, folder_fs).generate(
        log_callback=lambda message, level: logs.append(message)
    )

    assert (result.files_seen, result.already_listed, result.total_files) == (4, 1, 3)
    listed = evidence_db.execute(
        "SELECT partition_index, import_source FROM file_list "
        "WHERE evidence_id = ? AND file_path = '/Users/alice/NTUSER.DAT'",
        (case_context.evidence_id,),
    ).fetchall()
    assert [tuple(row) for row in listed] == [(0, "ftk")]
    assert any("2 entries of this evidence with partition 0" in message for message in logs)


def test_only_examples_are_kept_all_are_counted(root, evidence_db, case_context, monkeypatch):
    if sys.platform == "win32":
        pytest.skip("links need a privilege on Windows")
    write(root, "file.txt")
    for number in range(7):
        (root / f"link_{number}").symlink_to(root / "file.txt")
    monkeypatch.setattr(folder_module, "MAX_LEFT_OUT_EXAMPLES", 3)

    result = FolderFileListGenerator(evidence_db, case_context.evidence_id, MountedFS(root)).generate()

    assert result.left_out["link"]["count"] == 7
    assert [example["path"] for example in result.left_out["link"]["examples"]] == [
        "link_0", "link_1", "link_2",
    ]
    assert result.incomplete_kinds == []
    assert rows(evidence_db) == [("/file.txt",)]


# ---------------------------------------------------------------------------
# The extractor on a folder
# ---------------------------------------------------------------------------

def test_a_folder_can_run_without_sleuthkit(extractor, folder_fs, no_sleuthkit):
    assert extractor.can_run_extraction(folder_fs) == (True, "")


def test_run_lists_the_folder_and_records_it(run, folder_fs, root, collector, config, evidence_db):
    returned, callbacks, manifest = run(folder_fs)

    assert returned is True
    assert callbacks.errors == []
    assert len(rows(evidence_db)) == 4
    assert manifest["source"] == FOLDER_SOURCE
    assert manifest["status"] == "ok"
    assert manifest["error"] is None
    assert (manifest["record_count"], manifest["total_files"], manifest["entries"], manifest["files_seen"]) == (4, 4, 4, 4)
    assert manifest["folder"] == str(root)
    assert manifest["folder_resolved"] == str(root.resolve())
    assert manifest["folder_resolved_when_added"] is None
    assert manifest["folder_differs_from_added"] is False
    assert manifest["already_listed"] == 0
    assert manifest["file_times"] == "not_stored"
    assert manifest["accessed_time"] == "not_stored"
    assert manifest["accessed_time_reason"] is None
    assert manifest["links_followed"] is False
    assert manifest["incomplete_kinds"] == []
    assert {kind: record["count"] for kind, record in manifest["left_out"].items()} == {
        "link": 0, "special": 0, "unreadable": 0, "name": 0,
    }
    assert manifest["run_id"]
    assert "no link is followed" in callbacks.text()
    assert "file times are not stored" in callbacks.text()
    assert callbacks.warnings() == []
    collector.start_run.assert_called_once()
    collector.complete_run.assert_called_once_with(
        "file_list", config["evidence_id"], "success",
        discovered={"files": 4}, ingested={"records": 4},
    )


@posix_only
def test_manifest_names_the_folder_a_link_resolves_to(run, folder_fs, root, tmp_path, evidence_db, config):
    link = tmp_path / "link to evidence"
    link.symlink_to(root, target_is_directory=True)
    set_folder_evidence_options(
        evidence_db, config["evidence_id"], store_file_times=False, writable_when_added=None,
        recorded_at_utc=RECORDED, resolved_folder=str(root.resolve()),
    )

    returned, callbacks, manifest = run(MountedFS(link))

    assert returned is True
    assert manifest["folder"] == str(link)
    assert manifest["folder_resolved"] == str(root.resolve())
    assert manifest["folder_resolved_when_added"] == str(root.resolve())
    assert manifest["folder_differs_from_added"] is False
    assert f"The folder resolves to {root.resolve()}" in callbacks.text()
    assert callbacks.warnings() == []
    assert len(rows(evidence_db)) == 4


@posix_only
def test_a_link_that_points_elsewhere_now_is_named(run, root, tmp_path, evidence_db, config):
    write(root, "first.txt")
    other = tmp_path / "other folder"
    write(other, "second.txt")
    link = tmp_path / "link to evidence"
    link.symlink_to(other, target_is_directory=True)
    set_folder_evidence_options(
        evidence_db, config["evidence_id"], store_file_times=False, writable_when_added=None,
        recorded_at_utc=RECORDED, resolved_folder=str(root.resolve()),
    )

    returned, callbacks, manifest = run(MountedFS(link))

    assert returned is True
    assert manifest["folder_resolved"] == str(other.resolve())
    assert manifest["folder_resolved_when_added"] == str(root.resolve())
    assert manifest["folder_differs_from_added"] is True
    [warning] = callbacks.warnings()
    assert warning == (
        "The folder of this evidence is not the folder that was added: it resolves to "
        f"{other.resolve()} now, and resolved to {root.resolve()} when it was added"
    )
    assert rows(evidence_db) == [("/second.txt",)]


def test_a_folder_without_a_record_of_how_it_was_added_gets_no_times(run, folder_fs, evidence_db):
    _returned, callbacks, manifest = run(folder_fs)

    assert manifest["file_times"] == "not_stored"
    assert rows(evidence_db, "modified_ts, accessed_ts, created_ts")[0] == (None, None, None)
    assert "The folder has no record of how it was added; file times are not stored" in callbacks.text()


@pytest.mark.parametrize("store,expected", [(True, "stored"), (False, "not_stored")])
def test_the_choice_made_when_the_folder_was_added_decides_the_times(
    store, expected, run, folder_fs, evidence_db, config
):
    set_folder_evidence_options(
        evidence_db, config["evidence_id"],
        store_file_times=store, writable_when_added=False, recorded_at_utc=RECORDED,
    )

    _returned, callbacks, manifest = run(folder_fs)

    assert manifest["file_times"] == expected
    modified = {row[0] for row in rows(evidence_db, "modified_ts")}
    assert modified == ({"2017-07-14T02:40:00Z"} if store else {None})
    assert "has no record of how it was added" not in callbacks.text()
    # The run reads the choice and does not change it
    assert get_folder_evidence_options(evidence_db, config["evidence_id"])["store_file_times"] is store


ACCESSED_CASES = [
    # writable when added, read-only now, accessed time stored, reason
    (False, True, True, "the folder is on a read-only file system, as it was when it was added"),
    (False, False, False, "the folder is not on a read-only file system"),
    (False, None, False, "it is not known whether the folder is on a read-only file system"),
    (True, True, False, "the folder was not on a read-only file system when it was added"),
    (None, True, False, "the folder was not on a read-only file system when it was added"),
]


@pytest.mark.parametrize("writable_when_added,read_only_now,stored,reason", ACCESSED_CASES)
def test_accessed_time_only_for_a_folder_on_a_read_only_file_system(
    writable_when_added, read_only_now, stored, reason, run, folder_fs, evidence_db, config, monkeypatch
):
    set_folder_evidence_options(
        evidence_db, config["evidence_id"],
        store_file_times=True, writable_when_added=writable_when_added, recorded_at_utc=RECORDED,
    )
    monkeypatch.setattr(MountedFS, "on_read_only_file_system", lambda self: read_only_now)

    _returned, callbacks, manifest = run(folder_fs)

    assert manifest["file_times"] == "stored"
    assert manifest["accessed_time"] == ("stored" if stored else "not_stored")
    assert manifest["accessed_time_reason"] == reason
    assert {row for row in rows(evidence_db, "modified_ts, accessed_ts")} == {
        ("2017-07-14T02:40:00Z", "2020-09-13T12:26:40Z" if stored else None)
    }
    not_stored_line = f"The accessed time is not stored: {reason}."
    assert (not_stored_line in callbacks.text()) is (not stored)
    assert ("without the accessed time" in callbacks.text()) is (not stored)


def test_no_word_about_the_accessed_time_when_no_times_are_stored(run, folder_fs, evidence_db, config, monkeypatch):
    set_folder_evidence_options(
        evidence_db, config["evidence_id"],
        store_file_times=False, writable_when_added=False, recorded_at_utc=RECORDED,
    )
    monkeypatch.setattr(MountedFS, "on_read_only_file_system", lambda self: True)

    _returned, callbacks, manifest = run(folder_fs)

    assert (manifest["file_times"], manifest["accessed_time"], manifest["accessed_time_reason"]) == (
        "not_stored", "not_stored", None,
    )
    assert "accessed time" not in callbacks.text()


def test_the_choice_of_another_evidence_is_not_used(run, folder_fs, evidence_db, config):
    set_folder_evidence_options(
        evidence_db, config["evidence_id"] + 1,
        store_file_times=True, writable_when_added=False, recorded_at_utc=RECORDED,
    )

    _returned, _callbacks, manifest = run(folder_fs)

    assert manifest["file_times"] == "not_stored"


def test_a_second_run_reports_what_it_added(run, folder_fs, root, collector, config, evidence_db):
    run(folder_fs)
    write(root, "Users/bob/NTUSER.DAT")
    collector.reset_mock()

    returned, callbacks, manifest = run(folder_fs)

    assert returned is True
    assert (manifest["record_count"], manifest["entries"], manifest["files_seen"]) == (1, 5, 5)
    assert "Added 1 entries" in callbacks.text()
    assert "the file list has 5 entries of the folder" in callbacks.text()
    collector.complete_run.assert_called_once_with(
        "file_list", config["evidence_id"], "success",
        discovered={"files": 1}, ingested={"records": 1},
    )


@posix_only
def test_links_and_special_files_are_named_and_the_run_is_ok(run, folder_fs, root, tmp_path, collector, config, evidence_db):
    outside = tmp_path / "outside"
    write(outside, "secret.txt")
    (root / "Users" / "link_out").symlink_to(outside, target_is_directory=True)
    (root / "Users" / "loop").symlink_to(root, target_is_directory=True)
    os.mkfifo(root / "pipe")

    returned, callbacks, manifest = run(folder_fs)

    assert returned is True
    assert manifest["status"] == "ok"
    assert manifest["incomplete_kinds"] == []
    assert manifest["left_out"]["link"] == {
        "count": 2,
        "examples": [{"path": "Users/link_out", "detail": ""}, {"path": "Users/loop", "detail": ""}],
    }
    assert manifest["left_out"]["special"]["count"] == 1
    assert len(rows(evidence_db)) == 4
    assert all("secret" not in row[0] for row in rows(evidence_db))
    text = callbacks.text()
    assert "Folder walk: 2 links were not followed" in text
    assert "  not listed (link): Users/link_out" in text
    assert "Folder walk: 1 special file was not listed" in text
    assert callbacks.warnings() == []
    assert collector.complete_run.call_args.args[2] == "success"


@posix_only
@not_root
def test_an_unreadable_folder_makes_the_run_partial(run, folder_fs, root, collector, config, evidence_db):
    write(root, "locked/hidden.txt")
    (root / "locked").chmod(0)
    try:
        returned, callbacks, manifest = run(folder_fs)
    finally:
        (root / "locked").chmod(0o755)

    assert returned is True
    assert callbacks.errors == []
    assert manifest["status"] == "partial"
    assert manifest["incomplete_kinds"] == ["unreadable"]
    [example] = manifest["left_out"]["unreadable"]["examples"]
    assert example["path"] == "locked" and example["detail"].startswith("PermissionError")
    assert len(rows(evidence_db)) == 4
    warnings = callbacks.warnings()
    assert "Folder walk: 1 folder or entry could not be read" in warnings
    assert any(w.startswith("  not listed (unreadable): locked - PermissionError") for w in warnings)
    assert any(
        w.startswith("The file list is incomplete, entries can be missing: 1 folder or entry could not be read (locked")
        for w in warnings
    )
    collector.complete_run.assert_called_once_with(
        "file_list", config["evidence_id"], "partial",
        discovered={"files": 4}, ingested={"records": 4},
    )
    assert last_run_text(manifest).startswith(
        "Last generation: partial - 1 folder or entry could not be read (locked: PermissionError"
    )


def test_text_from_the_folder_is_escaped_in_the_run_log(run, folder_fs, monkeypatch):
    def walk(self, on_left_out=None, on_folder=None):
        on_left_out("evil\nINFO forged line/<b>dir</b>", "unreadable", "PermissionError: no\nsecond")
        yield from ()

    monkeypatch.setattr(MountedFS, "walk_files", walk)

    _returned, callbacks, manifest = run(folder_fs)

    assert manifest["status"] == "partial"
    # manifest.json has the text as the folder has it
    assert manifest["left_out"]["unreadable"]["examples"][0]["path"] == "evil\nINFO forged line/<b>dir</b>"
    assert all("\n" not in message for _level, message in callbacks.logs)
    assert "\n" not in last_run_text(manifest)
    assert "\n" not in incomplete_cause_text(manifest)


def test_a_failed_walk_is_an_error_with_a_manifest(run, folder_fs, collector, config, monkeypatch):
    def broken(self, on_left_out=None, on_folder=None):
        yield from ()
        raise RuntimeError("the folder went away")

    monkeypatch.setattr(MountedFS, "walk_files", broken)

    returned, callbacks, manifest = run(folder_fs)

    assert returned is False
    assert callbacks.errors == [("Generation failed", "the folder went away")]
    assert manifest["status"] == "error"
    assert manifest["error"] == "the folder went away"
    collector.complete_run.assert_called_once_with("file_list", config["evidence_id"], "failed")
    assert last_run_text(manifest) == "Last generation: failed - the folder went away"


def test_cancel_ends_the_run_as_cancelled(run, root, collector, config, evidence_db, monkeypatch):
    for number in range(25):
        write(root, f"dir/file_{number:02d}.bin")
    monkeypatch.setattr(FolderFileListGenerator, "BATCH_SIZE", 10)
    monkeypatch.setattr(FolderFileListGenerator, "PROGRESS_EVERY", 5)
    # Steps: preparing, generating, then one per progress report
    callbacks = RecordingCallbacks(cancel_after_steps=5)

    returned, callbacks, manifest = run(MountedFS(root), callbacks)

    assert returned is False
    assert callbacks.errors == []
    assert manifest["status"] == "cancelled"
    assert 0 < len(rows(evidence_db)) < 25
    assert manifest["entries"] == len(rows(evidence_db))
    assert "Generation cancelled by user" in callbacks.warnings()
    collector.complete_run.assert_called_once_with("file_list", config["evidence_id"], "cancelled")


def test_the_run_does_not_change_the_folder(run, folder_fs, root):
    def snapshot():
        return {
            str(path.relative_to(root)): (path.stat().st_mtime_ns, path.stat().st_size, path.is_dir())
            for path in root.rglob("*")
        }

    before = snapshot()
    run(folder_fs)

    assert snapshot() == before


def test_the_extractor_opens_its_own_connection_when_none_is_given(
    extractor, collector, no_sleuthkit, folder_fs, case_context, tmp_path
):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "db_manager": case_context.manager,
    }

    returned = extractor.run_extraction(folder_fs, tmp_path / "out", config, RecordingCallbacks())

    assert returned is True
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        assert len(rows(conn)) == 4
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Texts for the status row and the dialog
# ---------------------------------------------------------------------------

def result_with(**left_out) -> FolderGenerationResult:
    return FolderGenerationResult(
        success=True, total_files=0, entries=0, files_seen=0, duration_seconds=0.0,
        left_out={
            kind: {"count": count, "examples": [{"path": f"{kind}_{i}", "detail": "Err: x"} for i in range(min(count, 3))]}
            for kind, count in left_out.items()
        },
    )


def test_only_unreadable_entries_and_names_make_a_result_incomplete():
    assert result_with(link=3, special=1).incomplete_kinds == []
    assert result_with(link=3, unreadable=1).incomplete_kinds == ["unreadable"]
    assert result_with(name=2, unreadable=1).incomplete_kinds == ["unreadable", "name"]


def test_left_out_text_counts_and_names_the_first_entries():
    left_out = result_with(unreadable=3, link=1, name=1).left_out

    assert left_out_text(left_out) == (
        "3 folders or entries could not be read (unreadable_0: Err: x; unreadable_1: Err: x; ...); "
        "1 name is not valid text and could not be stored (name_0); "
        "1 link was not followed (link_0)"
    )
    assert left_out_text(left_out, ["link"], examples=0) == "1 link was not followed"
    assert left_out_text({}) == "" and left_out_text(None) == ""
    assert left_out_text({"unreadable": {"count": "many"}, "link": "x"}) == ""


def test_manifest_texts_for_a_folder():
    manifest = {
        "source": FOLDER_SOURCE,
        "status": "partial",
        "left_out": result_with(unreadable=1, link=5).left_out,
    }

    assert is_folder_manifest(manifest) is True
    assert is_folder_manifest({"source": "fls_generation"}) is False
    assert is_folder_manifest(None) is False
    assert folder_incomplete_text(manifest) == "1 folder or entry could not be read (unreadable_0: Err: x)"
    assert incomplete_cause_text(manifest) == folder_incomplete_text(manifest)
    assert last_run_text(manifest) == "Last generation: partial - " + folder_incomplete_text(manifest)
    assert incomplete_cause_text({"source": FOLDER_SOURCE}) == "a part of the folder could not be listed"
    assert last_run_text({"source": FOLDER_SOURCE, "status": "ok"}) is None


def test_cause_text_for_an_image_is_unchanged():
    assert incomplete_cause_text(None) == "fls failed on a partition"
