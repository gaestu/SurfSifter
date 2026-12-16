"""``copy_sqlite_companions`` and ``companion_stored_paths`` (issue #151).

The ``-wal``, ``-journal`` and ``-shm`` of a copied SQLite database go beside
its copy under its name plus the suffix; one that the file list has and that
cannot be copied is a failed copy. The test over all extractors is
``tests/extractors/test_sqlite_wal_all_extractors.py``.
"""
from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from core.output_paths import OutputNames
from extractors._shared.listed_file_copy import copy_listed_files
from extractors._shared.sqlite_companions import (
    COMPANION_SUFFIXES,
    companion_stored_paths,
    copy_sqlite_companions,
)
from tests.fixtures.file_list_discovery import (
    FileListFailure,
    add_to_file_list,
    logged_texts,
    mock_callbacks,
    write_file,
)

DATABASE = "Users/alice/Profile/History"


@pytest.fixture
def evidence(tmp_path) -> Path:
    root = tmp_path / "evidence"
    root.mkdir()
    write_file(root, DATABASE, b"database")
    return root


@pytest.fixture
def output_dir(tmp_path) -> Path:
    path = tmp_path / "output"
    path.mkdir()
    return path


@pytest.fixture
def evidence_conn(case_context):
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        yield conn
    finally:
        conn.close()


def new_manifest() -> dict:
    return {"status": "ok", "notes": []}


def copy_database(names: OutputNames, relative: str = "p0_abc_History") -> Path:
    dest = names.unique(relative, DATABASE)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(b"database")
    return dest


def run(evidence, output_dir, *, names=None, manifest=None, callbacks=None, conn=None, evidence_id=None, dest=None):
    names = names or OutputNames(output_dir, own_names=["manifest.json"])
    dest = dest or copy_database(names)
    entries = copy_sqlite_companions(
        MountedFS(evidence), DATABASE, dest, output_dir,
        output_names=names, partition_index=0,
        manifest_data=manifest, callbacks=callbacks,
        evidence_conn=conn, evidence_id=evidence_id,
    )
    return entries, dest


def test_companions_lie_beside_the_copy_with_size_and_hashes(evidence, output_dir):
    for suffix in COMPANION_SUFFIXES:
        write_file(evidence, DATABASE + suffix, f"content of {suffix}".encode())
    manifest = new_manifest()
    callbacks = mock_callbacks()

    entries, dest = run(evidence, output_dir, manifest=manifest, callbacks=callbacks)

    assert [entry["suffix"] for entry in entries] == ["-wal", "-journal", "-shm"]
    for entry in entries:
        content = f"content of {entry['suffix']}".encode()
        assert entry == {
            "suffix": entry["suffix"],
            "logical_path": DATABASE + entry["suffix"],
            "copy_status": "ok",
            "extracted_path": dest.name + entry["suffix"],
            "size_bytes": len(content),
            "md5": hashlib.md5(content).hexdigest(),
            "sha256": hashlib.sha256(content).hexdigest(),
            "read_by": "path",
        }
        assert (output_dir / entry["extracted_path"]).read_bytes() == content
    assert manifest == new_manifest()


class RecordingFS(MountedFS):
    """A partition of an image (it has EWF paths) that records the listed reads."""

    ewf_paths = ["/evidence/image.E01"]
    partition_index = 2

    def __init__(self, root) -> None:
        super().__init__(root)
        self.listed_reads: list[tuple] = []

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        self.listed_reads.append((path, metadata_address, size))
        return super().open_listed_for_stream(
            path, metadata_address=metadata_address, size=size, chunk_size=chunk_size,
        )


def copy_companions(fs, output_dir, conn=None, evidence_id=None, partition_index=2):
    names = OutputNames(output_dir, own_names=["manifest.json"])
    return copy_sqlite_companions(
        fs, "/" + DATABASE, copy_database(names), output_dir,
        output_names=names, partition_index=partition_index,
        manifest_data=new_manifest(), callbacks=mock_callbacks(),
        evidence_conn=conn, evidence_id=evidence_id,
    )


class TestCompanionIsReadByItsOwnRow:
    """A database read by its metadata address must not get the log of another
    database whose path differs only in case, which a read by path can give
    (issue #227): each companion is read with the file list row of its own path."""

    WAL = "/" + DATABASE + "-wal"

    def test_row_of_the_companion_reaches_the_read(self, evidence, output_dir, case_context, evidence_conn):
        write_file(evidence, DATABASE + "-wal", b"log")
        add_to_file_list(evidence_conn, case_context.evidence_id, self.WAL, 2, "4711-128-2", "fls", 3)
        fs = RecordingFS(evidence)

        [entry] = copy_companions(fs, output_dir, evidence_conn, case_context.evidence_id)

        assert (self.WAL, 4711, 3) in fs.listed_reads
        # The other two have no row: by path, and they are not there
        assert sorted(fs.listed_reads) == sorted([
            (self.WAL, 4711, 3),
            ("/" + DATABASE + "-journal", None, None),
            ("/" + DATABASE + "-shm", None, None),
        ])
        assert (entry["suffix"], entry["copy_status"], entry["read_by"]) == ("-wal", "ok", "path")

    def test_row_of_a_path_that_differs_in_case_is_not_taken(self, evidence, output_dir, case_context, evidence_conn):
        write_file(evidence, DATABASE + "-wal", b"log")
        add_to_file_list(
            evidence_conn, case_context.evidence_id, "/Users/alice/Profile/history-WAL", 2, "4711-128-2", "fls", 3,
        )
        fs = RecordingFS(evidence)

        copy_companions(fs, output_dir, evidence_conn, case_context.evidence_id)

        assert (self.WAL, None, None) in fs.listed_reads

    @pytest.mark.parametrize(
        "partition, source", [(3, "fls"), (2, "ftk"), (-1, "fls")],
        ids=["another-partition", "not-written-by-fls", "no-partition-number"],
    )
    def test_row_without_a_usable_address_leads_to_the_read_by_path(
        self, evidence, output_dir, case_context, evidence_conn, partition, source,
    ):
        write_file(evidence, DATABASE + "-wal", b"log")
        add_to_file_list(evidence_conn, case_context.evidence_id, self.WAL, partition, "4711-128-2", source, 3)
        fs = RecordingFS(evidence)

        [entry] = copy_companions(fs, output_dir, evidence_conn, case_context.evidence_id)

        assert (self.WAL, None, None) in fs.listed_reads
        assert entry["copy_status"] == "ok"

    def twin_rows(self, conn, evidence_id: int, *paths: str) -> None:
        for number, path in enumerate(paths):
            add_to_file_list(conn, evidence_id, path, 2, f"{100 + number}-128-2", "fls", 3)

    def test_companion_of_a_database_whose_name_differs_only_in_case_is_not_taken(
        self, evidence, output_dir, case_context, evidence_conn,
    ):
        """The folder has ``History``, ``HISTORY`` and ``HISTORY-wal``. The
        Sleuth Kit resolves ``History-wal`` to ``HISTORY-wal`` (the folder
        stand-in here has the file under the path that is read): that log
        belongs to ``HISTORY``, which the file list has."""
        write_file(evidence, DATABASE + "-wal", b"log of the other database")
        folder = "/" + DATABASE.rsplit("/", 1)[0]
        self.twin_rows(
            evidence_conn, case_context.evidence_id,
            "/" + DATABASE, f"{folder}/HISTORY", f"{folder}/HISTORY-wal",
        )
        fs = RecordingFS(evidence)
        names = OutputNames(output_dir, own_names=["manifest.json"])
        manifest, callbacks = new_manifest(), mock_callbacks()

        entries = copy_sqlite_companions(
            fs, "/" + DATABASE, copy_database(names), output_dir,
            output_names=names, partition_index=2, manifest_data=manifest, callbacks=callbacks,
            evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
        )

        assert entries == []
        assert [path.name for path in output_dir.rglob("*-wal")] == []
        # Not a failed copy: the database has no such companion
        assert manifest == new_manifest()
        [message] = [text for text in logged_texts(callbacks) if "not copied" in text]
        assert f"{folder}/HISTORY" in message and self.WAL in message

    def test_companion_written_in_another_case_is_taken_where_no_other_database_is_listed(
        self, evidence, output_dir, case_context, evidence_conn,
    ):
        """A folder that is not case sensitive: the log was written under
        another case of the name, and it is the log of this database."""
        write_file(evidence, DATABASE + "-wal", b"log")
        folder = "/" + DATABASE.rsplit("/", 1)[0]
        self.twin_rows(evidence_conn, case_context.evidence_id, "/" + DATABASE, f"{folder}/history-WAL")
        fs = RecordingFS(evidence)

        [entry] = copy_companions(fs, output_dir, evidence_conn, case_context.evidence_id)

        assert (entry["suffix"], entry["copy_status"], entry["read_by"]) == ("-wal", "ok", "path")

    def test_database_path_written_in_another_case_than_its_row_keeps_its_companion(
        self, evidence, output_dir, case_context, evidence_conn,
    ):
        """The file list has ``history`` and ``history-wal``; the caller
        names the database ``History``. The row that differs only in case is
        the database itself, not another one."""
        write_file(evidence, DATABASE + "-wal", b"log")
        folder = "/" + DATABASE.rsplit("/", 1)[0]
        self.twin_rows(evidence_conn, case_context.evidence_id, f"{folder}/history", f"{folder}/history-wal")
        fs = RecordingFS(evidence)

        [entry] = copy_companions(fs, output_dir, evidence_conn, case_context.evidence_id)

        assert (entry["suffix"], entry["copy_status"], entry["read_by"]) == ("-wal", "ok", "path")

    def test_companion_with_a_row_of_its_own_is_taken_next_to_a_twin(
        self, evidence, output_dir, case_context, evidence_conn,
    ):
        write_file(evidence, DATABASE + "-wal", b"log")
        folder = "/" + DATABASE.rsplit("/", 1)[0]
        self.twin_rows(
            evidence_conn, case_context.evidence_id,
            "/" + DATABASE, self.WAL, f"{folder}/HISTORY", f"{folder}/HISTORY-wal",
        )
        fs = RecordingFS(evidence)

        [entry] = copy_companions(fs, output_dir, evidence_conn, case_context.evidence_id)

        assert (self.WAL, 101, 3) in fs.listed_reads
        assert (entry["suffix"], entry["copy_status"]) == ("-wal", "ok")

    def test_without_evidence_database_it_is_read_by_path(self, evidence, output_dir):
        write_file(evidence, DATABASE + "-wal", b"log")
        fs = RecordingFS(evidence)

        [entry] = copy_companions(fs, output_dir)

        assert (self.WAL, None, None) in fs.listed_reads
        assert (entry["copy_status"], entry["read_by"]) == ("ok", "path")

    def test_file_list_that_cannot_be_read_leads_to_the_read_by_path(
        self, evidence, output_dir, case_context, evidence_conn,
    ):
        write_file(evidence, DATABASE + "-wal", b"log")
        add_to_file_list(evidence_conn, case_context.evidence_id, self.WAL, 2, "4711-128-2", "fls", 3)
        fs = RecordingFS(evidence)

        entries = copy_companions(
            fs, output_dir, FileListFailure(evidence_conn, fail=lambda sql: True), case_context.evidence_id,
        )

        assert (self.WAL, None, None) in fs.listed_reads
        # The two that are not there are failed copies, because the file list
        # cannot say that they are not listed (#151)
        assert [(entry["suffix"], entry["copy_status"]) for entry in entries] == [
            ("-wal", "ok"), ("-journal", "error"), ("-shm", "error"),
        ]


def test_copy_in_a_subfolder_keeps_the_folder(evidence, output_dir):
    write_file(evidence, DATABASE + "-wal", b"log")
    names = OutputNames(output_dir / "run1", own_names=["manifest.json"])
    dest = copy_database(names, "chrome/History")

    entries, _ = run(evidence, output_dir, names=names, dest=dest)

    # Stored relative to the output folder, reserved below the run folder
    assert entries[0]["extracted_path"] == "run1/chrome/History-wal"
    assert (output_dir / "run1/chrome/History-wal").read_bytes() == b"log"


def test_no_companions_gives_no_entries(evidence, output_dir, case_context, evidence_conn):
    manifest = new_manifest()

    entries, _ = run(
        evidence, output_dir, manifest=manifest, callbacks=mock_callbacks(),
        conn=evidence_conn, evidence_id=case_context.evidence_id,
    )

    assert entries == []
    assert manifest == new_manifest()


def test_listed_companion_that_cannot_be_read_is_a_failed_copy(evidence, output_dir, case_context, evidence_conn):
    add_to_file_list(evidence_conn, case_context.evidence_id, DATABASE + "-wal", None)
    manifest = new_manifest()
    callbacks = mock_callbacks()

    entries, _ = run(
        evidence, output_dir, manifest=manifest, callbacks=callbacks,
        conn=evidence_conn, evidence_id=case_context.evidence_id,
    )

    assert [(entry["suffix"], entry["copy_status"]) for entry in entries] == [("-wal", "error")]
    assert "extracted_path" not in entries[0]
    assert manifest["status"] == "partial"
    assert any(DATABASE + "-wal" in note for note in manifest["notes"])
    assert any(DATABASE + "-wal" in text for text in logged_texts(callbacks))


def test_deleted_listing_is_not_a_failed_copy(evidence, output_dir, case_context, evidence_conn):
    add_to_file_list(evidence_conn, case_context.evidence_id, DATABASE + "-wal", None)
    evidence_conn.execute("UPDATE file_list SET deleted = 1")
    evidence_conn.commit()
    manifest = new_manifest()

    entries, _ = run(
        evidence, output_dir, manifest=manifest, callbacks=mock_callbacks(),
        conn=evidence_conn, evidence_id=case_context.evidence_id,
    )

    assert entries == []
    assert manifest == new_manifest()


def test_without_evidence_database_an_unread_companion_is_not_there(evidence, output_dir):
    manifest = new_manifest()

    entries, _ = run(evidence, output_dir, manifest=manifest, callbacks=mock_callbacks())

    assert entries == []
    assert manifest == new_manifest()


def test_file_list_that_cannot_be_read_makes_every_unread_companion_a_failed_copy(
    evidence, output_dir, case_context, evidence_conn,
):
    manifest = new_manifest()

    entries, _ = run(
        evidence, output_dir, manifest=manifest, callbacks=mock_callbacks(),
        conn=FileListFailure(evidence_conn, fail=lambda sql: True), evidence_id=case_context.evidence_id,
    )

    assert [(entry["suffix"], entry["copy_status"]) for entry in entries] == [
        ("-wal", "error"), ("-journal", "error"), ("-shm", "error"),
    ]
    assert all("the file list could not be checked" in entry["error"] for entry in entries)
    assert manifest["status"] == "partial"


def test_name_of_another_source_is_a_failed_copy(evidence, output_dir):
    write_file(evidence, DATABASE + "-wal", b"log")
    names = OutputNames(output_dir, own_names=["manifest.json"])
    dest = copy_database(names)
    other = names.claim(dest.name + "-wal", "/other/file")
    other.write_bytes(b"other file")
    manifest = new_manifest()

    entries, _ = run(evidence, output_dir, names=names, dest=dest, manifest=manifest, callbacks=mock_callbacks())

    assert entries[0]["copy_status"] == "error"
    assert "already used by the copy of /other/file" in entries[0]["error"]
    assert other.read_bytes() == b"other file"
    assert manifest["status"] == "partial"


def test_companion_stored_paths():
    entries = [
        {"companion_files": [
            {"suffix": "-wal", "copy_status": "ok", "extracted_path": "a-wal"},
            {"suffix": "-shm", "copy_status": "error", "error": "x"},
        ]},
        # An entry of an earlier version names no file
        {"companion_files": [{"suffix": "-wal", "size_bytes": 3}]},
        {"journal_files": [{"copy_status": "ok", "extracted_path": "b-journal"}]},
        {"extracted_path": "c"},
        "not an entry",
    ]

    assert list(companion_stored_paths(entries)) == ["a-wal"]
    assert list(companion_stored_paths(entries, key="journal_files")) == ["b-journal"]


def test_copy_listed_files_copies_the_companions_of_a_database(evidence, output_dir, case_context, evidence_conn):
    write_file(evidence, DATABASE + "-wal", b"log")
    write_file(evidence, "Users/alice/plain.plist", b"plist")
    add_to_file_list(evidence_conn, case_context.evidence_id, DATABASE + "-journal", None)
    manifest = new_manifest()

    entries, _ = copy_listed_files(
        MountedFS(evidence),
        [
            {"logical_path": DATABASE, "partition_index": None, "local_filename": "files/History"},
            {"logical_path": "Users/alice/plain.plist", "partition_index": None, "local_filename": "files/plain.plist"},
        ],
        output_dir, manifest, mock_callbacks(),
        is_sqlite=lambda info: info["logical_path"] == DATABASE,
        evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
    )

    assert [
        (companion["suffix"], companion["copy_status"], companion.get("extracted_path"))
        for companion in entries[0]["companion_files"]
    ] == [("-wal", "ok", "files/History-wal"), ("-journal", "error", None)]
    assert (output_dir / "files/History-wal").read_bytes() == b"log"
    assert "companion_files" not in entries[1]
    assert manifest["status"] == "partial"
    assert any(DATABASE + "-journal" in note for note in manifest["notes"])


def test_copy_listed_files_companion_on_the_name_of_another_file(evidence, output_dir):
    write_file(evidence, DATABASE + "-wal", b"log")
    write_file(evidence, "Users/alice/other", b"other")
    manifest = new_manifest()

    entries, _ = copy_listed_files(
        MountedFS(evidence),
        [
            {"logical_path": "Users/alice/other", "partition_index": None, "local_filename": "files/History-wal"},
            {"logical_path": DATABASE, "partition_index": None, "local_filename": "files/History"},
        ],
        output_dir, manifest, mock_callbacks(),
        is_sqlite=lambda info: info["logical_path"] == DATABASE,
    )

    companion = entries[1]["companion_files"][0]
    assert companion["copy_status"] == "error"
    assert "already used by the copy of Users/alice/other" in companion["error"]
    assert (output_dir / "files/History-wal").read_bytes() == b"other"
    assert manifest["status"] == "partial"


def test_audit_has_a_row_for_each_companion(case_context, evidence_conn):
    from extractors._shared.extracted_files_audit import record_browser_files

    wal = b"log"
    manifest = {"files": [{
        "logical_path": "/" + DATABASE, "extracted_path": "p0_History", "copy_status": "ok",
        "size_bytes": 8, "sha256": hashlib.sha256(b"database").hexdigest(), "partition_index": 1,
        "companion_files": [
            {"suffix": "-wal", "logical_path": "/" + DATABASE + "-wal", "copy_status": "ok",
             "extracted_path": "p0_History-wal", "size_bytes": 3,
             "md5": hashlib.md5(wal).hexdigest(), "sha256": hashlib.sha256(wal).hexdigest()},
            {"suffix": "-journal", "logical_path": "/" + DATABASE + "-journal",
             "copy_status": "error", "error": "read failed"},
        ],
    }]}

    count = record_browser_files(
        evidence_conn, case_context.evidence_id, "run1", "chromium_history", "1.0",
        manifest, mock_callbacks(),
    )

    assert count == 3
    rows = {
        row[0]: row[1:] for row in evidence_conn.execute(
            "SELECT source_path, dest_filename, partition_index, size_bytes, sha256, status, error_message"
            " FROM extracted_files WHERE run_id = 'run1'"
        )
    }
    assert rows["/" + DATABASE + "-wal"] == (
        "p0_History-wal", 1, 3, hashlib.sha256(wal).hexdigest(), "ok", None,
    )
    assert rows["/" + DATABASE + "-journal"] == ("History-journal", 1, None, None, "error", "read failed")
