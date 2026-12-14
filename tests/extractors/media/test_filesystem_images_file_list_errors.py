"""Filesystem Images: file list errors and a cancel during discovery (issue #123).

Filesystem Images queries the file list with its own SQL, on a connection it
opens itself from the ``db_manager`` of the run config. It is therefore not
covered by ``tests/extractors/test_file_list_query_errors.py``, which passes
the connection in the config. The same scenarios are run here.

- A database error in a file list query ends the run with status ``error``:
  ``manifest.json`` with the error text, ``on_error`` called, the statistics
  run finished with ``error``. It used to leave ``run_extraction`` as an
  exception, with no manifest and the statistics run still open.
- An evidence or case database that cannot be opened or read is reported as
  that, not as a missing file list.
- Without a file list the run ends with the shared "File list required"
  error, also on an EWF image: the file list is no longer generated with
  ``fls`` inside the extractor.
- A cancel during discovery ends the run with ``cancelled``.

In all of these the output is not reused and not ingested (#96).
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

from extractors._shared.run_id import is_run_id

import core.evidence_fs
import extractors.system.file_list as file_list_package
from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_ERROR_TITLE,
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
)
from extractors._shared.output_reuse import has_reusable_output, unusable_run_status
from extractors.media.filesystem_images import extractor as extractor_module
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    MISSING_FILE_LIST_TEXT,
    FileListFailure,
    PartitionFS,
    add_to_file_list,
    logged_texts,
    mock_callbacks,
    write_file,
)

JPEG = b"\xff\xd8\xff\xe0" + b"\x01" * 3000
IMAGE = "Users/alice/Pictures/one.jpg"
LOCKED = "database is locked"
MISSING_TABLE = "no such table: file_list"
NOT_A_DATABASE = "file is not a database"


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def fls_generator(monkeypatch):
    """SleuthKitFileListGenerator, replaced: it must not be used (#123)."""
    generator = Mock(name="SleuthKitFileListGenerator")
    monkeypatch.setattr(file_list_package, "SleuthKitFileListGenerator", generator)
    return generator


@pytest.fixture
def ewf_image(monkeypatch, tmp_path):
    """Partition 1 of an EWF image, with one image; extraction is sequential."""
    monkeypatch.setattr(core.evidence_fs, "PyEwfTskFS", PartitionFS)
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", "0")
    root = tmp_path / "partition1"
    write_file(root, IMAGE, JPEG)
    return PartitionFS(root, 1, EWF_PATHS)


@pytest.fixture
def directory_evidence(tmp_path):
    """Directory evidence with one image."""
    root = tmp_path / "evidence"
    write_file(root, IMAGE, JPEG)
    return _RecordingMountedFS(root)


class _RecordingMountedFS(MountedFS):
    """MountedFS that records what is read."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.read_paths: list[str] = []

    def open_for_read(self, path: str):
        self.read_paths.append(path)
        return super().open_for_read(path)

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        self.read_paths.append(path)
        return super().open_for_stream(path, chunk_size)


class _ConnManager:
    """Stands for the case's DatabaseManager: hands out one connection."""

    def __init__(self, conn=None, error: Exception | None = None) -> None:
        self._conn = conn
        self._error = error
        self.calls = 0

    def get_evidence_conn(self, evidence_id, evidence_label):  # noqa: ARG002
        self.calls += 1
        if self._error is not None:
            raise self._error
        return self._conn


class _FailsWhileReading:
    """Evidence connection whose image query fails after the first row."""

    def __init__(self, conn) -> None:
        self._conn = conn

    def execute(self, sql, params=()):
        cursor = self._conn.execute(sql, params)
        if "COUNT(" in sql.upper() or "FROM file_list" not in sql:
            return cursor
        return self._rows_then_error(cursor)

    @staticmethod
    def _rows_then_error(cursor):
        row = cursor.fetchone()
        if row is not None:
            yield row
        raise sqlite3.OperationalError(LOCKED)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def _list_image(conn, evidence_id: int, partition_index: int) -> None:
    add_to_file_list(conn, evidence_id, f"/{IMAGE}", partition_index, inode="11")


def _every_query_fails(conn, evidence_id, partition_index):  # noqa: ARG001
    """A locked database: no query of the file list succeeds."""
    return FileListFailure(conn, fail=lambda sql: True), LOCKED


def _search_fails(conn, evidence_id, partition_index):
    """The count finds the file list, the search for images then fails."""
    _list_image(conn, evidence_id, partition_index)
    return FileListFailure(conn, fail=lambda sql: "COUNT(" not in sql.upper()), LOCKED


def _fails_while_reading(conn, evidence_id, partition_index):
    """The search starts and fails while its rows are read."""
    _list_image(conn, evidence_id, partition_index)
    add_to_file_list(conn, evidence_id, "/Users/alice/Pictures/two.jpg", partition_index, inode="12")
    return _FailsWhileReading(conn), LOCKED


def _table_is_missing(conn, evidence_id, partition_index):  # noqa: ARG001
    """A database without the file_list table; SQLite itself reports the error."""
    conn.execute("DROP TABLE file_list")
    conn.commit()
    return conn, MISSING_TABLE


SCENARIOS = {
    "locked": _every_query_fails,
    "search-fails": _search_fails,
    "fails-while-reading": _fails_while_reading,
    "missing-table": _table_is_missing,
}


def run(evidence_fs, db_manager, case_context, tmp_path, callbacks=None, **config):
    # Laid out like a case folder, so that the case database is looked up in
    # an empty folder (output_dir.parents[2]) unless the config names one
    output_dir = tmp_path / "output_case" / "evidences" / "evid" / "filesystem_images"
    callbacks = callbacks or mock_callbacks()
    run_config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "db_manager": db_manager,
        "min_size_bytes": 0,
        **config,
    }
    from extractors.media.filesystem_images import FilesystemImagesExtractor

    extractor = FilesystemImagesExtractor()
    ok = extractor.run_extraction(evidence_fs, output_dir, run_config, callbacks)
    return ok, extractor, output_dir, callbacks


def read_manifest(output_dir: Path) -> dict:
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, manifests
    return json.loads(manifests[0].read_text())


def finish_status(collector) -> str:
    collector.finish_run.assert_called_once()
    finish = collector.finish_run.call_args
    return finish.kwargs.get("status", finish.args[2] if len(finish.args) > 2 else None)


def assert_not_reused(extractor, output_dir: Path, status: str) -> None:
    """Run All extracts again and Ingest Results refuses the output (#96)."""
    assert has_reusable_output(extractor, output_dir) is False
    assert unusable_run_status(output_dir) == status


def assert_nothing_extracted(output_dir: Path, manifest: dict) -> None:
    assert manifest["files"] == []
    assert manifest["total_files"] == 0
    extracted = output_dir / "extracted"
    assert not extracted.exists() or not any(extracted.iterdir())
    assert not (output_dir / "files_to_extract.csv").exists()


def assert_database_error(manifest, callbacks, error_text: str) -> str:
    """Status error, one note with the SQLite text, not a missing file list."""
    assert manifest["status"] == "error"
    failure_notes = [note for note in manifest["notes"] if error_text in note]
    assert len(failure_notes) == 1, manifest["notes"]
    assert failure_notes[0].startswith("File list discovery for images failed (database error): ")

    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, failure_notes[0])

    misleading = [text for text in logged_texts(callbacks) if MISSING_FILE_LIST_TEXT.search(text)]
    assert not misleading, misleading
    assert not [note for note in manifest["notes"] if MISSING_FILE_LIST_TEXT.search(note)]
    assert FILE_LIST_REQUIRED_MESSAGE not in logged_texts(callbacks)
    return failure_notes[0]


class TestDatabaseErrorInQuery:
    @pytest.mark.parametrize("scenario", SCENARIOS)
    @pytest.mark.parametrize("evidence", ["ewf-image", "directory"])
    def test_ends_with_error(
        self, evidence, scenario, request, evidence_db, case_context, tmp_path,
        collector, fls_generator,
    ):
        if evidence == "ewf-image":
            fs, partition_index = request.getfixturevalue("ewf_image"), 1
        else:
            fs, partition_index = request.getfixturevalue("directory_evidence"), 0
        conn, error_text = SCENARIOS[scenario](evidence_db, case_context.evidence_id, partition_index)

        ok, extractor, output_dir, callbacks = run(fs, _ConnManager(conn), case_context, tmp_path)

        assert ok is False
        manifest = read_manifest(output_dir)
        assert_database_error(manifest, callbacks, error_text)
        assert is_run_id(manifest["run_id"])
        assert manifest["extractor"] == "filesystem_images"
        assert manifest["was_cancelled"] is False
        assert_nothing_extracted(output_dir, manifest)

        # Nothing read from the evidence, no file list generated in its place
        assert fs.read_paths == []
        fls_generator.assert_not_called()

        collector.start_run.assert_called_once()
        assert finish_status(collector) == "error"
        assert_not_reused(extractor, output_dir, "error")

    def test_query_error_is_not_raised(self, ewf_image, evidence_db, case_context, tmp_path, collector):
        """Regression: the OperationalError used to leave run_extraction."""
        conn, _ = _every_query_fails(evidence_db, case_context.evidence_id, 1)

        ok, _, output_dir, _ = run(ewf_image, _ConnManager(conn), case_context, tmp_path)

        assert ok is False
        assert (output_dir / "manifest.json").exists()


class TestDatabaseCannotBeOpened:
    def test_evidence_database_cannot_be_opened(
        self, ewf_image, case_context, tmp_path, collector, fls_generator,
    ):
        """The case's manager fails and there is no case database to try again with."""
        manager = _ConnManager(error=sqlite3.DatabaseError(NOT_A_DATABASE))

        ok, extractor, output_dir, callbacks = run(ewf_image, manager, case_context, tmp_path)

        assert ok is False
        assert manager.calls == 1
        manifest = read_manifest(output_dir)
        assert_database_error(manifest, callbacks, NOT_A_DATABASE)
        assert_nothing_extracted(output_dir, manifest)
        fls_generator.assert_not_called()
        assert finish_status(collector) == "error"
        assert_not_reused(extractor, output_dir, "error")

    def test_own_database_manager_cannot_open_it_either(
        self, ewf_image, case_context, tmp_path, collector, monkeypatch,
    ):
        """Both attempts fail: the error of the second is reported."""

        class FailingManager:
            def __init__(self, *args, **kwargs):
                self.closed = False
                opened.append(self)

            def get_evidence_conn(self, evidence_id, evidence_label):  # noqa: ARG002
                raise sqlite3.DatabaseError("database disk image is malformed")

            def close_all(self):
                self.closed = True

        opened: list = []
        monkeypatch.setattr(extractor_module, "DatabaseManager", FailingManager)
        manager = _ConnManager(error=sqlite3.DatabaseError(NOT_A_DATABASE))

        ok, _, output_dir, callbacks = run(
            ewf_image, manager, case_context, tmp_path,
            case_root=case_context.case_dir, case_db_path=case_context.case_db_path,
        )

        assert ok is False
        manifest = read_manifest(output_dir)
        assert_database_error(manifest, callbacks, "database disk image is malformed")
        assert len(opened) == 1 and opened[0].closed
        assert finish_status(collector) == "error"

    def test_case_database_cannot_be_read(self, ewf_image, tmp_path, collector, case_context):
        """The evidence is looked up in a case database that is not a database."""
        case_root = tmp_path / "broken_case"
        case_root.mkdir()
        case_db = case_root / "broken_surfsifter.sqlite"
        case_db.write_bytes(b"this is not a database" * 100)

        ok, _, output_dir, callbacks = run(
            ewf_image, None, case_context, tmp_path,
            evidence_id=None, evidence_label=None,
            case_root=case_root, case_db_path=case_db,
        )

        assert ok is False
        manifest = read_manifest(output_dir)
        assert_database_error(manifest, callbacks, NOT_A_DATABASE)
        assert finish_status(collector) == "error"

    def test_own_database_manager_is_used_when_the_case_manager_fails(
        self, ewf_image, evidence_db, case_context, tmp_path, collector,
    ):
        """Unchanged: a second attempt with a DatabaseManager of its own extracts."""
        _list_image(evidence_db, case_context.evidence_id, 1)
        manager = _ConnManager(error=sqlite3.DatabaseError(NOT_A_DATABASE))

        ok, _, output_dir, callbacks = run(
            ewf_image, manager, case_context, tmp_path,
            case_root=case_context.case_dir, case_db_path=case_context.case_db_path,
        )

        assert ok is True
        manifest = read_manifest(output_dir)
        assert manifest["status"] == "ok"
        assert [entry["fs_path"] for entry in manifest["files"]] == [IMAGE]
        callbacks.on_error.assert_not_called()
        assert finish_status(collector) == "success"


class TestNoFileList:
    @pytest.mark.parametrize("evidence", ["ewf-image", "directory"])
    def test_file_list_required(
        self, evidence, request, evidence_db, case_context, tmp_path, collector, fls_generator,
    ):
        """No fls run inside the extractor: the shared text, status error (#91, #123)."""
        fs = request.getfixturevalue("ewf_image" if evidence == "ewf-image" else "directory_evidence")

        ok, extractor, output_dir, callbacks = run(fs, _ConnManager(evidence_db), case_context, tmp_path)

        assert ok is False
        manifest = read_manifest(output_dir)
        assert manifest["status"] == "error"
        assert manifest["notes"] == [FILE_LIST_REQUIRED_MESSAGE]
        callbacks.on_error.assert_called_once_with(FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE)
        assert_nothing_extracted(output_dir, manifest)
        assert fs.read_paths == []
        fls_generator.assert_not_called()
        assert finish_status(collector) == "error"
        assert_not_reused(extractor, output_dir, "error")

    def test_no_case_database(self, ewf_image, case_context, tmp_path, collector):
        """Nothing to open is no file list, not a database error."""
        ok, _, output_dir, callbacks = run(ewf_image, None, case_context, tmp_path)

        assert ok is False
        manifest = read_manifest(output_dir)
        assert manifest["notes"] == [FILE_LIST_REQUIRED_MESSAGE]
        callbacks.on_error.assert_called_once_with(FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE)
        assert finish_status(collector) == "error"


class TestCancelDuringDiscovery:
    @pytest.mark.parametrize("evidence", ["ewf-image", "directory"])
    def test_ends_cancelled(self, evidence, request, evidence_db, case_context, tmp_path, collector):
        if evidence == "ewf-image":
            fs, partition_index = request.getfixturevalue("ewf_image"), 1
        else:
            fs, partition_index = request.getfixturevalue("directory_evidence"), 0
        _list_image(evidence_db, case_context.evidence_id, partition_index)
        callbacks = mock_callbacks()
        callbacks.is_cancelled = Mock(return_value=True)

        ok, extractor, output_dir, callbacks = run(
            fs, _ConnManager(evidence_db), case_context, tmp_path, callbacks=callbacks,
        )

        assert ok is False
        manifest = read_manifest(output_dir)
        assert manifest["status"] == "cancelled"
        assert manifest["was_cancelled"] is True
        assert manifest["notes"] == ["Discovery cancelled by user"]
        assert_nothing_extracted(output_dir, manifest)
        assert fs.read_paths == []
        callbacks.on_error.assert_not_called()
        assert finish_status(collector) == "cancelled"
        assert_not_reused(extractor, output_dir, "cancelled")

    def test_cancel_without_matching_rows(self, ewf_image, evidence_db, case_context, tmp_path, collector):
        """A cancel while the query runs that finds no image is still a cancel."""
        add_to_file_list(evidence_db, case_context.evidence_id, "/Users/alice/readme.txt", 1)
        callbacks = mock_callbacks()
        callbacks.is_cancelled = Mock(return_value=True)

        ok, extractor, output_dir, _ = run(
            ewf_image, _ConnManager(evidence_db), case_context, tmp_path, callbacks=callbacks,
        )

        assert ok is False
        manifest = read_manifest(output_dir)
        assert manifest["status"] == "cancelled"
        assert finish_status(collector) == "cancelled"
        assert_not_reused(extractor, output_dir, "cancelled")


class TestNoImagesFound:
    @pytest.mark.parametrize("evidence", ["ewf-image", "directory"])
    def test_finishes_the_statistics_run(
        self, evidence, request, evidence_db, case_context, tmp_path, collector,
    ):
        """A file list without a matching image: status ok, statistics success.

        Regression: the statistics run stayed open and the manifest had no status.
        """
        fs = request.getfixturevalue("ewf_image" if evidence == "ewf-image" else "directory_evidence")
        partition_index = 1 if evidence == "ewf-image" else 0
        add_to_file_list(evidence_db, case_context.evidence_id, "/Users/alice/readme.txt", partition_index)

        ok, extractor, output_dir, callbacks = run(fs, _ConnManager(evidence_db), case_context, tmp_path)

        assert ok is True
        manifest = read_manifest(output_dir)
        assert manifest["status"] == "ok"
        assert manifest["was_cancelled"] is False
        assert manifest["notes"] == ["No image in the file list matches the selected formats, patterns and size limits (deleted files are not searched)"]
        assert_nothing_extracted(output_dir, manifest)
        callbacks.on_error.assert_not_called()

        collector.start_run.assert_called_once()
        collector.report_discovered.assert_called_once_with(
            case_context.evidence_id, "filesystem_images", files=0,
        )
        assert finish_status(collector) == "success"
        # Reused by Run All, like any other ok run (#96)
        assert has_reusable_output(extractor, output_dir) is True
        assert unusable_run_status(output_dir) is None
