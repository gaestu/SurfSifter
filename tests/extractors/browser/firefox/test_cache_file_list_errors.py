"""Firefox Cache: a run that cannot use the file list ends with an error.

Firefox Cache ignores the connection of the run config and opens its own
connection to the evidence database, so the contract tests in
``tests/extractors/test_file_list_query_errors.py`` and
``tests/extractors/test_file_list_required.py`` cannot give it a connection
of their own and leave it out. These tests cover it with a real case and
evidence database.

A database error is not a missing file list (issue #97): a run that cannot
read the case database, cannot open the evidence database, or whose file list
query fails, ends with an error that names the database error.

The file list is the only source for discovery (issue #91): a run without a
file list, or without a case and evidence database to open, ends with an
error and the request to run the File List extractor. It used to log
"file_list not available" and end with "No Firefox cache files found" and
success.

Such a run writes ``manifest.json`` of its run folder with status ``error``
and the reason, as the other extractors do since #153 (issue #229; it used
to write only ``manifest.partial.json``): it is neither ingested nor reused.
"""
from __future__ import annotations

import json
import sqlite3
from unittest.mock import Mock

import pytest

from core.database import DatabaseManager
from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_ERROR_TITLE,
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
    FileListQueryError,
)
from extractors._shared.output_reuse import has_reusable_output, unusable_run_status
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

RUN_ID = "20260101_000000"
CACHE_ENTRY = (
    "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/"
    "cache2/entries/0123456789ABCDEF0123456789ABCDEF01234567"
)
NOT_A_DATABASE = b"this is not an SQLite database file, " * 64


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def partition(tmp_path):
    """Open partition 1 of an EWF image, without files."""
    root = tmp_path / "partition1"
    root.mkdir()
    return PartitionFS(root, 1, EWF_PATHS)


@pytest.fixture
def output_dir(case_context):
    """Output folder of the extractor in the case workspace."""
    evidence_dir = case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent
    return evidence_dir / "cache_firefox"


def case_config(case_context) -> dict:
    """Run config with which the extractor finds the case and evidence database."""
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
    }


def run(partition, output_dir, config):
    callbacks = mock_callbacks()
    ok = CacheFirefoxExtractor().run_extraction(partition, output_dir, config, callbacks)
    return ok, callbacks


def logged(callbacks) -> list[str]:
    """Every text the run passed to its callbacks."""
    texts = []
    for method in (callbacks.on_log, callbacks.on_error, callbacks.on_step):
        for call in method.call_args_list:
            texts.extend(str(arg) for arg in call.args)
    return texts


def assert_ended_with_database_error(ok, callbacks, collector, partition, output_dir, sqlite_error) -> None:
    """The run ended with the database error, and not as "no file list" or "nothing found"."""
    message = f"File list discovery for cache files failed (database error): {sqlite_error}"
    assert_ended_with_error(
        ok, callbacks, collector, partition, output_dir, FILE_LIST_ERROR_TITLE, message
    )
    assert FILE_LIST_REQUIRED_MESSAGE not in logged(callbacks)


def assert_ended_with_error(ok, callbacks, collector, partition, output_dir, title, message) -> None:
    """The run ended with the error, reported once, and read nothing from the evidence."""
    assert ok is False
    callbacks.on_error.assert_called_once_with(title, message)

    texts = logged(callbacks)
    assert not [text for text in texts if "file_list not available" in text]
    assert not [text for text in texts if "No Firefox cache files found" in text]
    assert not [text for text in texts if "File list lookup" in text]

    # The manifest of the run says error and why (#229, as the other
    # extractors since #153); it is not ingested and not reused
    assert list(output_dir.rglob("manifest.json")) == [output_dir / RUN_ID / "manifest.json"]
    assert not (output_dir / RUN_ID / "manifest.partial.json").exists()
    manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
    assert manifest["status"] == "error"
    assert manifest["notes"] == [message]
    assert manifest["files"] == []
    assert manifest["run_id"] == RUN_ID
    extractor = CacheFirefoxExtractor()
    assert extractor.can_run_ingestion(output_dir) == (
        False, "Extraction status is 'error', not 'ok'. Re-run extraction."
    )
    assert unusable_run_status(output_dir) == "error"
    assert has_reusable_output(extractor, output_dir) is False

    # The evidence is not read
    assert partition.scanned_patterns == []
    assert partition.walked_paths == []
    assert partition.read_paths == []

    # The statistics run that was started is finished once, with error
    started_for_evidence = collector.start_run.call_args.args[0]
    collector.finish_run.assert_called_once_with(
        started_for_evidence, "cache_firefox", status="error"
    )
    collector.report_discovered.assert_not_called()


class TestDiscoveryQueryFails:
    """The evidence database opens; the file list query fails."""

    def test_query_raises(
        self, partition, output_dir, case_context, evidence_db, collector, monkeypatch
    ):
        add_to_file_list(evidence_db, case_context.evidence_id, CACHE_ENTRY, 1, inode="4711")
        discover = Mock(side_effect=FileListQueryError("database is locked"))
        monkeypatch.setattr(
            "extractors._shared.file_list_discovery.discover_from_file_list", discover
        )

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        discover.assert_called_once()
        assert_ended_with_database_error(
            ok, callbacks, collector, partition, output_dir, "database is locked"
        )

    def test_file_list_table_is_missing(
        self, partition, output_dir, case_context, evidence_db, collector
    ):
        """Nothing is replaced: SQLite itself reports the error."""
        evidence_db.execute("DROP TABLE file_list")
        evidence_db.commit()

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        assert_ended_with_database_error(
            ok, callbacks, collector, partition, output_dir, "no such table: file_list"
        )


class TestDatabaseCannotBeOpened:
    """The connection for the file list cannot be opened."""

    def test_evidence_database_is_not_a_database(
        self, partition, output_dir, case_context, collector
    ):
        evidence_db_path = case_context.manager.evidence_db_path(
            case_context.evidence_id, case_context.evidence_label
        )
        evidence_db_path.write_bytes(NOT_A_DATABASE)

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        assert_ended_with_database_error(
            ok, callbacks, collector, partition, output_dir, "file is not a database"
        )
        assert evidence_db_path.read_bytes() == NOT_A_DATABASE

    def test_opening_the_evidence_database_raises_a_database_error(
        self, partition, output_dir, case_context, collector, monkeypatch
    ):
        monkeypatch.setattr(
            DatabaseManager,
            "get_evidence_conn",
            Mock(side_effect=sqlite3.OperationalError("unable to open database file")),
        )

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        assert_ended_with_database_error(
            ok, callbacks, collector, partition, output_dir, "unable to open database file"
        )

    def test_evidence_database_fails_the_schema_check(
        self, partition, output_dir, case_context, evidence_db, collector
    ):
        """Not an SQLite error: the database opens, but a table of the schema is missing."""
        evidence_db.execute("DROP TABLE image_discoveries")
        evidence_db.commit()
        evidence_db_path = case_context.manager.evidence_db_path(
            case_context.evidence_id, case_context.evidence_label
        )

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        assert_ended_with_database_error(
            ok, callbacks, collector, partition, output_dir,
            f"Evidence database {evidence_db_path} is missing baseline tables "
            "['image_discoveries']; start a fresh case.",
        )

    def test_opening_the_evidence_database_raises_another_error(
        self, partition, output_dir, case_context, collector, monkeypatch
    ):
        """Whatever keeps the database from opening, it is not "no file list"."""
        monkeypatch.setattr(
            DatabaseManager, "get_evidence_conn", Mock(side_effect=ValueError("bad label"))
        )

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        assert_ended_with_database_error(
            ok, callbacks, collector, partition, output_dir, "bad label"
        )

    def test_case_database_cannot_be_read(
        self, partition, output_dir, case_context, collector, tmp_path
    ):
        """Without an evidence ID in the config, the evidence is looked up in the case database."""
        broken_case_db = tmp_path / "broken_surfsifter.sqlite"
        broken_case_db.write_bytes(NOT_A_DATABASE)
        config = {
            "case_root": case_context.case_dir,
            "case_db_path": broken_case_db,
            "run_id": RUN_ID,
        }

        ok, callbacks = run(partition, output_dir, config)

        assert_ended_with_database_error(
            ok, callbacks, collector, partition, output_dir, "file is not a database"
        )


class TestFileListRequired:
    """Without a file list the run ends with an error and searches nothing (#91)."""

    def test_empty_file_list(
        self, partition, output_dir, case_context, evidence_db, collector, tmp_path
    ):
        """The evidence database opens and has no file list rows for the evidence."""
        # A cache entry on the open partition: a search would find it
        write_file(tmp_path / "partition1", CACHE_ENTRY.lstrip("/"), b"cache entry")
        count = evidence_db.execute("SELECT COUNT(*) FROM file_list").fetchone()[0]
        assert count == 0

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        assert_ended_with_error(
            ok, callbacks, collector, partition, output_dir,
            FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE,
        )

    def test_file_list_of_another_evidence(
        self, partition, output_dir, case_context, evidence_db, collector, tmp_path
    ):
        """Rows of another evidence are not the file list of this one."""
        write_file(tmp_path / "partition1", CACHE_ENTRY.lstrip("/"), b"cache entry")
        add_to_file_list(evidence_db, case_context.evidence_id + 1, CACHE_ENTRY, 1, inode="4711")

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        assert_ended_with_error(
            ok, callbacks, collector, partition, output_dir,
            FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE,
        )

    def test_no_case_database(self, partition, tmp_path, collector):
        """No case and evidence database to open: there is no file list."""
        write_file(tmp_path / "partition1", CACHE_ENTRY.lstrip("/"), b"cache entry")
        output_dir = tmp_path / "no_case" / "evidences" / "evid" / "cache_firefox"

        ok, callbacks = run(
            partition, output_dir, {"evidence_id": 1, "evidence_label": "EVID", "run_id": RUN_ID}
        )

        assert_ended_with_error(
            ok, callbacks, collector, partition, output_dir,
            FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE,
        )


class TestFileListWithoutMatch:
    """A file list without cache files ends as before: nothing found."""

    def assert_nothing_found(self, ok, callbacks, collector, output_dir) -> dict:
        assert ok is True
        callbacks.on_error.assert_not_called()
        assert "No Firefox cache files found" in logged(callbacks)
        manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
        assert manifest["files"] == []
        assert manifest["total_discovered"] == 0
        assert not (output_dir / RUN_ID / "manifest.partial.json").exists()
        collector.finish_run.assert_called_once()
        assert collector.finish_run.call_args.kwargs == {"status": "success"}
        return manifest

    def test_file_list_without_cache_files(
        self, partition, output_dir, case_context, evidence_db, collector
    ):
        """The query runs and matches nothing: the unchanged "nothing found" result."""
        add_to_file_list(evidence_db, case_context.evidence_id, "/Windows/notepad.exe", 1)

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        self.assert_nothing_found(ok, callbacks, collector, output_dir)
        texts = logged(callbacks)
        assert any("No Firefox cache files found in file_list" in text for text in texts)
        assert not [text for text in texts if "file_list not available" in text]
        assert FILE_LIST_REQUIRED_MESSAGE not in texts

    def test_cache_file_on_the_open_partition_is_not_searched(
        self, partition, output_dir, case_context, evidence_db, collector, tmp_path
    ):
        """The cache entry is on disk but not in the file list: it is not found."""
        write_file(tmp_path / "partition1", CACHE_ENTRY.lstrip("/"), b"cache entry")
        add_to_file_list(evidence_db, case_context.evidence_id, "/Windows/notepad.exe", 1)

        ok, callbacks = run(partition, output_dir, case_config(case_context))

        self.assert_nothing_found(ok, callbacks, collector, output_dir)
        assert partition.scanned_patterns == []
        assert partition.walked_paths == []
        assert partition.read_paths == []

