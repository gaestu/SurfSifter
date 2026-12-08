"""A failed file list query ends a Firefox / Tor run with an error (issue #97).

The contract for all extractors is in
``tests/extractors/test_file_list_query_errors.py``. These tests cover the
places of the Firefox family that used to hide the database error:

- Sync Data logged it and ended the run as "skipped" (any other
  discovery error too, until #134);
- Tor State searched the open partition in place of the file list, and
  ignored a failed query for its nested paths;
- Bookmarks and Extensions run two queries; the second one can fail after
  the first one found files.

Firefox HSTS is covered in ``test_transport_security.py``, Firefox Cache in
``test_cache_file_list_errors.py``.
"""
from __future__ import annotations

import json
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import FILE_LIST_ERROR_TITLE
from extractors.browser.firefox.bookmarks import FirefoxBookmarksExtractor
from extractors.browser.firefox.extensions import FirefoxExtensionsExtractor
from extractors.browser.firefox.sync_data import FirefoxSyncDataExtractor
from extractors.browser.firefox.tor_state import FirefoxTorStateExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    QueryRecorder,
    add_to_file_list,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

LOCKED = "database is locked"

PROFILE = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abc123.default-release"
TOR_DATA = "Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data/Tor"


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def partition(tmp_path):
    """Open partition 1 of an EWF image."""
    root = tmp_path / "partition1"
    root.mkdir()
    return PartitionFS(root, 1, EWF_PATHS)


def list_and_write(conn, evidence_id, partition, rel_path: str) -> None:
    """Put a file on the open partition and into the file list."""
    write_file(partition.mount_point, rel_path, b"content")
    add_to_file_list(conn, evidence_id, f"/{rel_path}", 1)


def run(extractor, partition, output_dir, conn, case_context, **config):
    """Run the extraction; return its result, the manifest and the callbacks."""
    callbacks = mock_callbacks()
    ok = extractor.run_extraction(
        partition,
        output_dir,
        {
            "evidence_conn": conn,
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            **config,
        },
        callbacks,
    )
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return ok, manifest, callbacks


def logged(callbacks) -> list[str]:
    """Every text passed to on_log."""
    return [str(call.args[0]) for call in callbacks.on_log.call_args_list]


def assert_ended_with_database_error(
    ok, manifest, callbacks, collector, partition, output_dir, extractor, artifact: str,
) -> None:
    """The run ended with the database error and did nothing else."""
    message = f"File list discovery for {artifact} failed (database error): {LOCKED}"

    assert ok is False
    assert manifest["status"] == "error"
    assert manifest["notes"] == [message]
    assert manifest["files"] == []
    callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)

    # The open partition is neither searched nor read in place of the file list
    assert partition.scanned_patterns == []
    assert partition.walked_paths == []
    assert partition.read_paths == []
    assert sorted(path.name for path in output_dir.iterdir()) == ["manifest.json"]

    # The statistics run is finished once, with error
    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.args[1] == extractor.metadata.name
    assert collector.finish_run.call_args.kwargs == {"status": "error"}
    collector.report_discovered.assert_not_called()


class TestSyncData:
    """The discovery query is the only file list query of Sync Data."""

    def test_failed_query_ends_with_error_not_skipped(
        self, partition, tmp_path, evidence_db, case_context, collector
    ):
        list_and_write(evidence_db, case_context.evidence_id, partition, f"{PROFILE}/signedInUser.json")
        conn = QueryRecorder(evidence_db, fail_on_query=1, error=LOCKED)
        extractor = FirefoxSyncDataExtractor()
        output_dir = tmp_path / "output"

        ok, manifest, callbacks = run(
            extractor, partition, output_dir, conn, case_context, browsers=["firefox"]
        )

        assert len(conn.queries) == 1
        assert_ended_with_database_error(
            ok, manifest, callbacks, collector, partition, output_dir, extractor, "sync data files"
        )
        assert not [text for text in logged(callbacks) if "Multi-partition discovery failed" in text]

    def test_query_that_succeeds_copies_the_file(
        self, partition, tmp_path, evidence_db, case_context, collector, monkeypatch
    ):
        """The same setup without the failure: the file is found and read."""
        list_and_write(evidence_db, case_context.evidence_id, partition, f"{PROFILE}/signedInUser.json")
        conn = QueryRecorder(evidence_db)
        # The file is on the open partition: it is read from the open
        # filesystem, the partition is not opened again (#111)
        opened = patch_open_ewf_partition(monkeypatch, {1: partition.mount_point})

        ok, manifest, callbacks = run(
            FirefoxSyncDataExtractor(), partition, tmp_path / "output", conn, case_context,
            browsers=["firefox"],
        )

        assert ok is True
        assert manifest["status"] != "error"
        assert [entry["logical_path"] for entry in manifest["files"]] == [f"/{PROFILE}/signedInUser.json"]
        assert partition.read_paths == [f"/{PROFILE}/signedInUser.json"]
        assert opened == {}
        callbacks.on_error.assert_not_called()

    @pytest.mark.parametrize("failing", ["discover_from_file_list", "extract_profile_from_path"])
    def test_unexpected_discovery_error_ends_with_error(
        self, failing, partition, tmp_path, evidence_db, case_context, collector, monkeypatch
    ):
        """An error that is not a database error ends the run too (#134).

        Before, it was logged as a warning and the run went on with the files
        found so far, ending with ``ok`` (or ``skipped`` with none):
        ``discover_from_file_list`` fails before any file is found,
        ``extract_profile_from_path`` at the second of two files.
        """
        from extractors.browser.firefox.sync_data import extractor as sync_data_module
        from extractors._shared.output_reuse import unusable_run_status

        other_user = PROFILE.replace("/alice/", "/bob/")
        for profile in (PROFILE, other_user):
            list_and_write(evidence_db, case_context.evidence_id, partition, f"{profile}/signedInUser.json")

        real = getattr(sync_data_module, failing)
        calls = []

        def fail_at_second_call(*args, **kwargs):
            calls.append(args)
            if failing == "discover_from_file_list" or len(calls) == 2:
                raise ValueError("unexpected")
            return real(*args, **kwargs)

        monkeypatch.setattr(sync_data_module, failing, fail_at_second_call)
        extractor = FirefoxSyncDataExtractor()
        output_dir = tmp_path / "output"

        ok, manifest, callbacks = run(
            extractor, partition, output_dir, evidence_db, case_context, browsers=["firefox"]
        )

        message = "File list discovery for sync data files failed: unexpected"
        assert ok is False
        assert manifest["status"] == "error"
        assert manifest["notes"] == [message]
        assert manifest["files"] == []
        callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
        assert not [text for text in logged(callbacks) if "Multi-partition discovery failed" in text]
        # Nothing copied, the statistics finished once with error
        assert partition.read_paths == []
        assert sorted(path.name for path in output_dir.iterdir()) == ["manifest.json"]
        collector.finish_run.assert_called_once()
        assert collector.finish_run.call_args.kwargs == {"status": "error"}
        collector.report_discovered.assert_not_called()
        # The output is neither reused nor ingested (#96)
        assert unusable_run_status(output_dir) == "error"

class TestTorState:
    """Tor State checks the file list, then queries the nested paths, then the file names."""

    # Position of the queries of one run
    NESTED_QUERY = 2
    MAIN_QUERY = 3

    @pytest.fixture
    def tor_files(self, partition, evidence_db, case_context):
        """torrc and a pluggable transport state file, on disk and in the file list."""
        list_and_write(evidence_db, case_context.evidence_id, partition, f"{TOR_DATA}/torrc")
        list_and_write(evidence_db, case_context.evidence_id, partition, f"{TOR_DATA}/pt_state/obfs4_state.json")

    def test_failed_main_query_does_not_search_the_open_partition(
        self, partition, tmp_path, evidence_db, case_context, collector, tor_files
    ):
        conn = QueryRecorder(evidence_db, fail_on_query=self.MAIN_QUERY, error=LOCKED)
        extractor = FirefoxTorStateExtractor()
        output_dir = tmp_path / "output"

        ok, manifest, callbacks = run(extractor, partition, output_dir, conn, case_context)

        # The failed query is the one for the file names
        assert len(conn.queries) == self.MAIN_QUERY
        assert "LOWER(file_name)" in conn.queries[-1]
        assert_ended_with_database_error(
            ok, manifest, callbacks, collector, partition, output_dir, extractor, "Tor state files"
        )
        assert not [text for text in logged(callbacks) if "file_list discovery failed" in text]

    def test_failed_nested_path_query_ends_with_error(
        self, partition, tmp_path, evidence_db, case_context, collector, tor_files
    ):
        conn = QueryRecorder(evidence_db, fail_on_query=self.NESTED_QUERY, error=LOCKED)
        extractor = FirefoxTorStateExtractor()
        output_dir = tmp_path / "output"

        ok, manifest, callbacks = run(extractor, partition, output_dir, conn, case_context)

        # The failed query is the one for the nested paths; the query for the
        # file names is not run after it
        assert len(conn.queries) == self.NESTED_QUERY
        assert "LOWER(file_name)" not in conn.queries[-1]
        assert_ended_with_database_error(
            ok, manifest, callbacks, collector, partition, output_dir, extractor, "Tor state files"
        )

    def test_queries_that_succeed_copy_both_files(
        self, partition, tmp_path, evidence_db, case_context, collector, tor_files
    ):
        """The same setup without a failure: three queries, both files found."""
        conn = QueryRecorder(evidence_db)

        ok, manifest, callbacks = run(
            FirefoxTorStateExtractor(), partition, tmp_path / "output", conn, case_context
        )

        assert ok is True
        assert len(conn.queries) == self.MAIN_QUERY
        assert sorted(entry["logical_path"] for entry in manifest["files"]) == [
            f"/{TOR_DATA}/pt_state/obfs4_state.json",
            f"/{TOR_DATA}/torrc",
        ]
        callbacks.on_error.assert_not_called()
        assert partition.scanned_patterns == []

    @pytest.mark.parametrize("failing", ["classify_tor_file", "discover_from_file_list"])
    def test_unexpected_error_in_discovery_ends_with_error_not_skipped(
        self, failing, partition, tmp_path, evidence_db, case_context, collector, tor_files,
        monkeypatch,
    ):
        """An error that is not a database error must not end as "no Tor files found" (#91).

        Before, such an error made Tor State search the open partition. That
        search is gone, so which files exist is unknown and the run ends with
        an error. ``discover_from_file_list`` fails in the query for the
        nested paths, ``classify_tor_file`` after both queries found files.
        """
        def fail(*args, **kwargs):
            raise ValueError("unexpected row")

        monkeypatch.setattr(f"extractors.browser.firefox.tor_state.extractor.{failing}", fail)
        extractor = FirefoxTorStateExtractor()
        output_dir = tmp_path / "output"

        ok, manifest, callbacks = run(extractor, partition, output_dir, evidence_db, case_context)

        message = "File list discovery for Tor state files failed: unexpected row"
        assert ok is False
        assert manifest["status"] == "error"
        assert manifest["notes"] == [message]
        assert manifest["files"] == []
        callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
        assert partition.scanned_patterns == []
        assert partition.read_paths == []
        assert sorted(path.name for path in output_dir.iterdir()) == ["manifest.json"]
        collector.finish_run.assert_called_once()
        assert collector.finish_run.call_args.kwargs == {"status": "error"}


class TestSecondOfTwoQueries:
    """The first query finds a file, the second query fails: nothing is copied."""

    # Position of the second discovery query, after the check of the file list
    SECOND_DISCOVERY_QUERY = 3

    # The listed file is one that the first discovery query finds
    CASES = pytest.mark.parametrize(
        "extractor_class, listed_file, artifact",
        [
            (FirefoxBookmarksExtractor, f"{PROFILE}/places.sqlite", "bookmark files"),
            (FirefoxExtensionsExtractor, f"{PROFILE}/extensions.json", "extension files"),
        ],
        ids=["bookmarks", "extensions"],
    )

    @CASES
    def test_second_query_fails(
        self, partition, tmp_path, evidence_db, case_context, collector,
        extractor_class, listed_file, artifact,
    ):
        list_and_write(evidence_db, case_context.evidence_id, partition, listed_file)
        conn = QueryRecorder(evidence_db, fail_on_query=self.SECOND_DISCOVERY_QUERY, error=LOCKED)
        extractor = extractor_class()
        output_dir = tmp_path / "output"

        ok, manifest, callbacks = run(
            extractor, partition, output_dir, conn, case_context, browsers=["firefox"]
        )

        assert len(conn.queries) == self.SECOND_DISCOVERY_QUERY
        assert_ended_with_database_error(
            ok, manifest, callbacks, collector, partition, output_dir, extractor, artifact
        )

    @CASES
    def test_both_queries_succeed(
        self, partition, tmp_path, evidence_db, case_context, collector,
        extractor_class, listed_file, artifact,
    ):
        """The same setup without the failure: the listed file is found and read."""
        list_and_write(evidence_db, case_context.evidence_id, partition, listed_file)
        conn = QueryRecorder(evidence_db)

        ok, manifest, callbacks = run(
            extractor_class(), partition, tmp_path / "output", conn, case_context,
            browsers=["firefox"],
        )

        assert ok is True
        # Bookmarks then looks up the -wal, -journal and -shm of places.sqlite,
        # which it could not read, in the file list (#151)
        companion_lookup = 1 if extractor_class is FirefoxBookmarksExtractor else 0
        assert len(conn.queries) == self.SECOND_DISCOVERY_QUERY + companion_lookup
        assert [entry["logical_path"] for entry in manifest["files"]] == [f"/{listed_file}"]
        assert partition.read_paths != []
        callbacks.on_error.assert_not_called()
