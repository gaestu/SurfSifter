"""Chromium extractors that used to hide a failed file list query (issue #97).

``tests/extractors/test_file_list_query_errors.py`` runs every extractor
against a file list that cannot be queried. The tests here cover the places
where a Chromium extractor handled the failure in its own way:

- Sync Data caught every exception of its discovery and ended with ``ok``
  (a failed query since #97, any other error since #134).
- HSTS reported a failed availability check as "File list not populated".
- Favicons runs discovery twice; the second one can fail after the first one
  copied files.
"""

from __future__ import annotations

import json
import sqlite3
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_ERROR_TITLE,
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
)
from extractors.browser.chromium.embedded_artifacts.extractor import (
    ChromiumEmbeddedArtifactsExtractor,
)
from extractors.browser.chromium.favicons.extractor import ChromiumFaviconsExtractor
from extractors.browser.chromium.sync_data.extractor import ChromiumSyncDataExtractor
from extractors.browser.chromium.transport_security.extractor import (
    ChromiumTransportSecurityExtractor,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    QueryRecorder,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
PREFERENCES_PATH = f"{CHROME}/Preferences"
TRANSPORT_SECURITY_PATH = f"{CHROME}/Network/TransportSecurity"
FAVICONS_PATH = f"{CHROME}/Favicons"
TOP_SITES_PATH = f"{CHROME}/Top Sites"

LOCKED = "database is locked"


class FailsOnParameter:
    """Connection stand-in: a query with this parameter fails."""

    def __init__(self, conn, parameter: str, error: str = LOCKED) -> None:
        self._conn = conn
        self._parameter = parameter
        self._error = error
        self.failed_queries = 0

    def execute(self, sql, params=()):
        if self._parameter in params:
            self.failed_queries += 1
            raise sqlite3.OperationalError(self._error)
        return self._conn.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._conn, name)

    # "with conn:" looks these up on the class, not through __getattr__
    def __enter__(self):
        return self._conn.__enter__()

    def __exit__(self, *exc_info):
        return self._conn.__exit__(*exc_info)


@pytest.fixture
def callbacks():
    return mock_callbacks()


@pytest.fixture
def roots(tmp_path):
    """Directories of partitions 1 and 2."""
    return make_partition_roots(tmp_path)


@pytest.fixture
def opened_partitions(monkeypatch, roots):
    """Replace open_ewf_partition; the dict maps partition index -> opened filesystem."""
    return patch_open_ewf_partition(monkeypatch, roots)


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def logged_texts(callbacks) -> list[str]:
    return [str(arg) for call in callbacks.on_log.call_args_list for arg in call.args]


def assert_finished_once_with_error(collector) -> None:
    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.kwargs["status"] == "error"


class TestSyncData:
    """The discovery ``try`` of Sync Data lets a failed query through."""

    def test_failed_query_ends_the_run_with_error(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector
    ):
        # The file is on the open partition and in the file list
        write_file(roots[1], PREFERENCES_PATH, b"{}")
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{PREFERENCES_PATH}", 1)
        # Query 1 is the check of the file list (#91), query 2 the first
        # query of the search, inside the discovery ``try``
        conn = QueryRecorder(evidence_db, fail_on_query=2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = ChromiumSyncDataExtractor().run_extraction(
            fs, output_dir,
            {"evidence_conn": conn, "evidence_id": case_context.evidence_id, "browsers": ["chrome"]},
            callbacks,
        )

        assert len(conn.queries) == 2
        assert "COUNT(*)" in conn.queries[0]
        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert manifest["notes"] == [
            f"File list discovery for Preferences files failed (database error): {LOCKED}"
        ]
        callbacks.on_error.assert_called_once_with("File list discovery failed", manifest["notes"][0])
        # Not the warning the run used to continue with
        assert not [text for text in logged_texts(callbacks) if "Multi-partition discovery failed" in text]
        assert fs.scanned_patterns == []
        assert fs.read_paths == []
        assert_finished_once_with_error(collector)
        collector.report_discovered.assert_not_called()

    @pytest.mark.parametrize("failing", ["discover_artifacts_with_embedded_roots", "extract_profile_from_path"])
    def test_unexpected_discovery_error_ends_the_run_with_error(
        self, failing, roots, tmp_path, callbacks, evidence_db, case_context, collector, monkeypatch
    ):
        """An error that is not a database error ends the run too (#134).

        Before, it was logged as a warning and the run went on with the files
        found so far, ending with ``ok``: ``discover_artifacts_with_embedded_roots``
        fails before any file is found, ``extract_profile_from_path`` at the
        second of two files.
        """
        from extractors.browser.chromium.sync_data import extractor as sync_data_module
        from extractors._shared.output_reuse import unusable_run_status

        other_user = PREFERENCES_PATH.replace("/alice/", "/bob/")
        for path in (PREFERENCES_PATH, other_user):
            write_file(roots[1], path, b"{}")
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)

        real = getattr(sync_data_module, failing)
        calls = []

        def fail_at_second_call(*args, **kwargs):
            calls.append(args)
            if failing == "discover_artifacts_with_embedded_roots" or len(calls) == 2:
                raise ValueError("unexpected")
            return real(*args, **kwargs)

        monkeypatch.setattr(sync_data_module, failing, fail_at_second_call)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = ChromiumSyncDataExtractor().run_extraction(
            fs, output_dir,
            {"evidence_conn": evidence_db, "evidence_id": case_context.evidence_id, "browsers": ["chrome"]},
            callbacks,
        )

        message = "File list discovery for Preferences files failed: unexpected"
        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["notes"] == [message]
        assert manifest["files"] == []
        callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
        assert not [text for text in logged_texts(callbacks) if "Multi-partition discovery failed" in text]
        # Nothing copied, the statistics finished once with error
        assert fs.read_paths == []
        assert sorted(path.name for path in output_dir.iterdir()) == ["manifest.json"]
        assert_finished_once_with_error(collector)
        collector.report_discovered.assert_not_called()
        # The output is neither reused nor ingested (#96)
        assert unusable_run_status(output_dir) == "error"


class TestTransportSecurity:
    """HSTS: a database error is not "File list not populated"."""

    def run(self, conn, fs, output_dir, case_context, callbacks):
        return ChromiumTransportSecurityExtractor().run_extraction(
            fs, output_dir,
            {"evidence_conn": conn, "evidence_id": case_context.evidence_id, "browsers": ["chrome"]},
            callbacks,
        )

    def test_failed_availability_check_ends_with_error_and_a_manifest(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector
    ):
        write_file(roots[1], TRANSPORT_SECURITY_PATH, b"{}")
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{TRANSPORT_SECURITY_PATH}", 1)
        # The first query of the run is the availability check
        conn = QueryRecorder(evidence_db, fail_on_query=1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = self.run(conn, fs, output_dir, case_context, callbacks)

        assert len(conn.queries) == 1
        assert "COUNT(*)" in conn.queries[0]
        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert manifest["notes"] == [
            f"File list discovery for TransportSecurity files failed (database error): {LOCKED}"
        ]
        callbacks.on_error.assert_called_once_with("File list discovery failed", manifest["notes"][0])
        assert "not populated" not in " ".join(str(arg) for arg in callbacks.on_error.call_args.args)
        assert fs.scanned_patterns == []
        assert fs.read_paths == []
        assert_finished_once_with_error(collector)

    def test_missing_table_is_reported_as_a_database_error(
        self, roots, tmp_path, callbacks, evidence_db, case_context
    ):
        """The error SQLite itself raises for a database without the table."""
        evidence_db.execute("DROP TABLE file_list")
        evidence_db.commit()
        output_dir = tmp_path / "output"

        ok = self.run(evidence_db, PartitionFS(roots[1], 1, EWF_PATHS), output_dir, case_context, callbacks)

        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["notes"] == [
            "File list discovery for TransportSecurity files failed (database error): "
            "no such table: file_list"
        ]
        callbacks.on_error.assert_called_once_with("File list discovery failed", manifest["notes"][0])

    def test_failed_search_after_the_check_ends_with_error(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector
    ):
        write_file(roots[1], TRANSPORT_SECURITY_PATH, b"{}")
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{TRANSPORT_SECURITY_PATH}", 1)
        # Query 1 is the availability check, query 2 the search
        conn = QueryRecorder(evidence_db, fail_on_query=2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = self.run(conn, fs, output_dir, case_context, callbacks)

        assert len(conn.queries) == 2
        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["notes"] == [
            f"File list discovery for TransportSecurity files failed (database error): {LOCKED}"
        ]
        callbacks.on_error.assert_called_once()
        assert fs.scanned_patterns == []
        assert fs.read_paths == []
        assert_finished_once_with_error(collector)

    def test_empty_file_list_ends_with_error_and_a_manifest(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector
    ):
        """No rows for the evidence. Before #91: an own error text and no manifest."""
        write_file(roots[1], TRANSPORT_SECURITY_PATH, b"{}")
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = self.run(evidence_db, fs, output_dir, case_context, callbacks)

        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["extractor"] == "chromium_transport_security"
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert manifest["notes"] == [FILE_LIST_REQUIRED_MESSAGE]
        callbacks.on_error.assert_called_once_with(FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE)
        assert fs.scanned_patterns == []
        assert fs.read_paths == []
        assert_finished_once_with_error(collector)
        collector.report_discovered.assert_not_called()

    def test_without_database_connection_the_open_partition_is_not_searched(
        self, roots, tmp_path, callbacks, case_context, collector
    ):
        """Before #91 a run without a connection searched the open partition."""
        write_file(roots[1], TRANSPORT_SECURITY_PATH, b"{}")
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = ChromiumTransportSecurityExtractor().run_extraction(
            fs, output_dir,
            {"evidence_id": case_context.evidence_id, "browsers": ["chrome"]},
            callbacks,
        )

        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert manifest["notes"] == [FILE_LIST_REQUIRED_MESSAGE]
        callbacks.on_error.assert_called_once_with(FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE)
        assert fs.scanned_patterns == []
        assert fs.read_paths == []
        assert_finished_once_with_error(collector)


class TestFavicons:
    """Favicons searches twice: for Favicons, then for Top Sites."""

    def test_failed_top_sites_search_after_copied_favicons_ends_with_error(
        self, roots, tmp_path, callbacks, evidence_db, case_context, opened_partitions, collector
    ):
        for path in (FAVICONS_PATH, TOP_SITES_PATH):
            write_file(roots[1], path, b"database " + path.encode())
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)
        # "Top Sites" is the file name the second search asks for
        conn = FailsOnParameter(evidence_db, "Top Sites")
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = ChromiumFaviconsExtractor().run_extraction(
            fs, output_dir,
            {"evidence_conn": conn, "evidence_id": case_context.evidence_id, "browsers": ["chrome"]},
            callbacks,
        )

        assert conn.failed_queries == 1
        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["notes"] == [
            f"File list discovery for favicon and top sites databases failed (database error): {LOCKED}"
        ]
        callbacks.on_error.assert_called_once_with("File list discovery failed", manifest["notes"][0])
        # The database copied by the first search stays in the manifest
        assert [(f["source_path"], f["artifact_type"]) for f in manifest["files"]] == [
            (f"/{FAVICONS_PATH}", "favicons")
        ]
        # ... and has its audit row, like the files of a complete run
        audit_rows = evidence_db.execute(
            "SELECT source_path, run_id FROM extracted_files WHERE extractor_name = ?",
            (ChromiumFaviconsExtractor().metadata.name,),
        ).fetchall()
        assert [tuple(row) for row in audit_rows] == [(f"/{FAVICONS_PATH}", manifest["run_id"])]
        # Top Sites is not searched for on the open partition in place of the file list
        assert fs.scanned_patterns == []
        assert not [path for path in fs.read_paths if path.endswith("Top Sites")]
        for opened in opened_partitions.values():
            assert not [path for path in opened.read_paths if path.endswith("Top Sites")]
        assert_finished_once_with_error(collector)


class TestEmbeddedArtifacts:
    """Embedded Artifacts runs three queries: the check, the roots, the debug.log search."""

    def test_failed_debug_log_search_ends_with_error(
        self, roots, tmp_path, callbacks, evidence_db, case_context
    ):
        """The roots are found; it used to end ok with "No debug.log files found"."""
        root = "ProgramData/SomeApp/User Data"
        for name in ("History", "Cookies"):
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{root}/Default/{name}", 1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{root}/debug.log", 1)
        # "debug.log" is the file name only the last search asks for
        conn = FailsOnParameter(evidence_db, "debug.log")
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"
        output_dir.mkdir()

        ok = ChromiumEmbeddedArtifactsExtractor().run_extraction(
            fs, output_dir,
            {"evidence_conn": conn, "evidence_id": case_context.evidence_id},
            callbacks,
        )

        assert conn.failed_queries == 1
        assert ok is False
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "error"
        assert manifest["notes"] == [
            f"File list discovery for debug.log files failed (database error): {LOCKED}"
        ]
        callbacks.on_error.assert_called_once_with("File list discovery failed", manifest["notes"][0])
        assert not [text for text in logged_texts(callbacks) if "No debug.log" in text]
        assert fs.scanned_patterns == []
        assert fs.read_paths == []
