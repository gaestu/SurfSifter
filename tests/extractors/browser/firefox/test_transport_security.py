"""Tests for the Firefox HSTS extractor (SiteSecurityServiceState.txt).

Discovery uses the file list only. Two directories stand for partitions 1 and
2 of an image: ``PartitionFS`` reports a partition index and EWF paths, and
``core.evidence_fs.open_ewf_partition`` is replaced so that it returns the
directory of the requested partition.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.database import get_extractor_statistics_by_name
from core.database.helpers.extracted_files import get_extracted_files
from core.database.helpers.extraction_warnings import get_extraction_warnings_by_run
from core.database.helpers.hsts import get_hsts_entries, insert_hsts_entries
from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
    FileListQueryError,
)
from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox.transport_security import FirefoxTransportSecurityExtractor
from extractors.browser.firefox.transport_security import extractor as extractor_module
from extractors.browser.firefox.transport_security._parsers import (
    format_origin_attributes,
    parse_transport_security_file,
)
from extractors._shared.output_reuse import has_reusable_output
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

PROFILES = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles"
HSTS_PATH = f"{PROFILES}/abc123.default-release/SiteSecurityServiceState.txt"
ESR_PATH = f"{PROFILES}/xyz789.default-esr/SiteSecurityServiceState.txt"
TOR_PATH = (
    "Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data/Browser/"
    "profile.default/SiteSecurityServiceState.txt"
)

CONTENT_P1 = b"partition-one.example:HSTS\t0\t19000\t1893456000000,1,0\n"
CONTENT_P2 = b"partition-two.example:HSTS\t0\t19001\t1893456000000,1,1\n"

def locked_file_list(conn):
    """Connection on which the first query, the check of the file list, fails."""
    return QueryRecorder(conn, fail_on_query=1, error="database is locked")


def without_file_list_table(conn):
    """The evidence database without its file_list table."""
    conn.execute("DROP TABLE file_list")
    conn.commit()
    return conn


@pytest.fixture
def extractor():
    return FirefoxTransportSecurityExtractor()


@pytest.fixture
def callbacks():
    return mock_callbacks()


@pytest.fixture
def roots(tmp_path):
    """Directories of partitions 1 and 2."""
    return make_partition_roots(tmp_path)


@pytest.fixture
def output_dir(tmp_path):
    return tmp_path / "output"


@pytest.fixture
def opened_partitions(monkeypatch, roots):
    """Replace open_ewf_partition; the dict maps partition index -> opened filesystem."""
    return patch_open_ewf_partition(monkeypatch, roots, fs_class=PartitionFS)


def run_extraction(extractor, evidence_fs, output_dir, callbacks, evidence_conn, evidence_id, **config):
    ok = extractor.run_extraction(
        evidence_fs,
        output_dir,
        {"evidence_conn": evidence_conn, "evidence_id": evidence_id, **config},
        callbacks,
    )
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return ok, manifest


def logged(callbacks, level: str) -> list[str]:
    """Messages passed to callbacks.on_log with the given level."""
    messages = []
    for call in callbacks.on_log.call_args_list:
        call_level = call.args[1] if len(call.args) > 1 else call.kwargs.get("level", "info")
        if call_level == level:
            messages.append(call.args[0])
    return messages


class TestFileListRequired:
    """Without a file list the run ends with an error and scans nothing."""

    def test_empty_file_list_is_an_error(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is False
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert manifest["notes"] == [FILE_LIST_REQUIRED_MESSAGE]
        # The text every extractor ends with (#91)
        callbacks.on_error.assert_called_once_with(FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE)
        assert fs.scanned_patterns == []
        assert fs.read_paths == []

    def test_empty_file_list_finishes_the_statistics_run_with_error(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch
    ):
        collector = Mock()
        monkeypatch.setattr(StatisticsCollector, "_instance", collector)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, _ = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is False
        collector.finish_run.assert_called_once_with(
            case_context.evidence_id, extractor.metadata.name, status="error"
        )

    @pytest.mark.parametrize(
        "break_file_list, sqlite_error",
        [
            (locked_file_list, "database is locked"),
            (without_file_list_table, "no such table: file_list"),
        ],
        ids=["locked", "missing-table"],
    )
    def test_database_error_in_the_check_is_not_a_missing_file_list(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch,
        break_file_list, sqlite_error,
    ):
        """Whether there is a file list is unknown: the database error is reported (#97)."""
        collector = Mock()
        monkeypatch.setattr(StatisticsCollector, "_instance", collector)
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        conn = break_file_list(evidence_db)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, conn, case_context.evidence_id
        )

        message = (
            "File list discovery for SiteSecurityServiceState.txt files failed "
            f"(database error): {sqlite_error}"
        )
        assert ok is False
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert manifest["notes"] == [message]
        callbacks.on_error.assert_called_once_with("File list discovery failed", message)
        assert "No file list" not in message
        assert "File List extractor" not in message
        assert fs.scanned_patterns == []
        assert fs.read_paths == []
        collector.finish_run.assert_called_once_with(
            case_context.evidence_id, extractor.metadata.name, status="error"
        )

    def test_no_database_connection_is_an_error(self, extractor, roots, output_dir, callbacks):
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(extractor, fs, output_dir, callbacks, None, 1)

        assert ok is False
        assert manifest["status"] == "error"
        assert any("File List extractor" in note for note in manifest["notes"])
        callbacks.on_error.assert_called_once()
        assert fs.scanned_patterns == []
        assert fs.read_paths == []

    def test_file_list_without_match_is_skipped(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        """The file is on disk but not in the file list: no fallback scan."""
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, "/Windows/notepad.exe", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "skipped"
        assert manifest["files"] == []
        assert any("found in the file list" in note for note in manifest["notes"])
        callbacks.on_error.assert_not_called()
        assert fs.scanned_patterns == []
        assert fs.read_paths == []


class TestExtractionPerPartition:
    """Every file is read from the partition the file list gives for it."""

    def test_file_on_open_partition(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, opened_partitions
    ):
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "ok"
        assert manifest["notes"] == []
        assert len(manifest["files"]) == 1

        entry = manifest["files"][0]
        assert entry["copy_status"] == "ok"
        assert entry["logical_path"] == f"/{HSTS_PATH}"
        assert entry["partition_index"] == 1
        assert entry["browser"] == "firefox"
        assert entry["user"] == "alice"
        assert entry["profile"] == "abc123.default-release"
        assert entry["md5"] == hashlib.md5(CONTENT_P1).hexdigest()
        assert entry["sha256"] == hashlib.sha256(CONTENT_P1).hexdigest()
        assert entry["fs_type"] == "fs-of-partition-1"
        assert entry["forensic_path"] == f"p1:/{HSTS_PATH}"
        # The path is relative to the output folder (#174)
        assert (output_dir / entry["extracted_path"]).read_bytes() == CONTENT_P1
        assert entry["extracted_path"] == entry["local_filename"]
        assert manifest["skipped_files"] == []

        assert opened_partitions == {}, "the open partition must not be opened a second time"
        assert fs.closed is False, "the caller's filesystem must stay open"
        assert fs.scanned_patterns == []

    def test_file_only_on_second_partition(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, opened_partitions
    ):
        write_file(roots[2], HSTS_PATH, CONTENT_P2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "ok"
        assert len(manifest["files"]) == 1

        entry = manifest["files"][0]
        assert entry["copy_status"] == "ok"
        assert entry["partition_index"] == 2
        assert entry["md5"] == hashlib.md5(CONTENT_P2).hexdigest()
        assert entry["fs_type"] == "fs-of-partition-2"
        assert entry["forensic_path"] == f"p2:/{HSTS_PATH}"

        assert list(opened_partitions) == [2]
        assert opened_partitions[2].read_paths == [f"/{HSTS_PATH}"]
        assert opened_partitions[2].closed is True
        assert fs.read_paths == [], "nothing may be read from the open partition"

    def test_same_path_on_both_partitions(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, opened_partitions
    ):
        """Different content under the same path: each hash belongs to its partition."""
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        write_file(roots[2], HSTS_PATH, CONTENT_P2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "ok"
        by_partition = {entry["partition_index"]: entry for entry in manifest["files"]}
        assert sorted(by_partition) == [1, 2]
        assert by_partition[1]["md5"] == hashlib.md5(CONTENT_P1).hexdigest()
        assert by_partition[2]["md5"] == hashlib.md5(CONTENT_P2).hexdigest()
        assert by_partition[1]["extracted_path"] != by_partition[2]["extracted_path"]
        assert (output_dir / by_partition[1]["extracted_path"]).read_bytes() == CONTENT_P1
        assert (output_dir / by_partition[2]["extracted_path"]).read_bytes() == CONTENT_P2

    def test_ingestion_records_partition_index(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, opened_partitions
    ):
        write_file(roots[2], HSTS_PATH, CONTENT_P2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        run_extraction(extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id)

        counts = extractor.run_ingestion(
            output_dir, evidence_db, case_context.evidence_id, {}, callbacks
        ).counts

        assert counts == {"urls": 1, "hsts_entries": 1, "failed_files": 0}
        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert len(rows) == 1
        assert rows[0]["decoded_host"] == "partition-two.example"
        assert rows[0]["mode"] == "force-https"
        assert rows[0]["include_subdomains"] == 1
        assert rows[0]["partition_index"] == 2
        assert rows[0]["fs_type"] == "fs-of-partition-2"
        assert rows[0]["logical_path"] == f"/{HSTS_PATH}"
        assert rows[0]["forensic_path"] == f"p2:/{HSTS_PATH}"

        url_notes = [row[0] for row in evidence_db.execute("SELECT notes FROM urls")]
        assert len(url_notes) == 1
        assert "partition: 2" in url_notes[0]

        # Ingesting the same run again replaces its rows instead of adding to them
        extractor.run_ingestion(output_dir, evidence_db, case_context.evidence_id, {}, callbacks)
        assert len(get_hsts_entries(evidence_db, case_context.evidence_id)) == 1
        assert evidence_db.execute("SELECT COUNT(*) FROM urls").fetchone()[0] == 1

    def test_ingestion_records_schema_warnings(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        """A line that cannot be parsed is recorded as an extraction warning."""
        write_file(roots[1], HSTS_PATH, CONTENT_P1 + b"not a valid line\n")
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        counts = extractor.run_ingestion(
            output_dir, evidence_db, case_context.evidence_id, {}, callbacks
        ).counts

        assert counts == {"urls": 1, "hsts_entries": 1, "failed_files": 1}
        warnings = get_extraction_warnings_by_run(
            evidence_db, case_context.evidence_id, extractor.metadata.name, manifest["run_id"]
        )
        assert len(warnings) == 1
        assert warnings[0]["warning_type"] == "format_error"
        assert warnings[0]["source_file"] == f"/{HSTS_PATH}"
        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert [row["partition_index"] for row in rows] == [1]

    def test_browser_comes_from_the_path(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        """Every browser of the family is searched (#162); each file gets the
        browser of its path."""
        for path in (HSTS_PATH, ESR_PATH, TOR_PATH):
            write_file(roots[1], path, CONTENT_P1)
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)

        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )
        assert {e["logical_path"]: (e["browser"], e["user"], e["profile"]) for e in manifest["files"]} == {
            f"/{HSTS_PATH}": ("firefox", "alice", "abc123.default-release"),
            f"/{ESR_PATH}": ("firefox_esr", "alice", "xyz789.default-esr"),
            f"/{TOR_PATH}": ("tor", "alice", "profile.default"),
        }


class TestPartitionCannotBeOpened:
    """A path is never read from the open filesystem for another partition."""

    def test_other_partition_without_ewf_paths_is_skipped(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, opened_partitions
    ):
        # The same path exists on the open filesystem and must not be copied.
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        write_file(roots[2], HSTS_PATH, CONTENT_P2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 2)
        fs = PartitionFS(roots[1], 1, ewf_paths=None)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["files"] == []
        assert len(manifest["notes"]) == 1
        assert "partition 2" in manifest["notes"][0]
        assert "no EWF paths" in manifest["notes"][0]
        assert manifest["notes"][0] in logged(callbacks, "warning")
        assert [(f["logical_path"], f["partition_index"]) for f in manifest["skipped_files"]] == [
            (f"/{HSTS_PATH}", 2)
        ]
        assert fs.read_paths == []
        assert opened_partitions == {}

    def test_opened_filesystem_reports_another_partition(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch
    ):
        """The filesystem that was opened is not the partition that was asked for."""
        def open_wrong_partition(ewf_paths, partition_index=-1):
            return PartitionFS(roots[1], 0, ewf_paths)

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", open_wrong_partition)

        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["files"] == []
        assert "reports partition 0" in manifest["notes"][0]
        assert len(manifest["skipped_files"]) == 1


class TestRowsWithoutPartitionNumber:
    """Rows without a partition number are looked up on the open filesystem."""

    @pytest.mark.parametrize("listed_partition", [-1, 0])
    @pytest.mark.parametrize("listed_path", [HSTS_PATH, f"/{HSTS_PATH}"], ids=["relative", "absolute"])
    def test_directory_evidence(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context,
        listed_partition, listed_path,
    ):
        """A mounted directory reads both path forms and reports partition 0."""
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, listed_path, listed_partition)
        fs = MountedFS(roots[1])

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "ok"
        assert len(manifest["files"]) == 1
        entry = manifest["files"][0]
        assert entry["copy_status"] == "ok"
        assert entry["logical_path"] == listed_path
        assert entry["partition_index"] == 0
        assert entry["user"] == "alice"
        assert entry["md5"] == hashlib.md5(CONTENT_P1).hexdigest()
        # 0 is the mounted directory's own index; only -1 is "no number" here.
        assert len(manifest["notes"]) == (1 if listed_partition == -1 else 0)

    def test_ewf_evidence_records_the_partition_that_was_read(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, opened_partitions
    ):
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        write_file(roots[2], HSTS_PATH, CONTENT_P2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", -1, inode="111")
        fs = PartitionFS(roots[2], 2, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "ok"
        assert len(manifest["files"]) == 1
        entry = manifest["files"][0]
        assert entry["partition_index"] == 2
        assert entry["listed_partition_index"] == -1
        assert entry["inode"] is None, "the row does not say which partition its inode belongs to"
        assert entry["forensic_path"] == f"p2:/{HSTS_PATH}"
        assert entry["fs_type"] == "fs-of-partition-2"
        assert entry["md5"] == hashlib.md5(CONTENT_P2).hexdigest()
        assert opened_partitions == {}, "no partition can be opened for a row without a number"
        assert len(manifest["notes"]) == 1
        assert "no partition number" in manifest["notes"][0]
        assert manifest["notes"][0] in logged(callbacks, "warning")

    def test_file_listed_with_and_without_number_is_copied_once(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, HSTS_PATH, -1, inode="999")
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1, inode="4711-128-3")
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert len(manifest["files"]) == 1
        entry = manifest["files"][0]
        assert entry["partition_index"] == 1
        # The numbered row is the one that is kept.
        assert entry["listed_partition_index"] == 1
        assert entry["logical_path"] == f"/{HSTS_PATH}"
        assert entry["inode"] == 4711
        assert manifest["notes"] == []


class TestPartitionOpenFailure:
    """A partition that fails to open does not stop the other partitions."""

    def test_partition_that_fails_to_open_is_skipped(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch
    ):
        def failing_open(ewf_paths, partition_index=-1):
            raise RuntimeError("partition is encrypted")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", failing_open)

        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        write_file(roots[1], ESR_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{ESR_PATH}", 2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "partial"
        # The open partition's file is still extracted; partition 2's path is not read.
        assert [e["logical_path"] for e in manifest["files"]] == [f"/{HSTS_PATH}"]
        assert fs.read_paths == [f"/{HSTS_PATH}"]
        assert len(manifest["notes"]) == 1
        assert "partition 2" in manifest["notes"][0]
        assert "partition is encrypted" in manifest["notes"][0]
        assert [(f["logical_path"], f["partition_index"]) for f in manifest["skipped_files"]] == [
            (f"/{ESR_PATH}", 2)
        ]
        assert manifest["notes"][0] in logged(callbacks, "warning")


class TestFailuresAreVisible:
    """Failures reach the evidence log and the manifest."""

    @pytest.mark.parametrize(
        "discovery, expected_note",
        [
            (
                Mock(side_effect=FileListQueryError("no such column: file_name")),
                "File list discovery for SiteSecurityServiceState.txt files failed "
                "(database error): no such column: file_name",
            ),
            (
                Mock(side_effect=TypeError("unexpected keyword argument 'pattern'")),
                "File list discovery for SiteSecurityServiceState.txt failed: "
                "unexpected keyword argument 'pattern'",
            ),
        ],
        ids=["failed-query", "exception"],
    )
    def test_failed_discovery(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch,
        discovery, expected_note,
    ):
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        monkeypatch.setattr(extractor_module, "discover_from_file_list", discovery)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is False
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert manifest["notes"] == [expected_note]
        callbacks.on_error.assert_called_once_with("File list discovery failed", expected_note)
        assert fs.scanned_patterns == []

    def test_file_that_cannot_be_copied(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        """In the file list but not readable: not `ok` without a note."""
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "partial"
        assert len(manifest["files"]) == 1
        entry = manifest["files"][0]
        assert entry["copy_status"] == "error"
        assert entry["partition_index"] == 1
        assert entry["artifact_type"] == "transport_security"
        assert entry["forensic_path"] == f"p1:/{HSTS_PATH}"
        assert len(manifest["notes"]) == 1
        assert HSTS_PATH in manifest["notes"][0]
        assert any(HSTS_PATH in message for message in logged(callbacks, "error"))

    def test_failed_copies_on_two_partitions_are_both_audited(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, opened_partitions
    ):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert manifest["status"] == "partial"
        audited = get_extracted_files(evidence_db, case_context.evidence_id)
        assert sorted(row["partition_index"] for row in audited) == [1, 2]
        assert {row["status"] for row in audited} == {"error"}
        assert {row["file_type"] for row in audited} == {"transport_security"}

    def test_file_above_the_size_limit_is_not_copied(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch
    ):
        monkeypatch.setattr(extractor_module, "MAX_HSTS_FILE_BYTES", len(CONTENT_P1) - 1)
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["files"][0]["copy_status"] == "error"
        assert "safety limit" in manifest["notes"][0]
        assert fs.read_paths == [], "the size is checked before the file is read"
        assert [path.name for path in output_dir.iterdir()] == ["manifest.json"]

    def test_copy_above_the_size_limit_is_not_ingested(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch
    ):
        write_file(roots[1], HSTS_PATH, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        run_extraction(extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id)
        callbacks.on_error.assert_not_called()

        monkeypatch.setattr(extractor_module, "MAX_HSTS_FILE_BYTES", len(CONTENT_P1) - 1)
        counts = extractor.run_ingestion(
            output_dir, evidence_db, case_context.evidence_id, {}, callbacks
        ).counts

        assert counts == {"urls": 0, "hsts_entries": 0, "failed_files": 1}
        callbacks.on_error.assert_called_once()
        assert "safety limit" in callbacks.on_error.call_args.args[0]


class TestOutputNames:
    """Copies never overwrite each other and names stay within file name limits."""

    def test_repeated_name_gets_a_counter(self):
        used: set[str] = set()
        unique = FirefoxTransportSecurityExtractor._unique_filename

        assert unique("p1_firefox_alice_prof_abcd1234", used) == (
            "p1_firefox_alice_prof_abcd1234_SiteSecurityServiceState.txt"
        )
        assert unique("p1_firefox_alice_prof_abcd1234", used) == (
            "p1_firefox_alice_prof_abcd1234_2_SiteSecurityServiceState.txt"
        )
        # Letter case does not make a name new: the workspace can be case-insensitive.
        assert unique("P1_firefox_ALICE_prof_abcd1234", used) == (
            "P1_firefox_ALICE_prof_abcd1234_3_SiteSecurityServiceState.txt"
        )

    def test_same_name_for_two_files_keeps_both_copies(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, monkeypatch
    ):
        """Two paths whose path hashes collide are both kept."""
        first = f"{PROFILES}/prof/a/SiteSecurityServiceState.txt"
        second = f"{PROFILES}/prof/b/SiteSecurityServiceState.txt"
        write_file(roots[1], first, CONTENT_P1)
        write_file(roots[1], second, CONTENT_P2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{first}", 1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{second}", 1)

        real_sha256 = hashlib.sha256
        colliding = {f"/{first}".encode(), f"/{second}".encode()}

        def sha256_with_collision(data=b""):
            return real_sha256(b"same" if data in colliding else data)

        monkeypatch.setattr(extractor_module.hashlib, "sha256", sha256_with_collision)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )
        monkeypatch.undo()

        assert manifest["status"] == "ok"
        paths = [entry["extracted_path"] for entry in manifest["files"]]
        assert len(set(paths)) == 2
        for entry in manifest["files"]:
            content = (output_dir / entry["extracted_path"]).read_bytes()
            assert hashlib.sha256(content).hexdigest() == entry["sha256"]

    def test_long_profile_name_is_shortened(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        long_path = f"{PROFILES}/{'p' * 230}/SiteSecurityServiceState.txt"
        write_file(roots[1], long_path, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{long_path}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert manifest["status"] == "ok"
        entry = manifest["files"][0]
        assert entry["profile"] == "p" * 230, "the manifest keeps the full profile name"
        assert len(Path(entry["extracted_path"]).name) < 150

    def test_non_ascii_names_stay_within_the_file_name_limit(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        user = "\u7528" * 60
        profile = "\u6237" * 60
        path = f"Users/{user}/AppData/Roaming/Mozilla/Firefox/Profiles/{profile}/SiteSecurityServiceState.txt"
        write_file(roots[1], path, CONTENT_P1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert manifest["status"] == "ok"
        entry = manifest["files"][0]
        assert (entry["user"], entry["profile"]) == (user, profile)
        name = Path(entry["extracted_path"]).name
        assert name.isascii()
        assert len(name.encode()) < 150


class TestExistingOutput:
    """An error or cancelled run is not output that a later run may reuse (#96)."""

    def test_error_manifest_is_not_reused(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        assert has_reusable_output(extractor, output_dir) is False

        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )
        assert manifest["status"] == "error"
        assert has_reusable_output(extractor, output_dir) is False

        add_to_file_list(evidence_db, case_context.evidence_id, "/Windows/notepad.exe", 1)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )
        assert manifest["status"] == "skipped"
        assert has_reusable_output(extractor, output_dir) is True

    def test_cancelled_run_is_not_reused(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        for path in (HSTS_PATH, ESR_PATH):
            write_file(roots[1], path, CONTENT_P1)
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)
        # Cancel after the first file: checked per partition, then per file.
        callbacks.is_cancelled = Mock(side_effect=[False, False, True])
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        assert ok is True
        assert manifest["status"] == "cancelled"
        assert len(manifest["files"]) == 1
        assert "cancelled after 1 of 2 file(s)" in manifest["notes"][-1]
        assert has_reusable_output(extractor, output_dir) is False


class TestStatistics:
    """Audit -> Statistics after extraction and ingestion (issue #102)."""

    @pytest.fixture
    def collector(self, case_context):
        StatisticsCollector.reset()
        collector = StatisticsCollector.install(db_manager=case_context.manager)
        yield collector
        StatisticsCollector.reset()

    def _status(self, case_context):
        return get_extractor_statistics_by_name(
            case_context.manager,
            case_context.evidence_id,
            case_context.evidence_label,
            FirefoxTransportSecurityExtractor().metadata.name,
        )["status"]

    @pytest.mark.parametrize(
        "readable, after_extraction, after_ingestion",
        [((HSTS_PATH,), "partial", "partial"), ((HSTS_PATH, ESR_PATH), "success", "success")],
        ids=["one-file-unreadable", "both-readable"],
    )
    def test_ingestion_keeps_the_extraction_outcome(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, collector,
        readable, after_extraction, after_ingestion,
    ):
        """Two files in the file list; the issue's reproduction when one cannot be read."""
        for path in (HSTS_PATH, ESR_PATH):
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)
        for path in readable:
            write_file(roots[1], path, CONTENT_P1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        label = {"evidence_label": case_context.evidence_label}

        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id, **label
        )
        assert manifest["status"] == ("partial" if after_extraction == "partial" else "ok")
        assert self._status(case_context) == after_extraction

        extractor.run_ingestion(output_dir, evidence_db, case_context.evidence_id, label, callbacks)

        assert self._status(case_context) == after_ingestion
        assert json.loads((output_dir / "manifest.json").read_text())["status"] == manifest["status"]



class TestHstsEntriesKey:
    """Rows that differ in partition or entry type are all kept (issue #94)."""

    @pytest.fixture
    def collector(self, case_context):
        StatisticsCollector.reset()
        collector = StatisticsCollector.install(db_manager=case_context.manager)
        yield collector
        StatisticsCollector.reset()

    def _ingest(self, extractor, output_dir, evidence_db, case_context, callbacks):
        return extractor.run_ingestion(
            output_dir,
            evidence_db,
            case_context.evidence_id,
            {"evidence_label": case_context.evidence_label},
            callbacks,
        )

    def _records_parsed(self, evidence_db, run_id):
        return {
            row[0]: row[1]
            for row in evidence_db.execute(
                "SELECT partition_index, records_parsed FROM browser_cache_inventory "
                "WHERE run_id = ?",
                (run_id,),
            )
        }

    def test_same_path_on_two_partitions_keeps_both_rows(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context,
        opened_partitions, collector,
    ):
        """Case 1: the same profile path on two partitions, one host in both files."""
        write_file(
            roots[1], HSTS_PATH,
            b"shared.example:HSTS\t0\t19000\t1893456000000,1,0\n"
            b"only-one.example:HSTS\t0\t19000\t1893456000000,1,0\n",
        )
        write_file(
            roots[2], HSTS_PATH,
            b"shared.example:HSTS\t0\t19001\t1924992000000,1,1\n"
            b"only-two.example:HSTS\t0\t19001\t1924992000000,1,1\n",
        )
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 2)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id,
            evidence_label=case_context.evidence_label,
        )
        assert len(manifest["files"]) == 2

        counts = self._ingest(extractor, output_dir, evidence_db, case_context, callbacks).counts

        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert counts == {"urls": 4, "hsts_entries": 4, "failed_files": 0}
        assert len(rows) == 4
        shared = sorted(
            (r["partition_index"], r["expiry"], r["include_subdomains"], r["forensic_path"])
            for r in rows
            if r["decoded_host"] == "shared.example"
        )
        assert shared == [
            (1, 1893456000.0, 0, f"p1:/{HSTS_PATH}"),
            (2, 1924992000.0, 1, f"p2:/{HSTS_PATH}"),
        ]
        assert {r["entry_type"] for r in rows} == {"HSTS"}
        # Inventory: 2 URL rows + 2 HSTS rows per file
        assert self._records_parsed(evidence_db, manifest["run_id"]) == {1: 4, 2: 4}
        stats = get_extractor_statistics_by_name(
            case_context.manager,
            case_context.evidence_id,
            case_context.evidence_label,
            extractor.metadata.name,
        )
        ingested = stats["ingested"]
        ingested = json.loads(ingested) if isinstance(ingested, str) else ingested
        assert ingested["hsts_entries"] == len(rows)

        # Ingesting the same run again does not add rows
        self._ingest(extractor, output_dir, evidence_db, case_context, callbacks)
        assert len(get_hsts_entries(evidence_db, case_context.evidence_id)) == 4

    def test_hsts_and_hpkp_line_for_one_host(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        """Case 2: an older Firefox file with an HSTS and an HPKP line for one host."""
        write_file(
            roots[1], HSTS_PATH,
            b"example.com:HSTS\t0\t19000\t1893456000000,1,1\n"
            b"example.com:HPKP\t0\t19000\t1700000000000,1,0,AAAA=\n"
            b"other.example:HSTS\t0\t19000\t1893456000000,1,0\n",
        )
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        counts = self._ingest(extractor, output_dir, evidence_db, case_context, callbacks).counts

        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert counts == {"urls": 3, "hsts_entries": 3, "failed_files": 0}
        assert len(rows) == 3
        example = sorted(
            (r["entry_type"], r["expiry"], r["include_subdomains"])
            for r in rows
            if r["decoded_host"] == "example.com"
        )
        assert example == [("HPKP", 1700000000.0, 0), ("HSTS", 1893456000.0, 1)]
        assert self._records_parsed(evidence_db, manifest["run_id"]) == {1: 6}
        warnings = get_extraction_warnings_by_run(
            evidence_db, case_context.evidence_id, extractor.metadata.name, manifest["run_id"]
        )
        assert not [w for w in warnings if w["warning_type"] == "unknown_entry_type"]

    def test_repeated_host_and_type_keeps_the_first_line(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        """A repeated key in one file is one row, from the first line, as Firefox reads it.

        The further line is recorded as an extraction warning; the count is the rows.
        """
        write_file(
            roots[1], HSTS_PATH,
            b"example.com:HSTS\t0\t19000\t1700000000000,1,0\n"
            b"example.com:HSTS\t0\t19001\t1893456000000,1,1\n",
        )
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )

        counts = self._ingest(extractor, output_dir, evidence_db, case_context, callbacks).counts

        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert counts["hsts_entries"] == len(rows) == 1
        assert (rows[0]["expiry"], rows[0]["include_subdomains"]) == (1700000000.0, 0)
        warnings = [
            w
            for w in get_extraction_warnings_by_run(
                evidence_db, case_context.evidence_id, extractor.metadata.name, manifest["run_id"]
            )
            if w["warning_type"] == "duplicate_entry"
        ]
        assert len(warnings) == 1
        assert warnings[0]["item_name"] == "example.com:HSTS"
        assert warnings[0]["source_file"] == f"/{HSTS_PATH}"
        context = warnings[0]["context_json"]
        context = json.loads(context) if isinstance(context, str) else context
        assert context["expiry_ms"] == 1893456000000


class TestStateValues:
    """State values of Firefox's SecurityPropertyState enum."""

    @pytest.mark.parametrize(
        "state, mode",
        [(0, "unset"), (1, "force-https"), (2, "knockout"), (3, "negative"), (9, None)],
    )
    def test_state_to_mode(self, state, mode):
        content = f"example.com:HSTS\t0\t19000\t1893456000000,{state},0\n"

        entries = parse_transport_security_file(content, "SiteSecurityServiceState.txt")

        assert len(entries) == 1
        assert entries[0]["state"] == state
        assert entries[0]["mode"] == mode


SUFFIX_NEWS = "^partitionKey=%28https%2Cnews.example%29"
SUFFIX_SHOP = "^partitionKey=%28https%2Cshop.example%29"


class TestOriginAttributes:
    """The origin-attribute suffix is split from the host (issue #114)."""

    def _parse(self, line, warning_collector=None):
        return parse_transport_security_file(
            line, "SiteSecurityServiceState.txt", warning_collector=warning_collector
        )

    def test_partition_key_is_split_from_the_host(self):
        entries = self._parse(
            f"tracker.example{SUFFIX_NEWS}:HSTS\t3\t19700\t1767225600000,1,0\n"
        )

        assert len(entries) == 1
        assert entries[0]["host"] == "tracker.example"
        assert entries[0]["origin_attributes"] == SUFFIX_NEWS
        assert entries[0]["entry_type"] == "HSTS"
        assert entries[0]["expiry_ms"] == 1767225600000

    def test_line_without_suffix_is_unchanged(self):
        entries = self._parse("example.com:HSTS\t0\t19000\t1893456000000,1,1\n")

        assert entries[0]["host"] == "example.com"
        assert entries[0]["origin_attributes"] == ""
        assert entries[0]["include_subdomains"] == 1

    def test_first_party_domain_and_several_attributes(self):
        entries = self._parse(
            "a.example^firstPartyDomain=other.example:HSTS\t0\t19000\t1893456000000,1,0\n"
            "b.example^firstPartyDomain=other.example&partitionKey=%28https%2Cx.example%2Cf%29"
            ":HSTS\t0\t19000\t1893456000000,1,0\n"
        )

        assert [(e["host"], e["origin_attributes"]) for e in entries] == [
            ("a.example", "^firstPartyDomain=other.example"),
            (
                "b.example",
                "^firstPartyDomain=other.example&partitionKey=%28https%2Cx.example%2Cf%29",
            ),
        ]

    def test_empty_host_is_a_format_error(self):
        collector = Mock()

        with pytest.raises(PartNotRead, match="line 1 has no host"):
            self._parse(f"{SUFFIX_NEWS}:HSTS\t0\t19000\t1893456000000,1,0\n", collector)

        values = [c.kwargs["item_value"] for c in collector.add_warning.call_args_list]
        assert "empty_host" in values

    @pytest.mark.parametrize(
        "suffix, described",
        [
            ("", ""),
            (SUFFIX_NEWS, f"{SUFFIX_NEWS} (partitionKey=(https,news.example))"),
            ("^firstPartyDomain=other.example", "^firstPartyDomain=other.example"),
            (
                "^partitionKey=%28https%2C%5B%2B%2B1%5D%29",
                "^partitionKey=%28https%2C%5B%2B%2B1%5D%29 (partitionKey=(https,[++1]))",
            ),
            ("^privateBrowsingId=1&userContextId=2", "^privateBrowsingId=1&userContextId=2"),
            (
                "^partitionKey=x%0Amode%3A+knockout%00",
                "^partitionKey=x%0Amode%3A+knockout%00 (partitionKey=x\\nmode: knockout\\x00)",
            ),
            ("^firstPartyDomain=a%5Cnb", "^firstPartyDomain=a%5Cnb (firstPartyDomain=a\\\\nb)"),
        ],
    )
    def test_format_origin_attributes(self, suffix, described):
        assert format_origin_attributes(suffix) == described


class TestOriginAttributesIngestion:
    """Rows and URLs for lines with an origin-attribute suffix (issue #114)."""

    def _extract_and_ingest(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context, content
    ):
        write_file(roots[1], HSTS_PATH, content)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{HSTS_PATH}", 1)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        _, manifest = run_extraction(
            extractor, fs, output_dir, callbacks, evidence_db, case_context.evidence_id
        )
        counts = extractor.run_ingestion(
            output_dir, evidence_db, case_context.evidence_id, {}, callbacks
        )
        return manifest, counts

    def _urls(self, evidence_db, run_id):
        return [
            dict(row)
            for row in evidence_db.execute(
                "SELECT url, domain, notes FROM urls WHERE run_id = ? ORDER BY id", (run_id,)
            )
        ]

    def test_same_host_with_two_partition_keys_and_without(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        manifest, counts = self._extract_and_ingest(
            extractor, roots, output_dir, callbacks, evidence_db, case_context,
            b"tracker.example:HSTS\t0\t19000\t1700000000000,1,0\n"
            + f"tracker.example{SUFFIX_NEWS}:HSTS\t3\t19700\t1767225600000,1,0\n".encode()
            + f"tracker.example{SUFFIX_SHOP}:HSTS\t0\t19701\t1893456000000,1,1\n".encode(),
        )

        assert counts.counts == {"urls": 3, "hsts_entries": 3, "failed_files": 0}
        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert {r["decoded_host"] for r in rows} == {"tracker.example"}
        by_key = {r["hashed_host"]: r for r in rows}
        assert set(by_key) == {
            "firefox_cleartext:tracker.example",
            f"firefox_cleartext:tracker.example{SUFFIX_NEWS}",
            f"firefox_cleartext:tracker.example{SUFFIX_SHOP}",
        }
        news = by_key[f"firefox_cleartext:tracker.example{SUFFIX_NEWS}"]
        assert news["expiry"] == 1767225600.0
        assert f"origin_attributes={SUFFIX_NEWS} (partitionKey=(https,news.example))" in news["notes"]
        shop = by_key[f"firefox_cleartext:tracker.example{SUFFIX_SHOP}"]
        assert (shop["expiry"], shop["include_subdomains"]) == (1893456000.0, 1)
        assert "origin_attributes" not in by_key["firefox_cleartext:tracker.example"]["notes"]

        urls = self._urls(evidence_db, manifest["run_id"])
        assert [(u["url"], u["domain"]) for u in urls] == [
            ("https://tracker.example/", "tracker.example")
        ] * 3
        assert "origin attributes" not in urls[0]["notes"]
        assert "partitionKey=(https,news.example)" in urls[1]["notes"]
        assert "partitionKey=(https,shop.example)" in urls[2]["notes"]
        assert not [u for u in urls if "news.example/" in u["url"]]

        warnings = get_extraction_warnings_by_run(
            evidence_db, case_context.evidence_id, extractor.metadata.name, manifest["run_id"]
        )
        assert not [w for w in warnings if w["warning_type"] == "duplicate_entry"]

    def test_repeated_key_with_suffix_keeps_the_first_line(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        line = f"tracker.example{SUFFIX_NEWS}:HSTS\t0\t19700\t{{}},1,0\n"
        manifest, counts = self._extract_and_ingest(
            extractor, roots, output_dir, callbacks, evidence_db, case_context,
            (line.format(1767225600000) + line.format(1893456000000)).encode(),
        )

        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert counts.counts["hsts_entries"] == len(rows) == 1
        assert rows[0]["expiry"] == 1767225600.0
        warnings = [
            w
            for w in get_extraction_warnings_by_run(
                evidence_db, case_context.evidence_id, extractor.metadata.name, manifest["run_id"]
            )
            if w["warning_type"] == "duplicate_entry"
        ]
        assert [w["item_name"] for w in warnings] == [f"tracker.example{SUFFIX_NEWS}:HSTS"]

    def test_row_with_suffix_in_the_host_is_replaced_by_a_new_run(
        self, extractor, roots, output_dir, callbacks, evidence_db, case_context
    ):
        """A row ingested before #114 kept the suffix in decoded_host; its key is the same."""
        insert_hsts_entries(
            evidence_db,
            case_context.evidence_id,
            [{
                "browser": "firefox",
                "profile": "abc123.default-release",
                "hashed_host": f"firefox_cleartext:tracker.example{SUFFIX_NEWS}",
                "decoded_host": f"tracker.example{SUFFIX_NEWS}",
                "decode_method": "cleartext",
                "entry_type": "HSTS",
                "run_id": "ts_firefox_older_run",
                "source_path": f"/{HSTS_PATH}",
                "partition_index": 1,
            }],
        )

        self._extract_and_ingest(
            extractor, roots, output_dir, callbacks, evidence_db, case_context,
            f"tracker.example{SUFFIX_NEWS}:HSTS\t3\t19700\t1767225600000,1,0\n".encode(),
        )

        rows = get_hsts_entries(evidence_db, case_context.evidence_id)
        assert len(rows) == 1
        assert rows[0]["decoded_host"] == "tracker.example"
        assert rows[0]["run_id"] != "ts_firefox_older_run"
