"""
Tests for ChromiumDownloadsExtractor.

Tests cover:
- Metadata: name, version, category, capabilities
- Registry: discovery
- Patterns: History file patterns (downloads are in History database)
- Parsers: ChromiumDownload dataclass, state mapping, danger types
- Extraction: file list discovery, manifest creation
- Ingestion: database inserts, statistics
- Error handling: cancellation, empty config
"""

import json
import sqlite3
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone

import pytest

from extractors.browser.chromium.downloads import ChromiumDownloadsExtractor
from extractors.browser.chromium._parsers import (
    ChromiumDownload,
    parse_downloads,
    get_download_stats,
)
from extractors.browser.chromium._patterns import (
    CHROMIUM_BROWSERS,
    CHROMIUM_ARTIFACTS,
    get_patterns,
)
from tests.fixtures.listed_read_stand_in import listed_read_through_read_file
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

CHROME_FILE = "Users/alice/AppData/Local/Google/Chrome/User Data/Default/History"
EDGE_FILE = "Users/alice/AppData/Local/Microsoft/Edge/User Data/Default/History"


@pytest.fixture
def partition(tmp_path, monkeypatch):
    """Folder of partition 1, the open partition of an image."""
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    return roots[1]


def add_listed_file(conn, evidence_id, root, path, content=b""):
    """Create a History database on partition 1 and list it in the file list."""
    write_file(root, path, content)
    add_to_file_list(conn, evidence_id, f"/{path}", 1)


def run_config(evidence_db, case_context, **extra):
    """Run config with the evidence database; discovery uses its file list only."""
    return {"evidence_conn": evidence_db, "evidence_id": case_context.evidence_id, **extra}



# =============================================================================
# Test Metadata
# =============================================================================

class TestMetadata:
    """Test extractor metadata."""

    def test_metadata_name(self):
        """Extractor has correct name."""
        ext = ChromiumDownloadsExtractor()
        assert ext.metadata.name == "chromium_downloads"

    def test_metadata_display_name(self):
        """Extractor has human-readable display name."""
        ext = ChromiumDownloadsExtractor()
        assert ext.metadata.display_name == "Chromium Downloads"

    def test_metadata_version(self):
        """Extractor has a version."""
        ext = ChromiumDownloadsExtractor()
        assert ext.metadata.version
        assert "." in ext.metadata.version

    def test_metadata_category(self):
        """Extractor is in browser category."""
        ext = ChromiumDownloadsExtractor()
        assert ext.metadata.category == "browser"

    def test_metadata_capabilities(self):
        """Extractor can extract and ingest."""
        ext = ChromiumDownloadsExtractor()
        assert ext.metadata.can_extract is True
        assert ext.metadata.can_ingest is True

    def test_metadata_description_mentions_downloads(self):
        """Description mentions downloads."""
        ext = ChromiumDownloadsExtractor()
        desc = ext.metadata.description.lower()
        assert "download" in desc


# =============================================================================
# Test Patterns
# =============================================================================

class TestPatterns:
    """Test browser path patterns."""

    def test_history_artifact_exists(self):
        """History artifact is defined (downloads are in History db)."""
        assert "history" in CHROMIUM_ARTIFACTS

    def test_get_patterns_chrome(self):
        """Get Chrome history patterns (for downloads)."""
        patterns = get_patterns("chrome", "history")
        assert len(patterns) > 0
        for p in patterns:
            assert "History" in p

    def test_get_patterns_edge(self):
        """Get Edge history patterns."""
        patterns = get_patterns("edge", "history")
        assert len(patterns) > 0

    def test_get_patterns_brave(self):
        """Get Brave history patterns."""
        patterns = get_patterns("brave", "history")
        assert len(patterns) > 0


# =============================================================================
# Test Parsers
# =============================================================================

class TestParsers:
    """Test parser functions and dataclasses."""

    def test_download_dataclass(self):
        """ChromiumDownload dataclass has all required fields."""
        from datetime import datetime

        dl = ChromiumDownload(
            id=1,
            target_path="/home/user/Downloads/file.pdf",
            start_time=datetime(2023, 1, 1),
            start_time_iso="2023-01-01T00:00:00+00:00",
            end_time=datetime(2023, 1, 1, 0, 1),
            end_time_iso="2023-01-01T00:01:00+00:00",
            received_bytes=1024,
            total_bytes=1024,
            state="complete",  # Pre-mapped string
            danger_type="not_dangerous",  # Pre-mapped string
            opened=False,
            last_access_time=None,
            last_access_time_iso=None,
            referrer="https://example.com",
            tab_url="https://example.com/download",
            tab_referrer_url="https://example.com",
            mime_type="application/pdf",
            original_mime_type="application/pdf",
            url_chain=["https://example.com/file.pdf"],
        )
        assert dl.target_path == "/home/user/Downloads/file.pdf"
        assert dl.state == "complete"
        assert dl.danger_type == "not_dangerous"

    def test_download_state_values(self):
        """Download state is pre-mapped string."""
        from datetime import datetime

        # COMPLETE
        dl_complete = ChromiumDownload(
            id=1, target_path="", start_time=None, start_time_iso=None,
            end_time=None, end_time_iso=None, received_bytes=0, total_bytes=0,
            state="complete", danger_type="not_dangerous", opened=False,
            last_access_time=None, last_access_time_iso=None,
            referrer="", tab_url="", tab_referrer_url="", mime_type="",
            original_mime_type="", url_chain=[],
        )
        assert dl_complete.state == "complete"

        # IN_PROGRESS
        dl_progress = ChromiumDownload(
            id=1, target_path="", start_time=None, start_time_iso=None,
            end_time=None, end_time_iso=None, received_bytes=0, total_bytes=0,
            state="in_progress", danger_type="not_dangerous", opened=False,
            last_access_time=None, last_access_time_iso=None,
            referrer="", tab_url="", tab_referrer_url="", mime_type="",
            original_mime_type="", url_chain=[],
        )
        assert dl_progress.state == "in_progress"

        # CANCELLED
        dl_cancelled = ChromiumDownload(
            id=1, target_path="", start_time=None, start_time_iso=None,
            end_time=None, end_time_iso=None, received_bytes=0, total_bytes=0,
            state="cancelled", danger_type="not_dangerous", opened=False,
            last_access_time=None, last_access_time_iso=None,
            referrer="", tab_url="", tab_referrer_url="", mime_type="",
            original_mime_type="", url_chain=[],
        )
        assert dl_cancelled.state == "cancelled"

    def test_download_danger_type_values(self):
        """Download danger type is pre-mapped string."""
        from datetime import datetime

        # NOT_DANGEROUS
        dl_safe = ChromiumDownload(
            id=1, target_path="", start_time=None, start_time_iso=None,
            end_time=None, end_time_iso=None, received_bytes=0, total_bytes=0,
            state="complete", danger_type="not_dangerous", opened=False,
            last_access_time=None, last_access_time_iso=None,
            referrer="", tab_url="", tab_referrer_url="", mime_type="",
            original_mime_type="", url_chain=[],
        )
        assert dl_safe.danger_type == "not_dangerous"

        # DANGEROUS_FILE
        dl_dangerous = ChromiumDownload(
            id=1, target_path="", start_time=None, start_time_iso=None,
            end_time=None, end_time_iso=None, received_bytes=0, total_bytes=0,
            state="complete", danger_type="dangerous_file", opened=False,
            last_access_time=None, last_access_time_iso=None,
            referrer="", tab_url="", tab_referrer_url="", mime_type="",
            original_mime_type="", url_chain=[],
        )
        assert dl_dangerous.danger_type == "dangerous_file"


class TestParsersWithDatabase:
    """Test parsers with real SQLite data."""

    @pytest.fixture
    def history_db(self, tmp_path):
        """Create a test History database with downloads table."""
        db_path = tmp_path / "History"
        conn = sqlite3.connect(db_path)

        # Create downloads table (Chromium schema)
        conn.execute("""
            CREATE TABLE downloads (
                id INTEGER PRIMARY KEY,
                target_path TEXT NOT NULL,
                start_time INTEGER NOT NULL,
                end_time INTEGER NOT NULL,
                received_bytes INTEGER NOT NULL,
                total_bytes INTEGER NOT NULL,
                state INTEGER NOT NULL,
                danger_type INTEGER NOT NULL DEFAULT 0,
                opened INTEGER NOT NULL DEFAULT 0,
                last_access_time INTEGER DEFAULT 0,
                referrer TEXT DEFAULT '',
                tab_url TEXT DEFAULT '',
                tab_referrer_url TEXT DEFAULT '',
                mime_type TEXT DEFAULT '',
                original_mime_type TEXT DEFAULT ''
            )
        """)

        conn.execute("CREATE TABLE downloads_url_chains (id INTEGER, chain_index INTEGER, url TEXT)")

        # Insert test data
        conn.execute("""
            INSERT INTO downloads (id, target_path, start_time, end_time, received_bytes,
                total_bytes, state, danger_type, opened, last_access_time,
                referrer, tab_url, tab_referrer_url, mime_type, original_mime_type) VALUES
            (1, '/home/user/Downloads/report.pdf', 13350000000000000, 13350000060000000,
             102400, 102400, 1, 0, 1, 0,
             'https://example.com', 'https://example.com/download', '', 'application/pdf', 'application/pdf'),
            (2, '/home/user/Downloads/malware.exe', 13360000000000000, 13360000030000000,
             51200, 51200, 1, 1, 0, 0,
             'https://bad.com', 'https://bad.com/file', '', 'application/octet-stream', 'application/octet-stream')
        """)
        conn.commit()
        conn.close()
        return db_path

    def test_parse_downloads(self, history_db):
        """Parse downloads from database."""
        conn = sqlite3.connect(history_db)
        conn.row_factory = sqlite3.Row

        downloads = list(parse_downloads(conn))
        conn.close()

        assert len(downloads) == 2

        # First download - safe PDF
        pdf_dl = next(d for d in downloads if d.id == 1)
        assert "report.pdf" in pdf_dl.target_path
        assert pdf_dl.state == "complete"
        assert pdf_dl.danger_type == "not_dangerous"
        assert pdf_dl.opened is True

        # Second download - dangerous file
        exe_dl = next(d for d in downloads if d.id == 2)
        assert "malware.exe" in exe_dl.target_path
        assert exe_dl.danger_type == "dangerous_file"
        assert exe_dl.opened is False

    def test_get_download_stats(self, history_db):
        """Get download statistics."""
        conn = sqlite3.connect(history_db)
        conn.row_factory = sqlite3.Row

        stats = get_download_stats(conn)
        conn.close()

        assert stats["download_count"] == 2
        assert stats["complete_count"] >= 1
        assert stats["dangerous_count"] >= 1


# =============================================================================
# Test Extraction
# =============================================================================

class TestExtraction:
    """Test extraction workflow."""

    def test_can_run_extraction_no_fs(self):
        """Extraction requires filesystem."""
        ext = ChromiumDownloadsExtractor()
        can_run, msg = ext.can_run_extraction(None)
        assert can_run is False

    def test_can_run_extraction_with_fs(self):
        """Extraction can run with filesystem."""
        ext = ChromiumDownloadsExtractor()
        mock_fs = MagicMock()
        can_run, msg = ext.can_run_extraction(mock_fs)
        assert can_run is True

    def test_extraction_creates_manifest(self, tmp_path, partition, evidence_db, case_context):
        """Extraction creates manifest.json, also when the file list has no History database."""
        ext = ChromiumDownloadsExtractor()

        # A file list without a History database
        add_to_file_list(evidence_db, case_context.evidence_id, "/Windows/notepad.exe", 1)
        fs = PartitionFS(partition, 1, EWF_PATHS)

        callbacks = mock_callbacks()

        output_dir = tmp_path / "output"
        output_dir.mkdir()

        config = run_config(evidence_db, case_context)

        ext.run_extraction(
            evidence_fs=fs,
            output_dir=output_dir,
            callbacks=callbacks,
            config=config,
        )

        manifest_path = output_dir / "manifest.json"
        assert manifest_path.exists()

        with open(manifest_path) as f:
            manifest = json.load(f)

        assert manifest["extractor"] == "chromium_downloads"
        assert manifest["status"] == "ok"
        assert manifest["files"] == []  # No files found
        callbacks.on_error.assert_not_called()


# =============================================================================
# Test Ingestion
# =============================================================================

class TestIngestion:
    """Test ingestion workflow."""

    def test_can_run_ingestion_no_manifest(self, tmp_path):
        """Ingestion requires manifest."""
        ext = ChromiumDownloadsExtractor()
        can_run, msg = ext.can_run_ingestion(tmp_path)
        assert can_run is False
        assert "manifest" in msg.lower()

    def test_can_run_ingestion_with_manifest(self, tmp_path):
        """Ingestion can run with manifest."""
        ext = ChromiumDownloadsExtractor()

        manifest = {"extractor_name": "chromium_downloads", "extracted_files": []}
        (tmp_path / "manifest.json").write_text(json.dumps(manifest))

        can_run, msg = ext.can_run_ingestion(tmp_path)
        assert can_run is True


# =============================================================================
# Test Error Handling
# =============================================================================

class TestErrorHandling:
    """Test error handling."""

    def test_handles_cancelled_extraction(self, tmp_path, partition, evidence_db, case_context):
        """Extraction handles cancellation gracefully."""
        ext = ChromiumDownloadsExtractor()

        add_listed_file(evidence_db, case_context.evidence_id, partition, CHROME_FILE)
        fs = PartitionFS(partition, 1, EWF_PATHS)

        callbacks = mock_callbacks()
        callbacks.is_cancelled.return_value = True  # Cancelled immediately

        output_dir = tmp_path / "output"
        output_dir.mkdir()

        # Should not raise
        ext.run_extraction(
            evidence_fs=fs,
            output_dir=output_dir,
            callbacks=callbacks,
            config=run_config(evidence_db, case_context),
        )

        # Should have created manifest even if cancelled
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert manifest["status"] == "cancelled"
        assert manifest["files"] == []

    def test_handles_empty_config(self, tmp_path, partition, evidence_db, case_context):
        """A config with the run context only: every browser is searched (#162)."""
        ext = ChromiumDownloadsExtractor()

        for path in (CHROME_FILE, EDGE_FILE):
            add_listed_file(evidence_db, case_context.evidence_id, partition, path)
        fs = PartitionFS(partition, 1, EWF_PATHS)

        output_dir = tmp_path / "output"
        output_dir.mkdir()

        # A run has no browser selection: it searches all browsers
        ext.run_extraction(
            evidence_fs=fs,
            output_dir=output_dir,
            callbacks=mock_callbacks(),
            config=run_config(evidence_db, case_context),
        )

        # The files of more than one browser were found
        manifest = json.loads((output_dir / "manifest.json").read_text())
        assert sorted(f["browser"] for f in manifest["files"]) == ["chrome", "edge"]

# =============================================================================
# Test Filename Generation (collision prevention)
# =============================================================================

class TestFilenameGeneration:
    """Test unique filename generation for multi-user/multi-partition support.

    Regression: When multiple OS users have the same browser and profile name
    (e.g., both 'Anwender' and 'User' have Edge/Default), the extracted files
    must NOT overwrite each other.  The filename must include a path-based hash.
    """

    def test_filename_includes_path_hash(self, tmp_path):
        """Filename must include path hash for uniqueness."""
        import hashlib

        ext = ChromiumDownloadsExtractor()
        mock_fs = MagicMock()
        mock_fs.read_file.return_value = b"\x00" * 100
        listed_read_through_read_file(mock_fs)

        file_info = {
            "logical_path": "/Users/Anwender/AppData/Local/Microsoft/Edge/User Data/Default/History",
            "browser": "edge",
            "profile": "Default",
            "partition_index": 3,
        }

        result = ext._extract_file_from_info(mock_fs, file_info, tmp_path, "test_run")

        filename = result["local_filename"]
        expected_hash = hashlib.sha256(file_info["logical_path"].encode()).hexdigest()[:8]
        assert expected_hash in filename, (
            f"Filename '{filename}' must contain path hash '{expected_hash}'"
        )
        # Format: edge_Default_p3_{hash}_History
        assert filename == f"edge_Default_p3_{expected_hash}_History"

    def test_different_users_produce_unique_filenames(self, tmp_path):
        """Same browser/profile from different OS users must produce unique filenames."""
        ext = ChromiumDownloadsExtractor()
        mock_fs = MagicMock()
        mock_fs.read_file.return_value = b"\x00" * 100
        listed_read_through_read_file(mock_fs)

        file_info_user1 = {
            "logical_path": "/Users/Anwender/AppData/Local/Microsoft/Edge/User Data/Default/History",
            "browser": "edge",
            "profile": "Default",
            "partition_index": 3,
        }
        file_info_user2 = {
            "logical_path": "/Users/User/AppData/Local/Microsoft/Edge/User Data/Default/History",
            "browser": "edge",
            "profile": "Default",
            "partition_index": 3,
        }

        result1 = ext._extract_file_from_info(mock_fs, file_info_user1, tmp_path, "run1")
        result2 = ext._extract_file_from_info(mock_fs, file_info_user2, tmp_path, "run2")

        assert result1["local_filename"] != result2["local_filename"], (
            f"Files from different OS users must have unique names, "
            f"got '{result1['local_filename']}' for both"
        )
        # Both files should exist on disk (not overwritten)
        assert (tmp_path / result1["local_filename"]).exists()
        assert (tmp_path / result2["local_filename"]).exists()

    def test_filename_includes_partition(self, tmp_path):
        """Filename must include partition index."""
        ext = ChromiumDownloadsExtractor()
        mock_fs = MagicMock()
        mock_fs.read_file.return_value = b"\x00" * 100
        listed_read_through_read_file(mock_fs)

        file_info = {
            "logical_path": "/Users/test/Chrome/Default/History",
            "browser": "chrome",
            "profile": "Default",
            "partition_index": 2,
        }

        result = ext._extract_file_from_info(mock_fs, file_info, tmp_path, "run1")
        assert "_p2_" in result["local_filename"]