"""
Tests for ChromiumBookmarksExtractor.

Tests cover:
- Metadata: name, version, category, capabilities
- Registry: discovery
- Patterns: bookmarks file patterns for all Chromium browsers
- Parsers: ChromiumBookmark dataclass, JSON parsing, folder hierarchy
- Extraction: file list discovery, manifest creation
- Ingestion: database inserts
- Error handling: cancellation, empty config, malformed JSON
"""

import json
import sqlite3
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.bookmarks import ChromiumBookmarksExtractor
from extractors.browser.chromium._parsers import (
    ChromiumBookmark,
    parse_bookmarks_json,
)
from extractors.browser.chromium._patterns import (
    CHROMIUM_BROWSERS,
    CHROMIUM_ARTIFACTS,
    get_patterns,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

CHROME_FILE = "Users/alice/AppData/Local/Google/Chrome/User Data/Default/Bookmarks"
EDGE_FILE = "Users/alice/AppData/Local/Microsoft/Edge/User Data/Default/Bookmarks"


@pytest.fixture
def partition(tmp_path, monkeypatch):
    """Folder of partition 1, the open partition of an image."""
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    return roots[1]


def add_listed_file(conn, evidence_id, root, path, content=b""):
    """Create a bookmark file on partition 1 and list it in the file list."""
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
        ext = ChromiumBookmarksExtractor()
        assert ext.metadata.name == "chromium_bookmarks"

    def test_metadata_display_name(self):
        """Extractor has human-readable display name."""
        ext = ChromiumBookmarksExtractor()
        assert ext.metadata.display_name == "Chromium Bookmarks"

    def test_metadata_version(self):
        """Extractor has a version."""
        ext = ChromiumBookmarksExtractor()
        assert ext.metadata.version
        assert "." in ext.metadata.version

    def test_metadata_category(self):
        """Extractor is in browser category."""
        ext = ChromiumBookmarksExtractor()
        assert ext.metadata.category == "browser"

    def test_metadata_capabilities(self):
        """Extractor can extract and ingest."""
        ext = ChromiumBookmarksExtractor()
        assert ext.metadata.can_extract is True
        assert ext.metadata.can_ingest is True

    def test_metadata_description_mentions_browsers(self):
        """Description lists supported browsers."""
        ext = ChromiumBookmarksExtractor()
        desc = ext.metadata.description.lower()
        assert "chrome" in desc or "chromium" in desc


# =============================================================================
# Test Patterns
# =============================================================================

class TestPatterns:
    """Test browser path patterns."""

    def test_bookmarks_artifact_in_chromium_artifacts(self):
        """Bookmarks artifact is defined."""
        assert "bookmarks" in CHROMIUM_ARTIFACTS

    def test_bookmarks_patterns_are_list(self):
        """Bookmarks patterns resolve to a list."""
        patterns = CHROMIUM_ARTIFACTS.get("bookmarks", [])
        assert isinstance(patterns, list)
        assert len(patterns) > 0

    def test_get_patterns_chrome(self):
        """Get Chrome bookmarks patterns."""
        patterns = get_patterns("chrome", "bookmarks")
        assert len(patterns) > 0
        # All patterns should include Bookmarks file
        for p in patterns:
            assert "Bookmarks" in p

    def test_get_patterns_edge(self):
        """Get Edge bookmarks patterns."""
        patterns = get_patterns("edge", "bookmarks")
        assert len(patterns) > 0

    def test_get_patterns_brave(self):
        """Get Brave bookmarks patterns."""
        patterns = get_patterns("brave", "bookmarks")
        assert len(patterns) > 0


# =============================================================================
# Test Parsers
# =============================================================================

class TestParsers:
    """Test parser functions and dataclasses."""

    def test_bookmark_dataclass(self):
        """ChromiumBookmark dataclass has all required fields."""
        from datetime import datetime

        bm = ChromiumBookmark(
            id="1",
            name="Example",
            url="https://example.com",
            date_added=datetime(2023, 1, 1),
            date_added_iso="2023-01-01T00:00:00+00:00",
            date_modified=None,
            date_modified_iso=None,
            bookmark_type="url",
            folder_path="Bookmarks Bar/Tech",
            guid="abc-123-def",
        )
        assert bm.name == "Example"
        assert bm.url == "https://example.com"
        assert bm.folder_path == "Bookmarks Bar/Tech"
        assert bm.bookmark_type == "url"

    def test_bookmark_date_added_iso(self):
        """Bookmark has ISO timestamp from parser."""
        from datetime import datetime

        bm = ChromiumBookmark(
            id="1",
            name="Test",
            url="https://test.com",
            date_added=datetime(2023, 1, 1),
            date_added_iso="2023-01-01T00:00:00+00:00",
            date_modified=None,
            date_modified_iso=None,
            bookmark_type="url",
            folder_path="",
            guid="test",
        )
        # ISO format is pre-computed by parser
        assert bm.date_added_iso is not None
        assert "2023" in bm.date_added_iso


class TestParsersWithJSON:
    """Test parsers with real JSON data."""

    @pytest.fixture
    def bookmarks_json(self):
        """Create a test Bookmarks JSON structure."""
        return {
            "checksum": "abc123",
            "roots": {
                "bookmark_bar": {
                    "children": [
                        {
                            "id": "1",
                            "name": "Google",
                            "type": "url",
                            "url": "https://www.google.com",
                            "date_added": "13300000000000000",
                            "guid": "guid-1",
                        },
                        {
                            "id": "2",
                            "name": "Tech",
                            "type": "folder",
                            "date_added": "13300000000000000",
                            "date_modified": "13350000000000000",
                            "guid": "guid-2",
                            "children": [
                                {
                                    "id": "3",
                                    "name": "GitHub",
                                    "type": "url",
                                    "url": "https://github.com",
                                    "date_added": "13310000000000000",
                                    "guid": "guid-3",
                                }
                            ],
                        },
                    ],
                    "date_added": "0",
                    "date_modified": "0",
                    "guid": "root-bar",
                    "id": "0",
                    "name": "Bookmarks bar",
                    "type": "folder",
                },
                "other": {
                    "children": [],
                    "date_added": "0",
                    "date_modified": "0",
                    "guid": "root-other",
                    "id": "0",
                    "name": "Other bookmarks",
                    "type": "folder",
                },
                "synced": {
                    "children": [],
                    "date_added": "0",
                    "date_modified": "0",
                    "guid": "root-synced",
                    "id": "0",
                    "name": "Mobile bookmarks",
                    "type": "folder",
                },
            },
            "version": 1,
        }

    def test_parse_bookmarks_json(self, bookmarks_json):
        """Parse bookmarks from JSON."""
        bookmarks = list(parse_bookmarks_json(bookmarks_json))

        # Parser returns both folders and URLs
        url_bookmarks = [b for b in bookmarks if b.bookmark_type == "url"]
        folder_bookmarks = [b for b in bookmarks if b.bookmark_type == "folder"]

        # Should have 2 URL bookmarks (Google, GitHub)
        assert len(url_bookmarks) == 2

        # Should have folders (root + nested)
        assert len(folder_bookmarks) >= 1

        # Check URL bookmarks
        google = next(b for b in url_bookmarks if b.name == "Google")
        assert google.url == "https://www.google.com"

        # Nested bookmark
        github = next(b for b in url_bookmarks if b.name == "GitHub")
        assert github.url == "https://github.com"
        # Should show folder hierarchy
        assert "Tech" in github.folder_path

    def test_parse_bookmarks_empty_roots(self):
        """A browser always writes the root folders: none is an error (#233)."""
        data = {"checksum": "abc", "roots": {}, "version": 1}
        with pytest.raises(PartNotRead, match="the entry roots holds no folder"):
            list(parse_bookmarks_json(data))

    def test_parse_bookmarks_missing_roots(self):
        """A file without the root folders is an error (#233)."""
        data = {"checksum": "abc", "version": 1}
        with pytest.raises(PartNotRead, match="the file has no entry roots"):
            list(parse_bookmarks_json(data))


# =============================================================================
# Test Extraction
# =============================================================================

class TestExtraction:
    """Test extraction workflow."""

    def test_can_run_extraction_no_fs(self):
        """Extraction requires filesystem."""
        ext = ChromiumBookmarksExtractor()
        can_run, msg = ext.can_run_extraction(None)
        assert can_run is False

    def test_can_run_extraction_with_fs(self):
        """Extraction can run with filesystem."""
        ext = ChromiumBookmarksExtractor()
        mock_fs = MagicMock()
        can_run, msg = ext.can_run_extraction(mock_fs)
        assert can_run is True

    def test_extraction_creates_manifest(self, tmp_path, partition, evidence_db, case_context):
        """Extraction creates manifest.json, also when the file list has no bookmark file."""
        ext = ChromiumBookmarksExtractor()

        # A file list without a bookmark file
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

        assert manifest["extractor"] == "chromium_bookmarks"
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
        ext = ChromiumBookmarksExtractor()
        can_run, msg = ext.can_run_ingestion(tmp_path)
        assert can_run is False
        assert "manifest" in msg.lower()

    def test_can_run_ingestion_with_manifest(self, tmp_path):
        """Ingestion can run with manifest."""
        ext = ChromiumBookmarksExtractor()

        manifest = {"extractor_name": "chromium_bookmarks", "extracted_files": []}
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
        ext = ChromiumBookmarksExtractor()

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
        ext = ChromiumBookmarksExtractor()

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

    def test_handles_malformed_json(self, tmp_path):
        """A JSON file that holds no bookmarks is an error (#233)."""
        data = {"not": "bookmarks"}
        with pytest.raises(PartNotRead, match="the file has no entry roots"):
            list(parse_bookmarks_json(data))
