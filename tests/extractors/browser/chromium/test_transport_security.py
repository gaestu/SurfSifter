"""
Tests for Chromium TransportSecurity (HSTS) extractor.

Covers:
- HSTS schema conflict resolution (INSERT OR REPLACE for re-runs)
- Within-file deduplication of hashed_host entries
- insert_hsts_entries with unique constraint handling
"""

import sqlite3
from typing import Any, Dict, List

import pytest

from core.database.helpers.hsts import (
    insert_hsts_entries,
    get_hsts_entries,
)
from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.manager import _ensure_hsts_entries_key
from core.database.schema import TABLE_SCHEMAS


# =============================================================================
# Fixtures
# =============================================================================

@pytest.fixture
def hsts_db():
    """In-memory evidence database with all migrations, as DatabaseManager opens it."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_hsts_entries_key(conn)
    yield conn
    conn.close()


def _make_hsts_record(
    hashed_host: str,
    run_id: str = "run1",
    browser: str = "edge",
    source_path: str = "/p3/edge/TransportSecurity",
    **overrides,
) -> Dict[str, Any]:
    """Create a minimal HSTS record dict."""
    record = {
        "browser": browser,
        "profile": "Default",
        "hashed_host": hashed_host,
        "sts_observed": 1700000000.0,
        "expiry": 1731536000.0,
        "mode": "force-https",
        "include_subdomains": 1,
        "decoded_host": None,
        "decode_method": None,
        "run_id": run_id,
        "source_path": source_path,
        "discovered_by": "transport_security:1.0:run1",
        "partition_index": 3,
        "fs_type": "NTFS",
        "logical_path": source_path,
        "forensic_path": None,
    }
    record.update(overrides)
    return record


# =============================================================================
# Schema Configuration Tests
# =============================================================================

class TestHstsSchemaConfig:
    """Verify schema is configured for REPLACE conflict resolution."""

    def test_conflict_action_is_replace(self):
        """HSTS schema uses REPLACE to handle re-run conflicts."""
        from core.database.schema.base import ConflictAction
        schema = TABLE_SCHEMAS["hsts_entries"]
        assert schema.conflict_action == ConflictAction.REPLACE


# =============================================================================
# Insert / UNIQUE Constraint Tests
# =============================================================================

class TestHstsInsertReplace:
    """Test that HSTS inserts use REPLACE for duplicate (evidence_id, hashed_host, source_path)."""

    def test_insert_basic(self, hsts_db):
        """Basic insertion works."""
        records = [
            _make_hsts_record("hash_abc"),
            _make_hsts_record("hash_def"),
        ]
        count = insert_hsts_entries(hsts_db, evidence_id=1, entries=records)
        assert count == 2

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        assert len(rows) == 2

    def test_rerun_replaces_entries(self, hsts_db):
        """Re-running with different run_id replaces existing entries."""
        # First run
        records_v1 = [
            _make_hsts_record("hash_abc", run_id="run_old", expiry=1700000000.0),
            _make_hsts_record("hash_def", run_id="run_old", expiry=1700000000.0),
        ]
        insert_hsts_entries(hsts_db, evidence_id=1, entries=records_v1)

        # Second run (same hashed_hosts, different run_id) — should NOT error
        records_v2 = [
            _make_hsts_record("hash_abc", run_id="run_new", expiry=1800000000.0),
            _make_hsts_record("hash_def", run_id="run_new", expiry=1800000000.0),
        ]
        count = insert_hsts_entries(hsts_db, evidence_id=1, entries=records_v2)
        assert count == 2

        # Only 2 rows total (replaced, not appended)
        rows = get_hsts_entries(hsts_db, evidence_id=1)
        assert len(rows) == 2

        # Data should reflect the new run
        for row in rows:
            assert row["run_id"] == "run_new"
            assert row["expiry"] == 1800000000.0

    def test_duplicate_hashed_host_in_same_file(self, hsts_db):
        """Duplicate hashed_host within one file is handled by REPLACE."""
        records = [
            _make_hsts_record("hash_abc", expiry=1700000000.0),
            _make_hsts_record("hash_abc", expiry=1800000000.0),  # duplicate
        ]
        # Should NOT raise IntegrityError
        count = insert_hsts_entries(hsts_db, evidence_id=1, entries=records)
        # REPLACE: last one wins
        assert count >= 1

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        assert len(rows) == 1
        assert rows[0]["expiry"] == 1800000000.0

    def test_different_source_paths_no_conflict(self, hsts_db):
        """Same hashed_host from different source files is allowed."""
        records = [
            _make_hsts_record("hash_abc", source_path="/edge/TransportSecurity"),
            _make_hsts_record("hash_abc", source_path="/chrome/TransportSecurity"),
        ]
        count = insert_hsts_entries(hsts_db, evidence_id=1, entries=records)
        assert count == 2

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        assert len(rows) == 2

    def test_different_evidence_ids_no_conflict(self, hsts_db):
        """Same hashed_host in different evidences is allowed."""
        records = [_make_hsts_record("hash_abc")]
        insert_hsts_entries(hsts_db, evidence_id=1, entries=records)
        insert_hsts_entries(hsts_db, evidence_id=2, entries=records)

        assert len(get_hsts_entries(hsts_db, evidence_id=1)) == 1
        assert len(get_hsts_entries(hsts_db, evidence_id=2)) == 1


# =============================================================================
# Hashed-Host Mapping Format Tests
# =============================================================================

class TestHashedHostFormat:
    """Test parsing of the top-level hashed-host object mapping format."""

    @pytest.fixture
    def extractor(self):
        """Create a minimal ChromiumTransportSecurityExtractor instance."""
        from unittest.mock import PropertyMock, patch
        from extractors.browser.chromium.transport_security.extractor import (
            ChromiumTransportSecurityExtractor,
        )
        from extractors.base import ExtractorMetadata

        ext = ChromiumTransportSecurityExtractor.__new__(ChromiumTransportSecurityExtractor)
        meta = ExtractorMetadata(
            name="transport_security",
            display_name="Transport Security",
            description="test",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )
        with patch.object(
            ChromiumTransportSecurityExtractor, "metadata",
            new_callable=PropertyMock, return_value=meta,
        ):
            yield ext

    @pytest.fixture
    def file_entry(self):
        return {
            "browser": "chrome",
            "profile": "Default",
            "logical_path": "/p3/chrome/TransportSecurity",
            "forensic_path": None,
            "partition_index": 3,
            "fs_type": "NTFS",
        }

    @pytest.fixture
    def callbacks(self):
        from types import SimpleNamespace
        logs = []
        return SimpleNamespace(on_log=lambda msg, level="info": logs.append(msg))

    def _write_json(self, tmp_path, data):
        import json
        p = tmp_path / "TransportSecurity"
        p.write_text(json.dumps(data), encoding="utf-8")
        return p

    def test_hashed_host_mapping_parsed(self, tmp_path, hsts_db, extractor, file_entry, callbacks):
        """Hashed-host mapping format is parsed when sts list is absent."""
        data = {
            "hashed_host_abc123": {
                "sts_observed": 1700000000.0,
                "expiry": 1731536000.0,
                "mode": "force-https",
                "sts_include_subdomains": False,
            },
            "hashed_host_def456": {
                "sts_observed": 1700100000.0,
                "expiry": 1731636000.0,
                "mode": "force-https",
                "sts_include_subdomains": True,
            },
            "hashed_host_ghi789": {
                "sts_observed": 1700200000.0,
                "expiry": 1731736000.0,
                "mode": "force-https",
                "sts_include_subdomains": False,
            },
            "version": 2,
        }
        fp = self._write_json(tmp_path, data)
        count = extractor._parse_and_insert_hsts(
            fp, file_entry, "run1", 1, hsts_db, callbacks,
        )
        assert count == 3

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        hosts = {r["hashed_host"] for r in rows}
        assert hosts == {"hashed_host_abc123", "hashed_host_def456", "hashed_host_ghi789"}

    def test_sts_list_format_still_works(self, tmp_path, hsts_db, extractor, file_entry, callbacks):
        """The existing sts-list format continues to work."""
        data = {
            "sts": [
                {
                    "host": "host_aaa",
                    "sts_observed": 1700000000.0,
                    "expiry": 1731536000.0,
                    "mode": "force-https",
                    "sts_include_subdomains": False,
                },
                {
                    "host": "host_bbb",
                    "sts_observed": 1700100000.0,
                    "expiry": 1731636000.0,
                    "mode": "force-https",
                    "sts_include_subdomains": True,
                },
            ]
        }
        fp = self._write_json(tmp_path, data)
        count = extractor._parse_and_insert_hsts(
            fp, file_entry, "run1", 1, hsts_db, callbacks,
        )
        assert count == 2

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        hosts = {r["hashed_host"] for r in rows}
        assert hosts == {"host_aaa", "host_bbb"}

    def test_empty_data_returns_zero(self, tmp_path, hsts_db, extractor, file_entry, callbacks):
        """Empty dict returns 0 records."""
        fp = self._write_json(tmp_path, {})
        count = extractor._parse_and_insert_hsts(
            fp, file_entry, "run1", 1, hsts_db, callbacks,
        )
        assert count == 0


# =============================================================================
# Partition and entry type in the key (issue #94)
# =============================================================================

class TestHstsKeyPartitionAndEntryType:
    """Rows that differ only in partition or entry type are kept apart."""

    def test_same_host_and_path_on_two_partitions(self, hsts_db):
        records = [
            _make_hsts_record("hash_abc", partition_index=1, expiry=1700000000.0),
            _make_hsts_record("hash_abc", partition_index=2, expiry=1800000000.0),
        ]
        assert insert_hsts_entries(hsts_db, evidence_id=1, entries=records) == 2

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        assert sorted((r["partition_index"], r["expiry"]) for r in rows) == [
            (1, 1700000000.0),
            (2, 1800000000.0),
        ]

    def test_without_partition_and_with_partition(self, hsts_db):
        records = [
            _make_hsts_record("hash_abc", partition_index=None),
            _make_hsts_record("hash_abc", partition_index=1),
        ]
        assert insert_hsts_entries(hsts_db, evidence_id=1, entries=records) == 2
        assert len(get_hsts_entries(hsts_db, evidence_id=1)) == 2

    def test_two_entry_types_for_one_host(self, hsts_db):
        records = [
            _make_hsts_record("hash_abc", entry_type="HSTS", include_subdomains=1),
            _make_hsts_record("hash_abc", entry_type="HPKP", include_subdomains=0),
        ]
        assert insert_hsts_entries(hsts_db, evidence_id=1, entries=records) == 2

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        assert sorted((r["entry_type"], r["include_subdomains"]) for r in rows) == [
            ("HPKP", 0),
            ("HSTS", 1),
        ]

    def test_same_key_from_a_new_run_replaces(self, hsts_db):
        insert_hsts_entries(
            hsts_db, 1, [_make_hsts_record("hash_abc", run_id="run_old", partition_index=None)]
        )
        insert_hsts_entries(
            hsts_db, 1, [_make_hsts_record("hash_abc", run_id="run_new", partition_index=None)]
        )

        rows = get_hsts_entries(hsts_db, evidence_id=1)
        assert [r["run_id"] for r in rows] == ["run_new"]


class TestIngestionSamePathOnTwoPartitions:
    """Case 1 of #94 for Chromium: discovery lists the same path on two partitions."""

    LOGICAL_PATH = "/Users/alice/AppData/Local/Google/Chrome/User Data/Default/TransportSecurity"

    def _write_run(self, output_dir):
        import json

        output_dir.mkdir(parents=True)
        contents = {
            1: {"sts": [
                {"host": "shared_hash", "expiry": 1800000000.0, "sts_include_subdomains": False},
                {"host": "only_on_p1", "expiry": 1800000100.0},
            ]},
            2: {"sts": [
                {"host": "shared_hash", "expiry": 1900000000.0, "sts_include_subdomains": True},
                {"host": "only_on_p2", "expiry": 1900000100.0},
            ]},
        }
        files = []
        for partition_index, data in contents.items():
            path = output_dir / f"p{partition_index}_chrome_alice_Default_TransportSecurity"
            path.write_text(json.dumps(data), encoding="utf-8")
            files.append({
                "copy_status": "ok",
                "extracted_path": str(path),
                "browser": "chrome",
                "profile": "Default",
                "logical_path": self.LOGICAL_PATH,
                "partition_index": partition_index,
                "fs_type": "NTFS",
            })
        manifest = {
            "run_id": "run1",
            "extraction_timestamp_utc": "2026-12-01T00:00:00+00:00",
            "files": files,
        }
        (output_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    def test_both_partitions_keep_their_rows(self, tmp_path, evidence_db, case_context):
        from extractors.browser.chromium.transport_security import (
            ChromiumTransportSecurityExtractor,
        )
        from tests.fixtures.file_list_discovery import mock_callbacks

        extractor = ChromiumTransportSecurityExtractor()
        output_dir = tmp_path / "output"
        self._write_run(output_dir)
        evidence_id = case_context.evidence_id

        counts = extractor.run_ingestion(output_dir, evidence_db, evidence_id, {}, mock_callbacks()).counts

        rows = get_hsts_entries(evidence_db, evidence_id)
        assert counts == {"hsts_entries": 4, "failed_files": 0}
        assert len(rows) == 4
        shared = sorted(
            (r["partition_index"], r["expiry"], r["include_subdomains"], r["entry_type"])
            for r in rows
            if r["hashed_host"] == "shared_hash"
        )
        assert shared == [(1, 1800000000.0, 0, "HSTS"), (2, 1900000000.0, 1, "HSTS")]
        parsed = [
            row[0]
            for row in evidence_db.execute(
                "SELECT records_parsed FROM browser_cache_inventory WHERE run_id = 'run1' "
                "ORDER BY partition_index"
            )
        ]
        assert parsed == [2, 2]

        # Ingesting the same run again does not add rows
        extractor.run_ingestion(output_dir, evidence_db, evidence_id, {}, mock_callbacks())
        assert len(get_hsts_entries(evidence_db, evidence_id)) == 4
