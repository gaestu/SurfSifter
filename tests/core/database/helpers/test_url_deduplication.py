"""Tests for URL deduplication functionality.

Initial tests for URL deduplication feature.
"""
import sqlite3
from pathlib import Path

import pytest

from core.database.helpers.urls import (
    analyze_url_duplicates,
    deduplicate_urls,
    insert_urls,
)


_TAG_ASSOCIATIONS_SQL = (
    "CREATE TABLE tag_associations (id INTEGER PRIMARY KEY AUTOINCREMENT, tag_id INTEGER NOT NULL, "
    "evidence_id INTEGER NOT NULL, artifact_type TEXT NOT NULL, artifact_id INTEGER NOT NULL)"
)


@pytest.fixture
def evidence_db(tmp_path):
    """Create a test evidence database with URLs."""
    db_path = tmp_path / "evidence.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row

    # Create minimal schema
    conn.execute("""
        CREATE TABLE urls (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            evidence_id INTEGER NOT NULL,
            url TEXT NOT NULL,
            domain TEXT,
            scheme TEXT,
            discovered_by TEXT NOT NULL,
            first_seen_utc TEXT,
            last_seen_utc TEXT,
            source_path TEXT,
            tags TEXT,
            notes TEXT,
            context TEXT,
            run_id TEXT,
            cache_key TEXT,
            cache_filename TEXT,
            response_code INTEGER,
            content_type TEXT,
            occurrence_count INTEGER DEFAULT 1
        )
    """)

    conn.execute(_TAG_ASSOCIATIONS_SQL)

    # Create indexes for REINDEX
    conn.execute("CREATE INDEX idx_urls_evidence ON urls(evidence_id)")
    conn.execute("CREATE INDEX idx_urls_domain ON urls(domain)")
    conn.execute("CREATE INDEX idx_urls_url ON urls(url)")
    conn.execute("CREATE INDEX idx_urls_evidence_domain ON urls(evidence_id, domain)")
    conn.execute("CREATE INDEX idx_urls_evidence_source ON urls(evidence_id, discovered_by)")
    conn.execute("CREATE INDEX idx_urls_evidence_first_seen ON urls(evidence_id, first_seen_utc DESC)")
    conn.execute("CREATE INDEX idx_urls_evidence_last_seen ON urls(evidence_id, last_seen_utc DESC)")
    conn.execute("CREATE INDEX idx_urls_evidence_occurrence ON urls(evidence_id, occurrence_count DESC)")

    conn.commit()
    yield conn
    conn.close()


@pytest.fixture
def evidence_id():
    """Evidence ID for tests."""
    return 1


def insert_test_urls(conn, evidence_id, urls):
    """Helper to insert test URL rows."""
    for url_data in urls:
        conn.execute(
            """
            INSERT INTO urls (
                evidence_id, url, domain, scheme, discovered_by,
                first_seen_utc, last_seen_utc, source_path, tags, notes
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                evidence_id,
                url_data.get("url"),
                url_data.get("domain"),
                url_data.get("scheme"),
                url_data.get("discovered_by"),
                url_data.get("first_seen_utc"),
                url_data.get("last_seen_utc"),
                url_data.get("source_path"),
                url_data.get("tags"),
                url_data.get("notes"),
            )
        )
    conn.commit()


class TestAnalyzeUrlDuplicates:
    """Tests for analyze_url_duplicates function."""

    def test_no_sources_returns_empty(self, evidence_db, evidence_id):
        """Empty sources list returns zero counts."""
        result = analyze_url_duplicates(
            evidence_db, evidence_id, sources=[]
        )
        assert result == {"total": 0, "unique_count": 0, "duplicates": 0}

    def test_no_urls_returns_zeros(self, evidence_db, evidence_id):
        """No URLs in database returns zero counts."""
        result = analyze_url_duplicates(
            evidence_db, evidence_id, sources=["bulk_extractor:url"]
        )
        assert result["total"] == 0
        assert result["unique_count"] == 0
        assert result["duplicates"] == 0

    def test_all_unique_urls(self, evidence_db, evidence_id):
        """All unique URLs returns zero duplicates."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example1.com", "domain": "example1.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://example2.com", "domain": "example2.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://example3.com", "domain": "example3.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:300"},
        ])

        result = analyze_url_duplicates(
            evidence_db, evidence_id, sources=["bulk_extractor:url"]
        )
        assert result["total"] == 3
        assert result["unique_count"] == 3
        assert result["duplicates"] == 0

    def test_duplicate_urls_same_source(self, evidence_db, evidence_id):
        """Duplicate URLs from same source detected."""
        # Same URL appearing 3 times with different source_paths
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://euro-slot.com/", "domain": "euro-slot.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://euro-slot.com/", "domain": "euro-slot.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://euro-slot.com/", "domain": "euro-slot.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:300"},
            {"url": "http://other.com/", "domain": "other.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:400"},
        ])

        result = analyze_url_duplicates(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )
        assert result["total"] == 4
        assert result["unique_count"] == 2  # euro-slot and other
        assert result["duplicates"] == 2  # 3 - 1 = 2 duplicates

    def test_unique_by_first_seen(self, evidence_db, evidence_id):
        """URLs with different first_seen are considered unique."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "first_seen_utc": "2024-01-01T10:00:00", "source_path": "url.txt:100"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "first_seen_utc": "2024-01-02T10:00:00", "source_path": "url.txt:200"},
        ])

        # With unique_by_first_seen=True, these are unique
        result = analyze_url_duplicates(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=True,
            unique_by_last_seen=False,
        )
        assert result["duplicates"] == 0

        # With unique_by_first_seen=False, these are duplicates
        result = analyze_url_duplicates(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )
        assert result["duplicates"] == 1

    def test_source_filter(self, evidence_db, evidence_id):
        """Only URLs from selected sources are analyzed."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "chromium_history", "source_path": "History"},
        ])

        result = analyze_url_duplicates(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )
        assert result["total"] == 2  # Only bulk_extractor URLs
        assert result["duplicates"] == 1


class TestDeduplicateUrls:
    """Tests for deduplicate_urls function."""

    def test_no_sources_returns_empty(self, evidence_db, evidence_id):
        """Empty sources list returns zeros and does nothing."""
        result = deduplicate_urls(
            evidence_db, evidence_id, sources=[]
        )
        assert result["total_before"] == 0
        assert result["duplicates_removed"] == 0

    def test_no_duplicates_no_changes(self, evidence_db, evidence_id):
        """No duplicates means no changes."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example1.com", "domain": "example1.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://example2.com", "domain": "example2.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
        ])

        result = deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )

        assert result["total_before"] == 2
        assert result["total_after"] == 2
        assert result["duplicates_removed"] == 0

        # Verify no rows deleted
        count = evidence_db.execute(
            "SELECT COUNT(*) FROM urls WHERE evidence_id = ?", (evidence_id,)
        ).fetchone()[0]
        assert count == 2

    def test_basic_deduplication(self, evidence_db, evidence_id):
        """Basic deduplication merges duplicate URLs."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://euro-slot.com/", "domain": "euro-slot.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://euro-slot.com/", "domain": "euro-slot.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://euro-slot.com/", "domain": "euro-slot.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:300"},
            {"url": "http://other.com/", "domain": "other.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:400"},
        ])

        result = deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )

        assert result["total_before"] == 4
        assert result["total_after"] == 2
        assert result["duplicates_removed"] == 2
        assert result["unique_urls_affected"] == 1  # Only euro-slot had duplicates

        # Verify correct number of rows remain
        count = evidence_db.execute(
            "SELECT COUNT(*) FROM urls WHERE evidence_id = ?", (evidence_id,)
        ).fetchone()[0]
        assert count == 2

    def test_source_path_merge(self, evidence_db, evidence_id):
        """Source paths are merged into comma-separated list."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:300"},
        ])

        deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )

        # Check merged source_path
        row = evidence_db.execute(
            "SELECT source_path FROM urls WHERE evidence_id = ?", (evidence_id,)
        ).fetchone()

        paths = row["source_path"].split(", ")
        assert len(paths) == 3
        assert "url.txt:100" in paths
        assert "url.txt:200" in paths
        assert "url.txt:300" in paths

    def test_timestamp_merge(self, evidence_db, evidence_id):
        """Timestamps are merged (earliest first_seen, latest last_seen)."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url",
             "first_seen_utc": "2024-01-02T10:00:00", "last_seen_utc": "2024-01-02T15:00:00", "source_path": "url.txt:100"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url",
             "first_seen_utc": "2024-01-01T10:00:00", "last_seen_utc": "2024-01-03T15:00:00", "source_path": "url.txt:200"},
        ])

        deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )

        row = evidence_db.execute(
            "SELECT first_seen_utc, last_seen_utc FROM urls WHERE evidence_id = ?", (evidence_id,)
        ).fetchone()

        assert row["first_seen_utc"] == "2024-01-01T10:00:00"  # Earliest
        assert row["last_seen_utc"] == "2024-01-03T15:00:00"  # Latest

    @pytest.mark.parametrize("removed", ['{"stream0_size": 9}', '["a", 1, null]', "fetch_count:9", None])
    @pytest.mark.parametrize("kept", [
        '{"stream1_size": 2,  "stream0_size":1, "content_encoding": "gzip"}',  # not as json.dumps writes it
        "fetch_count:3,frecency:10",
        '["b", 1, true, null]',
        None,
    ])
    def test_the_tags_column_of_the_row_that_stays_is_not_changed(self, evidence_db, evidence_id, kept, removed):
        """Text of the extractors, for a cache entry its details (#234). A list with a text beside a
        number, true or null raised TypeError when the values of the group were sorted."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "cache", "tags": tags}
            for tags in (kept, removed, removed)
        ])

        result = deduplicate_urls(evidence_db, evidence_id, sources=["cache"])

        assert result["duplicates_removed"] == 2
        assert [row["tags"] for row in evidence_db.execute("SELECT tags FROM urls")] == [kept]

    def test_progress_callback(self, evidence_db, evidence_id):
        """Progress callback is called during deduplication."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example1.com/", "domain": "example1.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://example1.com/", "domain": "example1.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://example2.com/", "domain": "example2.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:300"},
            {"url": "http://example2.com/", "domain": "example2.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:400"},
        ])

        progress_calls = []
        def callback(current, total):
            progress_calls.append((current, total))

        deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
            progress_callback=callback,
        )

        assert len(progress_calls) == 2  # Two duplicate groups
        assert progress_calls[-1][0] == progress_calls[-1][1]  # Final call shows completion

    def test_preserves_other_sources(self, evidence_db, evidence_id):
        """URLs from non-selected sources are not affected."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "chromium_history", "source_path": "History"},
        ])

        deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )

        # Should have 2 rows: 1 merged bulk_extractor + 1 chromium_history
        count = evidence_db.execute(
            "SELECT COUNT(*) FROM urls WHERE evidence_id = ?", (evidence_id,)
        ).fetchone()[0]
        assert count == 2

        # Chromium URL should be untouched
        chromium = evidence_db.execute(
            "SELECT source_path FROM urls WHERE evidence_id = ? AND discovered_by = 'chromium_history'", (evidence_id,)
        ).fetchone()
        assert chromium["source_path"] == "History"  # Not modified

    def test_occurrence_count(self, evidence_db, evidence_id):
        """Occurrence count is updated to reflect merged duplicates."""
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:100"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:200"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:300"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:400"},
            {"url": "http://example.com/", "domain": "example.com", "discovered_by": "bulk_extractor:url", "source_path": "url.txt:500"},
        ])

        deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )

        # Should have 1 row with occurrence_count = 5
        row = evidence_db.execute(
            "SELECT occurrence_count FROM urls WHERE evidence_id = ?", (evidence_id,)
        ).fetchone()
        assert row["occurrence_count"] == 5

    def test_occurrence_count_preserves_existing(self, evidence_db, evidence_id):
        """Occurrence count sums existing counts when deduplicating already-merged rows."""
        # Insert URL with existing occurrence_count of 3
        evidence_db.execute(
            """
            INSERT INTO urls (evidence_id, url, domain, discovered_by, source_path, occurrence_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (evidence_id, "http://example.com/", "example.com", "bulk_extractor:url", "url.txt:100", 3)
        )
        # Insert another duplicate with occurrence_count of 2
        evidence_db.execute(
            """
            INSERT INTO urls (evidence_id, url, domain, discovered_by, source_path, occurrence_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (evidence_id, "http://example.com/", "example.com", "bulk_extractor:url", "url.txt:200", 2)
        )
        evidence_db.commit()

        deduplicate_urls(
            evidence_db, evidence_id,
            sources=["bulk_extractor:url"],
            unique_by_first_seen=False,
            unique_by_last_seen=False,
        )

        # Should have 1 row with occurrence_count = 3 + 2 = 5
        row = evidence_db.execute(
            "SELECT occurrence_count FROM urls WHERE evidence_id = ?", (evidence_id,)
        ).fetchone()
        assert row["occurrence_count"] == 5


# ---------------------------------------------------------------------------
# The run is one transaction, committed at its end (issue #211)
# ---------------------------------------------------------------------------

_ROWS_SQL = "SELECT id, url, source_path, tags, notes, occurrence_count FROM urls ORDER BY id"


def _three_duplicate_groups(conn, evidence_id):
    """Groups a, b and c of two rows each; the rows of b have the occurrence counts 2 and 3."""
    for name, counts in (("a", (1, 1)), ("b", (2, 3)), ("c", (1, 1))):
        for copy, count in enumerate(counts):
            conn.execute(
                "INSERT INTO urls (evidence_id, url, domain, discovered_by, source_path, occurrence_count) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (evidence_id, f"https://example.com/{name}", "example.com", "dup", f"/{name}/{copy}", count),
            )
    conn.commit()
    return conn.execute(_ROWS_SQL).fetchall()


def _committed_rows(tmp_path):
    """The rows another connection sees: what is committed."""
    other = sqlite3.connect(str(tmp_path / "evidence.sqlite"))
    try:
        return other.execute(_ROWS_SQL).fetchall()
    finally:
        other.close()


def _as_tuples(rows):
    return [tuple(row) for row in rows]


class TestDeduplicateUrlsCommitsOnlyAtItsEnd:
    """An error the helper raises comes before its one commit (issue #211)."""

    def test_error_in_the_second_of_three_groups(self, evidence_db, evidence_id, tmp_path):
        before = _as_tuples(_three_duplicate_groups(evidence_db, evidence_id))
        # A real SQLite error in group b, after the row it keeps was updated
        evidence_db.execute(
            "CREATE TRIGGER fail_in_b BEFORE DELETE ON urls WHEN OLD.url = 'https://example.com/b' "
            "BEGIN SELECT RAISE(ABORT, 'failure in group b'); END"
        )
        evidence_db.commit()
        progress = []

        with pytest.raises(sqlite3.IntegrityError, match="failure in group b"):
            deduplicate_urls(
                evidence_db, evidence_id, sources=["dup"],
                progress_callback=lambda current, total: progress.append(current),
            )

        assert progress == [1, 2]
        # Group a was merged and the row b keeps updated, in the open transaction only
        assert evidence_db.in_transaction
        kept_b = evidence_db.execute(
            "SELECT occurrence_count FROM urls WHERE url = 'https://example.com/b' ORDER BY id"
        ).fetchall()
        assert [row[0] for row in kept_b] == [5, 3]
        assert _as_tuples(_committed_rows(tmp_path)) == before

        evidence_db.rollback()
        assert _as_tuples(evidence_db.execute(_ROWS_SQL).fetchall()) == before

    def test_error_in_the_rebuild_of_the_indexes(self, evidence_db, evidence_id, tmp_path):
        before = _as_tuples(_three_duplicate_groups(evidence_db, evidence_id))
        evidence_db.execute("DROP INDEX idx_urls_domain")
        evidence_db.commit()

        with pytest.raises(sqlite3.OperationalError):
            deduplicate_urls(evidence_db, evidence_id, sources=["dup"])

        assert evidence_db.in_transaction
        assert _as_tuples(_committed_rows(tmp_path)) == before
        evidence_db.rollback()
        assert _as_tuples(evidence_db.execute(_ROWS_SQL).fetchall()) == before

    def test_error_in_the_final_count(self, tmp_path, evidence_id):
        count_sql = "SELECT COUNT(*) FROM urls WHERE evidence_id = ? AND discovered_by IN"

        class FailingFinalCount(sqlite3.Connection):
            counts = 0

            def execute(self, sql, *args):
                if sql.startswith(count_sql):
                    FailingFinalCount.counts += 1
                    if FailingFinalCount.counts == 2:
                        raise sqlite3.OperationalError("disk I/O error")
                return super().execute(sql, *args)

        db_path = tmp_path / "evidence.sqlite"
        setup = sqlite3.connect(str(db_path))
        setup.execute(
            "CREATE TABLE urls (id INTEGER PRIMARY KEY AUTOINCREMENT, evidence_id INTEGER NOT NULL, "
            "url TEXT NOT NULL, domain TEXT, discovered_by TEXT NOT NULL, first_seen_utc TEXT, "
            "last_seen_utc TEXT, source_path TEXT, tags TEXT, notes TEXT, occurrence_count INTEGER DEFAULT 1)"
        )
        setup.execute(_TAG_ASSOCIATIONS_SQL)
        for index_sql in (
            "CREATE INDEX idx_urls_evidence ON urls(evidence_id)",
            "CREATE INDEX idx_urls_domain ON urls(domain)",
            "CREATE INDEX idx_urls_url ON urls(url)",
            "CREATE INDEX idx_urls_evidence_domain ON urls(evidence_id, domain)",
            "CREATE INDEX idx_urls_evidence_source ON urls(evidence_id, discovered_by)",
            "CREATE INDEX idx_urls_evidence_first_seen ON urls(evidence_id, first_seen_utc DESC)",
            "CREATE INDEX idx_urls_evidence_last_seen ON urls(evidence_id, last_seen_utc DESC)",
        ):
            setup.execute(index_sql)
        before = _as_tuples(_three_duplicate_groups(setup, evidence_id))
        setup.close()
        conn = sqlite3.connect(str(db_path), factory=FailingFinalCount)
        conn.row_factory = sqlite3.Row
        try:
            with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
                deduplicate_urls(conn, evidence_id, sources=["dup"])

            assert FailingFinalCount.counts == 2
            assert conn.in_transaction
            assert _as_tuples(_committed_rows(tmp_path)) == before
            conn.rollback()
            assert _as_tuples(conn.execute(_ROWS_SQL).fetchall()) == before
        finally:
            conn.close()

    def test_one_commit_after_the_rebuild_and_the_count(self, evidence_db, evidence_id):
        _three_duplicate_groups(evidence_db, evidence_id)
        statements = []
        evidence_db.set_trace_callback(statements.append)

        result = deduplicate_urls(evidence_db, evidence_id, sources=["dup"])

        evidence_db.set_trace_callback(None)
        assert result["total_after"] == 3
        assert statements.count("COMMIT") == 1
        assert statements[-1] == "COMMIT"
        assert statements[-2].strip().startswith("SELECT COUNT(*) FROM urls")
        assert any(sql.startswith("REINDEX") for sql in statements)

    def test_missing_optional_indexes_do_not_end_the_transaction(self, evidence_db, evidence_id, tmp_path):
        """The REINDEX of the two indexes that may be missing fails inside the transaction; the run is committed."""
        _three_duplicate_groups(evidence_db, evidence_id)
        # idx_urls_evidence_domain_nocase_first_seen is not in the fixture either
        evidence_db.execute("DROP INDEX idx_urls_evidence_occurrence")
        evidence_db.commit()

        result = deduplicate_urls(evidence_db, evidence_id, sources=["dup"])

        assert result["duplicates_removed"] == 3
        assert not evidence_db.in_transaction
        committed = _committed_rows(tmp_path)
        assert [(row[1], row[2], row[5]) for row in committed] == [
            ("https://example.com/a", "/a/0, /a/1", 2),
            ("https://example.com/b", "/b/0, /b/1", 5),
            ("https://example.com/c", "/c/0, /c/1", 2),
        ]

    def test_missing_optional_indexes_without_duplicates(self, evidence_db, evidence_id):
        insert_test_urls(evidence_db, evidence_id, [
            {"url": "https://example.com/a", "domain": "example.com", "discovered_by": "dup"},
            {"url": "https://example.com/b", "domain": "example.com", "discovered_by": "dup"},
        ])
        evidence_db.execute("DROP INDEX idx_urls_evidence_occurrence")
        evidence_db.commit()

        result = deduplicate_urls(evidence_db, evidence_id, sources=["dup"])

        assert result == {
            "total_before": 2, "total_after": 2, "duplicates_removed": 0, "unique_urls_affected": 0,
            "tag_associations_removed": 0,
        }
        assert not evidence_db.in_transaction

    @pytest.mark.parametrize(
        "index", ["idx_urls_evidence_occurrence", "idx_urls_evidence_domain_nocase_first_seen"]
    )
    def test_an_optional_reindex_whose_error_ended_the_transaction_raises(self, tmp_path, evidence_id, index):
        """SQLite rolls a transaction back by itself on some errors; the run must not report the merges."""

        class EndingReindex(sqlite3.Connection):
            def execute(self, sql, *args):
                if sql == f"REINDEX {index}":
                    super().rollback()  # as SQLite does on an I/O error
                    raise sqlite3.OperationalError("disk I/O error")
                return super().execute(sql, *args)

        db_path = tmp_path / "evidence.sqlite"
        setup = sqlite3.connect(str(db_path))
        setup.execute(
            "CREATE TABLE urls (id INTEGER PRIMARY KEY AUTOINCREMENT, evidence_id INTEGER NOT NULL, "
            "url TEXT NOT NULL, domain TEXT, discovered_by TEXT NOT NULL, first_seen_utc TEXT, "
            "last_seen_utc TEXT, source_path TEXT, tags TEXT, notes TEXT, occurrence_count INTEGER DEFAULT 1)"
        )
        setup.execute(_TAG_ASSOCIATIONS_SQL)
        for name in (
            "idx_urls_evidence", "idx_urls_domain", "idx_urls_url", "idx_urls_evidence_domain",
            "idx_urls_evidence_source", "idx_urls_evidence_first_seen", "idx_urls_evidence_last_seen",
            "idx_urls_evidence_occurrence", "idx_urls_evidence_domain_nocase_first_seen",
        ):
            setup.execute(f"CREATE INDEX {name} ON urls(evidence_id)")
        before = _as_tuples(_three_duplicate_groups(setup, evidence_id))
        setup.close()
        conn = sqlite3.connect(str(db_path), factory=EndingReindex)
        conn.row_factory = sqlite3.Row
        try:
            with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
                deduplicate_urls(conn, evidence_id, sources=["dup"])

            assert not conn.in_transaction
            assert _as_tuples(_committed_rows(tmp_path)) == before
            assert _as_tuples(conn.execute(_ROWS_SQL).fetchall()) == before
        finally:
            conn.close()
