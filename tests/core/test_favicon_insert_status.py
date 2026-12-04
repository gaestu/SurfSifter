"""insert_favicon_with_status tells whether a favicon row was written (issue #116)."""
from __future__ import annotations

from core.database import FaviconInsert, insert_favicon, insert_favicon_with_status

DB_PATH = "/Users/A/AppData/Local/Google/Chrome/User Data/Default/Favicons"
SHA256 = "b" * 64


def _insert(conn, evidence_id, *, run_id="r1", sha256=SHA256, source_path=DB_PATH, icon_url="https://example.com/a.ico"):
    return insert_favicon_with_status(
        conn, evidence_id,
        browser="chrome",
        icon_url=icon_url,
        icon_sha256=sha256,
        run_id=run_id,
        source_path=source_path,
        partition_index=1,
    )


def _count(conn, run_id=None):
    if run_id is None:
        return conn.execute("SELECT COUNT(*) FROM favicons").fetchone()[0]
    return conn.execute("SELECT COUNT(*) FROM favicons WHERE run_id = ?", (run_id,)).fetchone()[0]


def test_new_icon_is_inserted(evidence_db, case_context) -> None:
    result = _insert(evidence_db, case_context.evidence_id)

    assert isinstance(result, FaviconInsert)
    assert result.inserted is True
    row = evidence_db.execute("SELECT id, run_id FROM favicons").fetchone()
    assert (row[0], row[1]) == (result.favicon_id, "r1")


def test_same_icon_of_the_same_database_returns_existing_row_not_inserted(evidence_db, case_context) -> None:
    first = _insert(evidence_db, case_context.evidence_id)
    second = _insert(evidence_db, case_context.evidence_id, icon_url="https://example.com/b.ico")

    assert second == FaviconInsert(first.favicon_id, False)
    assert _count(evidence_db) == 1


def test_same_icon_under_a_new_run_id_gets_a_row_of_that_run(evidence_db, case_context) -> None:
    """The favicons key has the run id since migration 0013 (#131)."""
    first = _insert(evidence_db, case_context.evidence_id, run_id="r1")
    again = _insert(evidence_db, case_context.evidence_id, run_id="r2")

    assert again.inserted is True
    assert again.favicon_id != first.favicon_id
    assert _count(evidence_db, "r1") == 1 == _count(evidence_db, "r2")
    # A second icon of that database and run returns the row of r2, not of r1
    third = _insert(evidence_db, case_context.evidence_id, run_id="r2", icon_url="https://example.com/b.ico")
    assert third == FaviconInsert(again.favicon_id, False)


def test_icon_without_hash_is_always_inserted(evidence_db, case_context) -> None:
    first = _insert(evidence_db, case_context.evidence_id, sha256=None)
    second = _insert(evidence_db, case_context.evidence_id, sha256=None)

    assert first.inserted and second.inserted
    assert first.favicon_id != second.favicon_id
    assert _count(evidence_db) == 2


def test_ignored_row_without_existing_row_returns_no_id(evidence_db, case_context) -> None:
    """A NOT NULL column left empty makes INSERT OR IGNORE write nothing.

    Before #116 the helper returned last_insert_rowid(), the id of the row
    written before, so page mappings could point to an unrelated icon.
    """
    other = _insert(evidence_db, case_context.evidence_id, sha256="c" * 64)

    missing_path = _insert(evidence_db, case_context.evidence_id, source_path=None)
    missing_path_no_hash = _insert(evidence_db, case_context.evidence_id, source_path=None, sha256=None)

    assert missing_path == FaviconInsert(None, False)
    assert missing_path_no_hash == FaviconInsert(None, False)
    assert _count(evidence_db) == 1
    assert other.inserted


def test_insert_favicon_keeps_returning_the_id(evidence_db, case_context) -> None:
    first = insert_favicon(
        evidence_db, case_context.evidence_id,
        browser="chrome", icon_url="https://example.com/a.ico",
        icon_sha256=SHA256, run_id="r1", source_path=DB_PATH, partition_index=1,
    )
    again = insert_favicon(
        evidence_db, case_context.evidence_id,
        browser="chrome", icon_url="https://example.com/b.ico",
        icon_sha256=SHA256, run_id="r1", source_path=DB_PATH, partition_index=1,
    )
    missing = insert_favicon(
        evidence_db, case_context.evidence_id,
        browser="chrome", icon_url="https://example.com/c.ico",
        icon_sha256="d" * 64, run_id="r1", source_path=None, partition_index=1,
    )

    assert isinstance(first, int)
    assert again == first
    assert missing is None
