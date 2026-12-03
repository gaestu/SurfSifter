"""Evidence migration 0013: favicons deduplicated per source database and run (issue #131)."""
from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

from core.database import (
    EVIDENCE_MIGRATIONS_DIR,
    delete_favicon_mappings_by_run,
    delete_favicons_by_run,
    migrate,
)
from core.database.schema.validator import _baseline_connection

CURRENT_INDEX = "idx_favicons_dedup_source_run"
PREVIOUS_INDEX = "idx_favicons_dedup_source"
MIGRATION = EVIDENCE_MIGRATIONS_DIR / "0013_favicons_dedup_per_run.sql"
CHROME_DB = "/Users/A/AppData/Local/Google/Chrome/User Data/Default/Favicons"
SHA256 = "a" * 64
OTHER_SHA256 = "e" * 64


def _indexes(conn: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='favicons'"
        )
    }


def _connect_before_0013(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    conn.execute("PRAGMA foreign_keys = ON")
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < 13:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)
    return conn


def _favicon(conn, run_id, *, sha256=SHA256, partition_index=2, notes=None) -> int:
    """A favicon row as ingestion wrote it before 0013."""
    cur = conn.execute(
        "INSERT INTO favicons (evidence_id, run_id, browser, profile, icon_url, icon_type,"
        " width, height, icon_md5, icon_sha256, last_updated_utc, source_path,"
        " partition_index, fs_type, notes, created_at_utc)"
        " VALUES (1, ?, 'chrome', 'Default', 'https://a.example/favicon.ico', 1, 16, 16,"
        " 'md5', ?, '2026-01-01T00:00:00+00:00', ?, ?, 'NTFS', ?, '2026-01-02T00:00:00+00:00')",
        (run_id, sha256, CHROME_DB, partition_index, notes),
    )
    return cur.lastrowid


def _mapping(conn, run_id, favicon_id, page_url) -> int:
    cur = conn.execute(
        "INSERT INTO favicon_mappings (evidence_id, run_id, favicon_id, page_url, browser, profile)"
        " VALUES (1, ?, ?, ?, 'chrome', 'Default')",
        (run_id, favicon_id, page_url),
    )
    return cur.lastrowid


def _favicon_rows(conn):
    return [
        tuple(row) for row in conn.execute(
            "SELECT id, run_id, browser, profile, icon_url, icon_type, width, height,"
            " icon_md5, icon_sha256, last_updated_utc, source_path, partition_index,"
            " fs_type, notes, created_at_utc FROM favicons ORDER BY id"
        )
    ]


def _targets(conn):
    """mapping id -> (mapping run, favicon id, favicon row run)."""
    return {
        row[0]: (row[1], row[2], row[3])
        for row in conn.execute(
            "SELECT m.id, m.run_id, m.favicon_id, f.run_id FROM favicon_mappings m"
            " LEFT JOIN favicons f ON f.id = m.favicon_id"
        )
    }


def _shared_rows_before_0013(conn):
    """The state of the issue: run2 and run3 map their pages to the row of run1."""
    run1_row = _favicon(conn, "run1")
    mappings = {
        "run1": [_mapping(conn, "run1", run1_row, p) for p in ("https://a/", "https://b/")],
        "run3": [_mapping(conn, "run3", run1_row, p) for p in ("https://a/", "https://b/")],
        "run2": [_mapping(conn, "run2", run1_row, p) for p in ("https://a/", "https://b/")],
    }
    conn.commit()
    return run1_row, mappings


def test_evidence_db_opened_by_manager_has_the_new_key(evidence_db) -> None:
    indexes = _indexes(evidence_db)
    assert CURRENT_INDEX in indexes
    assert PREVIOUS_INDEX not in indexes
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and 13 in versions


def test_schema_validator_baseline_has_the_new_key() -> None:
    conn = _baseline_connection()
    assert CURRENT_INDEX in _indexes(conn)
    assert PREVIOUS_INDEX not in _indexes(conn)
    conn.close()


def test_upgrade_replaces_index_and_keeps_rows_without_shared_mappings(tmp_path: Path) -> None:
    conn = _connect_before_0013(tmp_path)
    assert PREVIOUS_INDEX in _indexes(conn)
    run1_row = _favicon(conn, "run1")
    run2_row = _favicon(conn, "run2", sha256=OTHER_SHA256)
    run1_mapping = _mapping(conn, "run1", run1_row, "https://a/")
    run2_mapping = _mapping(conn, "run2", run2_row, "https://b/")
    conn.commit()
    before = _favicon_rows(conn)

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    assert CURRENT_INDEX in _indexes(conn)
    assert PREVIOUS_INDEX not in _indexes(conn)
    assert _favicon_rows(conn) == before
    assert _targets(conn) == {
        run1_mapping: ("run1", run1_row, "run1"),
        run2_mapping: ("run2", run2_row, "run2"),
    }
    conn.close()


def test_upgrade_gives_each_run_its_own_row_and_repoints_its_mappings(tmp_path: Path) -> None:
    conn = _connect_before_0013(tmp_path)
    run1_row, mappings = _shared_rows_before_0013(conn)
    original = _favicon_rows(conn)[0]

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    rows = _favicon_rows(conn)
    # The row of run1 is unchanged; one copy for each other run, in run id order
    assert rows[0] == original
    assert [row[1] for row in rows] == ["run1", "run2", "run3"]
    for row in rows[1:]:
        # Same values as the original, except id, run_id and notes
        assert row[2:14] == original[2:14]
        assert row[15] == original[15]
        assert row[14] == f"Copied from favicon row {run1_row} of run run1 by evidence migration 0013 (#131)"

    copy_of = {row[1]: row[0] for row in rows}
    targets = _targets(conn)
    for run_id, ids in mappings.items():
        for mapping_id in ids:
            assert targets[mapping_id] == (run_id, copy_of[run_id], run_id)
    conn.close()


def test_upgrade_keeps_existing_notes_of_a_copied_row(tmp_path: Path) -> None:
    conn = _connect_before_0013(tmp_path)
    row = _favicon(conn, "run1", notes="older note")
    _mapping(conn, "run2", row, "https://a/")
    conn.commit()

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    notes = conn.execute("SELECT notes FROM favicons WHERE run_id = 'run2'").fetchone()[0]
    assert notes == f"older note; Copied from favicon row {row} of run run1 by evidence migration 0013 (#131)"
    conn.close()


def test_upgrade_leaves_rows_without_hash_alone(tmp_path: Path) -> None:
    """Only rows with an icon_sha256 are deduplicated, so only those are repaired."""
    conn = _connect_before_0013(tmp_path)
    row = _favicon(conn, "run1", sha256=None)
    mapping = _mapping(conn, "run2", row, "https://a/")
    conn.commit()

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    assert len(_favicon_rows(conn)) == 1
    assert _targets(conn) == {mapping: ("run2", row, "run1")}
    conn.close()


def test_after_upgrade_ingesting_a_run_again_leaves_the_other_runs_alone(tmp_path: Path) -> None:
    """The issue's steps on a repaired database: delete a run's rows as ingestion does."""
    conn = _connect_before_0013(tmp_path)
    _, mappings = _shared_rows_before_0013(conn)
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    row_of_run = {row[1]: row[0] for row in _favicon_rows(conn)}
    assert sorted(row_of_run) == ["run1", "run2", "run3"]

    deleted = set()
    for run_id in ("run2", "run1"):
        delete_favicon_mappings_by_run(conn, 1, run_id)
        delete_favicons_by_run(conn, 1, run_id)
        conn.commit()
        deleted.add(run_id)

        # Every mapping of the other runs is still there, on the row of its run
        assert _targets(conn) == {
            mapping_id: (other, row_of_run[other], other)
            for other, ids in mappings.items() if other not in deleted
            for mapping_id in ids
        }
    conn.close()


def test_migration_can_run_again_without_changes(tmp_path: Path) -> None:
    conn = _connect_before_0013(tmp_path)
    _shared_rows_before_0013(conn)
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    rows, targets = _favicon_rows(conn), _targets(conn)

    conn.executescript(MIGRATION.read_text(encoding="utf-8"))

    assert _favicon_rows(conn) == rows
    assert _targets(conn) == targets
    conn.close()
