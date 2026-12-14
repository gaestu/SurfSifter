"""Evidence migration 0021: deleted flag and metadata address in the file_list key (issue #159)."""
import shutil
import sqlite3
from pathlib import Path

import pytest

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.manager import (
    FILE_LIST_FORMER_UNIQUE_INDEX as OLD_INDEX,
    FILE_LIST_UNIQUE_KEY_INDEX,
    _ensure_file_list_partition_columns,
    _ensure_file_list_unique_index,
    _open_evidence_conn,
)
from core.database.schema.validator import _baseline_connection

MIGRATION_NUMBER = int(
    next(EVIDENCE_MIGRATIONS_DIR.glob("*_file_list_entry_key.sql")).name.split("_", 1)[0]
)

_INSERT = (
    "INSERT OR IGNORE INTO file_list (evidence_id, file_path, file_name, deleted, "
    "import_timestamp, partition_index, inode, size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
)


def _row(path, deleted, inode, partition=3, size=100, evidence_id=1):
    return (evidence_id, path, path.rsplit("/", 1)[-1], deleted, "2026-01-01T00:00:00Z",
            partition, inode, size)


def _indexes(conn: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='file_list'"
        )
    }


def _migrate_before(conn: sqlite3.Connection, tmp_path: Path) -> None:
    """The migrations before 0021, as a database of the previous version has them."""
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < MIGRATION_NUMBER:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def _rows(conn: sqlite3.Connection):
    return conn.execute(
        "SELECT file_path, deleted, inode FROM file_list ORDER BY id"
    ).fetchall()


def test_evidence_db_opened_by_manager_has_the_new_key(evidence_db) -> None:
    indexes = _indexes(evidence_db)
    assert FILE_LIST_UNIQUE_KEY_INDEX in indexes
    assert OLD_INDEX not in indexes
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and MIGRATION_NUMBER in versions


def test_schema_validator_baseline_has_the_new_key() -> None:
    conn = _baseline_connection()
    assert FILE_LIST_UNIQUE_KEY_INDEX in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    conn.close()


def test_key_keeps_live_and_deleted_entries_of_one_path(evidence_db) -> None:
    rows = [
        _row("/Users/a/Preferences", 0, "100-128-1"),
        _row("/Users/a/Preferences", 1, "200-128-1"),
        # A second deleted entry of the path, with its own metadata address
        _row("/Users/a/Preferences", 1, "300-128-1"),
        # The same entry once more (the deleted pass lists it again): dropped
        _row("/Users/a/Preferences", 1, "200-128-1", size=999),
        # A deleted entry without a metadata address, twice: one row
        _row("/Users/a/Bookmarks", 1, None),
        _row("/Users/a/Bookmarks", 1, None),
        # The path on another partition is another row, as before
        _row("/Users/a/Preferences", 0, "100-128-1", partition=4),
    ]
    with evidence_db:
        evidence_db.executemany(_INSERT, rows)

    assert [tuple(r) for r in evidence_db.execute(
        "SELECT file_path, deleted, inode, partition_index, size_bytes FROM file_list ORDER BY id"
    )] == [
        ("/Users/a/Preferences", 0, "100-128-1", 3, 100),
        ("/Users/a/Preferences", 1, "200-128-1", 3, 100),
        ("/Users/a/Preferences", 1, "300-128-1", 3, 100),
        ("/Users/a/Bookmarks", 1, None, 3, 100),
        ("/Users/a/Preferences", 0, "100-128-1", 4, 100),
    ]


def test_upgrade_replaces_index_and_keeps_rows(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path)  # the baseline creates the former index
    assert OLD_INDEX in _indexes(conn)
    with conn:
        conn.executemany(_INSERT, [
            _row("/Windows/System32/config/SOFTWARE", 1, "0", size=0),
            # The former key drops the live hive (#159)
            _row("/Windows/System32/config/SOFTWARE", 0, "42105-128-3"),
            _row("/Windows/System32/config/SYSTEM", 0, "42107-128-3"),
        ])
    assert len(_rows(conn)) == 2

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_file_list_partition_columns(conn)
    _ensure_file_list_partition_columns(conn)  # idempotent

    indexes = _indexes(conn)
    assert FILE_LIST_UNIQUE_KEY_INDEX in indexes
    assert OLD_INDEX not in indexes
    assert _rows(conn) == [
        ("/Windows/System32/config/SOFTWARE", 1, "0"),
        ("/Windows/System32/config/SYSTEM", 0, "42107-128-3"),
    ]

    # The upgraded table takes the row the former key dropped
    with conn:
        conn.execute(_INSERT, _row("/Windows/System32/config/SOFTWARE", 0, "42105-128-3"))
    assert len(_rows(conn)) == 3
    conn.close()


def test_open_of_an_upgraded_database_keeps_both_rows(tmp_path: Path) -> None:
    """Every open runs the helper after the migrations: it must not put the
    path-only index back and remove the second row of a path."""
    db_path = tmp_path / "evidence.sqlite"
    conn = sqlite3.connect(db_path)
    _migrate_before(conn, tmp_path)
    assert OLD_INDEX in _indexes(conn)
    conn.close()

    conn = _open_evidence_conn(db_path)
    with conn:
        conn.executemany(_INSERT, [
            _row("/Users/a/Preferences", 0, "100-128-1"),
            _row("/Users/a/Preferences", 1, "200-128-1"),
        ])
    conn.close()

    for _ in range(2):
        conn = _open_evidence_conn(db_path)
        assert [tuple(r) for r in _rows(conn)] == [
            ("/Users/a/Preferences", 0, "100-128-1"),
            ("/Users/a/Preferences", 1, "200-128-1"),
        ]
        assert OLD_INDEX not in _indexes(conn)
        conn.close()


def test_helper_dedupes_on_the_new_key_when_no_unique_index_is_there(tmp_path: Path) -> None:
    """A table without any unique index can hold rows equal in the key: the
    first stays, rows that differ in deleted flag or address all stay."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path)
    with conn:
        conn.execute(f"DROP INDEX {OLD_INDEX}")
        conn.executemany(_INSERT, [
            _row("/a", 0, "1-128-1"),
            _row("/a", 1, "2-128-1"),
            _row("/a", 1, "2-128-1", size=5),
            _row("/a", 0, "1-128-1", size=7),
        ])

    _ensure_file_list_unique_index(conn)

    assert conn.execute(
        "SELECT file_path, deleted, inode, size_bytes FROM file_list ORDER BY id"
    ).fetchall() == [("/a", 0, "1-128-1", 100), ("/a", 1, "2-128-1", 100)]
    assert FILE_LIST_UNIQUE_KEY_INDEX in _indexes(conn)
    conn.close()


def test_table_level_unique_constraint_is_rebuilt_with_the_key(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    conn.execute("""
        CREATE TABLE file_list (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            evidence_id INTEGER NOT NULL,
            file_path TEXT NOT NULL,
            file_name TEXT NOT NULL,
            size_bytes INTEGER,
            deleted BOOLEAN DEFAULT 0,
            import_timestamp TEXT NOT NULL,
            partition_index INTEGER DEFAULT -1,
            inode TEXT,
            UNIQUE(evidence_id, file_path)
        )
    """)
    with conn:
        conn.execute(_INSERT, _row("/a", 0, "1-128-1"))

    _ensure_file_list_unique_index(conn)

    indexes = _indexes(conn)
    assert FILE_LIST_UNIQUE_KEY_INDEX in indexes
    assert not any(name.startswith("sqlite_autoindex_") for name in indexes)
    with conn:
        conn.execute(_INSERT, _row("/a", 1, "2-128-1"))
    assert conn.execute("SELECT COUNT(*) FROM file_list").fetchone()[0] == 2
    conn.close()


@pytest.mark.parametrize("missing", [OLD_INDEX, None])
def test_helper_creates_the_key_when_it_is_missing(tmp_path: Path, missing) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path)
    if missing:
        conn.execute(f"DROP INDEX {missing}")

    _ensure_file_list_unique_index(conn)

    assert FILE_LIST_UNIQUE_KEY_INDEX in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    conn.close()
