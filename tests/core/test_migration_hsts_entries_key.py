"""Evidence migration 0008: partition and entry type in the hsts_entries key (issue #94)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers.hsts import insert_hsts_entries
from core.database.manager import (
    HSTS_ENTRIES_FORMER_UNIQUE_INDEX as OLD_INDEX,
    HSTS_ENTRIES_UNIQUE_KEY_INDEX,
    _ensure_hsts_entries_key,
)
from core.database.schema.validator import _baseline_connection



def _columns(conn: sqlite3.Connection) -> set[str]:
    return {row[1] for row in conn.execute("PRAGMA table_info(hsts_entries)")}


def _indexes(conn: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='hsts_entries'"
        )
    }


def _migrate_before_0008(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < 8:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def _record(partition_index, entry_type="HSTS", **overrides):
    record = {
        "browser": "firefox",
        "profile": "abc123.default-release",
        "hashed_host": "firefox_cleartext:shared.example",
        "decoded_host": "shared.example",
        "expiry": 1893456000.0,
        "entry_type": entry_type,
        "run_id": "run1",
        "source_path": "/Users/alice/SiteSecurityServiceState.txt",
        "partition_index": partition_index,
    }
    record.update(overrides)
    return record


def test_evidence_db_opened_by_manager_has_the_new_key(evidence_db) -> None:
    assert "entry_type" in _columns(evidence_db)
    indexes = _indexes(evidence_db)
    assert HSTS_ENTRIES_UNIQUE_KEY_INDEX in indexes
    assert OLD_INDEX not in indexes
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and 8 in versions


def test_schema_validator_baseline_has_the_new_key() -> None:
    conn = _baseline_connection()
    assert "entry_type" in _columns(conn)
    assert HSTS_ENTRIES_UNIQUE_KEY_INDEX in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    conn.close()


def test_upgrade_adds_column_replaces_index_and_keeps_rows(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0008(conn, tmp_path)
    assert "entry_type" not in _columns(conn)
    assert OLD_INDEX in _indexes(conn)
    with conn:
        conn.execute(
            "INSERT INTO hsts_entries(evidence_id, browser, hashed_host, run_id, source_path, "
            "partition_index, expiry) VALUES (1, 'firefox', 'firefox_cleartext:old.example', "
            "'r0', '/old/SiteSecurityServiceState.txt', 2, 1700000000.0)"
        )

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_hsts_entries_key(conn)
    _ensure_hsts_entries_key(conn)  # idempotent

    assert "entry_type" in _columns(conn)
    indexes = _indexes(conn)
    assert HSTS_ENTRIES_UNIQUE_KEY_INDEX in indexes
    assert OLD_INDEX not in indexes
    rows = conn.execute(
        "SELECT hashed_host, partition_index, expiry, entry_type FROM hsts_entries"
    ).fetchall()
    assert rows == [("firefox_cleartext:old.example", 2, 1700000000.0, None)]

    # The upgraded table takes rows that the old key would have merged
    conn.row_factory = sqlite3.Row
    written = insert_hsts_entries(conn, 1, [_record(1), _record(2), _record(2, "HPKP")])
    assert written == 3
    assert conn.execute("SELECT COUNT(*) FROM hsts_entries").fetchone()[0] == 4
    conn.close()



def _upgraded_with_legacy_rows(tmp_path: Path) -> sqlite3.Connection:
    """A database written before 0008 with two rows of run r0, then upgraded."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0008(conn, tmp_path)
    with conn:
        conn.executemany(
            "INSERT INTO hsts_entries(evidence_id, browser, hashed_host, run_id, source_path, "
            "partition_index, expiry) VALUES (1, 'firefox', ?, 'r0', ?, ?, 1700000000.0)",
            [
                ("firefox_cleartext:shared.example", "/Users/alice/SiteSecurityServiceState.txt", 1),
                ("firefox_cleartext:other.example", "/Users/alice/SiteSecurityServiceState.txt", 1),
            ],
        )
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_hsts_entries_key(conn)
    conn.row_factory = sqlite3.Row
    return conn


def test_new_run_after_upgrade_replaces_rows_written_before_it(tmp_path: Path) -> None:
    """As before 0008, a new run replaces the earlier run's row for the same host and path."""
    conn = _upgraded_with_legacy_rows(tmp_path)

    written = insert_hsts_entries(conn, 1, [_record(1, run_id="r1"), _record(1, "HPKP", run_id="r1")])

    assert written == 2
    rows = conn.execute(
        "SELECT hashed_host, run_id, COALESCE(entry_type, '') FROM hsts_entries"
    ).fetchall()
    # other.example was not in the new run and keeps its row, as before 0008
    assert sorted(tuple(row) for row in rows) == [
        ("firefox_cleartext:other.example", "r0", ""),
        ("firefox_cleartext:shared.example", "r1", "HPKP"),
        ("firefox_cleartext:shared.example", "r1", "HSTS"),
    ]

    # Another partition does not replace it
    insert_hsts_entries(conn, 1, [_record(2, run_id="r1", hashed_host="firefox_cleartext:other.example")])
    assert conn.execute("SELECT COUNT(*) FROM hsts_entries WHERE entry_type IS NULL").fetchone()[0] == 1
    conn.close()


def test_failed_insert_keeps_the_rows_written_before_the_upgrade(tmp_path: Path) -> None:
    conn = _upgraded_with_legacy_rows(tmp_path)

    try:
        insert_hsts_entries(conn, 1, [_record(1, run_id="r1"), _record(2, run_id="r1", browser=None)])
    except sqlite3.IntegrityError:
        pass
    else:
        raise AssertionError("a row without browser must fail")

    rows = conn.execute(
        "SELECT hashed_host, run_id FROM hsts_entries WHERE entry_type IS NULL"
    ).fetchall()
    assert sorted(tuple(row) for row in rows) == [
        ("firefox_cleartext:other.example", "r0"),
        ("firefox_cleartext:shared.example", "r0"),
    ]
    assert conn.execute("SELECT COUNT(*) FROM hsts_entries").fetchone()[0] == 2
    conn.close()


def test_helper_restores_a_missing_index(tmp_path: Path) -> None:
    """The helper does not stop at the column: a database without the new index gets it."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0008(conn, tmp_path)
    with conn:
        conn.execute("ALTER TABLE hsts_entries ADD COLUMN entry_type TEXT DEFAULT NULL")

    _ensure_hsts_entries_key(conn)

    assert HSTS_ENTRIES_UNIQUE_KEY_INDEX in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    conn.close()


def test_helper_without_table_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    _ensure_hsts_entries_key(conn)
    assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
    conn.close()
