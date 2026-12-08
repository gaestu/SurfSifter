"""Evidence migration 0011: partition of the source file in os_indicators (issue #93)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers.os_indicators import (
    delete_os_indicators_by_run,
    get_os_indicators,
    insert_os_indicators,
)
from core.database.manager import _ensure_os_indicators_partition_column
from core.database.schema import TABLE_SCHEMAS
from core.database.schema.validator import (
    _apply_ensure_column_functions,
    _baseline_connection,
    validate_schema,
)

OLD_ROW = (
    "INSERT INTO os_indicators(evidence_id, type, name, value, path, hive, confidence, "
    "provenance, run_id) VALUES (?, 'system:os_version', 'ProductName', ?, "
    "'Microsoft\\Windows NT\\CurrentVersion', 'Windows/System32/config/SOFTWARE', 'high', "
    "'registry', 'r0')"
)


def _columns(conn: sqlite3.Connection) -> dict:
    """Column name -> (type, default) of os_indicators."""
    return {row[1]: (row[2], row[4]) for row in conn.execute("PRAGMA table_info(os_indicators)")}


def _migrate_before_0011(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < 11:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def _record(partition_index=None, value="Windows 10 Pro", run_id="r1", **overrides):
    record = {
        "type": "system:os_version",
        "name": "ProductName",
        "value": value,
        "path": "Microsoft\\Windows NT\\CurrentVersion",
        "hive": "/Windows/System32/config/SOFTWARE",
        "confidence": "high",
        "provenance": "registry",
        "run_id": run_id,
        "partition_index": partition_index,
    }
    record.update(overrides)
    return record


def _partitions(conn):
    return [
        tuple(row) for row in conn.execute(
            "SELECT value, partition_index, run_id FROM os_indicators ORDER BY id"
        )
    ]


# ---------------------------------------------------------------------------
# A new database
# ---------------------------------------------------------------------------

def test_evidence_db_opened_by_manager_has_the_column(evidence_db) -> None:
    assert _columns(evidence_db)["partition_index"] == ("INTEGER", "NULL")
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and 11 in versions


def test_marker_migration_file_adds_nothing_itself(tmp_path: Path) -> None:
    """The column comes from the ensure function: SQLite has no ADD COLUMN IF NOT EXISTS."""
    [marker] = EVIDENCE_MIGRATIONS_DIR.glob("0011_*.sql")
    assert marker.name == "0011_os_indicators_partition_index.sql"

    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    assert "partition_index" not in _columns(conn)

    # Running the marker again changes nothing
    conn.executescript(marker.read_text(encoding="utf-8"))
    assert "partition_index" not in _columns(conn)
    conn.close()


def test_schema_validator_baseline_has_the_column() -> None:
    conn = _baseline_connection()
    assert "partition_index" in _columns(conn)
    conn.close()


def test_table_schema_matches_the_database() -> None:
    schema = TABLE_SCHEMAS["os_indicators"]

    assert "partition_index" in [column.name for column in schema.columns]
    assert validate_schema(schema) == []


# ---------------------------------------------------------------------------
# Upgrade of a database written before the migration
# ---------------------------------------------------------------------------

def test_upgrade_adds_the_column_and_existing_rows_keep_null(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0011(conn, tmp_path)
    assert "partition_index" not in _columns(conn)
    with conn:
        conn.execute(OLD_ROW, (1, "Windows 7"))
        conn.execute(OLD_ROW, (1, "Windows XP"))
    before = [tuple(row) for row in conn.execute("SELECT * FROM os_indicators ORDER BY id")]

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_os_indicators_partition_column(conn)

    assert _columns(conn)["partition_index"] == ("INTEGER", "NULL")
    after = [tuple(row) for row in conn.execute("SELECT * FROM os_indicators ORDER BY id")]
    # Every old column is unchanged; the new one is the last and NULL
    assert [row[:-1] for row in after] == before
    assert [row[-1] for row in after] == [None, None]
    assert _partitions(conn) == [("Windows 7", None, "r0"), ("Windows XP", None, "r0")]
    conn.close()


def test_ensure_function_can_run_twice(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0011(conn, tmp_path)
    with conn:
        conn.execute(OLD_ROW, (1, "Windows 7"))

    _ensure_os_indicators_partition_column(conn)
    with conn:
        conn.execute("UPDATE os_indicators SET partition_index = 3")
    columns = _columns(conn)
    _ensure_os_indicators_partition_column(conn)
    _ensure_os_indicators_partition_column(conn)

    assert _columns(conn) == columns
    assert list(columns).count("partition_index") == 1
    # A value written after the first call is kept
    assert _partitions(conn) == [("Windows 7", 3, "r0")]
    conn.close()


def test_ensure_function_commits_the_change(tmp_path: Path) -> None:
    path = tmp_path / "evidence.sqlite"
    conn = sqlite3.connect(path)
    _migrate_before_0011(conn, tmp_path)

    _ensure_os_indicators_partition_column(conn)

    other = sqlite3.connect(path)
    assert "partition_index" in _columns(other)
    other.close()
    assert conn.in_transaction is False
    conn.close()


def test_ensure_function_without_the_table_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE other (id INTEGER)")

    _ensure_os_indicators_partition_column(conn)

    tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
    assert tables == ["other"]
    conn.close()


def test_database_without_the_column_gets_it_when_the_manager_opens_it(case_context, tmp_path: Path) -> None:
    """A case written before 0011: opening its evidence database adds the column."""
    manager = case_context.manager
    db_path = manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    assert not db_path.exists()
    old = sqlite3.connect(db_path)
    _migrate_before_0011(old, tmp_path)
    with old:
        old.execute(OLD_ROW, (case_context.evidence_id, "Windows 7"))
    assert "partition_index" not in _columns(old)
    old.close()

    conn = manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        assert "partition_index" in _columns(conn)
        assert _partitions(conn) == [("Windows 7", None, "r0")]
        versions = [row[0] for row in conn.execute("SELECT version FROM schema_version ORDER BY version")]
        assert 11 in versions

        # New rows get their partition; the old row keeps NULL
        insert_os_indicators(conn, case_context.evidence_id, [_record(2, value="Windows 10 Pro")])
        assert _partitions(conn) == [("Windows 7", None, "r0"), ("Windows 10 Pro", 2, "r1")]
    finally:
        conn.close()


def test_validator_path_adds_the_column(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    conn.row_factory = sqlite3.Row
    _migrate_before_0011(conn, tmp_path)
    assert "partition_index" not in _columns(conn)

    _apply_ensure_column_functions(conn)

    assert "partition_index" in _columns(conn)
    assert validate_schema(TABLE_SCHEMAS["os_indicators"], conn) == []
    conn.close()


def test_table_schema_does_not_fit_a_database_without_the_column(tmp_path: Path) -> None:
    """Why the column must be there before anything is inserted."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    conn.row_factory = sqlite3.Row
    _migrate_before_0011(conn, tmp_path)

    errors = validate_schema(TABLE_SCHEMAS["os_indicators"], conn)

    # discovered_by: the column of migration 0016 (#155), added the same way
    assert errors == [
        "Column 'discovered_by' in TableSchema but not in DB for os_indicators",
        "Column 'partition_index' in TableSchema but not in DB for os_indicators",
    ]
    conn.close()


# ---------------------------------------------------------------------------
# The helper stores the value
# ---------------------------------------------------------------------------

def test_insert_os_indicators_stores_the_partition(evidence_db, case_context) -> None:
    evidence_id = case_context.evidence_id

    written = insert_os_indicators(evidence_db, evidence_id, [
        _record(1, value="first"),
        _record(2, value="second"),
        _record(0, value="no partition table"),
        _record(None, value="not recorded"),
    ])

    assert written == 4
    assert _partitions(evidence_db) == [
        ("first", 1, "r1"), ("second", 2, "r1"), ("no partition table", 0, "r1"), ("not recorded", None, "r1"),
    ]


def test_record_without_the_key_gets_null(evidence_db, case_context) -> None:
    record = _record(value="old caller")
    del record["partition_index"]

    insert_os_indicators(evidence_db, case_context.evidence_id, [record])

    assert _partitions(evidence_db) == [("old caller", None, "r1")]


def test_same_finding_on_two_partitions_gives_two_rows(evidence_db, case_context) -> None:
    insert_os_indicators(evidence_db, case_context.evidence_id, [_record(1), _record(2)])

    rows = evidence_db.execute(
        "SELECT type, name, value, hive, partition_index FROM os_indicators ORDER BY partition_index"
    ).fetchall()
    assert [tuple(row)[:4] for row in rows] == [tuple(rows[0])[:4]] * 2
    assert [row[4] for row in rows] == [1, 2]


def test_get_os_indicators_returns_the_partition(evidence_db, case_context) -> None:
    insert_os_indicators(evidence_db, case_context.evidence_id, [_record(1), _record(2), _record(None)])

    rows = get_os_indicators(evidence_db, case_context.evidence_id)

    assert sorted((row["partition_index"] for row in rows), key=lambda value: (value is None, value)) == [
        1, 2, None,
    ]


def test_delete_by_run_removes_the_rows_of_every_partition(evidence_db, case_context) -> None:
    evidence_id = case_context.evidence_id
    insert_os_indicators(evidence_db, evidence_id, [_record(1), _record(2), _record(2, run_id="r2")])

    deleted = delete_os_indicators_by_run(evidence_db, evidence_id, "r1")

    assert deleted == 2
    assert _partitions(evidence_db) == [("Windows 10 Pro", 2, "r2")]
