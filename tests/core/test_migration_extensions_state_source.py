"""Evidence migration: the file the state of an extension came from (issue #160)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.manager import _ensure_browser_extensions_state_source_column
from core.database.schema.validator import _apply_ensure_column_functions, _baseline_connection


def _migration_number() -> int:
    [path] = EVIDENCE_MIGRATIONS_DIR.glob("*_extensions_state_source.sql")
    return int(path.name.split("_", 1)[0])


def _columns(conn: sqlite3.Connection) -> dict[str, str]:
    return {row[1]: row[2] for row in conn.execute("PRAGMA table_info(browser_extensions)")}


def _migrate_before(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < _migration_number():
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def test_evidence_db_opened_by_manager_has_the_column(evidence_db) -> None:
    assert _columns(evidence_db)["state_source_path"] == "TEXT"
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert _migration_number() in versions


def test_upgrade_adds_the_column_and_old_rows_stay_null(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path)
    assert "state_source_path" not in _columns(conn)
    with conn:
        conn.execute(
            "INSERT INTO browser_extensions (evidence_id, run_id, browser, extension_id, name, source_path, enabled) "
            "VALUES (1, 'r', 'chrome', 'abc', 'Extension', '/x/manifest.json', 1)"
        )

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_browser_extensions_state_source_column(conn)
    _ensure_browser_extensions_state_source_column(conn)  # idempotent

    assert "state_source_path" in _columns(conn)
    assert conn.execute(
        "SELECT name, enabled, state_source_path FROM browser_extensions"
    ).fetchall() == [("Extension", 1, None)]
    conn.close()


def test_the_validator_baseline_has_the_column() -> None:
    conn = _baseline_connection()
    try:
        _apply_ensure_column_functions(conn)
        assert "state_source_path" in _columns(conn)
    finally:
        conn.close()


def test_helper_without_the_table_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    _ensure_browser_extensions_state_source_column(conn)
    assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
    conn.close()
