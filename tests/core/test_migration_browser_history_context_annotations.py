"""Evidence migration: Chromium context annotations in browser_history (issue #9)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.manager import _ensure_browser_history_context_annotation_columns
from core.database.schema.validator import _apply_ensure_column_functions, _baseline_connection

COLUMNS = ("foreground_duration_ms", "page_end_reason", "page_end_reason_name")


def _migration_number() -> int:
    [path] = EVIDENCE_MIGRATIONS_DIR.glob("*_browser_history_context_annotations.sql")
    return int(path.name.split("_", 1)[0])


def _columns(conn: sqlite3.Connection) -> dict[str, str]:
    return {row[1]: row[2] for row in conn.execute("PRAGMA table_info(browser_history)")}


def _migrate_before(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < _migration_number():
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def test_evidence_db_opened_by_manager_has_the_columns(evidence_db) -> None:
    columns = _columns(evidence_db)
    assert columns["foreground_duration_ms"] == "INTEGER"
    assert columns["page_end_reason"] == "INTEGER"
    assert columns["page_end_reason_name"] == "TEXT"
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert _migration_number() in versions


def test_upgrade_adds_the_columns_and_old_rows_stay_null(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path)
    for column in COLUMNS:
        assert column not in _columns(conn)
    with conn:
        conn.execute(
            "INSERT INTO browser_history (evidence_id, url, browser, visit_duration_ms) "
            "VALUES (1, 'https://a.test/', 'chrome', 1500)"
        )

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_browser_history_context_annotation_columns(conn)
    _ensure_browser_history_context_annotation_columns(conn)  # idempotent

    for column in COLUMNS:
        assert column in _columns(conn)
    assert conn.execute(
        "SELECT url, visit_duration_ms, foreground_duration_ms, page_end_reason, page_end_reason_name "
        "FROM browser_history"
    ).fetchall() == [("https://a.test/", 1500, None, None, None)]
    conn.close()


def test_the_validator_baseline_has_the_columns() -> None:
    conn = _baseline_connection()
    try:
        _apply_ensure_column_functions(conn)
        for column in COLUMNS:
            assert column in _columns(conn)
    finally:
        conn.close()


def test_helper_without_the_table_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    _ensure_browser_history_context_annotation_columns(conn)
    assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
    conn.close()
