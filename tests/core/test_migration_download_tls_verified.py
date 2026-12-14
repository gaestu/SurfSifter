"""Evidence migration: tls_verified in download_audit and downloads (issue #183)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.manager import _ensure_download_tls_verified_columns
from core.database.schema.validator import _apply_ensure_column_functions, _baseline_connection

TABLES = ("download_audit", "downloads")


def _migration_number() -> int:
    [path] = EVIDENCE_MIGRATIONS_DIR.glob("*_download_tls_verified.sql")
    return int(path.name.split("_", 1)[0])


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _migrate_before(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < _migration_number():
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def test_evidence_db_opened_by_manager_has_the_columns(evidence_db) -> None:
    for table in TABLES:
        assert "tls_verified" in _columns(evidence_db, table)
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert _migration_number() in versions


def test_upgrade_adds_the_columns_and_old_rows_stay_null(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path)
    for table in TABLES:
        assert "tls_verified" not in _columns(conn, table)
    with conn:
        conn.execute(
            "INSERT INTO download_audit (evidence_id, ts_utc, url, method, outcome) "
            "VALUES (1, '2026-01-01T00:00:00+00:00', 'https://a.test/1', 'GET', 'success')"
        )
        conn.execute(
            "INSERT INTO downloads (evidence_id, url, file_type, status, queued_at_utc) "
            "VALUES (1, 'https://a.test/1', 'image', 'completed', '2026-01-01T00:00:00+00:00')"
        )

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_download_tls_verified_columns(conn)
    _ensure_download_tls_verified_columns(conn)  # idempotent

    for table in TABLES:
        assert "tls_verified" in _columns(conn, table)
        assert conn.execute(f"SELECT tls_verified FROM {table}").fetchall() == [(None,)]
    conn.close()


def test_the_validator_baseline_has_the_columns() -> None:
    conn = _baseline_connection()
    try:
        _apply_ensure_column_functions(conn)
        for table in TABLES:
            assert "tls_verified" in _columns(conn, table)
    finally:
        conn.close()


def test_helper_without_the_tables_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    _ensure_download_tls_verified_columns(conn)
    assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
    conn.close()
