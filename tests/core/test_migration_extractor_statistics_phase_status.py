"""Evidence migration 0007: per-phase status in extractor_statistics (issue #102)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.manager import _ensure_extractor_statistics_phase_columns

PHASE_COLUMNS = {"extraction_status", "ingestion_status"}


def _columns(conn: sqlite3.Connection) -> set[str]:
    return {row[1] for row in conn.execute("PRAGMA table_info(extractor_statistics)")}


def _migrate_before_0007(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < 7:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def test_evidence_db_opened_by_manager_has_the_columns(evidence_db) -> None:
    assert PHASE_COLUMNS <= _columns(evidence_db)
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and 7 in versions


def test_upgrade_adds_columns_and_keeps_rows(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0007(conn, tmp_path)
    assert not PHASE_COLUMNS & _columns(conn)
    with conn:
        conn.execute(
            "INSERT INTO extractor_statistics(evidence_id, extractor_name, run_id, status, discovered) "
            "VALUES (1, 'chromium_sessions', 'r1', 'partial', '{\"files\": 2}')"
        )

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_extractor_statistics_phase_columns(conn)
    _ensure_extractor_statistics_phase_columns(conn)  # idempotent

    assert PHASE_COLUMNS <= _columns(conn)
    row = conn.execute(
        "SELECT extractor_name, status, discovered, extraction_status, ingestion_status "
        "FROM extractor_statistics"
    ).fetchall()
    assert row == [("chromium_sessions", "partial", '{"files": 2}', None, None)]
    conn.close()


def test_helper_without_table_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    _ensure_extractor_statistics_phase_columns(conn)
    assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
    conn.close()
