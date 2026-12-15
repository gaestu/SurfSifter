"""Evidence migration: tls_verified in screenshots (issue #184)."""
import shutil
import sqlite3
from pathlib import Path

import pytest

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers import get_screenshot, get_screenshots, insert_screenshot
from core.database.manager import _ensure_screenshots_tls_verified_column
from core.database.schema.validator import _apply_ensure_column_functions, _baseline_connection


def _migration_number() -> int:
    [path] = EVIDENCE_MIGRATIONS_DIR.glob("*_screenshots_tls_verified.sql")
    return int(path.name.split("_", 1)[0])


def _columns(conn: sqlite3.Connection) -> set[str]:
    return {row[1] for row in conn.execute("PRAGMA table_info(screenshots)")}


def _migrate_before(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < _migration_number():
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def test_the_migration_is_the_newest_and_follows_the_one_before() -> None:
    numbers = sorted(int(path.name.split("_", 1)[0]) for path in EVIDENCE_MIGRATIONS_DIR.glob("*.sql"))
    assert numbers == list(range(1, len(numbers) + 1)), "a migration number is missing or double"
    assert _migration_number() in numbers


def test_evidence_db_opened_by_manager_has_the_column(evidence_db) -> None:
    assert "tls_verified" in _columns(evidence_db)
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert _migration_number() in versions


def test_upgrade_adds_the_column_and_old_rows_stay_null(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path)
    assert "tls_verified" not in _columns(conn)
    with conn:
        conn.execute(
            "INSERT INTO screenshots (evidence_id, captured_url, dest_path, filename, source, "
            "captured_at_utc, created_at_utc) "
            "VALUES (1, 'https://a.test/1', 'screenshots/a.png', 'a.png', 'sandbox', "
            "'2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')"
        )

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_screenshots_tls_verified_column(conn)
    _ensure_screenshots_tls_verified_column(conn)  # idempotent

    assert "tls_verified" in _columns(conn)
    assert conn.execute("SELECT tls_verified FROM screenshots").fetchall() == [(None,)]
    conn.close()


def test_the_validator_baseline_has_the_column() -> None:
    conn = _baseline_connection()
    try:
        _apply_ensure_column_functions(conn)
        assert "tls_verified" in _columns(conn)
    finally:
        conn.close()


def test_helper_without_the_table_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    _ensure_screenshots_tls_verified_column(conn)
    assert conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0] == 0
    conn.close()


@pytest.mark.parametrize(
    "given, stored",
    [(True, 1), (False, 0), (None, None)],
    ids=["verified", "accepted although not trusted", "no certificate"],
)
def test_insert_screenshot_stores_the_state_and_the_readers_return_it(evidence_db, given, stored) -> None:
    screenshot_id = insert_screenshot(
        evidence_db, 1, "screenshots/a.png", "a.png",
        captured_url="https://a.test/", title="t", caption="c", tls_verified=given,
    )
    evidence_db.commit()

    assert evidence_db.execute(
        "SELECT tls_verified FROM screenshots WHERE id = ?", (screenshot_id,)
    ).fetchone()[0] == stored
    assert get_screenshot(evidence_db, 1, screenshot_id)["tls_verified"] == stored
    [row] = get_screenshots(evidence_db, 1)
    assert row["tls_verified"] == stored


def test_insert_screenshot_without_the_argument_stores_no_value(evidence_db) -> None:
    """An upload, and every caller written before the column."""
    screenshot_id = insert_screenshot(
        evidence_db, 1, "screenshots/u.png", "u.png", title="t", caption="c", source="upload",
    )
    evidence_db.commit()

    assert get_screenshot(evidence_db, 1, screenshot_id)["tls_verified"] is None
