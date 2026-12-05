"""Evidence migration 0015: options of a folder evidence (issue #146)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import (
    EVIDENCE_MIGRATIONS_DIR,
    get_folder_evidence_options,
    migrate,
    set_folder_evidence_options,
)
from core.database.schema.validator import _baseline_connection

TABLE = "folder_evidence_options"
RECORDED = "2026-12-05T10:00:00Z"


def _has_table(conn: sqlite3.Connection) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (TABLE,)
    ).fetchone() is not None


def _migrate_before_0015(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < 15:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def test_evidence_db_opened_by_manager_has_the_table(evidence_db) -> None:
    assert _has_table(evidence_db)


def test_schema_validator_baseline_has_the_table() -> None:
    conn = _baseline_connection()
    try:
        assert _has_table(conn)
    finally:
        conn.close()


def test_upgrade_adds_the_table_and_keeps_the_file_list(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    try:
        _migrate_before_0015(conn, tmp_path)
        assert not _has_table(conn)
        conn.execute(
            "INSERT INTO file_list (evidence_id, file_path, file_name, import_source, import_timestamp) "
            "VALUES (1, '/a.txt', 'a.txt', 'fls', ?)",
            (RECORDED,),
        )
        conn.commit()

        migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
        assert _has_table(conn)
        assert conn.execute("SELECT COUNT(*) FROM file_list").fetchone()[0] == 1
        # An evidence that was there before has no row: nothing is assumed for it
        assert get_folder_evidence_options(conn, 1) is None

        # A second run of the migrations changes nothing
        set_folder_evidence_options(
            conn, 1, store_file_times=True, writable_when_added=False, recorded_at_utc=RECORDED
        )
        migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
        assert get_folder_evidence_options(conn, 1)["store_file_times"] is True
    finally:
        conn.close()


def test_migration_file_can_run_twice(tmp_path: Path) -> None:
    sql = next(EVIDENCE_MIGRATIONS_DIR.glob("0015_*.sql")).read_text()
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(sql)
        conn.executescript(sql)
        assert _has_table(conn)
    finally:
        conn.close()


def test_options_are_kept_per_evidence(evidence_db) -> None:
    assert get_folder_evidence_options(evidence_db, 7) is None

    set_folder_evidence_options(
        evidence_db, 7, store_file_times=True, writable_when_added=True, recorded_at_utc=RECORDED,
        resolved_folder="/mnt/image 1",
    )
    set_folder_evidence_options(
        evidence_db, 8, store_file_times=False, writable_when_added=None, recorded_at_utc=RECORDED
    )

    assert get_folder_evidence_options(evidence_db, 7) == {
        "store_file_times": True,
        "writable_when_added": True,
        "resolved_folder": "/mnt/image 1",
        "recorded_at_utc": RECORDED,
    }
    assert get_folder_evidence_options(evidence_db, 8) == {
        "store_file_times": False,
        "writable_when_added": None,
        "resolved_folder": None,
        "recorded_at_utc": RECORDED,
    }
    assert get_folder_evidence_options(evidence_db, 9) is None


def test_setting_again_replaces_the_row(evidence_db) -> None:
    set_folder_evidence_options(
        evidence_db, 7, store_file_times=True, writable_when_added=True, recorded_at_utc=RECORDED,
        resolved_folder="/mnt/image 1",
    )
    set_folder_evidence_options(
        evidence_db, 7, store_file_times=False, writable_when_added=False,
        recorded_at_utc="2026-12-06T10:00:00Z", resolved_folder="/mnt/image 2",
    )

    assert get_folder_evidence_options(evidence_db, 7) == {
        "store_file_times": False,
        "writable_when_added": False,
        "resolved_folder": "/mnt/image 2",
        "recorded_at_utc": "2026-12-06T10:00:00Z",
    }
    assert evidence_db.execute(f"SELECT COUNT(*) FROM {TABLE}").fetchone()[0] == 1
