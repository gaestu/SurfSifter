"""Evidence migration 0012: partition of the source file in image_discoveries (issue #122).

image_discoveries is written with INSERT OR IGNORE. Its unique key had the
path but no partition, so the same path with the same content on two
partitions kept only the discovery of the first partition. The key now has
the partition, and the row stores it.
"""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers.images import (
    get_image_discoveries,
    insert_image_discovery,
    insert_image_with_discovery,
)
from core.database.manager import (
    IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX,
    IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX,
    _ensure_image_discoveries_partition_key,
)
from core.database.schema import TABLE_SCHEMAS
from core.database.schema.validator import (
    _apply_ensure_column_functions,
    _baseline_connection,
    validate_schema,
)

PATH = "Windows/Web/Wallpaper/Windows/img0.jpg"


def _columns(conn: sqlite3.Connection) -> dict:
    """Column name -> (type, default) of image_discoveries."""
    return {row[1]: (row[2], row[4]) for row in conn.execute("PRAGMA table_info(image_discoveries)")}


def _indexes(conn: sqlite3.Connection) -> set:
    return {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'image_discoveries'"
    )}


def _migrate_before_0012(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < 12:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def _add_image(conn: sqlite3.Connection, evidence_id: int = 1, sha256: str = "a" * 64) -> int:
    with conn:
        cursor = conn.execute(
            "INSERT INTO images(evidence_id, rel_path, filename, sha256, first_discovered_by) "
            "VALUES (?, 'img0.jpg', 'img0.jpg', ?, 'filesystem_images')",
            (evidence_id, sha256),
        )
    return cursor.lastrowid


def _old_discovery(conn: sqlite3.Connection, image_id: int, run_id: str = "r0", evidence_id: int = 1) -> None:
    with conn:
        conn.execute(
            "INSERT OR IGNORE INTO image_discoveries(evidence_id, image_id, discovered_by, run_id, fs_path) "
            "VALUES (?, ?, 'filesystem_images', ?, ?)",
            (evidence_id, image_id, run_id, PATH),
        )


def _rows(conn: sqlite3.Connection) -> list:
    return [tuple(row) for row in conn.execute(
        "SELECT fs_path, partition_index, run_id FROM image_discoveries ORDER BY id"
    )]


# ---------------------------------------------------------------------------
# A new database
# ---------------------------------------------------------------------------

def test_evidence_db_opened_by_manager_has_the_column_and_key(evidence_db) -> None:
    assert _columns(evidence_db)["partition_index"] == ("INTEGER", "NULL")
    indexes = _indexes(evidence_db)
    assert IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX in indexes
    assert IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX not in indexes
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and 12 in versions


def test_marker_migration_file_adds_nothing_itself(tmp_path: Path) -> None:
    """Column and key come from the ensure function: SQLite has no ADD COLUMN IF NOT EXISTS."""
    [marker] = EVIDENCE_MIGRATIONS_DIR.glob("0012_*.sql")
    assert marker.name == "0012_image_discoveries_partition_index.sql"

    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    assert "partition_index" not in _columns(conn)
    assert IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX in _indexes(conn)

    conn.executescript(marker.read_text(encoding="utf-8"))
    assert "partition_index" not in _columns(conn)
    conn.close()


def test_schema_validator_baseline_has_the_column_and_key() -> None:
    conn = _baseline_connection()
    assert "partition_index" in _columns(conn)
    assert IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX in _indexes(conn)
    conn.close()


def test_table_schema_matches_the_database() -> None:
    schema = TABLE_SCHEMAS["image_discoveries"]

    assert "partition_index" in [column.name for column in schema.columns]
    assert validate_schema(schema) == []


# ---------------------------------------------------------------------------
# Upgrade of a database written before the migration
# ---------------------------------------------------------------------------

def test_upgrade_adds_column_and_key_and_existing_rows_keep_null(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0012(conn, tmp_path)
    image_id = _add_image(conn)
    _old_discovery(conn, image_id, "r0")
    _old_discovery(conn, image_id, "r1")
    before = [tuple(row) for row in conn.execute("SELECT * FROM image_discoveries ORDER BY id")]

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_image_discoveries_partition_key(conn)

    assert _columns(conn)["partition_index"] == ("INTEGER", "NULL")
    after = [tuple(row) for row in conn.execute("SELECT * FROM image_discoveries ORDER BY id")]
    # Every old column is unchanged; the new one is the last and NULL
    assert [row[:-1] for row in after] == before
    assert [row[-1] for row in after] == [None, None]
    indexes = _indexes(conn)
    assert IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX in indexes
    assert IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX not in indexes
    conn.close()


def test_old_key_dropped_the_second_partition_new_key_keeps_it(tmp_path: Path) -> None:
    """The fault: before the upgrade, a second partition with the same path and content was ignored."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0012(conn, tmp_path)
    image_id = _add_image(conn)
    _old_discovery(conn, image_id, "r1")
    _old_discovery(conn, image_id, "r1")
    assert conn.execute("SELECT COUNT(*) FROM image_discoveries").fetchone()[0] == 1

    _ensure_image_discoveries_partition_key(conn)
    for partition in (1, 2):
        insert_image_discovery(
            conn, 1, image_id, "filesystem_images", "r2", fs_path=PATH, partition_index=partition,
        )
    conn.commit()

    assert _rows(conn) == [(PATH, None, "r1"), (PATH, 1, "r2"), (PATH, 2, "r2")]
    conn.close()


def test_ensure_function_can_run_twice(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0012(conn, tmp_path)
    image_id = _add_image(conn)
    _old_discovery(conn, image_id)

    _ensure_image_discoveries_partition_key(conn)
    with conn:
        conn.execute("UPDATE image_discoveries SET partition_index = 3")
    columns, indexes = _columns(conn), _indexes(conn)
    _ensure_image_discoveries_partition_key(conn)
    _ensure_image_discoveries_partition_key(conn)

    assert _columns(conn) == columns
    assert _indexes(conn) == indexes
    assert list(columns).count("partition_index") == 1
    assert _rows(conn) == [(PATH, 3, "r0")]
    conn.close()


def test_ensure_function_repairs_a_database_with_both_indexes(tmp_path: Path) -> None:
    """Column present but the old index still there (interrupted upgrade): the old one goes."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0012(conn, tmp_path)
    with conn:
        conn.execute("ALTER TABLE image_discoveries ADD COLUMN partition_index INTEGER DEFAULT NULL")

    _ensure_image_discoveries_partition_key(conn)

    indexes = _indexes(conn)
    assert IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX in indexes
    assert IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX not in indexes
    conn.close()


def test_ensure_function_commits_the_change(tmp_path: Path) -> None:
    path = tmp_path / "evidence.sqlite"
    conn = sqlite3.connect(path)
    _migrate_before_0012(conn, tmp_path)

    _ensure_image_discoveries_partition_key(conn)

    other = sqlite3.connect(path)
    assert "partition_index" in _columns(other)
    assert IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX in _indexes(other)
    other.close()
    assert conn.in_transaction is False
    conn.close()


def test_ensure_function_without_the_table_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE other (id INTEGER)")

    _ensure_image_discoveries_partition_key(conn)

    tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
    assert tables == ["other"]
    conn.close()


def test_database_without_the_column_gets_it_when_the_manager_opens_it(case_context, tmp_path: Path) -> None:
    """A case written before 0012: opening its evidence database adds column and key."""
    manager = case_context.manager
    db_path = manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    assert not db_path.exists()
    old = sqlite3.connect(db_path)
    _migrate_before_0012(old, tmp_path)
    image_id = _add_image(old, case_context.evidence_id)
    _old_discovery(old, image_id, evidence_id=case_context.evidence_id)
    old.close()

    conn = manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        assert "partition_index" in _columns(conn)
        assert IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX not in _indexes(conn)
        assert _rows(conn) == [(PATH, None, "r0")]
    finally:
        conn.close()


def test_validator_path_adds_column_and_key(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    conn.row_factory = sqlite3.Row
    _migrate_before_0012(conn, tmp_path)
    assert validate_schema(TABLE_SCHEMAS["image_discoveries"], conn) == [
        "Column 'partition_index' in TableSchema but not in DB for image_discoveries"
    ]

    _apply_ensure_column_functions(conn)

    assert validate_schema(TABLE_SCHEMAS["image_discoveries"], conn) == []
    assert IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX in _indexes(conn)
    conn.close()


# ---------------------------------------------------------------------------
# The helpers store the value
# ---------------------------------------------------------------------------

def _image_data(sha256: str = "b" * 64) -> dict:
    return {"rel_path": "img0.jpg", "filename": "img0.jpg", "sha256": sha256, "size_bytes": 10}


def _discovery_data(partition, run_id: str = "r1") -> dict:
    return {
        "discovered_by": "filesystem_images",
        "run_id": run_id,
        "fs_path": PATH,
        "fs_inode": 11 if partition == 1 else 22,
        "partition_index": partition,
    }


def test_same_path_and_content_on_two_partitions_gives_two_discoveries(evidence_db, case_context) -> None:
    evidence_id = case_context.evidence_id

    first_id, first_inserted = insert_image_with_discovery(
        evidence_db, evidence_id, _image_data(), _discovery_data(1),
    )
    second_id, second_inserted = insert_image_with_discovery(
        evidence_db, evidence_id, _image_data(), _discovery_data(2),
    )

    assert (first_inserted, second_inserted) == (True, False)
    assert first_id == second_id
    rows = get_image_discoveries(evidence_db, evidence_id, first_id)
    assert sorted((row["partition_index"], row["fs_inode"]) for row in rows) == [(1, 11), (2, 22)]


def test_same_partition_twice_is_still_one_discovery(evidence_db, case_context) -> None:
    evidence_id = case_context.evidence_id

    image_id, _ = insert_image_with_discovery(evidence_db, evidence_id, _image_data(), _discovery_data(1))
    insert_image_with_discovery(evidence_db, evidence_id, _image_data(), _discovery_data(1))

    assert [row["partition_index"] for row in get_image_discoveries(evidence_db, evidence_id, image_id)] == [1]


def test_discoveries_are_returned_in_partition_order(evidence_db, case_context) -> None:
    """Fixed order for the preview dialog: partition ascending, NULL last."""
    evidence_id = case_context.evidence_id
    image_id = None
    for partition in (2, None, 1):
        image_id, _ = insert_image_with_discovery(
            evidence_db, evidence_id, _image_data(), _discovery_data(partition),
        )

    rows = get_image_discoveries(evidence_db, evidence_id, image_id)

    assert [row["partition_index"] for row in rows] == [1, 2, None]


def test_discovery_without_partition_gets_null(evidence_db, case_context) -> None:
    """Carvers and caches do not set it; a pre-#122 manifest has no value."""
    evidence_id = case_context.evidence_id
    data = _discovery_data(None)
    del data["partition_index"]

    image_id, _ = insert_image_with_discovery(evidence_db, evidence_id, _image_data(), data)

    [row] = get_image_discoveries(evidence_db, evidence_id, image_id)
    assert row["partition_index"] is None
