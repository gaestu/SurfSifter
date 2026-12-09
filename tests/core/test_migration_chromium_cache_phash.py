"""Evidence migration 0018: hashes of the Chromium Cache's old method are emptied (#164).

Up to this version the Chromium Cache computed ``images.phash`` with another
method than every other source. The migration empties ``phash`` and
``phash_prefix`` of the rows the Chromium Cache inserted (named in
``first_discovered_by``: cache_simple, cache_blockfile,
cache_blockfile_orphan, cache_appcache, alone or as ``<name>:...``). It
deletes no row and changes no other column.
"""
from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pytest

from core.database import EVIDENCE_MIGRATIONS_DIR, DatabaseManager, migrate

VERSION = 18
EVIDENCE = 1
PHASH = "00ff00ff00ff00ff"

# first_discovered_by values the Chromium Cache writes (alone, and with
# version and run id), and rows of other sources that must keep their hash
CHROMIUM = [
    "cache_simple",
    "cache_simple:0.5.0:20260101T000000_run1",
    "cache_blockfile",
    "cache_blockfile:0.5.0:20260101T000000_run1",
    "cache_blockfile_orphan",
    "cache_blockfile_orphan:0.5.0:20260101T000000_run1",
    "cache_appcache",
    "cache_appcache:0.5.0:20260101T000000_run1",
]
OTHERS = [
    "filesystem_images",
    "cache_firefox",
    "cache_firefox:1.0:run",
    "cache_safari",
    "safari",
    "foremost_carver",
    "chromium_browser_storage",
    "browser_storage_indexeddb",
    # near misses: no Chromium Cache name, though they look alike
    "cache_simplex",
    "cache_simple_other:1:run",
    "Cache_Simple",
    "xcache_simple",
    "cache_blockfile_orphanage",
    "cache_appcache2:1:run",
    "unknown",
]


def _migrate_before(conn: sqlite3.Connection, tmp_path: Path, version: int) -> None:
    previous = tmp_path / f"migrations_before_{version}"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < version:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def _add_image(conn, first_discovered_by: str, number: int, phash=PHASH) -> int:
    return conn.execute(
        "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, phash, phash_prefix, "
        "size_bytes, first_discovered_by, first_discovered_at, notes, tags) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '2026-01-01T00:00:00+00:00', ?, ?)",
        (EVIDENCE, f"carved/{number}.png", f"{number}.png", f"{number:032x}", f"{number:064x}",
         phash, int(phash[:4], 16) if phash else None, 100 + number, first_discovered_by,
         f"note {number}", f"tag {number}"),
    ).lastrowid


def _add_discovery(conn, image_id: int, discovered_by: str) -> None:
    conn.execute(
        "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id) VALUES (?, ?, ?, 'r1')",
        (EVIDENCE, image_id, discovered_by),
    )


@pytest.fixture
def old_db(tmp_path) -> sqlite3.Connection:
    """An evidence database before migration 0018, with pictures of every kind of source."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path, VERSION)
    number = 0
    for name in CHROMIUM + OTHERS:
        number += 1
        image_id = _add_image(conn, name, number)
        _add_discovery(conn, image_id, name)
    # Inserted by the Chromium Cache; since #155 a later ingestion of the
    # Chromium Cache removed its find, and the picture stays because the
    # file system finds it: the row keeps the Chromium Cache's hash
    image_id = _add_image(conn, "cache_simple", 100)
    _add_discovery(conn, image_id, "filesystem_images")
    # Inserted by the file system, found by the Chromium Cache too: the hash
    # is of the file system's method
    image_id = _add_image(conn, "filesystem_images", 101)
    _add_discovery(conn, image_id, "cache_simple:0.5.0:run")
    # A Chromium Cache row that has no hash
    _add_image(conn, "cache_blockfile", 102, phash=None)
    conn.commit()
    yield conn
    conn.close()


def _rows(conn) -> dict:
    conn.row_factory = sqlite3.Row
    try:
        return {row["id"]: dict(row) for row in conn.execute("SELECT * FROM images ORDER BY id")}
    finally:
        conn.row_factory = None


def _chromium_cache_row(first_discovered_by: str) -> bool:
    name = first_discovered_by.split(":", 1)[0]
    return name in {"cache_simple", "cache_blockfile", "cache_blockfile_orphan", "cache_appcache"}


def test_the_migration_file_exists():
    numbers = sorted(int(path.name.split("_", 1)[0]) for path in EVIDENCE_MIGRATIONS_DIR.glob("*.sql"))
    assert VERSION in numbers
    assert (EVIDENCE_MIGRATIONS_DIR / "0018_chromium_cache_phash_method.sql").is_file()


def test_upgrade_empties_the_hashes_of_the_chromium_cache_rows_only(old_db):
    before = _rows(old_db)
    discoveries_before = old_db.execute("SELECT * FROM image_discoveries ORDER BY id").fetchall()

    migrate(old_db, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    after = _rows(old_db)
    assert after.keys() == before.keys()  # no row deleted
    emptied = []
    for image_id, row in before.items():
        changed = after[image_id]
        if _chromium_cache_row(row["first_discovered_by"]):
            assert changed["phash"] is None and changed["phash_prefix"] is None, row
            emptied.append(row["first_discovered_by"])
        else:
            assert changed["phash"] == PHASH and changed["phash_prefix"] == int(PHASH[:4], 16), row
        # every other column as it was
        assert {k: v for k, v in changed.items() if k not in ("phash", "phash_prefix")} == {
            k: v for k, v in row.items() if k not in ("phash", "phash_prefix")
        }
    assert sorted(emptied) == sorted(CHROMIUM + ["cache_simple", "cache_blockfile"])
    assert old_db.execute("SELECT * FROM image_discoveries ORDER BY id").fetchall() == discoveries_before


def test_after_the_upgrade_no_chromium_cache_row_holds_a_hash(old_db):
    migrate(old_db, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    for row in _rows(old_db).values():
        if _chromium_cache_row(row["first_discovered_by"]):
            assert row["phash"] is None and row["phash_prefix"] is None


def test_a_second_run_of_the_migrations_changes_nothing(old_db):
    migrate(old_db, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    # Compute Missing Hashes wrote the new hash of a Chromium Cache row
    old_db.execute(
        "UPDATE images SET phash = 'ffffffffffffffff', phash_prefix = 65535 WHERE first_discovered_by = 'cache_appcache'"
    )
    old_db.commit()
    upgraded = _rows(old_db)

    migrate(old_db, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    assert _rows(old_db) == upgraded
    versions = [row[0] for row in old_db.execute("SELECT version FROM schema_version WHERE version = ?", (VERSION,))]
    assert versions == [VERSION]


def test_opening_an_old_evidence_database_upgrades_it(tmp_path):
    """The way the application opens it: DatabaseManager.get_evidence_conn."""
    case = tmp_path / "case"
    case.mkdir()
    manager = DatabaseManager(case, case_db_path=case / "test_surfsifter.sqlite")
    path = manager.evidence_db_path(EVIDENCE, "ev")
    conn = sqlite3.connect(path)
    _migrate_before(conn, tmp_path, VERSION)
    kept = _add_image(conn, "filesystem_images", 1)
    emptied = _add_image(conn, "cache_simple", 2)
    conn.commit()
    conn.close()
    try:
        opened = manager.get_evidence_conn(EVIDENCE, "ev")
        rows = {row[0]: (row[1], row[2]) for row in opened.execute("SELECT id, phash, phash_prefix FROM images")}
        versions = {row[0] for row in opened.execute("SELECT version FROM schema_version")}
    finally:
        manager.close_all()

    assert rows == {kept: (PHASH, int(PHASH[:4], 16)), emptied: (None, None)}
    assert VERSION in versions


def test_a_fresh_evidence_database_has_the_migration_and_keeps_new_hashes(tmp_path):
    case = tmp_path / "case"
    case.mkdir()
    manager = DatabaseManager(case, case_db_path=case / "test_surfsifter.sqlite")
    try:
        conn = manager.get_evidence_conn(EVIDENCE, "ev")
        versions = {row[0] for row in conn.execute("SELECT version FROM schema_version")}
        # A row the Chromium Cache writes after the upgrade keeps its hash
        image_id = _add_image(conn, "cache_simple", 1)
        conn.commit()
        manager.close_all()
        conn = manager.get_evidence_conn(EVIDENCE, "ev")
        row = conn.execute("SELECT phash FROM images WHERE id = ?", (image_id,)).fetchone()
    finally:
        manager.close_all()

    assert VERSION in versions
    assert row[0] == PHASH
