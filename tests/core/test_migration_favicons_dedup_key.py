"""Evidence migration 0010: favicons deduplicated per source database (issue #112)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers.favicons import insert_favicon
from core.database.manager import _ensure_discovered_by_on_shared_tables
from core.database.schema.validator import _baseline_connection

NEW_INDEX = "idx_favicons_dedup_source"
OLD_INDEX = "idx_favicons_dedup"
# Migration 0013 (#131) replaces the 0010 key with one that also has run_id
CURRENT_INDEX = "idx_favicons_dedup_source_run"
CHROME_DB = "/Users/A/AppData/Local/Google/Chrome/User Data/Default/Favicons"
EDGE_DB = "/Users/A/AppData/Local/Microsoft/Edge/User Data/Default/Favicons"
OTHER_USER_DB = "/Users/B/AppData/Local/Google/Chrome/User Data/Default/Favicons"
SHA256 = "a" * 64


def _indexes(conn: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='favicons'"
        )
    }


def _migrate_up_to(conn: sqlite3.Connection, tmp_path: Path, last: int) -> None:
    previous = tmp_path / f"migrations_up_to_{last}"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) <= last:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def _migrate_before_0010(conn: sqlite3.Connection, tmp_path: Path) -> None:
    _migrate_up_to(conn, tmp_path, 9)
    # The insert helper of today writes discovered_by (migration 0016, #155)
    _ensure_discovered_by_on_shared_tables(conn)


def _insert(conn, partition_index, source_path=CHROME_DB, browser="chrome", sha256=SHA256, run_id="r1"):
    return insert_favicon(
        conn, 1,
        browser=browser,
        icon_url="https://example.com/favicon.ico",
        icon_sha256=sha256,
        run_id=run_id,
        source_path=source_path,
        partition_index=partition_index,
    )


def _rows(conn):
    return [
        tuple(row) for row in conn.execute(
            "SELECT id, browser, source_path, partition_index FROM favicons ORDER BY id"
        )
    ]


def test_evidence_db_opened_by_manager_has_the_current_key(evidence_db) -> None:
    indexes = _indexes(evidence_db)
    assert CURRENT_INDEX in indexes
    assert NEW_INDEX not in indexes
    assert OLD_INDEX not in indexes
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and 10 in versions


def test_schema_validator_baseline_has_the_current_key() -> None:
    conn = _baseline_connection()
    assert CURRENT_INDEX in _indexes(conn)
    assert NEW_INDEX not in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    conn.close()


def test_upgrade_replaces_index_and_keeps_rows(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0010(conn, tmp_path)
    assert OLD_INDEX in _indexes(conn)
    assert NEW_INDEX not in _indexes(conn)
    first = _insert(conn, 1, run_id="r0")
    _insert(conn, None, source_path=EDGE_DB, browser="edge", run_id="r0")
    conn.commit()

    _migrate_up_to(conn, tmp_path, 10)

    assert NEW_INDEX in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    assert _rows(conn) == [(first, "chrome", CHROME_DB, 1), (first + 1, "edge", EDGE_DB, None)]
    conn.close()


def test_same_icon_of_the_same_path_on_two_partitions_keeps_both_rows(evidence_db) -> None:
    first = _insert(evidence_db, 1)
    second = _insert(evidence_db, 2)
    evidence_db.commit()

    assert first != second
    assert _rows(evidence_db) == [(first, "chrome", CHROME_DB, 1), (second, "chrome", CHROME_DB, 2)]


def test_same_icon_of_two_users_keeps_both_rows(evidence_db) -> None:
    first = _insert(evidence_db, 1)
    second = _insert(evidence_db, 1, source_path=OTHER_USER_DB)
    evidence_db.commit()

    assert first != second
    assert _rows(evidence_db) == [(first, "chrome", CHROME_DB, 1), (second, "chrome", OTHER_USER_DB, 1)]


def test_same_icon_in_one_database_is_stored_once(evidence_db) -> None:
    """As before 0010, an icon is stored once per database (and, since 0013, per run);
    the existing row's id is returned."""
    for partition_index in (1, None):
        first = _insert(evidence_db, partition_index)
        assert _insert(evidence_db, partition_index) == first
    evidence_db.commit()

    assert [row[3] for row in _rows(evidence_db)] == [1, None]


def test_returned_id_is_the_row_of_the_own_browser(evidence_db) -> None:
    """Before #112 the lookup ignored the browser and could return another browser's row."""
    chrome = _insert(evidence_db, 1)
    edge = _insert(evidence_db, 1, source_path=EDGE_DB, browser="edge")
    evidence_db.commit()

    assert chrome != edge
    assert evidence_db.execute("SELECT browser FROM favicons WHERE id = ?", (edge,)).fetchone()[0] == "edge"


def test_icon_without_hash_is_not_deduplicated(evidence_db) -> None:
    first = _insert(evidence_db, 1, sha256=None)
    second = _insert(evidence_db, 1, sha256=None)
    evidence_db.commit()

    assert first != second
    assert len(_rows(evidence_db)) == 2
