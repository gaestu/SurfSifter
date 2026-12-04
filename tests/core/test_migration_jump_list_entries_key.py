"""Evidence migration 0009: partition in the jump_list_entries key (issue #110)."""
import shutil
import sqlite3
from pathlib import Path

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers.jump_lists import insert_jump_list_entries
from core.database.schema.validator import _baseline_connection

NEW_INDEX = "idx_jump_list_entries_unique_key"
OLD_INDEX = "idx_jump_list_entries_unique"
JUMPLIST = "/Users/alice/AppData/Roaming/Microsoft/Windows/Recent/AutomaticDestinations/5f7b5f1e01b83767.automaticDestinations-ms"


def _indexes(conn: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='jump_list_entries'"
        )
    }


def _migrate_before_0009(conn: sqlite3.Connection, tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < 9:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


def _record(partition_index, entry_id="1", run_id="r1", target="C:\\a.txt"):
    return {
        "appid": "5f7b5f1e01b83767",
        "jumplist_path": JUMPLIST,
        "entry_id": entry_id,
        "target_path": target,
        "run_id": run_id,
        "source_path": JUMPLIST,
        "partition_index": partition_index,
    }


def _rows(conn):
    return [
        tuple(row) for row in conn.execute(
            "SELECT partition_index, entry_id, run_id, target_path FROM jump_list_entries "
            "ORDER BY COALESCE(partition_index, -1), entry_id"
        )
    ]


def test_evidence_db_opened_by_manager_has_the_new_key(evidence_db) -> None:
    indexes = _indexes(evidence_db)
    assert NEW_INDEX in indexes
    assert OLD_INDEX not in indexes
    versions = [row[0] for row in evidence_db.execute("SELECT version FROM schema_version ORDER BY version")]
    assert versions == list(range(1, len(versions) + 1)) and 9 in versions


def test_schema_validator_baseline_has_the_new_key() -> None:
    conn = _baseline_connection()
    assert NEW_INDEX in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    conn.close()


def test_upgrade_replaces_index_and_keeps_rows(tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before_0009(conn, tmp_path)
    assert OLD_INDEX in _indexes(conn)
    assert NEW_INDEX not in _indexes(conn)
    insert_jump_list_entries(conn, 1, [_record(1, run_id="r0"), _record(None, entry_id="2", run_id="r0")])
    conn.commit()

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    assert NEW_INDEX in _indexes(conn)
    assert OLD_INDEX not in _indexes(conn)
    assert _rows(conn) == [(None, "2", "r0", "C:\\a.txt"), (1, "1", "r0", "C:\\a.txt")]
    conn.close()


def test_same_entry_on_two_partitions_keeps_both_rows(evidence_db) -> None:
    written = insert_jump_list_entries(
        evidence_db, 1, [_record(1, target="C:\\p1.txt"), _record(2, target="C:\\p2.txt")],
    )
    evidence_db.commit()

    assert written == 2
    assert _rows(evidence_db) == [(1, "1", "r1", "C:\\p1.txt"), (2, "1", "r1", "C:\\p2.txt")]


def test_same_entry_on_the_same_partition_is_still_replaced(evidence_db) -> None:
    """As before 0009, a later row for the same Jump List entry replaces the earlier one."""
    insert_jump_list_entries(evidence_db, 1, [_record(1, run_id="r0"), _record(None, run_id="r0")])
    insert_jump_list_entries(
        evidence_db, 1, [_record(1, run_id="r1", target="C:\\new.txt"), _record(None, run_id="r1")],
    )
    evidence_db.commit()

    assert _rows(evidence_db) == [(None, "1", "r1", "C:\\a.txt"), (1, "1", "r1", "C:\\new.txt")]
