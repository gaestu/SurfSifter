"""Evidence migrations 0024 and 0025: Firefox profiles, installations, containers (issues #6 and #4)."""
import shutil
import sqlite3
from pathlib import Path

import pytest

from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers.firefox_profiles import (
    add_container_texts,
    container_name,
    get_firefox_containers,
    insert_firefox_containers,
)
from core.database.manager import _ensure_user_context_id_columns
from core.database.schema.validator import _apply_ensure_column_functions, _baseline_connection

NEW_TABLES = {"firefox_profiles", "firefox_installs", "firefox_containers"}
TABLES_WITH_CONTAINER = ("session_tabs", "closed_tabs", "local_storage", "indexeddb_databases")


def _number(name: str) -> int:
    [path] = EVIDENCE_MIGRATIONS_DIR.glob(f"*_{name}.sql")
    return int(path.name.split("_", 1)[0])


def _columns(conn: sqlite3.Connection, table: str) -> dict[str, str]:
    return {row[1]: row[2] for row in conn.execute(f"PRAGMA table_info({table})")}


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def test_evidence_db_opened_by_manager(evidence_db) -> None:
    versions = {row[0] for row in evidence_db.execute("SELECT version FROM schema_version")}
    assert {_number("firefox_profiles"), _number("user_context_id")} <= versions
    assert NEW_TABLES <= _tables(evidence_db)
    for table in TABLES_WITH_CONTAINER:
        assert _columns(evidence_db, table)["user_context_id"] == "INTEGER"


def test_upgrade_keeps_the_rows_and_leaves_the_container_open(tmp_path: Path) -> None:
    previous = tmp_path / "previous_migrations"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < _number("firefox_profiles"):
            shutil.copy(path, previous / path.name)
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    migrate(conn, migrations_dir=previous)
    assert not NEW_TABLES & _tables(conn)
    assert not any("user_context_id" in _columns(conn, table) for table in TABLES_WITH_CONTAINER)
    with conn:
        conn.execute(
            "INSERT INTO closed_tabs (evidence_id, browser, url, run_id, source_path) "
            "VALUES (1, 'firefox', 'https://a.example/', 'r', '/x')"
        )

    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_user_context_id_columns(conn)
    _ensure_user_context_id_columns(conn)  # idempotent

    assert NEW_TABLES <= _tables(conn)
    assert conn.execute("SELECT url, user_context_id FROM closed_tabs").fetchall() == [("https://a.example/", None)]
    conn.close()


def test_the_validator_baseline_has_the_columns() -> None:
    conn = _baseline_connection()
    try:
        _apply_ensure_column_functions(conn)
        for table in TABLES_WITH_CONTAINER:
            assert "user_context_id" in _columns(conn, table)
    finally:
        conn.close()


def test_helper_without_the_tables_does_nothing() -> None:
    conn = sqlite3.connect(":memory:")
    _ensure_user_context_id_columns(conn)
    assert _tables(conn) == set()
    conn.close()


@pytest.mark.parametrize("name, l10n_id, version, number, shown", [
    ("Case work", "user-context-work", 5, 2, "Case work"),
    (None, "userContextBanking.label", 4, 3, "Banking"),
    (None, "user-context-shopping2", 7, 4, "Shopping"),
    (None, "user-context-new", 7, 5, None),
    (None, None, 9, 1, "Personal"),
    (None, None, 9, 5, None),
    # Before version 8 the number alone does not tell which one it is
    (None, None, 5, 1, None),
    ("", None, None, 1, None),
])
def test_name_of_a_container(name, l10n_id, version, number, shown) -> None:
    assert container_name({
        "name": name, "l10n_id": l10n_id, "file_version": version, "user_context_id": number,
    }) == shown


def test_container_texts_come_from_the_own_profile(evidence_db) -> None:
    """The same number is another container in another profile, and the same
    profile folder is another profile on another partition."""
    def container(partition, folder, number, name):
        return {"run_id": "r", "browser": "firefox", "user_context_id": number, "name": name,
                "source_path": f"{folder}/containers.json", "partition_index": partition}

    insert_firefox_containers(evidence_db, 1, [
        container(1, "/p/a.default", 6, "Anna"),
        container(1, "/p/b.default", 6, "Bert"),
        container(2, "/p/a.default", 6, "Other disk"),
        # A profile in a folder that holds other profiles
        container(1, "/p", 6, "Outer"),
    ])
    assert len(get_firefox_containers(evidence_db, 1)) == 4

    def row(number, path, partition):
        return {"user_context_id": number, "source_path": path, "partition_index": partition}

    rows = [
        row(6, "/p/a.default/cookies.sqlite", 1),
        # Without a slash in front, and in a folder of the profile
        row(6, "p/b.default/storage/default/https+++x^userContextId=6/ls/data.sqlite", 1),
        row(6, "/p/a.default/cookies.sqlite", 2),
        row(6, "/p/a.default2/cookies.sqlite", 1),
        row(7, "/p/a.default/cookies.sqlite", 1),
        row(6, "/p/cookies.sqlite", 1),
        row(6, "/p/sessionstore-backups/recovery.jsonlz4", 1),
        row(0, "/p/a.default/cookies.sqlite", 1),
        row(None, None, None),
        {},
    ]
    add_container_texts(evidence_db, 1, rows)
    assert [item["container"] for item in rows] == [
        "Anna (6)", "Bert (6)", "Other disk (6)", "Container 6", "Container 7", "Outer (6)", "Outer (6)", "", "", "",
    ]
