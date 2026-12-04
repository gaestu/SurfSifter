"""Opening a new database from several threads at once (issue #106).

When an evidence is added, its database does not exist yet, and several
loaders open it at the same time, each through its own ``DatabaseManager``.
Creating and migrating it must happen once: every thread gets a working
connection, every migration is applied once, and the column upgrades do not
fail with "duplicate column name".
"""
from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from typing import List

import pytest

import core.database.connection as connection_module
import core.database.manager as manager_module
from core.database import DatabaseManager
from core.database.manager import CASE_MIGRATIONS_DIR, EVIDENCE_MIGRATIONS_DIR

THREADS = 8
EVIDENCE_ID = 1
LABEL = "New Image"


@pytest.fixture
def case_db(tmp_path: Path) -> Path:
    """A case folder with its case database (evidence databases are created later)."""
    case_folder = tmp_path / "case"
    case_folder.mkdir()
    db_path = case_folder / "CASE_surfsifter.sqlite"
    with DatabaseManager(case_folder, case_db_path=db_path) as manager:
        manager.get_case_conn()
    return db_path


def _migration_versions(migrations_dir: Path) -> List[int]:
    return sorted(int(p.name.split("_", 1)[0]) for p in migrations_dir.glob("*.sql"))


def _open_from_threads(managers: List[DatabaseManager], open_conn) -> List[object]:
    """Open from one thread per manager, all released at once; return results or errors."""
    barrier = threading.Barrier(len(managers))
    results: List[object] = [None] * len(managers)

    def worker(index: int) -> None:
        manager = managers[index]
        try:
            barrier.wait()
            conn = open_conn(manager)
            conn.execute("SELECT COUNT(*) FROM file_list").fetchone()
            results[index] = "ok"
        except BaseException as exc:  # noqa: BLE001 - reported by the test
            results[index] = exc
        finally:
            manager.close_thread_connections()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(len(managers))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    return results


@pytest.fixture
def slow_migrate(monkeypatch):
    """Slow ``migrate`` down and record how many threads run it at once per database."""
    original = manager_module.migrate
    lock = threading.Lock()
    state = {"active": 0, "max_active": 0, "calls": 0}

    def tracking_migrate(conn, *args, **kwargs):
        with lock:
            state["active"] += 1
            state["calls"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
        try:
            time.sleep(0.05)
            return original(conn, *args, **kwargs)
        finally:
            with lock:
                state["active"] -= 1

    monkeypatch.setattr(manager_module, "migrate", tracking_migrate)
    return state


@pytest.mark.parametrize("shared_manager", [False, True], ids=["own-managers", "shared-manager"])
def test_new_evidence_database_is_created_once(case_db: Path, slow_migrate, shared_manager: bool):
    case_folder = case_db.parent
    if shared_manager:
        managers = [DatabaseManager(case_folder, case_db_path=case_db)] * THREADS
    else:
        managers = [DatabaseManager(case_folder, case_db_path=case_db) for _ in range(THREADS)]
    db_path = managers[0].evidence_db_path(EVIDENCE_ID, LABEL, create_dirs=False)
    assert not db_path.exists()

    results = _open_from_threads(managers, lambda m: m.get_evidence_conn(EVIDENCE_ID, LABEL))

    assert results == ["ok"] * THREADS
    # Every thread opened its own connection, one after another
    assert slow_migrate["calls"] == THREADS
    assert slow_migrate["max_active"] == 1

    conn = sqlite3.connect(db_path)
    try:
        versions = [row[0] for row in conn.execute("SELECT version FROM schema_version ORDER BY version")]
        decrypt_columns = [
            row[1] for row in conn.execute("PRAGMA table_info(cookies)") if row[1] == "decrypt_status"
        ]
    finally:
        conn.close()
    assert versions == _migration_versions(EVIDENCE_MIGRATIONS_DIR)
    assert decrypt_columns == ["decrypt_status"]
    for manager in set(managers):
        manager.close_all()


def test_new_evidence_database_without_slowdown(case_db: Path):
    """The same without patching: no thread sees an error (the race of #106)."""
    case_folder = case_db.parent
    for attempt in range(3):
        label = f"{LABEL} {attempt}"
        managers = [DatabaseManager(case_folder, case_db_path=case_db) for _ in range(THREADS)]
        results = _open_from_threads(managers, lambda m, lb=label: m.get_evidence_conn(EVIDENCE_ID, lb))
        assert results == ["ok"] * THREADS
        db_path = managers[0].evidence_db_path(EVIDENCE_ID, label, create_dirs=False)
        conn = sqlite3.connect(db_path)
        try:
            versions = [row[0] for row in conn.execute("SELECT version FROM schema_version ORDER BY version")]
        finally:
            conn.close()
        assert versions == _migration_versions(EVIDENCE_MIGRATIONS_DIR)
        for manager in managers:
            manager.close_all()


def test_new_case_database_is_created_once(tmp_path: Path, monkeypatch):
    """The case database goes through the same lock (``init_db``)."""
    original = connection_module.migrate
    lock = threading.Lock()
    state = {"active": 0, "max_active": 0}

    def tracking_migrate(conn, *args, **kwargs):
        with lock:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
        try:
            time.sleep(0.05)
            return original(conn, *args, **kwargs)
        finally:
            with lock:
                state["active"] -= 1

    monkeypatch.setattr(connection_module, "migrate", tracking_migrate)
    case_folder = tmp_path / "case"
    case_folder.mkdir()
    db_path = case_folder / "NEW_surfsifter.sqlite"
    managers = [DatabaseManager(case_folder, case_db_path=db_path) for _ in range(4)]

    barrier = threading.Barrier(len(managers))
    errors: List[BaseException] = []

    def worker(manager: DatabaseManager) -> None:
        try:
            barrier.wait()
            manager.get_case_conn().execute("SELECT COUNT(*) FROM evidences").fetchone()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            manager.close_thread_connections()

    threads = [threading.Thread(target=worker, args=(m,)) for m in managers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)

    assert errors == []
    assert state["max_active"] == 1
    conn = sqlite3.connect(db_path)
    try:
        versions = [row[0] for row in conn.execute("SELECT version FROM schema_version ORDER BY version")]
    finally:
        conn.close()
    assert versions == _migration_versions(CASE_MIGRATIONS_DIR)


def test_different_databases_do_not_wait_for_each_other(case_db: Path, monkeypatch):
    """The lock is per database file: another evidence opens while one is migrating."""
    case_folder = case_db.parent
    entered = threading.Event()
    release = threading.Event()
    original = manager_module.migrate

    def blocking_migrate(conn, *args, **kwargs):
        if threading.current_thread().name == "blocked":
            entered.set()
            assert release.wait(30)
        return original(conn, *args, **kwargs)

    monkeypatch.setattr(manager_module, "migrate", blocking_migrate)
    blocked_manager = DatabaseManager(case_folder, case_db_path=case_db)
    blocked = threading.Thread(
        target=lambda: blocked_manager.get_evidence_conn(1, "First Image"), name="blocked"
    )
    blocked.start()
    try:
        assert entered.wait(30)
        with DatabaseManager(case_folder, case_db_path=case_db) as other:
            other.get_evidence_conn(2, "Second Image").execute("SELECT 1")
    finally:
        release.set()
        blocked.join(30)
        blocked_manager.close_all()


def test_failed_setup_closes_the_connection_and_releases_the_lock(case_db: Path, monkeypatch):
    case_folder = case_db.parent
    opened: List[sqlite3.Connection] = []
    original = manager_module.migrate

    def failing_migrate(conn, *args, **kwargs):
        opened.append(conn)
        raise RuntimeError("simulated migration failure")

    monkeypatch.setattr(manager_module, "migrate", failing_migrate)
    with DatabaseManager(case_folder, case_db_path=case_db) as manager:
        with pytest.raises(RuntimeError, match="simulated migration failure"):
            manager.get_evidence_conn(EVIDENCE_ID, LABEL)
        assert len(opened) == 1
        with pytest.raises(sqlite3.ProgrammingError):
            opened[0].execute("SELECT 1")
        assert manager._conn_cache == {}

        # The lock was released: the next opening works
        monkeypatch.setattr(manager_module, "migrate", original)
        manager.get_evidence_conn(EVIDENCE_ID, LABEL).execute("SELECT COUNT(*) FROM file_list")


def test_failed_case_database_setup_closes_the_connection(tmp_path: Path, monkeypatch):
    opened: List[sqlite3.Connection] = []

    def failing_migrate(conn, *args, **kwargs):
        opened.append(conn)
        raise RuntimeError("simulated migration failure")

    monkeypatch.setattr(connection_module, "migrate", failing_migrate)
    case_folder = tmp_path / "case"
    with pytest.raises(RuntimeError, match="simulated migration failure"):
        connection_module.init_db(case_folder, case_folder / "X_surfsifter.sqlite")
    assert len(opened) == 1
    with pytest.raises(sqlite3.ProgrammingError):
        opened[0].execute("SELECT 1")
