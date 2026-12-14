"""
Connections of a removed evidence (issue #175).

- A refused evidence id raises ``EvidenceRemovedError`` and makes no folder
  and no file.
- ``close_evidence_connections`` closes the cached connections of one
  evidence database in every ``DatabaseManager`` of the case, of all threads,
  and leaves the other connections alone.
- A cached connection whose file was deleted or replaced is not handed out.
"""
import os
import shutil
import sqlite3
import threading
from pathlib import Path

import pytest

from core.audit_logging import EvidenceRemovedError
from core.database import DatabaseManager
from core.database.manager import clear_refused_evidences


def _manager(case_folder: Path) -> DatabaseManager:
    return DatabaseManager(case_folder, case_db_path=case_folder / "case_surfsifter.sqlite")


def _open_files_below(folder: Path) -> list:
    """The files below ``folder`` that this process has open (Linux)."""
    folder = folder.resolve()
    paths = []
    for entry in Path("/proc/self/fd").iterdir():
        try:
            target = Path(os.readlink(entry))
        except OSError:
            continue
        if target == folder or folder in target.parents:
            paths.append(target)
    return paths


@pytest.fixture
def case_folder(tmp_path):
    folder = tmp_path / "case"
    folder.mkdir()
    yield folder
    clear_refused_evidences(folder / "case_surfsifter.sqlite")


def test_a_refused_id_raises_and_makes_no_folder_and_no_file(case_folder):
    manager = _manager(case_folder)
    conn = manager.get_evidence_conn(1, "suspect")
    conn.execute("CREATE TABLE marker (x)")
    conn.commit()
    manager.refuse_evidence(1)
    manager.close_evidence_connections(1, "suspect")
    shutil.rmtree(case_folder / "evidences" / "suspect")

    with pytest.raises(EvidenceRemovedError):
        manager.get_evidence_conn(1, "suspect")
    with pytest.raises(EvidenceRemovedError):
        manager.evidence_db_path(1, "suspect")
    # A manager made later (a worker that is still ending) refuses it too
    late = _manager(case_folder)
    with pytest.raises(EvidenceRemovedError):
        late.get_evidence_conn(1, "suspect")

    assert not (case_folder / "evidences" / "suspect").exists()
    # The path without making the folder is still given
    assert manager.evidence_db_path(1, "suspect", create_dirs=False).name == "evidence_suspect.sqlite"
    # Another evidence of the same name (a new id) is not refused
    new_conn = manager.get_evidence_conn(2, "suspect")
    assert new_conn.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE name = 'marker'"
    ).fetchone()[0] == 0
    manager.close_all()
    late.close_all()


def test_admit_and_clear_take_the_refusal_back(case_folder):
    manager = _manager(case_folder)
    manager.refuse_evidence(1)
    manager.refuse_evidence(2)
    assert manager.is_evidence_refused(1) and manager.is_evidence_refused(2)

    manager.admit_evidence(1)
    assert not manager.is_evidence_refused(1)
    manager.get_evidence_conn(1, "first")

    clear_refused_evidences(case_folder / "case_surfsifter.sqlite")
    assert not manager.is_evidence_refused(2)
    manager.close_all()


def test_the_refusal_belongs_to_one_case(case_folder, tmp_path):
    other_folder = tmp_path / "other"
    other_folder.mkdir()
    manager = _manager(case_folder)
    other = _manager(other_folder)
    manager.refuse_evidence(1)
    try:
        assert other.get_evidence_conn(1, "suspect") is not None
    finally:
        other.close_all()
        clear_refused_evidences(other_folder / "case_surfsifter.sqlite")


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="needs /proc/self/fd")
def test_connections_of_all_managers_and_threads_are_closed(case_folder):
    main = _manager(case_folder)
    loader = _manager(case_folder)  # a loader's own manager
    main.get_evidence_conn(1, "suspect")
    kept_conn = main.get_evidence_conn(2, "kept")
    loader.get_evidence_conn(1, "suspect")

    # An idle worker thread that holds a cached connection of the evidence
    holding = threading.Event()
    release = threading.Event()
    worker_conns = {}

    def worker():
        worker_conns["conn"] = main.get_evidence_conn(1, "suspect")
        holding.set()
        release.wait(10)
        try:
            worker_conns["conn"].execute("SELECT 1")
            worker_conns["after"] = "usable"
        except sqlite3.ProgrammingError:
            worker_conns["after"] = "closed"

    thread = threading.Thread(target=worker)
    thread.start()
    assert holding.wait(10)

    folder = case_folder / "evidences" / "suspect"
    assert _open_files_below(folder)

    closed = main.close_evidence_connections(1, "suspect")
    release.set()
    thread.join(10)

    assert closed == 3
    assert _open_files_below(folder) == []
    assert worker_conns["after"] == "closed"
    # The other evidence keeps its connection
    assert main.get_evidence_conn(2, "kept") is kept_conn
    kept_conn.execute("SELECT 1")
    main.close_all()
    loader.close_all()


def test_a_name_without_a_folder_name_has_no_connections(case_folder):
    manager = _manager(case_folder)
    assert manager.close_evidence_connections(1, "___") == 0
    manager.close_all()


def test_a_connection_whose_file_was_deleted_is_not_reused(case_folder):
    manager = _manager(case_folder)
    conn = manager.get_evidence_conn(1, "suspect")
    conn.execute("CREATE TABLE marker (x)")
    conn.commit()
    db_path = manager.evidence_db_path(1, "suspect", create_dirs=False)
    for suffix in ("", "-wal", "-shm"):
        Path(f"{db_path}{suffix}").unlink(missing_ok=True)

    again = manager.get_evidence_conn(1, "suspect")
    again.execute("CREATE TABLE written (x)")
    again.commit()

    assert again is not conn
    assert db_path.exists()
    with sqlite3.connect(db_path) as check:
        names = {row[0] for row in check.execute("SELECT name FROM sqlite_master")}
    assert "written" in names and "marker" not in names
    manager.close_all()


def test_a_connection_whose_file_was_replaced_is_not_reused(case_folder, tmp_path):
    manager = _manager(case_folder)
    conn = manager.get_evidence_conn(1, "suspect")
    conn.execute("CREATE TABLE old_marker (x)")
    conn.commit()
    db_path = manager.evidence_db_path(1, "suspect", create_dirs=False)

    # Another database of the same schema, moved over the file from outside
    other_folder = tmp_path / "other"
    other_folder.mkdir()
    other = _manager(other_folder)
    other_conn = other.get_evidence_conn(1, "suspect")
    other_conn.execute("CREATE TABLE new_marker (x)")
    other_conn.commit()
    other.close_all()
    clear_refused_evidences(other_folder / "case_surfsifter.sqlite")
    other_path = other.evidence_db_path(1, "suspect", create_dirs=False)
    for suffix in ("-wal", "-shm"):
        Path(f"{db_path}{suffix}").unlink(missing_ok=True)
    os.replace(other_path, db_path)

    again = manager.get_evidence_conn(1, "suspect")
    names = {row[0] for row in again.execute("SELECT name FROM sqlite_master")}

    assert again is not conn
    assert "new_marker" in names and "old_marker" not in names
    manager.close_all()


def test_an_unchanged_file_keeps_its_connection(case_folder):
    manager = _manager(case_folder)
    conn = manager.get_evidence_conn(1, "suspect")
    conn.execute("CREATE TABLE marker (x)")
    conn.commit()
    assert manager.get_evidence_conn(1, "suspect") is conn
    assert manager.get_case_conn() is manager.get_case_conn()
    manager.close_all()
