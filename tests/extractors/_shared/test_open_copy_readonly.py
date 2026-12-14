"""``open_copy_readonly``: the copy of an evidence database is read without a change (#151).

A hot rollback journal beside the copy is rolled back in a temporary copy;
the copy in the case folder and its ``-journal`` stay as they were.
"""
from __future__ import annotations

import gc
import hashlib
import sqlite3
import struct
import tempfile
from pathlib import Path
from unittest.mock import Mock

import pytest

from extractors._shared import sqlite_helpers
from extractors._shared.sqlite_helpers import (
    RolledBackCopyConnection,
    SQLiteReadError,
    open_copy_readonly,
    safe_sqlite_connect,
)
from tests.extractors.test_sqlite_wal_all_extractors import hot_journal_database, wal_only_database


@pytest.fixture
def temp_root(tmp_path, monkeypatch) -> Path:
    """The folder ``tempfile.mkdtemp`` creates its folders in."""
    root = tmp_path / "temp"
    root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(root))
    return root


@pytest.fixture
def warnings(monkeypatch) -> list:
    logged: list = []
    monkeypatch.setattr(
        sqlite_helpers.LOGGER, "warning", lambda msg, *args, **kw: logged.append(msg % args)
    )
    return logged


def complete_database(path: Path, rows: int = 3) -> Path:
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE visits (id INTEGER PRIMARY KEY, url TEXT)")
    conn.executemany("INSERT INTO visits (url) VALUES (?)", [(f"https://{n}.example/",) for n in range(rows)])
    conn.commit()
    conn.close()
    return path


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def rows(conn) -> int:
    return conn.execute("SELECT count(*) FROM visits").fetchone()[0]


def test_plain_database(tmp_path, temp_root, warnings):
    db = complete_database(tmp_path / "History")
    before = sha256(db)

    conn = open_copy_readonly(db)
    try:
        assert type(conn) is sqlite3.Connection
        assert rows(conn) == 3
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("DELETE FROM visits")
    finally:
        conn.close()

    assert sha256(db) == before
    assert list(temp_root.iterdir()) == []
    assert warnings == []


def test_wal_database_reads_the_rows_of_the_log(tmp_path, temp_root, warnings):
    source = complete_database(tmp_path / "source")
    db = tmp_path / "case" / "History"
    db.parent.mkdir()
    wal_only_database(source, db)
    before = (sha256(db), sha256(Path(f"{db}-wal")))

    conn = open_copy_readonly(db)
    try:
        assert rows(conn) == 3
    finally:
        conn.close()

    assert (sha256(db), sha256(Path(f"{db}-wal"))) == before
    assert list(temp_root.iterdir()) == []
    assert warnings == []


def test_hot_journal_is_rolled_back_in_a_temporary_copy(tmp_path, temp_root, warnings):
    source = complete_database(tmp_path / "source")
    db = tmp_path / "case" / "History"
    db.parent.mkdir()
    hot_journal_database(source, db)
    journal = Path(f"{db}-journal")
    before = (sha256(db), sha256(journal))
    callbacks = Mock()

    conn = open_copy_readonly(db, callbacks=callbacks)
    try:
        assert isinstance(conn, RolledBackCopyConnection)
        # The last committed state: the unfinished transaction is gone
        assert rows(conn) == 3
        assert conn.execute(
            "SELECT count(*) FROM sqlite_master WHERE name = 'unfinished_transaction'"
        ).fetchone()[0] == 0
        assert len(list(temp_root.iterdir())) == 1
    finally:
        conn.close()

    assert (sha256(db), sha256(journal)) == before
    assert list(temp_root.iterdir()) == []
    assert len(warnings) == 1
    assert str(db) in warnings[0] and "the copy in the case folder is unchanged" in warnings[0]
    assert "Traceback" not in warnings[0]
    callbacks.on_log.assert_called_once()
    assert callbacks.on_log.call_args.args[1] == "warning"


def test_connection_that_is_not_closed_leaves_no_folder(tmp_path, temp_root, warnings):
    source = complete_database(tmp_path / "source")
    db = tmp_path / "case" / "History"
    db.parent.mkdir()
    hot_journal_database(source, db)

    conn = open_copy_readonly(db)
    assert rows(conn) == 3
    del conn
    # A connection is freed by the garbage collector (it holds a cycle)
    gc.collect()

    assert list(temp_root.iterdir()) == []


def test_safe_sqlite_connect_reads_a_hot_journal_database(tmp_path, temp_root, warnings):
    source = complete_database(tmp_path / "source")
    db = tmp_path / "case" / "History"
    db.parent.mkdir()
    hot_journal_database(source, db)
    before = sha256(db)

    with safe_sqlite_connect(db) as conn:
        assert rows(conn) == 3

    assert sha256(db) == before
    assert list(temp_root.iterdir()) == []
    assert len(warnings) == 1


def test_damaged_file_raises_as_before_and_leaves_no_folder(tmp_path, temp_root, warnings):
    db = tmp_path / "History"
    db.write_bytes(b"not a database" * 400)

    conn = open_copy_readonly(db)
    try:
        # The error comes at the first statement of the caller, as before
        with pytest.raises(sqlite3.DatabaseError, match="file is not a database"):
            conn.execute("SELECT count(*) FROM visits")
    finally:
        conn.close()

    assert list(temp_root.iterdir()) == []
    assert warnings == []


def test_damaged_database_with_a_journal_raises_and_leaves_no_folder(tmp_path, temp_root, warnings, monkeypatch):
    """The open of the temporary copy fails: the error is raised and the folder removed."""
    source = complete_database(tmp_path / "source")
    db = tmp_path / "case" / "History"
    db.parent.mkdir()
    hot_journal_database(source, db)

    def failing_copy(src, dst, *args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(sqlite_helpers.shutil, "copyfile", failing_copy)

    with pytest.raises(OSError, match="disk full"):
        open_copy_readonly(db)

    assert list(temp_root.iterdir()) == []
    assert warnings == []


def test_missing_file_raises_at_connect(tmp_path, temp_root):
    with pytest.raises(sqlite3.OperationalError):
        open_copy_readonly(tmp_path / "missing")

    assert list(temp_root.iterdir()) == []


def test_safe_sqlite_connect_wraps_errors_as_before(tmp_path):
    db = tmp_path / "History"
    db.write_bytes(b"not a database" * 400)

    with pytest.raises(SQLiteReadError):
        with safe_sqlite_connect(db) as conn:
            conn.execute("SELECT 1 FROM visits")


# ------------------------------------------------- a record that names another file
JOURNAL_MAGIC = bytes((0xD9, 0xD5, 0x05, 0xF9, 0x20, 0xA1, 0x63, 0xD7))


def append_record_naming(journal: Path, other: Path) -> None:
    """Append the record that names another journal file, as SQLite writes it
    for a transaction over several databases (pager.c, writeSuperJournal)."""
    data = bytearray(journal.read_bytes())
    sector = struct.unpack(">I", data[20:24])[0]
    page_size = struct.unpack(">I", data[24:28])[0]
    data += bytes((-len(data)) % sector)
    name = str(other).encode()
    page_number = 0x40000000 // page_size + 1
    data += struct.pack(">I", page_number) + name
    data += struct.pack(">I", len(name)) + struct.pack(">I", sum(name) & 0xFFFFFFFF) + JOURNAL_MAGIC
    journal.write_bytes(bytes(data))


def test_record_naming_another_file_is_left_out_of_the_temporary_copy(tmp_path, temp_root, warnings):
    other = tmp_path / "elsewhere" / "document.txt"
    other.parent.mkdir()
    other.write_text("a file of the workstation\n")
    other_state = (other.read_bytes(), other.stat().st_mtime_ns)
    source = complete_database(tmp_path / "source")
    db = tmp_path / "case" / "History"
    db.parent.mkdir()
    hot_journal_database(source, db)
    journal = Path(f"{db}-journal")
    append_record_naming(journal, other)
    before = (sha256(db), sha256(journal))

    conn = open_copy_readonly(db)
    try:
        assert rows(conn) == 3
    finally:
        conn.close()

    assert (other.read_bytes(), other.stat().st_mtime_ns) == other_state
    assert (sha256(db), sha256(journal)) == before
    assert list(temp_root.iterdir()) == []
    assert len(warnings) == 1
    assert "the journal named another file, and that record was left out of the temporary copy" in warnings[0]


@pytest.mark.parametrize(
    "content, changed, named",
    [
        pytest.param(b"", False, False, id="empty"),
        pytest.param(b"\x01" * 4 + JOURNAL_MAGIC, False, False, id="shorter-than-16-bytes"),
        pytest.param(b"x" * 40 + bytes(8) + JOURNAL_MAGIC, True, False, id="length-0"),
        pytest.param(b"x" * 40 + struct.pack(">I", 10**6) + bytes(4) + JOURNAL_MAGIC, True, False,
                     id="length-larger-than-the-file"),
        pytest.param(b"x" * 40 + struct.pack(">I", 8) + bytes(4) + JOURNAL_MAGIC, True, True, id="name"),
        pytest.param(b"x" * 64, False, False, id="no-magic"),
    ],
)
def test_record_check_of_odd_journals(tmp_path, content, changed, named):
    journal = tmp_path / "History-journal"
    journal.write_bytes(content)

    assert sqlite_helpers._leave_out_super_journal_record(journal) is named

    after = journal.read_bytes()
    assert len(after) == len(content)
    if changed:
        assert after == content[:-8] + bytes(8)
    else:
        assert after == content


# ------------------------------------------------------------- names in the path
@pytest.mark.parametrize("folder", ["case #1 100%?", "with space", "fäll_ü 名前", "a%20b"])
def test_path_with_characters_of_a_uri_opens_that_file(tmp_path, folder, temp_root):
    (tmp_path / folder).mkdir()
    db = complete_database(tmp_path / folder / "History")

    conn = open_copy_readonly(db)
    try:
        assert rows(conn) == 3
    finally:
        conn.close()


def test_relative_path(tmp_path, monkeypatch, temp_root):
    complete_database(tmp_path / "History")
    monkeypatch.chdir(tmp_path)

    conn = open_copy_readonly("History")
    try:
        assert rows(conn) == 3
    finally:
        conn.close()
