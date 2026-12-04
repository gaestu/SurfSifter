"""``write_transaction``: the writes of the block are committed together or not at all (issue #134)."""
from __future__ import annotations

import logging
import sqlite3

import pytest

from core.database.helpers import write_transaction


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "evidence.sqlite"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE item (value TEXT)")
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def conn(db_path):
    connection = sqlite3.connect(db_path)
    try:
        yield connection
    finally:
        connection.close()


def values(conn) -> list:
    return [row[0] for row in conn.execute("SELECT value FROM item ORDER BY rowid")]


class ConnectionProxy:
    """A connection with some methods replaced; everything else is the real one."""

    def __init__(self, conn: sqlite3.Connection, **replaced):
        self._conn = conn
        self._replaced = replaced

    def __getattr__(self, name):
        if name in self._replaced:
            return self._replaced[name]
        return getattr(self._conn, name)


def fail(message: str):
    def method(*args, **kwargs):
        raise sqlite3.OperationalError(message)
    return method


def test_writes_of_the_block_are_committed(conn, db_path):
    with write_transaction(conn) as same:
        assert same is conn
        assert conn.in_transaction
        conn.execute("INSERT INTO item VALUES ('a')")
        conn.execute("INSERT INTO item VALUES ('b')")

    assert not conn.in_transaction
    other = sqlite3.connect(db_path)
    assert values(other) == ["a", "b"]
    other.close()


@pytest.mark.parametrize("error", [sqlite3.IntegrityError("rejected"), KeyboardInterrupt()])
def test_error_rolls_back_every_write_of_the_block_and_is_raised(conn, error):
    conn.execute("INSERT INTO item VALUES ('kept')")
    conn.commit()

    with pytest.raises(type(error)):
        with write_transaction(conn):
            conn.execute("DELETE FROM item")
            conn.execute("INSERT INTO item VALUES ('new')")
            raise error

    assert not conn.in_transaction
    assert values(conn) == ["kept"]


def test_writes_left_open_before_the_block_are_committed_first(conn):
    """They are not part of the block and must not be rolled back with it."""
    conn.execute("INSERT INTO item VALUES ('before')")
    assert conn.in_transaction

    with pytest.raises(RuntimeError):
        with write_transaction(conn):
            conn.execute("INSERT INTO item VALUES ('in the block')")
            raise RuntimeError("block failed")

    assert values(conn) == ["before"]


def test_failed_commit_rolls_back_and_is_raised(conn):
    proxy = ConnectionProxy(conn, commit=fail("commit rejected"))

    with pytest.raises(sqlite3.OperationalError, match="commit rejected"):
        with write_transaction(proxy):
            conn.execute("INSERT INTO item VALUES ('a')")

    assert not conn.in_transaction
    assert values(conn) == []


def test_failed_rollback_raises_the_first_error_and_leaves_the_transaction_open(conn, caplog):
    """The caller sees the open transaction and must not commit through it."""
    proxy = ConnectionProxy(conn, rollback=fail("rollback failed"))

    with caplog.at_level(logging.ERROR):
        with pytest.raises(sqlite3.IntegrityError, match="insert rejected"):
            with write_transaction(proxy):
                conn.execute("INSERT INTO item VALUES ('a')")
                raise sqlite3.IntegrityError("insert rejected")

    assert proxy.in_transaction
    assert "Rollback of a write transaction failed" in caplog.text
    assert "rollback failed" in caplog.text
    conn.rollback()
    assert values(conn) == []


def test_begin_blocked_by_another_writer_raises_and_writes_nothing(conn, db_path):
    other = sqlite3.connect(db_path, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")
    conn.execute("PRAGMA busy_timeout = 50")
    try:
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            with write_transaction(conn):
                conn.execute("INSERT INTO item VALUES ('a')")
        assert not conn.in_transaction
    finally:
        other.rollback()
        other.close()

    assert values(conn) == []
