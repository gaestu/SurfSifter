"""
Write transactions over several helper calls.

Most helpers commit on their own.

- ``write_transaction``: a caller that must write several tables as one unit
  (delete the earlier rows of a run and write the new ones, #134) calls the
  helpers with ``commit=False`` inside it.
- ``ingestion_transaction``: the one transaction of an ingestion (#155).
  Inside it the commits of the helpers and of the extractor are held, so the
  ingestion completes or the database stays as it was.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Any, Iterator

from core.logging import get_logger

from ..connection import HeldConnectionProxy

__all__ = ["write_transaction", "unit", "ingestion_transaction", "IngestionTransaction", "commits_held"]

LOGGER = get_logger("core.database.helpers.transactions")

# Savepoint of a unit on a connection that cannot hold one itself
_PLAIN_UNIT = "plain_connection_unit"


def commits_held(conn) -> bool:
    """Whether ``conn`` is inside an ingestion transaction."""
    return bool(getattr(conn, "commits_held", False) is True)


class _UnitConnection:
    """A plain connection inside a unit: commits wait for the end of the unit.

    Only what is called on this object is held; a connection of the
    application (``HoldingConnection``) holds the unit itself.
    """

    def __init__(self, conn) -> None:
        object.__setattr__(self, "_conn", conn)

    def commit(self) -> None:
        """Nothing: the unit is committed as a whole when it ends."""

    def rollback(self) -> None:
        """Go back to the start of the unit."""
        self._conn.execute(f"ROLLBACK TO {_PLAIN_UNIT}")

    def executescript(self, sql_script: str) -> Any:
        raise sqlite3.ProgrammingError("executescript() cannot be used inside a unit")

    # ``with conn:`` of a helper: commit at the end, roll back on an error
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> bool:
        if exc_type is not None:
            self.rollback()
        return False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def __setattr__(self, name: str, value: Any) -> None:
        # row_factory and the like belong to the connection
        setattr(self._conn, name, value)


@contextmanager
def unit(conn) -> Iterator[Any]:
    """
    Run the block as one unit: all of its writes are kept, or none.

    The insert helpers commit on their own, some after every batch. Inside
    the block their commits do nothing, and a ``rollback()`` goes back to
    the start of the block. When the block raises, everything it wrote is
    taken back and the error is raised again; otherwise its writes are
    committed (inside an ingestion transaction: kept until that commits).
    Writes made before the block are committed first: they are not part of
    it. Units nest. An ingestion transaction cannot start inside a unit (it
    is refused): a unit is a part of an ingestion, not the other way round.

    On a connection of the application the unit is a state of the
    connection (``begin_unit``), so it also holds for code that reaches the
    connection another way. A plain ``sqlite3.Connection`` is wrapped: the
    block must write through the connection it gets.

    If the writes cannot be taken back, that error is raised with the
    first one as its context: the caller must not go on.

    Yields:
        The connection to write through in the block
    """
    if hasattr(conn, "begin_unit"):
        conn.begin_unit()
        try:
            yield conn
        except BaseException:
            conn.end_unit(keep=False)
            raise
        conn.end_unit(keep=True)
        return

    conn.commit()
    conn.execute(f"SAVEPOINT {_PLAIN_UNIT}")
    try:
        yield _UnitConnection(conn)
    except BaseException:
        conn.execute(f"ROLLBACK TO {_PLAIN_UNIT}")
        conn.execute(f"RELEASE {_PLAIN_UNIT}")
        raise
    conn.execute(f"RELEASE {_PLAIN_UNIT}")
    conn.commit()


@contextmanager
def write_transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """
    Run the block in one ``BEGIN IMMEDIATE`` transaction.

    - Writes left open on the connection are committed first: they are not
      part of the block (this is what the next committing helper did).
    - ``BEGIN IMMEDIATE`` takes the write lock before the block runs, so a
      locked database fails before anything is changed.
    - The block's writes are committed when it ends without an error.
    - On any error, including a failed ``COMMIT``, everything is rolled back
      and the error is raised again. If the rollback itself fails, that is
      logged and the error of the block is still raised; the connection may
      then still have an open transaction (``conn.in_transaction``). The
      caller must not commit anything on that connection afterwards, since
      it would commit the half-written block.

    Inside an ingestion transaction (``ingestion_transaction``) or a unit
    (``unit``) the block is a unit of that transaction: an error takes back
    the block only, and the block's writes reach the file when the ingestion
    commits. A commit inside it does nothing there.

    Outside of them, helpers called in the block must not commit
    (``commit=False``): their commit would end the transaction.

    Yields:
        The connection
    """
    if commits_held(conn) or getattr(conn, "in_unit", False) is True:
        # A unit of the open transaction (the write lock is held already)
        with unit(conn):
            yield conn
        return

    if conn.in_transaction:
        conn.commit()
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.commit()
    except BaseException:
        try:
            conn.rollback()
        except Exception as rollback_error:
            LOGGER.error("Rollback of a write transaction failed: %s", rollback_error)
        raise


class IngestionTransaction:
    """
    The one transaction of an ingestion (#155).

    ``conn`` is the connection the ingestion writes through. For a
    connection of the application (``HoldingConnection``) it is the
    connection itself; a plain ``sqlite3.Connection`` is wrapped, and the
    ingestion must use ``conn`` of this object, not the connection it was
    made from.

    After ``begin()`` every commit and rollback on ``conn`` is held (see
    ``core.database.connection``). ``commit()`` writes everything,
    ``rollback()`` leaves the database as it was before ``begin()``.
    """

    def __init__(self, conn) -> None:
        if hasattr(conn, "begin_commit_hold"):
            self.conn = conn
        elif isinstance(conn, sqlite3.Connection):
            self.conn = HeldConnectionProxy(conn)
        else:
            # Not a database connection (a stand-in of a test): nothing to hold
            self.conn = conn
        self._holds = hasattr(self.conn, "begin_commit_hold")
        self.open = False

    def begin(self) -> None:
        if self._holds:
            self.conn.begin_commit_hold()
        self.open = True

    def commit(self) -> None:
        self.open = False
        if self._holds:
            self.conn.end_commit_hold(commit=True)

    def rollback(self) -> None:
        self.open = False
        if self._holds:
            self.conn.end_commit_hold(commit=False)


@contextmanager
def ingestion_transaction(conn) -> Iterator[IngestionTransaction]:
    """
    Run the block as the one transaction of an ingestion.

    The block gets the ``IngestionTransaction``; it writes through its
    ``conn``. When the block ends without an error and has not ended the
    transaction itself, it is committed. On any error it is rolled back and
    the error is raised again.
    """
    transaction = IngestionTransaction(conn)
    transaction.begin()
    try:
        yield transaction
    except BaseException:
        if transaction.open:
            try:
                transaction.rollback()
            except Exception as rollback_error:
                LOGGER.error("Rollback of an ingestion transaction failed: %s", rollback_error)
        raise
    if transaction.open:
        transaction.commit()
