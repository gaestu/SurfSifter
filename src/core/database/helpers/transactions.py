"""
One write transaction over several helper calls.

Most helpers commit on their own. A caller that must write several tables
as one unit (delete the earlier rows of a run and write the new ones, #134)
calls them with ``commit=False`` inside ``write_transaction``.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Iterator

from core.logging import get_logger

__all__ = ["write_transaction"]

LOGGER = get_logger("core.database.helpers.transactions")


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

    Helpers called in the block must not commit (``commit=False``).

    Yields:
        The connection
    """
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
