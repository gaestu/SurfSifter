"""
Disk space of an ingestion (issue #181).

An ingestion is one transaction (#155). In WAL mode everything it writes
stays in the ``-wal`` file of the evidence database until the commit, so
the file grows to about the size of the rows the ingestion writes or
replaces. This module holds the two things the ingestion frame does about
it:

- ``check_space`` before the ingestion: compares the free space on the
  disk of the evidence database with an estimate of what the ingestion
  needs, so an ingestion that clearly cannot complete does not start;
- ``cut_back_wal`` after the transaction has ended, and once when the free
  space for an ingestion is too little: a truncating checkpoint gives the space
  of the ``-wal`` file back. SQLite reuses the file from its start but
  does not make it smaller on its own; without this it keeps its largest
  size until the last connection is closed.

A check that could not be made has a value of its own: it is never
reported as "enough space".
"""
from __future__ import annotations

import math
import os
import shutil
import sqlite3
from dataclasses import dataclass
from typing import Callable, Optional

from core.logging import get_logger

from .ingestion_rows import _quote

__all__ = [
    "BUSY",
    "CUT_BACK",
    "ENOUGH",
    "FAILED",
    "NO_FILE",
    "NO_WAL",
    "NOT_CHECKED",
    "TOO_LITTLE",
    "REPLACED_ROWS_FACTOR",
    "RESERVE_BYTES",
    "SpaceCheck",
    "WalCutBack",
    "AFTER_INGESTION",
    "BEFORE_REFUSAL",
    "check_space",
    "cut_back_wal",
    "database_file",
    "error_text",
    "format_size",
]

LOGGER = get_logger("core.database.helpers.ingestion_space")

# The estimate of what an ingestion needs on the disk of the evidence
# database, from the measurement of issue #181 (urls table, 1,000,000 and
# 10,000,000 rows, SQLite 3.45), against the size of the replaced rows as
# dbstat gives it (595,427,328 bytes for 1,000,000 rows of urls with its
# indexes): an ingestion made again let the -wal file grow to 1.01 times
# that size (1,000,000 rows) and to 1.03 times (10,000,000 rows; dbstat was
# not read there: this is against the database file, and the size from
# dbstat, never larger than the file, could only raise it), 1.31
# times with the URL search index built, and the database grew by up to 0.21
# times (with that index). The largest need, 1.31 + 0.21 = 1.52 times,
# gives 1.5.
REPLACED_ROWS_FACTOR = 1.5
# A fixed reserve on top. For a first ingestion (no rows replaced) it is all
# that is compared: nothing known before a first ingestion predicts what it
# writes. The size of its output does not: the url.txt of the measurement
# gave 3.9 times its bytes in the database, and the output of other
# extractors holds files (cache entries, pictures), not only rows.
RESERVE_BYTES = 256 * 1024 * 1024

# Outcomes of check_space
ENOUGH = "enough"
TOO_LITTLE = "too_little"
NOT_CHECKED = "not_checked"
NO_FILE = "no_file"

# Outcomes of cut_back_wal
CUT_BACK = "cut_back"
BUSY = "busy"
FAILED = "failed"
NO_WAL = "no_wal"

# When cut_back_wal ran, for the lines of the log
AFTER_INGESTION = "after the ingestion"
BEFORE_REFUSAL = "when the free space was too little for the ingestion"


def format_size(size_bytes: int) -> str:
    """A size as a short text with the exact number of bytes: ``1.50 GB (1,610,612,736 bytes)``."""
    value = float(size_bytes)
    unit = "B"
    for name in ("KB", "MB", "GB", "TB"):
        if value < 1024:
            break
        value /= 1024
        unit = name
    short = f"{size_bytes:,} B" if unit == "B" else f"{value:.2f} {unit}"
    return f"{short} ({size_bytes:,} bytes)"


def database_file(conn) -> Optional[str]:
    """The file of the main database of ``conn``; ``None`` for a database without one (in memory)."""
    for row in conn.execute("PRAGMA database_list").fetchall():
        if row[1] == "main":
            return row[2] or None
    return None


@dataclass
class SpaceCheck:
    """
    What the check before an ingestion found.

    Attributes:
        outcome: ``enough``, ``too_little``, ``not_checked`` (the path of
            the database or the free space on its disk could not be read)
            or ``no_file`` (the database has no file: nothing to compare)
        free: Free bytes on the disk of the evidence database (``None``
            when not read)
        needed: The estimate it was compared with (``None`` when not made)
        replaced_bytes: Bytes of the rows the ingestion replaces (``None``
            when not computed or not readable; 0 when it replaces none)
        note: Why it was not checked, or why the size of the replaced rows
            is not known ("" otherwise)
    """

    outcome: str
    free: Optional[int] = None
    needed: Optional[int] = None
    replaced_bytes: Optional[int] = None
    note: str = ""

    def refusal(self) -> str:
        """The reason an ingestion that needs more than is free does not start."""
        if self.replaced_bytes:
            made_of = (
                f"{REPLACED_ROWS_FACTOR:g} x {format_size(self.replaced_bytes)} for the earlier rows of "
                f"this extractor that the ingestion replaces, plus a reserve of {format_size(RESERVE_BYTES)}"
            )
        elif self.replaced_bytes == 0:
            made_of = f"a reserve of {format_size(RESERVE_BYTES)}; the ingestion replaces no earlier rows"
        else:
            made_of = f"a reserve of {format_size(RESERVE_BYTES)} only; {self.note}"
        return (
            "The ingestion did not start: not enough free space on the disk of the evidence database. "
            f"Needed (an estimate): {format_size(self.needed or 0)}, made of {made_of}. "
            f"Free: {format_size(self.free or 0)}"
        )


def _needed(replaced_bytes: int) -> int:
    return math.ceil(REPLACED_ROWS_FACTOR * replaced_bytes) + RESERVE_BYTES


def _replaced_bytes(conn, counts: dict) -> int:
    """Bytes of the rows that are replaced: per table, their share by number of rows of
    the pages of the table and of its indexes.

    Raises:
        sqlite3.Error: ``dbstat`` is not there or its query failed
    """
    total = 0.0
    for table, count in counts.items():
        rows = conn.execute(f"SELECT COUNT(*) FROM {_quote(table)}").fetchone()[0]
        if not rows:
            continue
        names = [table] + [
            row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?", (table,)
            ).fetchall()
        ]
        size = 0
        for name in names:
            # One b-tree per query: dbstat then reads only the pages of that tree
            row = conn.execute(
                "SELECT COALESCE(SUM(pgsize), 0) FROM dbstat WHERE name = ? AND aggregate = TRUE", (name,)
            ).fetchone()
            size += int(row[0])
        total += size * min(count, rows) / rows
    return math.ceil(total)


def check_space(conn, count_replaced: Optional[Callable[[], dict]]) -> SpaceCheck:
    """
    Compare the free space on the disk of the evidence database with what the ingestion needs.

    The estimate is ``REPLACED_ROWS_FACTOR`` x the bytes of the rows the
    ingestion replaces + ``RESERVE_BYTES``. When the free space is enough
    for the whole database to be replaced, the replaced rows are not
    looked at: they cannot be larger than the database, and ``dbstat``
    reads every page of the tables (0.57 s for 1,000,000 rows of ``urls``
    with its indexes in the measurement of #181).

    Only reads. A database without a file (in memory or temporary) is
    ``no_file``. An error of the database or of the file system is not
    raised: it is ``not_checked`` (the path or the free space not
    readable) or a comparison with the reserve alone (the earlier rows not
    countable or their size not readable; ``note`` says why). Another
    exception, from ``count_replaced`` or elsewhere, is raised.

    Args:
        conn: The connection of the ingestion
        count_replaced: Returns the rows the ingestion replaces, per table
            (``ExtractorRows.count_earlier``); ``None`` when it replaces none
    """
    try:
        path = database_file(conn)
    except sqlite3.Error as exc:
        return SpaceCheck(NOT_CHECKED, note=f"the path of the evidence database could not be read ({exc})")
    if path is None:
        return SpaceCheck(
            NO_FILE, note="the evidence database has no file name (a database in memory or a temporary one)"
        )
    try:
        free = int(shutil.disk_usage(os.path.dirname(os.path.abspath(path))).free)
    except OSError as exc:
        return SpaceCheck(
            NOT_CHECKED, note=f"the free space on the disk of the evidence database could not be read ({exc})"
        )

    try:
        page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
        page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
        if free >= _needed(page_count * page_size):
            return SpaceCheck(ENOUGH, free=free)
    except sqlite3.Error as exc:
        LOGGER.debug("Size of the evidence database not read: %s", exc)

    replaced: Optional[int] = 0
    note = ""
    try:
        counts = count_replaced() if count_replaced is not None else {}
        if counts:
            replaced = _replaced_bytes(conn, counts)
    except sqlite3.Error as exc:
        replaced = None
        note = f"the size of the earlier rows it replaces could not be read ({exc})"

    needed = _needed(replaced or 0)
    outcome = TOO_LITTLE if free < needed else ENOUGH
    return SpaceCheck(outcome, free=free, needed=needed, replaced_bytes=replaced, note=note)


@dataclass
class WalCutBack:
    """
    What the truncating checkpoint did.

    Attributes:
        outcome: ``cut_back`` (the ``-wal`` file was emptied), ``busy`` (not
            cut back: another connection had a read open that began before
            the rows were copied from the ``-wal`` file into the database,
            or wrote at that moment), ``failed`` (the checkpoint raised, or
            could not be run: not cut back) or ``no_wal`` (the database is
            not in WAL mode: there is no such file)
        detail: For ``failed``, why the file was not cut back ("" otherwise)
        restore_error: The error when the busy timeout of the connection
            could not be put back afterwards ("" when it was); then the
            connection keeps a busy timeout of 0
        busy_timeout: The busy timeout the connection had before (ms;
            ``None`` when it could not be read)
    """

    outcome: str
    detail: str = ""
    restore_error: str = ""
    busy_timeout: Optional[int] = None

    def message(self, moment: str = AFTER_INGESTION) -> str:
        """One line for a log ("" for ``no_wal``); ``moment`` says when the checkpoint ran."""
        if self.outcome == CUT_BACK:
            return f"Journal file (-wal) of the evidence database cut back {moment}"
        if self.outcome == BUSY:
            return (
                f"Journal file (-wal) of the evidence database not cut back {moment}: another "
                "connection was reading or writing the database at that moment. The file keeps its size "
                "until a later ingestion of this evidence empties it or the last connection to the "
                "database is closed"
            )
        if self.outcome == FAILED:
            return f"Journal file (-wal) of the evidence database not cut back {moment}: {self.detail}"
        return ""

    def restore_message(self) -> str:
        """One line for a log when the busy timeout could not be put back ("" otherwise)."""
        if not self.restore_error:
            return ""
        return (
            f"The busy timeout of the connection to the evidence database could not be put back to "
            f"{self.busy_timeout} ms after the checkpoint ({self.restore_error}): a write through this "
            "connection that meets a lock then fails at once instead of waiting"
        )


def error_text(exc: Exception) -> str:
    """An error of the database as its text; any other with the name of its type."""
    return str(exc) if isinstance(exc, sqlite3.Error) else f"{type(exc).__name__}: {exc}"


def cut_back_wal(conn) -> WalCutBack:
    """
    Give the space of the ``-wal`` file back.

    Runs ``PRAGMA wal_checkpoint(TRUNCATE)`` with a busy timeout of 0 for
    this one call, so a connection that reads at that moment does not hold
    the ingestion up (the checkpoint would wait the whole busy timeout and
    then give up). The busy timeout the connection had is put back
    afterwards, and whether that worked is part of the outcome.

    Does not raise for an ``Exception``: a checkpoint that cannot run is an
    outcome. Another ``BaseException`` (``KeyboardInterrupt``) is raised
    again after the busy timeout was put back.
    """
    try:
        before = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
    except Exception as exc:
        return WalCutBack(
            FAILED,
            "the checkpoint was not run: the busy timeout of the connection could not be read "
            f"({error_text(exc)})",
        )
    outcome: Optional[WalCutBack] = None
    put_back = True
    try:
        try:
            conn.execute("PRAGMA busy_timeout = 0")
        except Exception as exc:
            put_back = False  # Not set: nothing to put back
            return WalCutBack(
                FAILED,
                "the checkpoint was not run: the busy timeout of the connection could not be set to 0 "
                f"({error_text(exc)})",
                busy_timeout=before,
            )
        try:
            row = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            busy, log_frames = int(row[0]), int(row[1])
            if busy:
                outcome = WalCutBack(BUSY)
            elif log_frames < 0:
                outcome = WalCutBack(NO_WAL)
            else:
                outcome = WalCutBack(CUT_BACK)
        except Exception as exc:
            outcome = WalCutBack(FAILED, f"the checkpoint failed ({error_text(exc)})")
    finally:
        # Every way out after the set to 0, a BaseException included, puts
        # the busy timeout back
        if put_back:
            restore_error = _put_back_busy_timeout(conn, before)
            if outcome is not None:
                outcome.restore_error = restore_error
                outcome.busy_timeout = before
    return outcome


def _put_back_busy_timeout(conn, before: int) -> str:
    """Set the busy timeout back; the error text when that fails ("" otherwise)."""
    try:
        conn.execute(f"PRAGMA busy_timeout = {before}")
    except Exception as exc:
        return error_text(exc)
    return ""
