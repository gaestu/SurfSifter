"""
Safe SQLite helpers for browser extractors.

Provides utilities for safely reading SQLite databases from evidence:
- Read-only connections to prevent modification (``open_copy_readonly``
  for the copy of a database in the case folder, also with a hot rollback
  journal beside it)
- Automatic copying to handle locked databases
- Error handling for corrupt/incomplete databases

Design Principle:
    Evidence databases should NEVER be modified. These helpers ensure
    all access is read-only and handles common forensic scenarios.
"""

from __future__ import annotations

import shutil
import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, List, Optional, Tuple, Union

from core.logging import get_logger
from .log_text import EVIDENCE_TEXT_LIMIT, log_safe

LOGGER = get_logger("extractors._shared.sqlite_helpers")


class SQLiteReadError(Exception):
    """Raised when SQLite database cannot be read."""
    pass


@contextmanager
def safe_sqlite_connect(
    db_path: Union[str, Path],
    copy_first: bool = False,
    timeout: float = 5.0,
    text_factory: Optional[type] = None,
    callbacks: Any = None,
) -> Iterator[sqlite3.Connection]:
    """
    Safely connect to SQLite database in read-only mode.

    Args:
        db_path: Path to the SQLite database file
        copy_first: If True, copy database to temp location before opening
                   (useful for locked databases or evidence preservation)
        timeout: Connection timeout in seconds
        text_factory: Optional callable to use as ``text_factory`` on the
            connection.  Set to ``bytes`` when the query returns columns
            that contain raw binary data which would otherwise fail UTF-8
            decoding.  When *None* (the default) the stdlib default
            (``str``) is kept.
        callbacks: Extractor callbacks; the run log says when a hot
            rollback journal was rolled back in a temporary copy
            (``open_copy_readonly``)

    Yields:
        sqlite3.Connection in read-only mode

    Raises:
        SQLiteReadError: If database cannot be opened
        FileNotFoundError: If database file doesn't exist

    Example:
        with safe_sqlite_connect("/path/to/History") as conn:
            cursor = conn.execute("SELECT url FROM urls")
            for row in cursor:
                print(row[0])
    """
    db_path = Path(db_path)

    if not db_path.exists():
        raise FileNotFoundError(f"Database not found: {db_path}")

    temp_copy: Optional[Path] = None
    conn: Optional[sqlite3.Connection] = None

    try:
        if copy_first:
            # Copy to temp location to avoid locks and preserve evidence
            temp_copy = copy_sqlite_for_reading(db_path)
            target_path = temp_copy
        else:
            target_path = db_path

        # Open in read-only mode (a hot rollback journal is rolled back in
        # a temporary copy, #151)
        conn = open_copy_readonly(target_path, timeout=timeout, callbacks=callbacks)
        conn.row_factory = sqlite3.Row  # Enable column access by name
        if text_factory is not None:
            conn.text_factory = text_factory

        yield conn

    except sqlite3.Error as e:
        raise SQLiteReadError(f"Failed to open database {db_path}: {e}") from e

    finally:
        if conn:
            conn.close()
        if temp_copy:
            # The folder copy_sqlite_for_reading() made, with the -wal,
            # -journal and -shm copies beside the database
            shutil.rmtree(temp_copy.parent, ignore_errors=True)


class RolledBackCopyConnection(sqlite3.Connection):
    """
    Connection to a temporary copy of a database whose rollback journal was
    rolled back there (``open_copy_readonly``). ``close()`` removes the
    temporary folder.
    """

    temp_dir: Optional[Path] = None

    def close(self) -> None:
        try:
            super().close()
        finally:
            self._remove_temp_dir()

    def _remove_temp_dir(self) -> None:
        temp_dir, self.temp_dir = self.temp_dir, None
        if temp_dir is not None:
            shutil.rmtree(temp_dir, ignore_errors=True)

    def __del__(self) -> None:
        # A connection that is not closed still leaves no folder behind. The
        # handle is closed first: an open file cannot be removed everywhere.
        try:
            super().close()
        except Exception:  # noqa: BLE001 - nothing can be reported from here
            pass
        try:
            self._remove_temp_dir()
        except Exception:  # noqa: BLE001 - nothing can be reported from here
            pass


# The magic of a rollback journal; at the end of the journal it closes the
# record that names another journal file (pager.c, readSuperJournal)
_JOURNAL_MAGIC = bytes((0xD9, 0xD5, 0x05, 0xF9, 0x20, 0xA1, 0x63, 0xD7))


def _leave_out_super_journal_record(journal: Path) -> bool:
    """
    Make SQLite read no name of another file from ``journal`` (a temporary copy).

    A rollback journal can end with a record that names another journal
    file: the name, its length (4 bytes at size - 16), its checksum (4 bytes
    at size - 12) and the journal magic (the last 8 bytes). SQLite reads the
    record only if the last 8 bytes are the magic and the file has at least
    16 bytes. The magic is overwritten with zeros, so the rollback reads and
    changes only the files in the temporary folder; the size of the journal
    and everything before the record stay as they are.

    Returns:
        True if the journal had such a record (with a name length that fits
        in the file); a journal shorter than 16 bytes, or without the magic
        at its end, is left as it is.
    """
    with open(journal, "r+b") as handle:
        size = handle.seek(0, 2)
        if size < 16:
            return False
        handle.seek(size - 16)
        tail = handle.read(16)
        if tail[8:] != _JOURNAL_MAGIC:
            return False
        handle.seek(size - 8)
        handle.write(bytes(8))
    length = int.from_bytes(tail[:4], "big")
    return 0 < length <= size - 16


def _is_hot_rollback_journal(error: sqlite3.Error, db_path: Path) -> bool:
    """SQLite refused a read-only open because a rollback journal must be rolled back."""
    name = getattr(error, "sqlite_errorname", None)
    if name is not None:
        return name == "SQLITE_READONLY_ROLLBACK"
    # Python before 3.11 has no error name
    return (
        "attempt to write a readonly database" in str(error)
        and Path(str(db_path) + "-journal").exists()
    )


def open_copy_readonly(
    db_path: Union[str, Path],
    *,
    timeout: float = 5.0,
    callbacks: Any = None,
) -> sqlite3.Connection:
    """
    Open the copy of an evidence database for reading, without changing it.

    The copy is opened with ``mode=ro``: SQLite reads its ``-wal`` beside it
    and changes neither the database nor the log (#151).

    A hot rollback journal beside the copy (the database was copied in the
    middle of a write transaction) makes SQLite refuse a read-only open: it
    would have to roll the journal back into the database. Then the database
    and its ``-journal`` are copied into a new temporary folder, SQLite rolls
    the transaction back there, and the connection to that copy is returned.
    The copy in the case folder and its ``-journal`` stay as they were copied.
    A warning in the application log, and with ``callbacks`` a line of the
    run log, says so. Closing the connection removes the temporary folder.

    The rollback reads and changes only the files in the temporary folder:
    a record at the end of the journal that names another file (written for
    a transaction over several databases) is left out of the temporary
    ``-journal``, and the warning says so. The transaction is rolled back as
    for any hot journal, not read as it is: a copy taken during such a
    transaction is far more likely than one taken in the short moment after
    its commit.

    Every other error is left as it was: an error of ``connect`` is raised,
    and a database that cannot be read gives its error at the first
    statement of the caller, as before.

    Args:
        db_path: The copy of the database in the case folder
        timeout: Busy timeout of the connection
        callbacks: Extractor callbacks of the run, for the run log line

    Returns:
        A connection; for a rolled-back copy a ``RolledBackCopyConnection``
    """
    db_path = Path(db_path)
    # Every character of the path is encoded: a name with "#", "?", "%" or a
    # space opens that file and no other
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=timeout)
    try:
        # The refusal comes at the first statement, not at connect
        conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        return conn
    except sqlite3.Error as exc:
        if not _is_hot_rollback_journal(exc, db_path):
            # The caller meets this error at its own first statement
            return conn
    conn.close()

    temp_dir = Path(tempfile.mkdtemp(prefix="sqlite_rollback_"))
    copy: Optional[RolledBackCopyConnection] = None
    try:
        temp_db = temp_dir / db_path.name
        shutil.copyfile(db_path, temp_db)
        temp_journal = Path(str(temp_db) + "-journal")
        shutil.copyfile(Path(str(db_path) + "-journal"), temp_journal)
        named_other_file = _leave_out_super_journal_record(temp_journal)
        copy = sqlite3.connect(str(temp_db), timeout=timeout, factory=RolledBackCopyConnection)
        copy.temp_dir = temp_dir
        # SQLite rolls the journal back into the temporary copy here
        copy.execute("SELECT count(*) FROM sqlite_master").fetchone()
    except BaseException:
        if copy is not None:
            copy.close()
        shutil.rmtree(temp_dir, ignore_errors=True)
        raise

    message = (
        f"Hot rollback journal beside {db_path}: read from a rolled-back "
        "temporary copy; the copy in the case folder is unchanged"
    )
    if named_other_file:
        message += (
            "; the journal named another file, and that record was left out "
            "of the temporary copy"
        )
    LOGGER.warning("%s", log_safe(message, EVIDENCE_TEXT_LIMIT))
    if callbacks is not None:
        callbacks.on_log(message, "warning")
    return copy


def copy_sqlite_for_reading(
    db_path: Union[str, Path],
    include_wal: bool = True,
    dest_dir: Optional[Path] = None,
) -> Path:
    """
    Copy SQLite database and associated files for safe reading.

    Copies the main database file and optionally WAL/journal files
    to a temporary location. This is necessary when:
    - Database may be locked by another process
    - Evidence integrity must be preserved
    - WAL mode recovery is needed

    Args:
        db_path: Path to the SQLite database
        include_wal: If True, also copy -wal, -journal, -shm files
        dest_dir: Destination directory (default: system temp)

    Returns:
        Path to the copied database

    Note:
        Caller is responsible for cleaning up the copied files.
    """
    db_path = Path(db_path)

    if dest_dir is None:
        dest_dir = Path(tempfile.mkdtemp(prefix="sqlite_copy_"))
    else:
        dest_dir = Path(dest_dir)
        dest_dir.mkdir(parents=True, exist_ok=True)

    # Copy main database
    dest_db = dest_dir / db_path.name
    shutil.copy2(db_path, dest_db)

    # Copy associated files if they exist
    if include_wal:
        for suffix in ["-wal", "-journal", "-shm"]:
            companion = db_path.parent / (db_path.name + suffix)
            if companion.exists():
                shutil.copy2(companion, dest_dir / companion.name)

    return dest_db


def safe_execute(
    conn: sqlite3.Connection,
    query: str,
    params: Tuple[Any, ...] = (),
    fetch_all: bool = True,
) -> Union[List[sqlite3.Row], sqlite3.Cursor]:
    """
    Safely execute a query with error handling.

    Args:
        conn: SQLite connection
        query: SQL query to execute
        params: Query parameters
        fetch_all: If True, return all rows; otherwise return cursor

    Returns:
        List of rows if fetch_all=True, else cursor

    Raises:
        SQLiteReadError: If query execution fails

    Example:
        rows = safe_execute(conn, "SELECT url FROM urls WHERE id = ?", (1,))
        for row in rows:
            print(row["url"])
    """
    try:
        cursor = conn.execute(query, params)
        if fetch_all:
            return cursor.fetchall()
        return cursor
    except sqlite3.Error as e:
        raise SQLiteReadError(f"Query execution failed: {e}") from e


def get_table_names(conn: sqlite3.Connection) -> List[str]:
    """
    Get list of table names in database.

    Args:
        conn: SQLite connection

    Returns:
        List of table names
    """
    rows = safe_execute(
        conn,
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
    )
    return [row["name"] for row in rows]


def table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    """
    Check if a table exists in the database.

    Args:
        conn: SQLite connection
        table_name: Name of table to check

    Returns:
        True if table exists
    """
    rows = safe_execute(
        conn,
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
        (table_name,)
    )
    return len(rows) > 0


def get_row_count(conn: sqlite3.Connection, table_name: str) -> int:
    """
    Get row count for a table.

    Args:
        conn: SQLite connection
        table_name: Name of table

    Returns:
        Number of rows in table
    """
    # Use parameterized table name would be better but SQLite doesn't support it
    # We validate table exists first to prevent injection
    if not table_exists(conn, table_name):
        return 0

    rows = safe_execute(conn, f"SELECT COUNT(*) as cnt FROM [{table_name}]")
    return rows[0]["cnt"] if rows else 0
