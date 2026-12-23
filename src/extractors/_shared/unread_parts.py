"""
What of one source file could not be read (issues #208 and #233).

A file of an evidence can be readable in part: a table is missing or
damaged, a row holds a value that cannot be used. A parser that ends without
a row then makes the file look like an empty one. The pieces here keep the
two apart, the same way for every extractor:

- A parser raises ``PartNotRead`` where it would end without a row although
  the part belongs to the file. A table that this or an older version of the
  browser does not have is no such case.
- ``UnreadParts`` collects what of one file was not read: whole parts
  (``add``), single rows (``rows``), and single values of rows that are kept
  (``values``).
  The extractor stores what was read, writes the warnings (``report``), gives
  the Browser Inventory row ``status`` and ``note``, and counts the file as
  failed when the object is true, so that the run does not end ``success``.
- When something was not read and the file gave no row at all
  (``raise_if_nothing``), the file goes the way of a file that could not be
  ingested.

A parser takes the ``UnreadParts`` as an optional argument. Without one it is
strict and raises ``PartNotRead`` also for a single row, so that no caller
can miss what was not read.

    unread = UnreadParts("Safari History", source_path, local_path)
    visits = read_all(parse_history_visits(local_path, unread=unread), "visits", unread)
    unread.raise_if_nothing(visits)
    unread.report(callbacks, LOGGER)

The pieces for a JSON file are in ``unread_json``.
"""
from __future__ import annotations

import hashlib
import logging
import sqlite3
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from typing import (
    Any, Callable, Collection, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Set, Tuple, TypeVar,
    Union,
)

from core.database.helpers.sql_utils import bindable_value

from .log_text import EVIDENCE_TEXT_LIMIT
from .sqlite_helpers import SQLiteReadError, open_copy_readonly, table_exists

__all__ = [
    "PartNotRead",
    "RowsNotRead",
    "TextLimit",
    "UnreadParts",
    "column_list",
    "error_text",
    "has_table",
    "id_key",
    "open_copy",
    "read_all",
    "read_rows",
    "require_tables",
    "row_not_read",
    "table_columns",
    "text_encoding",
    "value_not_read",
]

T = TypeVar("T")

# Reasons of one file that are written out; the names of the containers of a
# WebCache are evidence, so there can be any number
MAX_REASONS = 50

# TextLimit: a text up to this length is not counted; the least a file may
# give; and how many times its own size
_LONG_TEXT = 2_000
_MIN_TEXT_LIMIT = 64 * 1024 * 1024
_TEXT_LIMIT_OF_SIZE = 8
# Reading ends when this many times the limit was refused
_REFUSED_TOO_OFTEN = 64


class PartNotRead(Exception):
    """
    A part of a source file could not be read.

    The text says what was found: the file has no such table, the check for
    the table failed, the query failed, reading stopped, or a row could not
    be read. ``rows_read`` is the number of rows handed over before reading
    stopped, without those that were left out (0: nothing of the part was
    read).
    """

    def __init__(self, reason: str, *, rows_read: int = 0) -> None:
        super().__init__(reason)
        self.rows_read = rows_read


class RowsNotRead:
    """Counts the rows of one part that could not be read, with the reason
    of the first one."""

    def __init__(self) -> None:
        self.count = 0
        self.first = ""

    def add(self, error: object) -> None:
        """One more row that is left out."""
        if self.count == 0:
            self.first = _reason(error)
        self.count += 1


class UnreadParts:
    """
    What of one source file could not be read.

    Args:
        what: The artifact, as the log names it ("Firefox History")
        source_path: Path of the file in the evidence
        copy_path: Its copy in the case folder

    The object is true when something was not read.
    """

    def __init__(self, what: str, source_path: object, copy_path: object) -> None:
        self.what = what
        self.source_path = source_path
        self.copy_path = copy_path
        # (part, what the note says)
        self._parts: List[Tuple[str, str]] = []
        # (part, unit) -> counter
        self._rows: Dict[Tuple[str, str], RowsNotRead] = {}

    def add(self, part: str, error: object) -> None:
        """``part`` was not read, or not to its end (``PartNotRead.rows_read``)."""
        in_full = " in full" if getattr(error, "rows_read", 0) else ""
        self._parts.append((part, f"{_cut(part)} not read{in_full}: {_reason(error)}"))

    def rows(self, part: str, unit: str = "row(s)") -> RowsNotRead:
        """The counter of the rows of ``part`` that are left out; ``unit``
        when something else is counted ("record(s)", "URL chain(s)")."""
        return self._rows.setdefault((part, unit), RowsNotRead())

    def values(self, part: str, unit: str = "row(s)") -> RowsNotRead:
        """The counter of the values of ``part`` that could not be used and
        whose row is kept without them."""
        return self.rows(part, f"value(s) of kept {unit}")

    def has(self, part: str) -> bool:
        """Whether ``part`` was not read, or not to its end."""
        return any(name == part for name, _ in self._parts)

    @property
    def reasons(self) -> List[str]:
        """One text per part and per counter that has a row; after
        ``MAX_REASONS`` only how many more there are."""
        reasons = [text for _, text in self._parts] + [
            f"{_cut(part)}: {rows.count} {unit} not read, the first: {rows.first}"
            for (part, unit), rows in self._rows.items()
            if rows.count
        ]
        more = len(reasons) - MAX_REASONS
        return reasons if more <= 0 else [*reasons[:MAX_REASONS], f"and {more} more part(s) not read"]

    def __bool__(self) -> bool:
        return bool(self.reasons)

    @property
    def status(self) -> str:
        """Ingestion status of the Browser Inventory row."""
        return "partial" if self else "ok"

    @property
    def note(self) -> Optional[str]:
        """Note of the Browser Inventory row; None when all was read. A name
        of the evidence in it can hold characters SQLite cannot store."""
        return bindable_value("; ".join(self.reasons)) or None

    def raise_if_nothing(self, *records: Union[Collection[Any], int]) -> None:
        """Raise ``PartNotRead`` with the note when something was not read
        and none of ``records``, all that was read of the file or the number
        of it, has a row."""
        if self and not any(records):
            raise PartNotRead(self.note or "")

    def report(self, callbacks: Any, logger: logging.Logger) -> None:
        """One warning per reason, in ``processing.log`` and in the log of
        the run. The texts hold evidence text; the writers of the logs keep
        each record on one line."""
        for reason in self.reasons:
            message = f"{self.what} {self.source_path} (copy {self.copy_path}): {reason}"
            logger.warning("%s", message)
            callbacks.on_log(message, "warning")


def read_all(records: Iterable[T], part: str, unread: Optional[UnreadParts]) -> List[T]:
    """The records of ``part`` as a list. When reading them ends with
    ``PartNotRead``, that is added to ``unread`` and the records before it
    are returned; without ``unread`` it is raised."""
    read: List[T] = []
    try:
        for record in records:
            read.append(record)
    except PartNotRead as error:
        if unread is None:
            raise
        unread.add(part, error)
    return read


def value_not_read(error: Exception, part: str, unread: Optional[UnreadParts], unit: str = "row(s)") -> None:
    """Count a value of ``part`` whose row is kept without it; for one a
    record finds only while it is made. Without ``unread`` it is raised."""
    if unread is None:
        raise error
    unread.values(part, unit).add(error)


def row_not_read(error: Exception, part: str, unread: Optional[UnreadParts], unit: str = "row(s)") -> None:
    """Count a row of ``part`` that is left out. Without ``unread`` it is
    raised, as ``PartNotRead``."""
    if unread is None:
        if isinstance(error, PartNotRead):
            raise error
        raise PartNotRead(str(error)) from error
    unread.rows(part, unit).add(error)


def error_text(error: BaseException) -> str:
    """The text of the SQLite error behind ``error`` (``safe_execute`` puts
    "Query execution failed: " before it)."""
    cause = error.__cause__ if isinstance(error, SQLiteReadError) else None
    return str(cause if cause is not None else error)


def _reason(error: object) -> str:
    """The text of a reason; an exception that is not a ``PartNotRead`` with
    its type (the text of a ``KeyError`` alone says nothing)."""
    if isinstance(error, BaseException) and not isinstance(error, PartNotRead):
        return _cut(f"{type(error).__name__}: {error}")
    return _cut(str(error))


def _cut(text: str) -> str:
    """The names and errors in a reason can be evidence text of any length."""
    return text if len(text) <= EVIDENCE_TEXT_LIMIT else text[:EVIDENCE_TEXT_LIMIT] + "…"


# =============================================================================
# SQLite
# =============================================================================


@contextmanager
def open_copy(path: Path, callbacks: Any = None) -> Iterator[sqlite3.Connection]:
    """The copy of a database, opened read-only (an open that may write would
    move the -wal into the copy, #151). Raises ``PartNotRead`` when it cannot
    be opened. With ``callbacks`` the log of the run says when the copy was
    read with an open transaction rolled back."""
    try:
        conn = open_copy_readonly(path, callbacks=callbacks)
    except sqlite3.Error as error:
        raise PartNotRead(f"the database could not be opened: {error}") from error
    try:
        # The parsers read tables. A view made to look like one can give rows
        # without end. (Python 3.12 and later)
        if hasattr(conn, "setconfig"):
            conn.setconfig(sqlite3.SQLITE_DBCONFIG_ENABLE_VIEW, False)
        yield conn
    finally:
        conn.close()


class TextLimit:
    """
    How much long text the rows of one file may give together.

    A row can take a text from another table: the URL of its page, the path
    of its folder. A small file can be made in which many rows share one
    long text, and the records of it take gigabytes. The limit is far above
    what a browser writes: eight times the size of the file, and at least
    64 MB; texts of up to 2,000 characters are not counted.

    A text beyond the limit is refused and the next rows are read. When rows
    were refused with 64 times the limit, ``read_rows`` stops: reading them
    takes time too.
    """

    def __init__(self, file_size: int = 0) -> None:
        self.limit = max(_MIN_TEXT_LIMIT, _TEXT_LIMIT_OF_SIZE * file_size)
        self._left = self.limit
        self._refused = 0

    @property
    def refused_too_often(self) -> bool:
        return self._refused > _REFUSED_TOO_OFTEN * self.limit

    def allows(self, length: int) -> bool:
        """Whether a text of this length would be taken."""
        return length <= self._left

    @classmethod
    def of(cls, conn: sqlite3.Connection) -> "TextLimit":
        """The limit for a database, with what is in its -wal."""
        try:
            [size] = conn.execute(
                "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size"
            ).fetchone()
        except sqlite3.Error:
            size = 0
        return cls(size)

    def take(self, value: object) -> None:
        """Count a text or a blob; ``ValueError`` when it is too much."""
        if isinstance(value, (str, bytes)):
            self._take(len(value))

    def join(self, separator: str, texts: Sequence[str]) -> str:
        """The joined texts, counted as one text; it is not made when it is
        too much."""
        self._take(sum(map(len, texts)) + len(separator) * max(len(texts) - 1, 0))
        return separator.join(texts)

    def take_size(self, length: int) -> None:
        """Count a text of any length, also a short one, before it is made:
        for texts that are longer than what the file holds of them (a value
        that is decompressed), so that many short ones count too."""
        self._count(length)

    def _take(self, length: int) -> None:
        if length > _LONG_TEXT:
            self._count(length)

    def _count(self, length: int) -> None:
        if length > self._left:
            self._refused += length
            raise ValueError(f"the long texts of the file are together more than {self.limit} characters")
        self._left -= length


def id_key(row_id: object) -> str:
    """A dictionary key for an id of the file. Not the number itself: a file
    can be made so that the hashes of its ids collide, and a dictionary is
    very slow then."""
    return str(row_id)


def has_table(conn: sqlite3.Connection, name: str) -> bool:
    """Whether the database has the table; ``PartNotRead`` when the check
    fails."""
    try:
        return table_exists(conn, name)
    except SQLiteReadError as error:
        raise PartNotRead(f"the check for table {name} failed: {error_text(error)}") from error


def require_tables(conn: sqlite3.Connection, *names: str) -> None:
    """Raise ``PartNotRead`` when one of the tables is not in the database
    or the check for it fails."""
    missing = [name for name in names if not has_table(conn, name)]
    if missing:
        raise PartNotRead("the file has no table " + " and no table ".join(missing))


def table_columns(conn: sqlite3.Connection, table: str) -> Set[str]:
    """The names of the columns of ``table``, in lower case; empty when the
    table is not there. For a column that some versions of a browser do not
    have. Raises ``PartNotRead`` when they cannot be read."""
    try:
        # A foreign column whose name is not UTF-8 costs nothing
        with _undecoded_text_kept(conn):
            rows = conn.execute("SELECT name FROM pragma_table_info(?)", (table,)).fetchall()
    except sqlite3.Error as error:
        raise PartNotRead(f"the columns of {table} could not be read: {error}") from error
    return {row[0].lower() for row in rows if isinstance(row[0], str)}


def text_encoding(conn: sqlite3.Connection) -> str:
    """The encoding of the texts of the database, as SQLite and Python name it
    (``UTF-8``, ``UTF-16le``): ``CAST(… AS BLOB)`` gives the bytes of a text
    in it. Raises ``PartNotRead`` when it cannot be read."""
    [encoding] = read_rows(conn, "PRAGMA encoding", "the encoding", lambda row: row["encoding"])
    return encoding


def column_list(
    columns: Collection[str],
    names: Iterable[str],
    *,
    of: str = "",
    older: Optional[Mapping[str, Sequence[str]]] = None,
) -> str:
    """
    The part of a SELECT for columns that not every version of a browser has:
    one that is not in the file is read as NULL, so that it does not cost the
    whole table.

    Args:
        columns: What the table has (``table_columns``)
        names: The columns to read
        of: The table or its alias in the query, when it joins tables
        older: Name -> the names older versions used for it; the row has the
            value under the name of ``names``
    """
    prefix = f"{of}." if of else ""
    items = []
    for name in names:
        found = next(
            (given for given in (name, *(older or {}).get(name, ())) if given.lower() in columns), None
        )
        items.append(f"NULL AS {name}" if found is None else f"{prefix}{found} AS {name}")
    return ", ".join(items)


def read_rows(
    conn: sqlite3.Connection,
    query: str,
    queried: str,
    convert: Callable[[Dict[str, Any]], T],
    params: Union[Tuple[Any, ...], Dict[str, Any]] = (),
    *,
    order_by: str = "",
    texts: Sequence[str] = (),
    side_texts: Sequence[str] = (),
    side_numbers: Sequence[str] = (),
    side_values: Sequence[str] = (),
    side_blobs: Sequence[str] = (),
    limit: Optional[TextLimit] = None,
    unread: Optional[UnreadParts] = None,
    part: str = "",
    unit: str = "row(s)",
) -> Iterator[T]:
    """
    The rows of a query, each through ``convert``.

    Args:
        conn: Connection to the copy of the database
        query: The query. An ORDER BY that carries meaning (the first row
            of a group is used, a chain of URLs) belongs in here.
        queried: The tables of the query, for the text of an error
        convert: Makes the record of a row (column in lower case -> value);
            what it raises is a row that cannot be used
        params: Parameters of the query
        order_by: An order that is only a convenience. SQLite sorts the
            whole table first or follows an index, so one damaged page can
            cost rows that are readable: when the sorted query fails or
            stops, the rows not handed over yet are read in the order of
            the file.
        texts: Columns that must hold a text or NULL; another value makes
            the row one that cannot be used
        side_texts: The same for columns a row can do without: the row is
            kept with None, and the value is counted
        side_numbers: The same for columns that must hold a number or NULL
            (times, flags, counts)
        side_values: The same for columns that hold a text or a number
        side_blobs: The same for columns that must hold a blob or NULL
        limit: Counts the long texts of the rows; a row beyond it is one
            that cannot be used
        unread: Counts the rows and values that cannot be used, as ``unit``
            of ``part``. Without it one raises ``PartNotRead``.

    A text that is not UTF-8 is a value that cannot be used; without this,
    SQLite's Python module would end the whole query there.

    Raises:
        PartNotRead: The query failed, or reading stopped at an error of
            SQLite after some rows
    """
    side_checks = [
        (name, check)
        for names, check in (
            (side_texts, _not_a_text), (side_numbers, _not_a_number),
            (side_values, _not_a_value), (side_blobs, _not_a_blob),
        )
        for name in names
    ]
    attempts = [f"{query} ORDER BY {order_by}", query] if order_by else [query]
    failed: Optional[sqlite3.Error] = None
    # Digests of the rows of the sorted read, which the second one gives again
    seen: Counter = Counter()
    rows_seen = rows_read = 0
    for attempt in attempts:
        again = failed is not None
        try:
            for names, values in _fetched(conn, attempt, params):
                if order_by:
                    key = _row_digest(values)
                    if again and seen[key] > 0:
                        seen[key] -= 1
                        continue
                    if not again:
                        seen[key] += 1
                rows_seen += 1
                row = dict(zip(names, values))
                try:
                    unusable = _drop_side_values(row, side_checks, strict=unread is None)
                    _refuse_values(row, texts)
                    if limit is not None:
                        for value in values:
                            limit.take(value)
                    record = convert(row)
                except Exception as error:
                    if unread is None:
                        raise PartNotRead(
                            f"a row of {queried} could not be read: {type(error).__name__}: {error}",
                            rows_read=rows_read,
                        ) from error
                    unread.rows(part, unit).add(error)
                    if limit is not None and limit.refused_too_often:
                        raise PartNotRead(
                            f"reading {queried} stopped after {rows_seen} row(s): {error}", rows_read=rows_read
                        ) from error
                    continue
                for error in unusable:
                    unread.values(part, unit).add(error)
                rows_read += 1
                yield record
            return
        except sqlite3.Error as error:
            failed = error
    if rows_seen == 0:
        raise PartNotRead(f"the query on {queried} failed: {failed}") from failed
    raise PartNotRead(
        f"reading {queried} stopped after {rows_seen} row(s): {failed}", rows_read=rows_read
    ) from failed


def _fetched(
    conn: sqlite3.Connection, query: str, params: Union[Tuple[Any, ...], Dict[str, Any]]
) -> Iterator[Tuple[List[str], Tuple[Any, ...]]]:
    """The column names, in lower case, and the values of every row."""
    cursor = conn.cursor()
    cursor.row_factory = None
    with _undecoded_text_kept(conn):
        cursor.execute(query, params)
    # SQLite may give a name as the table declares it, not as the query does
    names = [column[0].lower() for column in cursor.description]
    while True:
        with _undecoded_text_kept(conn):
            values = cursor.fetchone()
        if values is None:
            return
        yield names, values


def _row_digest(values: Tuple[Any, ...]) -> bytes:
    """A key for a row. Not the values themselves: a file can be made so that
    their hashes are all the same, and a dictionary is very slow then."""
    return hashlib.blake2b(repr(values).encode("utf-8", "surrogatepass"), digest_size=16).digest()


class _UndecodedText(bytes):
    """A text value of a database that is not valid UTF-8."""


def _text_or_undecoded(value: bytes) -> object:
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        return _UndecodedText(value)


@contextmanager
def _undecoded_text_kept(conn: sqlite3.Connection) -> Iterator[None]:
    """A text that is not UTF-8 comes as ``_UndecodedText``. The setting of
    the connection is changed for one call only: the caller may use the
    connection between two rows."""
    text_factory = conn.text_factory
    conn.text_factory = _text_or_undecoded
    try:
        yield
    finally:
        conn.text_factory = text_factory


def _not_a_text(name: str, value: object) -> Optional[Exception]:
    """What is wrong with a value that should be a text or NULL."""
    if isinstance(value, _UndecodedText):
        return ValueError(f"the text of {name} is not valid UTF-8")
    if value is not None and not isinstance(value, str):
        return TypeError(f"{name} is {type(value).__name__}, not a text")
    return None


def _not_a_number(name: str, value: object) -> Optional[Exception]:
    """What is wrong with a value that should be a number or NULL."""
    if value is None or isinstance(value, (int, float)):
        return None
    return TypeError(f"{name} is {'bytes' if isinstance(value, bytes) else type(value).__name__}, not a number")


def _not_a_value(name: str, value: object) -> Optional[Exception]:
    """What is wrong with a value that should be a text, a number or NULL."""
    if isinstance(value, bytes) and not isinstance(value, _UndecodedText):
        return TypeError(f"{name} is bytes, not a text or a number")
    return _not_a_text(name, value) if isinstance(value, _UndecodedText) else None


def _not_a_blob(name: str, value: object) -> Optional[Exception]:
    """What is wrong with a value that should be a blob or NULL."""
    if value is None or type(value) is bytes:
        return None
    return TypeError(f"{name} is {'str' if isinstance(value, bytes) else type(value).__name__}, not a blob")


def _drop_side_values(
    row: Dict[str, Any],
    checks: Sequence[Tuple[str, Callable[[str, object], Optional[Exception]]]],
    *,
    strict: bool,
) -> List[Exception]:
    errors = []
    for name, check in checks:
        error = check(name, row[name])
        if error is not None:
            if strict:
                raise error
            row[name] = None
            errors.append(error)
    return errors


def _refuse_values(row: Dict[str, Any], texts: Sequence[str]) -> None:
    for name, value in row.items():
        if name in texts or isinstance(value, _UndecodedText):
            error = _not_a_text(name, value)
            if error is not None:
                raise error
