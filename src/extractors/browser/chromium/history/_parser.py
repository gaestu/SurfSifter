"""
Chromium History SQLite database parser.

Parses the History database from Chromium-based browsers (Chrome, Edge, Brave, Opera).
All Chromium browsers use an identical schema, so one parser works for all.

Features:
- Per-visit history records (not aggregated per-URL)
- Keyword search terms extraction
- URL-level aggregates
- WebKit timestamp conversion

Moved from chromium/_parsers.py for consistency with cookies/_parsers.py

Usage:
    from extractors.browser.chromium.history._parser import (
        parse_history_visits,
        parse_keyword_search_terms,
        HistoryVisit,
        SearchTerm,
    )

    with safe_sqlite_connect(history_path) as conn:
        for visit in parse_history_visits(conn):
            print(f"{visit.url} at {visit.visit_time_iso}")
"""

from __future__ import annotations

import math
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Iterator, Optional, Tuple

from extractors._shared.timestamps import webkit_to_datetime, webkit_to_iso
from extractors._shared.sqlite_helpers import SQLiteReadError, safe_execute, table_exists
from core.logging import get_logger

LOGGER = get_logger("extractors.browser.chromium.history.parser")


class HistoryTableNotRead(SQLiteReadError):
    """
    A table of a History database could not be read (#208).

    Raised by ``parse_history_visits``, ``parse_history_urls`` and
    ``parse_keyword_search_terms`` instead of ending without a row, so that
    a caller cannot take a table that was not read for an empty one. The
    text says what the check found: the file has no such table, the check
    for the table failed, the query failed, or a row could not be read.
    """


def _error_text(error: BaseException) -> str:
    """The text of the SQLite error behind ``error`` (``safe_execute`` puts
    "Query execution failed: " before it)."""
    cause = error.__cause__ if isinstance(error, SQLiteReadError) else None
    return str(cause if cause is not None else error)


def _require_tables(conn: sqlite3.Connection, *names: str) -> None:
    """Raise ``HistoryTableNotRead`` when one of the tables is not in the
    database or the check for it fails."""
    missing = []
    for name in names:
        try:
            if not table_exists(conn, name):
                missing.append(name)
        except SQLiteReadError as error:
            raise HistoryTableNotRead(f"the check for table {name} failed: {_error_text(error)}") from error
    if missing:
        raise HistoryTableNotRead("the file has no table " + " and no table ".join(missing))


# =============================================================================
# Data Classes
# =============================================================================

@dataclass
class HistoryVisit:
    """A single browser history visit record."""
    url: str
    title: Optional[str]
    visit_time: Optional[datetime]
    visit_time_iso: Optional[str]
    visit_count: int
    typed_count: int
    from_visit: int
    transition: int
    visit_duration_ms: int
    hidden: bool  # Whether URL is hidden (subframes, errors)

    # For forensic context
    url_id: int
    visit_id: int

    # From the context_annotations row of the visit; None where the database
    # has no such value (no table, column or row, NULL), where the table is
    # not read (visit_id not its only key column or not an integer column, or
    # the table cannot be read), where the value is not a number
    # (page_end_reason: not an integer), or where the foreground time in ms
    # is out of the range of a 64-bit integer
    foreground_duration_ms: Optional[int] = None  # total_foreground_duration, μs → ms
    page_end_reason: Optional[int] = None  # raw code


@dataclass
class SearchTerm:
    """A single keyword search term record from Chromium History."""
    term: str                         # Original search term
    normalized_term: Optional[str]    # Normalized (lowercase) term
    url: Optional[str]                # Associated URL
    search_time: Optional[datetime]   # When the search was performed
    search_time_iso: Optional[str]    # ISO 8601 timestamp
    keyword_id: int                   # Original keyword_id (search engine)
    url_id: int                       # Original url_id reference


# =============================================================================
# History Visits Parsing
# =============================================================================

def parse_history_visits(conn: sqlite3.Connection) -> Iterator[HistoryVisit]:
    """
    Parse Chromium History database visits.

    Queries the visits table joined with urls to get per-visit records,
    not just per-URL aggregates. This ensures timeline accuracy.

    Args:
        conn: SQLite connection to History database

    Yields:
        HistoryVisit records ordered by visit_time DESC

    Raises:
        HistoryTableNotRead: The file has no table ``visits`` or ``urls``,
            the check for one of them failed, the query on them failed
            (after a failed query with the ``context_annotations`` join:
            the query without it too), or a row could not be read (after
            the rows before it were yielded). A database with both tables
            and no visit yields nothing and raises nothing.

    Note:
        Chromium stores timestamps in WebKit format (microseconds since 1601-01-01).

        ``total_foreground_duration`` and ``page_end_reason`` come from the
        ``context_annotations`` row of the visit, read with a LEFT JOIN when
        ``visit_id`` is the only key column of the table and an integer
        column (its declared type contains "INT", SQLite's rule for INTEGER
        affinity; then the key refuses a second value equal to a visit id,
        so a visit matches at most one row) and the table has at least one
        of the two columns. A column that is not there gives None. A table
        in which ``visit_id`` is not the only key column or not an integer
        column is not joined; a warning is logged when the visits have been
        read. When the query with the join fails and the query without it
        succeeds, the visits are read without it (both values None) and a
        warning is logged; when that query fails too, ``HistoryTableNotRead``
        is raised and no such warning is logged.
    """
    # A table that is not there or cannot be read is never "no visit" (#208)
    _require_tables(conn, "visits", "urls")

    # Chromium added total_foreground_duration to context_annotations after
    # the table, so an older database can have the table without the column
    annotation_columns = _context_annotation_columns(conn)
    foreground_expr = "NULL"
    page_end_expr = "NULL"
    annotation_join = ""
    # visit_id must be the only key column and an integer column: a table
    # without that key can hold two rows for one visit, and a key without
    # INTEGER affinity can hold 1, '1', '01' and ' 1', which all equal the
    # visit id 1 in the join; the join would give the visit twice
    visit_id_type, visit_id_pk = annotation_columns.get("visit_id", ("", 0))
    keyed_by_visit = (
        visit_id_pk == 1
        and "INT" in visit_id_type
        and not any(pk for name, (_type, pk) in annotation_columns.items() if name != "visit_id")
    )
    not_keyed_by_visit = bool(annotation_columns) and not keyed_by_visit
    if keyed_by_visit and (
        {"total_foreground_duration", "page_end_reason"} & set(annotation_columns)
    ):
        annotation_join = "LEFT JOIN context_annotations ca ON ca.visit_id = v.id"
        if "total_foreground_duration" in annotation_columns:
            foreground_expr = "ca.total_foreground_duration"
        if "page_end_reason" in annotation_columns:
            page_end_expr = "ca.page_end_reason"

    try:
        rows = safe_execute(conn, _visits_query(foreground_expr, page_end_expr, annotation_join))
    except Exception as error:
        if not annotation_join:
            raise HistoryTableNotRead(
                f"the query on visits and urls failed: {_error_text(error)}"
            ) from error
        # A damaged context_annotations must not cost the visits (#9)
        try:
            rows = safe_execute(conn, _visits_query("NULL", "NULL", ""))
        except Exception as second_error:
            raise HistoryTableNotRead(
                "the query on visits and urls failed, also without context_annotations: "
                f"{_error_text(second_error)}"
            ) from second_error
        LOGGER.warning(
            "Chromium History %s: context_annotations could not be read (%s); "
            "visits read without foreground duration and page end reason",
            _database_file(conn),
            error,
        )
    if not_keyed_by_visit:
        LOGGER.warning(
            "Chromium History %s: context_annotations not read, visit_id is not its "
            "only key column or not an integer column; visits read without foreground "
            "duration and page end reason",
            _database_file(conn),
        )

    for row in rows:
        try:
            visit = _visit_from_row(row)
        except Exception as error:
            raise HistoryTableNotRead(
                f"a row of visits and urls could not be read: {type(error).__name__}: {error}"
            ) from error
        yield visit


def _visit_from_row(row: sqlite3.Row) -> HistoryVisit:
    """The visit of a row of the visits query."""
    visit_time_webkit = row["visit_time"]
    # The extractor computes with these values after the parser (the
    # transition with "&", the title in json.dumps, the url in the insert
    # into columns that refuse NULL): a value it cannot use ends the visits
    # here, not the whole file there (#208)
    if row["url"] is None:
        raise TypeError("url is NULL")
    transition = row["transition"] or 0
    if not isinstance(transition, int):
        raise TypeError(f"transition is {type(transition).__name__}, not an integer")
    title = row["title"]
    if isinstance(title, bytes):
        raise TypeError("title is a blob, not a text")
    return HistoryVisit(
        url=row["url"],
        title=title,
        visit_time=webkit_to_datetime(visit_time_webkit),
        visit_time_iso=webkit_to_iso(visit_time_webkit),
        visit_count=row["visit_count"],
        typed_count=row["typed_count"],
        from_visit=row["from_visit"] or 0,
        transition=transition,
        visit_duration_ms=row["visit_duration"] // 1000,  # μs → ms
        hidden=bool(row["hidden"]),
        url_id=row["url_id"],
        visit_id=row["visit_id"],
        foreground_duration_ms=_microseconds_to_ms(row["total_foreground_duration"]),
        page_end_reason=_integer_or_none(row["page_end_reason"]),
    )


def _visits_query(foreground_expr: str, page_end_expr: str, annotation_join: str) -> str:
    """The query of the visits; "NULL", "NULL", "" give the query without
    context_annotations."""
    # Join visits with urls to get per-visit records
    # visit_duration is in microseconds, convert to milliseconds
    return f"""
        SELECT
            u.id as url_id,
            u.url,
            u.title,
            u.visit_count,
            u.typed_count,
            COALESCE(u.hidden, 0) as hidden,
            v.id as visit_id,
            v.visit_time,
            v.from_visit,
            v.transition,
            COALESCE(v.visit_duration, 0) as visit_duration,
            {foreground_expr} as total_foreground_duration,
            {page_end_expr} as page_end_reason
        FROM visits v
        JOIN urls u ON v.url = u.id
        {annotation_join}
        WHERE v.visit_time > 0
        ORDER BY v.visit_time DESC
    """


def _database_file(conn: sqlite3.Connection) -> str:
    """File of the main database of the connection, for a log line."""
    try:
        for row in conn.execute("PRAGMA database_list").fetchall():
            if row[1] == "main":
                return str(row[2])
    except sqlite3.Error:
        pass
    return "(file not known)"


def _context_annotation_columns(conn: sqlite3.Connection) -> Dict[str, Tuple[str, int]]:
    """Columns of ``context_annotations``: name -> (declared type in upper
    case, "" when none is declared; ``pk`` field, 0: no key column, 1 or
    more: place in the key), both from ``PRAGMA table_info``; empty when the
    table is not there or its columns cannot be read."""
    if not table_exists(conn, "context_annotations"):
        return {}
    try:
        rows = conn.execute("PRAGMA table_info(context_annotations)").fetchall()
    except sqlite3.Error:
        return {}
    return {row[1]: (str(row[2] or "").upper(), row[5]) for row in rows}


def _integer_or_none(value: Any) -> Optional[int]:
    """The value if it is an integer, else None."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _microseconds_to_ms(value: Any) -> Optional[int]:
    """
    Microseconds to milliseconds, rounded toward zero as SQLite divides
    integers, so -1000000 gives -1000 and -1500 gives -1 (``//`` would
    give -2). None for a value that is not a number, and for a result
    outside the range of a 64-bit integer (SQLite cannot store it).
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        result = value // 1000 if value >= 0 else -(-value // 1000)
    elif isinstance(value, float) and math.isfinite(value):
        result = math.trunc(value / 1000)
    else:
        return None
    if not _INT64_MIN <= result <= _INT64_MAX:
        return None
    return result


_INT64_MIN = -(2 ** 63)
_INT64_MAX = 2 ** 63 - 1


def parse_history_urls(conn: sqlite3.Connection) -> Iterator[Dict[str, Any]]:
    """
    Parse Chromium History database URLs (aggregated, not per-visit).

    Use parse_history_visits() for forensically accurate per-visit records.
    This function returns URL-level aggregates (visit_count, last_visit_time).

    Args:
        conn: SQLite connection to History database

    Yields:
        Dict with url, title, visit_count, typed_count, last_visit_time_iso

    Raises:
        HistoryTableNotRead: The file has no table ``urls``, the check for
            it or the query on it failed, or a row could not be read (after
            the rows before it were yielded).
    """
    _require_tables(conn, "urls")

    query = """
        SELECT
            id,
            url,
            title,
            visit_count,
            typed_count,
            last_visit_time,
            hidden
        FROM urls
        WHERE last_visit_time > 0
        ORDER BY last_visit_time DESC
    """

    try:
        rows = safe_execute(conn, query)
    except Exception as error:
        raise HistoryTableNotRead(f"the query on urls failed: {_error_text(error)}") from error

    for row in rows:
        try:
            url = {
                "url_id": row["id"],
                "url": row["url"],
                "title": row["title"],
                "visit_count": row["visit_count"],
                "typed_count": row["typed_count"],
                "last_visit_time_iso": webkit_to_iso(row["last_visit_time"]),
                "hidden": bool(row["hidden"]),
            }
        except Exception as error:
            raise HistoryTableNotRead(
                f"a row of urls could not be read: {type(error).__name__}: {error}"
            ) from error
        yield url


def get_history_stats(conn: sqlite3.Connection) -> Dict[str, int]:
    """
    Get quick statistics from History database.

    Args:
        conn: SQLite connection to History database

    Returns:
        Dict with url_count, visit_count, download_count
    """
    stats = {
        "url_count": 0,
        "visit_count": 0,
        "download_count": 0,
    }

    if table_exists(conn, "urls"):
        rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM urls")
        stats["url_count"] = rows[0]["cnt"] if rows else 0

    if table_exists(conn, "visits"):
        rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM visits")
        stats["visit_count"] = rows[0]["cnt"] if rows else 0

    if table_exists(conn, "downloads"):
        rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM downloads")
        stats["download_count"] = rows[0]["cnt"] if rows else 0

    return stats


# =============================================================================
# Keyword Search Terms Parsing
# =============================================================================

def parse_keyword_search_terms(conn: sqlite3.Connection) -> Iterator[SearchTerm]:
    """
    Parse Chromium History database keyword_search_terms.

    The keyword_search_terms table stores user search queries typed into
    the omnibox (URL bar). High forensic value as it captures actual
    user intent/searches.

    Args:
        conn: SQLite connection to History database

    Yields:
        SearchTerm records ordered by visit time DESC

    Raises:
        HistoryTableNotRead: The file has no table ``keyword_search_terms``,
            the check for it or for ``urls`` failed, the query failed, or a
            row could not be read (after the rows before it were yielded).
            A table with no row yields nothing and raises nothing.

    Note:
        Requires joining with urls table to get timestamps.
        The keyword_id references the keyword (search engine) table.
    """
    _require_tables(conn, "keyword_search_terms")

    # Check if urls table exists for timestamp lookup
    try:
        has_urls = table_exists(conn, "urls")
    except SQLiteReadError as error:
        raise HistoryTableNotRead(f"the check for table urls failed: {_error_text(error)}") from error

    if has_urls:
        # Join with urls to get the search timestamp
        query = """
            SELECT
                kst.keyword_id,
                kst.url_id,
                kst.term,
                kst.normalized_term,
                u.url,
                u.last_visit_time
            FROM keyword_search_terms kst
            LEFT JOIN urls u ON kst.url_id = u.id
            ORDER BY u.last_visit_time DESC
        """
    else:
        # Fallback: no timestamp available
        query = """
            SELECT
                keyword_id,
                url_id,
                term,
                normalized_term,
                NULL as url,
                NULL as last_visit_time
            FROM keyword_search_terms
            ORDER BY keyword_id
        """

    queried = "keyword_search_terms and urls" if has_urls else "keyword_search_terms"
    try:
        rows = safe_execute(conn, query)
    except Exception as error:
        raise HistoryTableNotRead(f"the query on {queried} failed: {_error_text(error)}") from error

    for row in rows:
        try:
            term = _search_term_from_row(row)
        except Exception as error:
            raise HistoryTableNotRead(
                f"a row of {queried} could not be read: {type(error).__name__}: {error}"
            ) from error
        yield term


def _search_term_from_row(row: sqlite3.Row) -> SearchTerm:
    """The search term of a row of the keyword_search_terms query."""
    visit_time = row["last_visit_time"]
    return SearchTerm(
        term=row["term"] or "",
        normalized_term=row["normalized_term"],
        url=row["url"],
        search_time=webkit_to_datetime(visit_time) if visit_time else None,
        search_time_iso=webkit_to_iso(visit_time) if visit_time else None,
        keyword_id=row["keyword_id"] or 0,
        url_id=row["url_id"] or 0,
    )


def get_search_terms_stats(conn: sqlite3.Connection) -> Dict[str, int]:
    """Get quick statistics from keyword_search_terms table."""
    stats = {"search_count": 0, "unique_terms": 0}

    if not table_exists(conn, "keyword_search_terms"):
        return stats

    rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM keyword_search_terms")
    stats["search_count"] = rows[0]["cnt"] if rows else 0

    rows = safe_execute(conn, "SELECT COUNT(DISTINCT normalized_term) as cnt FROM keyword_search_terms")
    stats["unique_terms"] = rows[0]["cnt"] if rows else 0

    return stats


# =============================================================================
# Path Utilities (re-exported from chromium/_parsers.py)
# =============================================================================
# Path utilities moved to chromium/_parsers.py as they are Chromium-wide.
# These re-exports maintain backward compatibility for direct imports.

from .._parsers import extract_profile_from_path, detect_browser_from_path
