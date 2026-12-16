"""
The time of a picture, worked out from all its finds (issue #193).

``images`` has one row per picture (evidence and SHA-256). Its ``ts_utc`` is
written by the extractor that ingested the picture first, and only the
browser caches give one, so it depends on the order of the ingestions. It is
still written but no longer read by the views. Every find of the picture is
a row of ``image_discoveries``; the time is worked out from them, never
stored, by a fixed rule:

1. the time of its cache entry: the earliest ``cache_response_time`` of a
   browser cache find (``CACHE_URL_SOURCES``), compared as a time
   (``julianday``), equal times by their text. A value SQLite cannot read as
   a time is passed over. The value is given as it is stored (ISO 8601 UTC).
2. otherwise the modified time of its file: the earliest ``fs_mtime_epoch``
   of a Filesystem Images find, written as ISO 8601 UTC
   (``YYYY-MM-DDTHH:MM:SS+00:00``, with milliseconds when the stored time has
   a fraction of a second).
3. otherwise none: a carved picture, a favicon, a thumbnail and the other
   finds give no time.

Every view says which kind of time it shows (``kind``). The time is an SQL
expression, so that a page of the Images tab is read and sorted by one query
and every case shows it without a new extraction. The stored values are only
read.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
import math
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

from .image_names import CACHE_URL_SOURCES, FILE_SYSTEM_SOURCE

__all__ = [
    "TIME_FROM_CACHE_ENTRY",
    "TIME_FROM_FILE_MODIFIED",
    "TIME_KIND_LABELS",
    "ImageTimeSql",
    "NO_IMAGE_TIME",
    "image_time_sql",
    "image_time_sql_for",
    "image_time_label",
    "get_image_time",
    "file_time_text",
]

# Kinds of the time of a picture
TIME_FROM_CACHE_ENTRY = "cache_entry"
TIME_FROM_FILE_MODIFIED = "file_modified"

# What a view says about the kind of time
TIME_KIND_LABELS: Dict[str, str] = {
    TIME_FROM_CACHE_ENTRY: "Cache entry time",
    TIME_FROM_FILE_MODIFIED: "File modified time",
}


def image_time_label(kind: Optional[str]) -> str:
    """The label of a kind of time; empty for none or an unknown kind."""
    if not kind:
        return ""
    return TIME_KIND_LABELS.get(kind, "")


def _finds(alias: str) -> str:
    """SQL: the finds of the picture of the ``images`` row ``alias``."""
    return (
        "FROM image_discoveries d "
        f"WHERE d.evidence_id = {alias}.evidence_id AND d.image_id = {alias}.id"
    )


# A cache find whose time SQLite can read. The time must begin with a year
# and a hyphen: julianday() takes a bare number as a Julian day number
# ('0' is a day in 4713 BC), which no extractor writes.
_CACHE_FIND = (
    "d.discovered_by IN ({sources}) AND d.cache_response_time IS NOT NULL "
    "AND d.cache_response_time GLOB '[0-9][0-9][0-9][0-9]-*' "
    "AND julianday(d.cache_response_time) IS NOT NULL"
).format(sources=", ".join(f"'{source}'" for source in CACHE_URL_SOURCES))

_CACHE_ORDER = "julianday(d.cache_response_time), d.cache_response_time"

# The modified time of a file as ISO 8601 UTC; NULL for a value strftime
# cannot write (out of range)
_MTIME_TEXT = (
    "strftime(CASE WHEN d.fs_mtime_epoch = CAST(d.fs_mtime_epoch AS INTEGER) "
    "THEN '%Y-%m-%dT%H:%M:%S' ELSE '%Y-%m-%dT%H:%M:%f' END, "
    "d.fs_mtime_epoch, 'unixepoch') || '+00:00'"
)

_FILE_FIND = (
    f"d.discovered_by = '{FILE_SYSTEM_SOURCE}' AND d.fs_mtime_epoch IS NOT NULL "
    f"AND ({_MTIME_TEXT}) IS NOT NULL"
)


def _cache_time(alias: str) -> str:
    return (
        f"(SELECT d.cache_response_time {_finds(alias)} AND {_CACHE_FIND} "
        f"ORDER BY {_CACHE_ORDER} LIMIT 1)"
    )


def _cache_source(alias: str) -> str:
    return (
        f"(SELECT d.discovered_by {_finds(alias)} AND {_CACHE_FIND} "
        f"ORDER BY {_CACHE_ORDER}, d.discovered_by LIMIT 1)"
    )


def _file_time(alias: str) -> str:
    return (
        f"(SELECT {_MTIME_TEXT} {_finds(alias)} AND {_FILE_FIND} "
        "ORDER BY d.fs_mtime_epoch LIMIT 1)"
    )


_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def file_time_text(epoch: Any) -> Optional[str]:
    """A time of a file (Unix time) as the rule writes it (``_MTIME_TEXT``).

    ISO 8601 UTC with ``+00:00``; with milliseconds (rounded, as SQLite does)
    when the value has a fraction of a second. None for no value, a value
    that is not a number and a value outside the years 1 to 9999.
    """
    if epoch is None or isinstance(epoch, bool):
        return None
    try:
        value = float(epoch)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None
    try:
        moment = _UNIX_EPOCH + timedelta(milliseconds=math.floor(value * 1000 + 0.5))
    except OverflowError:
        return None
    if value == int(value):
        return moment.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00"
    return f"{moment.strftime('%Y-%m-%dT%H:%M:%S')}.{moment.microsecond // 1000:03d}+00:00"


@dataclass(frozen=True)
class ImageTimeSql:
    """SQL expressions for a row of ``images`` under an alias.

    Attributes:
        time: the time of the picture (ISO 8601 text), NULL without one
        kind: ``TIME_FROM_CACHE_ENTRY``, ``TIME_FROM_FILE_MODIFIED`` or NULL
        source: the ``discovered_by`` of the find that gave the time, NULL
            without a time
        sort_key: the time as a number (``julianday``) for an order, NULL
            without a time
    """

    time: str
    kind: str
    source: str
    sort_key: str


# For a query that needs no time (a count): every expression is NULL
NO_IMAGE_TIME = ImageTimeSql(time="NULL", kind="NULL", source="NULL", sort_key="NULL")


def image_time_sql(alias: str = "i") -> ImageTimeSql:
    """The expressions for a database that has ``image_discoveries``."""
    cache = _cache_time(alias)
    file = _file_time(alias)
    time = f"COALESCE({cache}, {file})"
    return ImageTimeSql(
        time=time,
        kind=(
            f"CASE WHEN {cache} IS NOT NULL THEN '{TIME_FROM_CACHE_ENTRY}' "
            f"WHEN {file} IS NOT NULL THEN '{TIME_FROM_FILE_MODIFIED}' END"
        ),
        source=(
            f"CASE WHEN {cache} IS NOT NULL THEN {_cache_source(alias)} "
            f"WHEN {file} IS NOT NULL THEN '{FILE_SYSTEM_SOURCE}' END"
        ),
        sort_key=f"julianday({time})",
    )


def _has_discoveries(conn: sqlite3.Connection) -> bool:
    try:
        return bool(conn.execute("PRAGMA table_info(image_discoveries)").fetchall())
    except sqlite3.Error:
        return False


def image_time_sql_for(conn: sqlite3.Connection, alias: str = "i") -> ImageTimeSql:
    """The expressions for the database of ``conn``.

    A database that was not opened by the application may have no
    ``image_discoveries``: the time is then the stored ``ts_utc``, of no
    known kind.
    """
    if not _has_discoveries(conn):
        return ImageTimeSql(
            time=f"{alias}.ts_utc",
            kind="NULL",
            source="NULL",
            sort_key=f"julianday({alias}.ts_utc)",
        )
    return image_time_sql(alias)


def get_image_time(
    conn: sqlite3.Connection, evidence_id: int, image_id: int
) -> Optional[Tuple[Optional[str], Optional[str]]]:
    """``(time, kind)`` of one picture, both None without a time; None if there is no such row."""
    times = image_time_sql_for(conn, "i")
    row = conn.execute(
        f"SELECT {times.time}, {times.kind} FROM images i WHERE i.evidence_id = ? AND i.id = ?",
        (evidence_id, image_id),
    ).fetchone()
    if row is None:
        return None
    return row[0], row[1]
