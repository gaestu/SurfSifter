"""
Firefox database parsing utilities.

Pure functions for parsing Firefox SQLite databases:
- places.sqlite: History (moz_historyvisits + moz_places)
- places.sqlite: Bookmarks (moz_bookmarks + moz_places)
- cookies.sqlite: Cookies (moz_cookies)

Firefox uses PRTime timestamps (microseconds since 1970-01-01).
All parsers return dataclasses with typed fields.

Usage:
    from extractors.browser.firefox._parsers import (
        parse_history_visits,
        parse_cookies,
        parse_bookmarks,
    )
"""

from __future__ import annotations

import json
import sqlite3
import struct
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

from core.database.helpers.sql_utils import SQLITE_INT_MAX, SQLITE_INT_MIN
from extractors._shared.sqlite_helpers import open_copy_readonly
from extractors._shared.timestamps import prtime_to_iso, unix_milliseconds_to_iso, unix_to_iso
from extractors._shared.unread_json import JsonEntry, json_object, json_type, read_entries
from extractors._shared.unread_parts import (
    PartNotRead,
    TextLimit,
    UnreadParts,
    column_list,
    has_table,
    id_key,
    open_copy,
    read_all,
    read_rows,
    require_tables,
    table_columns,
    value_not_read,
)


# =============================================================================
# Constants
# =============================================================================

# Firefox visit_type mapping (from Mozilla source: toolkit/components/places)
# https://searchfox.org/mozilla-central/source/toolkit/components/places/nsINavHistoryService.idl
FIREFOX_VISIT_TYPES: Dict[int, str] = {
    1: "link",                    # TRANSITION_LINK - User clicked a link
    2: "typed",                   # TRANSITION_TYPED - User typed URL in address bar
    3: "bookmark",                # TRANSITION_BOOKMARK - Navigation from bookmark
    4: "embed",                   # TRANSITION_EMBED - Subframe navigation
    5: "redirect_permanent",      # TRANSITION_REDIRECT_PERMANENT - 301 redirect
    6: "redirect_temporary",      # TRANSITION_REDIRECT_TEMPORARY - 302/307 redirect
    7: "download",                # TRANSITION_DOWNLOAD - Download link
    8: "framed_link",             # TRANSITION_FRAMED_LINK - Link in subframe
    9: "reload",                  # TRANSITION_RELOAD - Page reload
}


def get_visit_type_label(visit_type: int) -> str:
    """Convert Firefox visit_type integer to human-readable label."""
    return FIREFOX_VISIT_TYPES.get(visit_type, f"unknown_{visit_type}")


# =============================================================================
# History Dataclasses
# =============================================================================


@dataclass
class FirefoxVisit:
    """Single visit record from Firefox history."""

    url: str
    title: Optional[str]
    visit_time_utc: Optional[str]  # ISO 8601
    visit_count: int
    typed: int  # 1 if URL was typed, 0 otherwise
    last_visit_time_utc: Optional[str]  # ISO 8601 (URL-level aggregate)

    # Visit-level details
    from_visit: Optional[int]  # Referrer visit ID
    visit_type: int  # 1=link, 2=typed, 3=bookmark, etc.

    # Raw timestamp for forensic purposes
    visit_date_raw: int  # PRTime (microseconds since 1970)

    # Fields with defaults (must come after required fields)
    visit_type_label: str = ""  # Human-readable visit type
    frecency: int = 0  # Firefox importance score
    hidden: bool = False  # Internal/redirect URL indicator
    typed_input: Optional[str] = None  # What user typed from moz_inputhistory


@dataclass
class FirefoxHistoryStats:
    """Statistics from a Firefox history file."""

    visit_count: int = 0
    unique_urls: int = 0
    earliest_visit: Optional[str] = None  # ISO 8601
    latest_visit: Optional[str] = None  # ISO 8601


# =============================================================================
# Cookie Dataclasses
# =============================================================================


@dataclass
class FirefoxCookie:
    """Single cookie record from Firefox."""

    name: str
    value: Optional[str]
    domain: str
    path: Optional[str]

    # Timestamps (ISO 8601)
    expires_utc: Optional[str]
    creation_utc: Optional[str]
    last_access_utc: Optional[str]

    # Flags; None: not in the file, or the value could not be read
    is_secure: Optional[bool]
    is_httponly: Optional[bool]
    samesite: Optional[str]  # "None", "Lax", "Strict", "unset"

    # Firefox cookies are NOT encrypted (unlike Chromium)
    encrypted: bool = False

    # Firefox originAttributes (container tabs, private browsing, FPI, state partitioning)
    # Raw string from Firefox (e.g., "^userContextId=1&privateBrowsingId=0")
    origin_attributes: Optional[str] = None
    # Parsed components
    user_context_id: Optional[int] = None  # Container tab ID (0=default, 1+=containers)
    private_browsing_id: Optional[int] = None  # 0=normal, 1=private browsing
    first_party_domain: Optional[str] = None  # FPI partitioning domain
    partition_key: Optional[str] = None  # State partitioning key

    # Raw SameSite value for forensic preservation
    samesite_raw: Optional[int] = None


@dataclass
class FirefoxCookieStats:
    """Statistics from a Firefox cookies file."""

    cookie_count: int = 0
    unique_domains: int = 0
    secure_count: int = 0
    httponly_count: int = 0


# =============================================================================
# Bookmark Dataclasses
# =============================================================================


@dataclass
class FirefoxBookmark:
    """Single bookmark record from Firefox."""

    url: str
    title: Optional[str]
    folder_path: str  # Human-readable path like "Bookmarks Menu/Tech"
    guid: Optional[str]

    # Timestamps (ISO 8601)
    date_added_utc: Optional[str]
    date_modified_utc: Optional[str]

    # Type: url, folder, separator
    bookmark_type: str = "url"


@dataclass
class FirefoxBookmarkStats:
    """Statistics from a Firefox bookmarks extraction."""

    bookmark_count: int = 0
    folder_count: int = 0


# =============================================================================
# History Parsing
# =============================================================================


def _load_inputhistory(conn: sqlite3.Connection) -> Dict[int, str]:
    """
    Load moz_inputhistory data for typed URL autocomplete context.

    moz_inputhistory tracks what users typed in the address bar that led
    to URL selection. Forensically valuable for showing user intent.

    Args:
        conn: SQLite connection to places.sqlite

    Returns:
        Dict mapping place_id -> most frequent typed input
    """
    inputhistory: Dict[int, str] = {}

    try:
        cursor = conn.cursor()

        # Check if table exists
        cursor.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='moz_inputhistory'"
        )
        if not cursor.fetchone():
            return inputhistory

        # Get most frequently used input for each place_id
        # (same URL may have multiple typed inputs)
        cursor.execute("""
            SELECT place_id, input, use_count
            FROM moz_inputhistory
            ORDER BY place_id, use_count DESC
        """)

        for row in cursor:
            place_id = row[0]
            typed_input = row[1]
            # Keep only the most frequently used input per place_id
            if place_id not in inputhistory:
                inputhistory[place_id] = typed_input

    except sqlite3.Error:
        pass  # Table may not exist in older Firefox versions

    return inputhistory


def parse_history_visits(db_path: Path) -> Iterator[FirefoxVisit]:
    """
    Parse Firefox history visits from places.sqlite.

    Joins moz_historyvisits with moz_places to get per-visit records,
    not just per-URL aggregates. This ensures timeline accuracy.

    Also loads moz_inputhistory for typed URL autocomplete context,
    which shows what the user actually typed in the address bar.

    Args:
        db_path: Path to places.sqlite

    Yields:
        FirefoxVisit records ordered by visit_date DESC
    """
    try:
        conn = open_copy_readonly(db_path)
        conn.row_factory = sqlite3.Row
    except sqlite3.Error:
        return

    try:
        cursor = conn.cursor()

        # Check if tables exist
        cursor.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name IN ('moz_places', 'moz_historyvisits')"
        )
        tables = {row[0] for row in cursor.fetchall()}

        if not tables.issuperset({'moz_places', 'moz_historyvisits'}):
            return

        # Load typed input history for URL context
        inputhistory = _load_inputhistory(conn)

        # Join visits with places for per-visit records
        # Include frecency and hidden for forensic context
        cursor.execute("""
            SELECT
                p.id AS place_id,
                p.url,
                p.title,
                p.visit_count,
                p.typed,
                p.last_visit_date,
                p.frecency,
                p.hidden,
                v.visit_date,
                v.from_visit,
                v.visit_type
            FROM moz_historyvisits v
            JOIN moz_places p ON v.place_id = p.id
            WHERE v.visit_date IS NOT NULL
            ORDER BY v.visit_date DESC
        """)

        for row in cursor:
            visit_time = prtime_to_iso(row["visit_date"]) if row["visit_date"] else None
            last_visit = prtime_to_iso(row["last_visit_date"]) if row["last_visit_date"] else None
            visit_type = row["visit_type"] or 1
            place_id = row["place_id"]

            yield FirefoxVisit(
                url=row["url"],
                title=row["title"],
                visit_time_utc=visit_time,
                visit_count=row["visit_count"] or 0,
                typed=row["typed"] or 0,
                last_visit_time_utc=last_visit,
                from_visit=row["from_visit"],
                visit_type=visit_type,
                visit_type_label=get_visit_type_label(visit_type),
                visit_date_raw=row["visit_date"],
                frecency=row["frecency"] or 0,
                hidden=bool(row["hidden"]),
                typed_input=inputhistory.get(place_id),
            )
    finally:
        conn.close()


def get_history_stats(db_path: Path) -> FirefoxHistoryStats:
    """
    Get statistics from Firefox places.sqlite without full parsing.

    Args:
        db_path: Path to places.sqlite

    Returns:
        FirefoxHistoryStats with counts and date range
    """
    stats = FirefoxHistoryStats()

    try:
        conn = open_copy_readonly(db_path)
        conn.row_factory = sqlite3.Row
    except sqlite3.Error:
        return stats

    try:
        cursor = conn.cursor()

        # Count visits
        cursor.execute("SELECT COUNT(*) FROM moz_historyvisits")
        stats.visit_count = cursor.fetchone()[0]

        # Count unique URLs
        cursor.execute("SELECT COUNT(DISTINCT place_id) FROM moz_historyvisits")
        stats.unique_urls = cursor.fetchone()[0]

        # Date range
        cursor.execute("SELECT MIN(visit_date), MAX(visit_date) FROM moz_historyvisits")
        row = cursor.fetchone()
        if row[0]:
            stats.earliest_visit = prtime_to_iso(row[0])
        if row[1]:
            stats.latest_visit = prtime_to_iso(row[1])
    except sqlite3.Error:
        pass
    finally:
        conn.close()

    return stats


# =============================================================================
# Cookie Parsing
# =============================================================================


# SameSite mapping (Firefox stores as integer)
# https://searchfox.org/mozilla-central/source/netwerk/cookie/nsICookie.idl
SAMESITE_MAP: Dict[int, str] = {
    0: "None",    # SAMESITE_NONE - Cross-site allowed
    1: "Lax",     # SAMESITE_LAX - Cross-site on navigation
    2: "Strict",  # SAMESITE_STRICT - Same-site only
    256: "unset",  # SAMESITE_UNSET - The site gave no SameSite attribute
}


def _stored_integer(text: str) -> Optional[int]:
    """The integer of a text; None for one that is none or that SQLite cannot
    store (the text itself is stored in full)."""
    try:
        number = int(text)
    except ValueError:
        return None
    return number if SQLITE_INT_MIN <= number <= SQLITE_INT_MAX else None


def _parse_origin_attributes(origin_attrs: Optional[str]) -> Dict[str, Any]:
    """
    Parse Firefox originAttributes string into components.

    Firefox stores originAttributes as a caret-prefixed query string:
    - "^userContextId=1&privateBrowsingId=0"
    - "^firstPartyDomain=example.com"
    - "^partitionKey=(https,example.com)"

    Components:
    - userContextId: Container tab ID (0=default, 1+=containers like Personal/Work/Banking)
    - privateBrowsingId: Private browsing indicator (0=normal, 1=private)
    - firstPartyDomain: First-Party Isolation domain (FPI)
    - partitionKey: State Partitioning key for cross-site tracking protection

    Args:
        origin_attrs: Raw originAttributes string from moz_cookies

    Returns:
        Dict with parsed components (user_context_id, private_browsing_id,
        first_party_domain, partition_key)
    """
    result: Dict[str, Any] = {
        "user_context_id": None,
        "private_browsing_id": None,
        "first_party_domain": None,
        "partition_key": None,
    }

    if not origin_attrs:
        return result

    # Strip leading caret if present
    attrs = origin_attrs.lstrip("^")
    if not attrs:
        return result

    # Parse as query string (key=value&key=value)
    for pair in attrs.split("&"):
        if "=" not in pair:
            continue
        key, value = pair.split("=", 1)

        if key == "userContextId":
            result["user_context_id"] = _stored_integer(value)
        elif key == "privateBrowsingId":
            result["private_browsing_id"] = _stored_integer(value)
        elif key == "firstPartyDomain":
            result["first_party_domain"] = value if value else None
        elif key == "partitionKey":
            result["partition_key"] = value if value else None

    return result


# lastAccessed came with version 2 of the database, creationTime with 4 and
# sameSite with 9, originAttributes with 6 (netwerk/cookie/
# CookiePersistentStorage.cpp). One that is not in the file is read as NULL.
_COOKIE_NUMBERS = ("expiry", "isSecure", "isHttpOnly", "sameSite", "creationTime", "lastAccessed")

# Since this version of the database expiry is in milliseconds
_EXPIRY_IN_MILLISECONDS = 16


def parse_cookies(db_path: Path, *, unread: Optional[UnreadParts] = None) -> Iterator[FirefoxCookie]:
    """
    Parse Firefox cookies from cookies.sqlite.

    Handles both moz_cookies (modern) and cookies (older) table names.
    Extracts originAttributes for container tabs, private browsing, and
    First-Party Isolation context when available.

    Args:
        db_path: Path to cookies.sqlite
        unread: Takes the rows and values that could not be read (#233).
            Without it they raise ``PartNotRead``.

    Yields:
        FirefoxCookie records with parsed originAttributes

    Raises:
        PartNotRead: The file could not be opened, has neither table or no
            column for the host, the query failed, or reading stopped after
            some rows. An empty table yields nothing and raises nothing.
    """
    with open_copy(db_path) as conn:
        table = "moz_cookies" if has_table(conn, "moz_cookies") else "cookies"
        if table == "cookies" and not has_table(conn, "cookies"):
            raise PartNotRead("the file has no table moz_cookies and no table cookies")

        columns = table_columns(conn, table)
        if columns.isdisjoint(("host", "basedomain")):
            raise PartNotRead(f"the table {table} has no column host")
        try:
            [version] = conn.execute("PRAGMA user_version").fetchone()
        except sqlite3.Error as error:
            raise PartNotRead(f"the version of the database could not be read: {error}") from error
        selected = column_list(
            columns, ("host", "path", "originAttributes", *_COOKIE_NUMBERS), older={"host": ("baseDomain",)}
        )
        yield from read_rows(
            conn,
            f"SELECT name, value, {selected} FROM {table}",
            table,
            partial(_cookie_from_row, expiry_to_iso=(
                unix_milliseconds_to_iso if version >= _EXPIRY_IN_MILLISECONDS else unix_to_iso
            )),
            texts=("name", "host"),
            side_texts=("value", "path", "originattributes"),
            side_numbers=[name.lower() for name in _COOKIE_NUMBERS],
            limit=TextLimit.of(conn), unread=unread, part="cookies",
        )


def _cookie_from_row(row: Dict[str, Any], *, expiry_to_iso: Callable[[Any], Optional[str]]) -> FirefoxCookie:
    for name in ("name", "host"):
        if row[name] is None:
            raise TypeError(f"{name} is NULL")
    samesite = row["samesite"]
    return FirefoxCookie(
        name=row["name"],
        value=row["value"],
        domain=row["host"],
        path=row["path"],
        expires_utc=expiry_to_iso(row["expiry"]),
        creation_utc=prtime_to_iso(row["creationtime"]),
        last_access_utc=prtime_to_iso(row["lastaccessed"]),
        is_secure=None if row["issecure"] is None else bool(row["issecure"]),
        is_httponly=None if row["ishttponly"] is None else bool(row["ishttponly"]),
        samesite=None if samesite is None else SAMESITE_MAP.get(samesite, f"unknown_{samesite}"),
        samesite_raw=samesite,
        encrypted=False,  # Firefox never encrypts cookies
        origin_attributes=row["originattributes"],
        **_parse_origin_attributes(row["originattributes"]),
    )


def get_cookie_stats(db_path: Path) -> FirefoxCookieStats:
    """
    Get statistics from Firefox cookies.sqlite without full parsing.

    Args:
        db_path: Path to cookies.sqlite

    Returns:
        FirefoxCookieStats with counts
    """
    stats = FirefoxCookieStats()

    try:
        conn = open_copy_readonly(db_path)
    except sqlite3.Error:
        return stats

    try:
        cursor = conn.cursor()

        # Find table name
        cursor.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name IN ('moz_cookies', 'cookies')"
        )
        tables = [row[0] for row in cursor.fetchall()]
        table_name = "moz_cookies" if "moz_cookies" in tables else "cookies" if tables else None

        if not table_name:
            return stats

        # Get columns
        cursor.execute(f"PRAGMA table_info({table_name})")
        columns = {row[1] for row in cursor.fetchall()}
        domain_col = "host" if "host" in columns else "baseDomain"

        # Count cookies
        cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
        stats.cookie_count = cursor.fetchone()[0]

        # Count unique domains
        cursor.execute(f"SELECT COUNT(DISTINCT {domain_col}) FROM {table_name}")
        stats.unique_domains = cursor.fetchone()[0]

        # Count secure cookies
        if "isSecure" in columns:
            cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE isSecure = 1")
            stats.secure_count = cursor.fetchone()[0]

        # Count httponly cookies
        if "isHttpOnly" in columns:
            cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE isHttpOnly = 1")
            stats.httponly_count = cursor.fetchone()[0]
    except sqlite3.Error:
        pass
    finally:
        conn.close()

    return stats


# =============================================================================
# Bookmark Parsing
# =============================================================================


# Names of the folders every profile has; the root of the tree has none
_FOLDER_NAMES = {
    "menu": "Bookmarks Menu",
    "toolbar": "Bookmarks Toolbar",
    "unfiled": "Other Bookmarks",
    "mobile": "Mobile Bookmarks",
}


# Levels of folders in a folder path. No profile has as many; the paths of a
# file made for it would take hours and gigabytes
MAX_FOLDER_LEVELS = 100


def _folder_name(title: Optional[str]) -> str:
    return _FOLDER_NAMES.get(title.lower(), title) if title else ""


# moz_bookmarks.type
_TYPE_BOOKMARK = 1
_TYPE_FOLDER = 2
# Folder, separator, and the folder of an add-on (Firefox < 4)
_OTHER_TYPES = (_TYPE_FOLDER, 3, 4)

# The columns moz_bookmarks has since Firefox 3; guid came with Firefox 4
_BOOKMARK_COLUMNS = ("type", "title", "parent", "dateAdded", "lastModified")


def parse_bookmarks(db_path: Path, *, unread: Optional[UnreadParts] = None) -> Iterator[FirefoxBookmark]:
    """
    Parse Firefox bookmarks from places.sqlite.

    Joins moz_bookmarks with moz_places to get URLs.
    Builds folder hierarchy for human-readable paths. The folders and the
    bookmarks are read independently (#233): bookmarks whose folders cannot
    be read are given without a folder path.

    Args:
        db_path: Path to places.sqlite
        unread: Takes the rows, values and folders that could not be read.
            Without it they raise ``PartNotRead``.

    Yields:
        FirefoxBookmark records

    Raises:
        PartNotRead: The file could not be opened, has not both tables, the
            query failed, or reading stopped after some rows. A file without
            a bookmark yields nothing and raises nothing.
    """
    with open_copy(db_path) as conn:
        require_tables(conn, "moz_bookmarks", "moz_places")
        part = "folders of the bookmarks"
        limit = TextLimit.of(conn)
        folders = dict(read_all(_folder_rows(conn, limit, unread, part), part, unread))
        all_folders = unread is None or not unread.has(part)

        def bookmark(row: Dict[str, Any]) -> FirefoxBookmark:
            if row["type"] != _TYPE_BOOKMARK:
                raise ValueError(
                    f"type {row['type']} is not known" if isinstance(row["type"], int)
                    else f"type is {type(row['type']).__name__}, not a number"
                )
            if row["has_long_url"]:
                [row["url"]] = read_rows(
                    conn, "SELECT url FROM moz_places WHERE id = :page AND rowid = :page", "moz_places",
                    lambda page: page["url"], {"page": row["fk"]}, texts=("url",), limit=limit,
                )
            if not row["url"]:
                raise ValueError("the bookmark has no URL in moz_places")
            names, error = _folder_names(folders, row["parent"])
            if row["no_parent"]:
                error = ValueError("the bookmark has no folder")
            if all_folders and error is not None:
                value_not_read(error, "bookmarks", unread)
            try:
                path = limit.join("/", names)
            except ValueError as too_much:
                value_not_read(too_much, "bookmarks", unread)
                path = ""
            return FirefoxBookmark(
                url=row["url"],
                title=row["title"] or "",
                folder_path=path,
                guid=row["guid"],
                date_added_utc=prtime_to_iso(row["dateadded"]),
                date_modified_utc=prtime_to_iso(row["lastmodified"]),
                bookmark_type="url",
            )

        guid = column_list(table_columns(conn, "moz_bookmarks"), ("guid",), of="b")
        # SQLite sorts the rows with all their values in a temporary file. A
        # long URL is read afterwards: many bookmarks can have the same. The
        # length is that of the bytes, a text's ends at its first NUL
        long_url = "length(CAST(p.url AS BLOB)) > 2000"
        yield from read_rows(
            conn,
            f"""
            SELECT {", ".join(f"b.{name} AS {name}" for name in _BOOKMARK_COLUMNS)}, {guid}, b.fk AS fk,
                CASE WHEN NOT {long_url} THEN p.url END AS url, {long_url} AS has_long_url,
                b.parent IS NULL AS no_parent
            FROM moz_bookmarks b
            LEFT JOIN moz_places p ON p.id = b.fk AND p.rowid = b.fk
            WHERE b.type IS NULL OR b.type NOT IN ({', '.join(map(str, _OTHER_TYPES))})
            """,
            "moz_bookmarks and moz_places",
            bookmark,
            order_by="b.parent, b.position",
            texts=("url",), side_texts=("title", "guid"),
            side_numbers=("parent", "dateadded", "lastmodified"),
            limit=limit, unread=unread, part="bookmarks",
        )


# Id of a folder -> (its name, id of the folder above)
_Folders = Dict[str, Tuple[str, Optional[int]]]


def _folder_rows(
    conn: sqlite3.Connection, limit: TextLimit, unread: Optional[UnreadParts], part: str
) -> Iterator[Tuple[str, Tuple[str, Optional[int]]]]:
    return read_rows(
        conn,
        f"SELECT id, title, parent FROM moz_bookmarks WHERE type = {_TYPE_FOLDER}",
        "moz_bookmarks",
        lambda row: (id_key(row["id"]), (_folder_name(row["title"]), row["parent"])),
        side_texts=("title",), side_numbers=("parent",),
        limit=limit, unread=unread, part=part,
    )


def _folder_names(folders: _Folders, folder_id: Optional[int]) -> Tuple[List[str], Optional[Exception]]:
    """The names in the path of a folder, and what is wrong with it when it
    does not begin at the root (the folder above it is 0)."""
    names: List[str] = []
    for _ in range(MAX_FOLDER_LEVELS):
        if not folder_id or id_key(folder_id) not in folders:
            break
        name, folder_id = folders[id_key(folder_id)]
        if name:
            names.append(name)
    error = None
    if folder_id:
        error = ValueError(
            f"the bookmark is below more than {MAX_FOLDER_LEVELS} folders" if id_key(folder_id) in folders
            else "a folder above the bookmark is not in moz_bookmarks"
        )
    return names[::-1], error


def get_bookmark_stats(db_path: Path) -> FirefoxBookmarkStats:
    """
    Get statistics from Firefox places.sqlite bookmarks without full parsing.

    Args:
        db_path: Path to places.sqlite

    Returns:
        FirefoxBookmarkStats with counts
    """
    stats = FirefoxBookmarkStats()

    try:
        conn = open_copy_readonly(db_path)
    except sqlite3.Error:
        return stats

    try:
        cursor = conn.cursor()

        # Count bookmarks (type=1)
        cursor.execute("SELECT COUNT(*) FROM moz_bookmarks WHERE type = 1")
        stats.bookmark_count = cursor.fetchone()[0]

        # Count folders (type=2)
        cursor.execute("SELECT COUNT(*) FROM moz_bookmarks WHERE type = 2")
        stats.folder_count = cursor.fetchone()[0]
    except sqlite3.Error:
        pass
    finally:
        conn.close()

    return stats


# =============================================================================
# Bookmark Backup Parsing (jsonlz4)
# =============================================================================


# The text of a bookmark backup or of a search.json is far below this; the
# size is written in the file and is not trusted. A file that is large itself
# may have more, see largest_decompressed
MAX_MOZLZ4_JSON_BYTES = 64 * 1024 * 1024

# An object or list of the JSON takes about a hundred bytes of memory, however
# short its text is. A text may have this many, or one for every 16 bytes if
# that is more: real session and search files have 40 bytes and more for each
_MAX_JSON_NODES = 8_000_000
_BYTES_PER_JSON_NODE = 16

MOZLZ4_MAGIC = b"mozLz40\x00"


def largest_decompressed(file_size: int, most: int = MAX_MOZLZ4_JSON_BYTES) -> int:
    """
    ``most`` bytes, or 8 times the size of the file if that is more: the files
    of a real profile have 2 to 4 times their size. One with more than ``most``
    that is compressed to less than an eighth is refused, healthy or not.
    """
    return max(most, 8 * file_size)


def decompressed_limit(file_size: int, *, most: int = MAX_MOZLZ4_JSON_BYTES) -> int:
    """
    The most bytes a session or settings file may have decompressed: 32 times
    its size, at least 16 MB, and not more than ``largest_decompressed``. One
    with thousands of tabs can have 20 times its size. A small file can be made
    that says 250 times, and what it holds takes gigabytes.
    """
    return min(max(16 * 1024 * 1024, 32 * file_size), largest_decompressed(file_size, most))


def load_mozlz4_json(content: bytes, *, errors: str = "strict", limit: Optional[int] = None) -> Any:
    """
    What a JSON file in Mozilla LZ4 format holds.

    ``errors`` says what becomes of bytes that are not UTF-8, as in
    ``bytes.decode``. Raises ``ValueError`` for everything that is wrong with
    the file, also when it says that it has more than ``limit`` bytes
    decompressed (``largest_decompressed`` when none is given).
    """
    if limit is None:
        limit = largest_decompressed(len(content))
    if content.startswith(MOZLZ4_MAGIC) and len(content) >= 12:
        size = struct.unpack_from("<I", content, 8)[0]
        if size > limit:
            raise ValueError(f"the decompressed file would exceed the {limit} byte safety limit")
    data = decompress_mozlz4(content)
    most_nodes = max(_MAX_JSON_NODES, len(data) // _BYTES_PER_JSON_NODE)
    if data.count(b"[") + data.count(b"{") > most_nodes:
        raise ValueError(f"the JSON text has more than {most_nodes} objects and lists")
    try:
        return json.loads(data.decode("utf-8-sig", errors=errors))
    except RecursionError as exc:
        raise ValueError("the JSON text is nested too deep") from exc


def decompress_mozlz4(data: bytes) -> bytes:
    """
    Decompress Mozilla LZ4 format data.

    Mozilla uses a custom LZ4 variant with "mozLz40\x00" magic header.
    The actual LZ4 compressed data follows the 8-byte header.

    Args:
        data: Raw bytes from a .jsonlz4 file

    Returns:
        Decompressed bytes

    Raises:
        ValueError: If magic header is invalid or the data is damaged
        ImportError: If lz4 module not available
    """
    if len(data) < 8:
        raise ValueError("Data too short for mozLz4 format")

    if not data.startswith(MOZLZ4_MAGIC):
        raise ValueError(f"Invalid mozLz4 magic: {data[:8]!r}")

    try:
        import lz4.block
    except ImportError:
        raise ImportError("lz4 module required for jsonlz4 parsing. Install with: pip install lz4")
    try:
        return lz4.block.decompress(data[8:])
    except lz4.block.LZ4BlockError as exc:
        raise ValueError(f"the file cannot be decompressed: {exc}") from exc


# Types of the nodes in a bookmark backup
_NODE_BOOKMARK = "text/x-moz-place"
_NODE_FOLDER = "text/x-moz-place-container"
_NODE_SEPARATOR = "text/x-moz-place-separator"


def load_bookmark_backup(file_path: Path) -> Dict[str, Any]:
    """
    The root folder of a Firefox bookmark backup file (jsonlz4 format).

    Raises:
        ValueError: The file cannot be read, decompressed or parsed
        PartNotRead: What it holds is no bookmark tree
    """
    try:
        content = file_path.read_bytes()
    except OSError as e:
        raise ValueError(f"Failed to read bookmark backup: {e}") from e
    try:
        backup = load_mozlz4_json(content)
    except json.JSONDecodeError as e:
        raise ValueError(f"Failed to parse bookmark backup JSON: {e}") from e
    except (ImportError, ValueError) as e:
        raise ValueError(f"Failed to decompress bookmark backup: {e}") from e
    root = json_object(backup, "the content of the file")
    if root.get("type") != _NODE_FOLDER and "children" not in root:
        raise PartNotRead("the file holds no bookmark folder")
    return root


def parse_bookmark_backup(
    file_path: Path, *, unread: Optional[UnreadParts] = None
) -> Iterator[FirefoxBookmark]:
    """
    Parse Firefox bookmark backup file (jsonlz4 format).

    Firefox automatically creates bookmark backups in bookmarkbackups/ folder.
    Filename format: bookmarks-YYYY-MM-DD_####_<hash>.jsonlz4

    Raises what ``load_bookmark_backup`` raises; the rest as
    ``bookmarks_of_backup``.
    """
    yield from bookmarks_of_backup(load_bookmark_backup(file_path), unread=unread)


# A folder path as (path of the folder above, name). The texts of many paths
# together can be a thousand times the size of the file, so one is made only
# for the bookmark that is being read.
_Path = Optional[Tuple[Any, str]]


def bookmarks_of_backup(
    root: Dict[str, Any], *, unread: Optional[UnreadParts] = None
) -> Iterator[FirefoxBookmark]:
    """
    The bookmarks of a bookmark backup, in the order of the file.

    Every node has type, title, guid, dateAdded and lastModified; a bookmark
    ("text/x-moz-place") has a uri, a folder ("text/x-moz-place-container")
    children when it is not empty.

    Args:
        root: The root folder (``load_bookmark_backup``)
        unread: Counts what cannot be used; without it that raises
            ``PartNotRead``

    Yields:
        FirefoxBookmark records (only URL bookmarks, not folders/separators)
    """
    record = partial(_backup_bookmark, TextLimit())
    # The folders being read, the innermost last, with their path and what is
    # still to read of them
    open_folders: List[Tuple[_Path, Iterator[Any]]] = [(None, iter([root]))]
    while open_folders:
        path, nodes = open_folders[-1]
        try:
            node = next(nodes)
        except StopIteration:
            open_folders.pop()
            continue
        yield from read_entries([(path, node)], record, part="bookmarks", unread=unread)
        if not isinstance(node, dict):
            continue
        children = node.get("children")
        if isinstance(children, list):
            title = node.get("title")
            name = _folder_name(title) if isinstance(title, str) else ""
            inner_path = (path, name) if name else path
            open_folders.append((inner_path, iter(children)))
        elif children is not None:
            error = TypeError(f"children is {json_type(children)}, not a list")
            if unread is None:
                raise PartNotRead(f"the content of a folder could not be read: {error}")
            unread.rows("bookmarks", "content(s) of a folder").add(error)


def _backup_bookmark(limit: TextLimit, path: _Path, entry: JsonEntry) -> Optional[FirefoxBookmark]:
    """The record of one node; None for a folder and a separator."""
    title = entry.text("title")
    node_type = entry.text("type")
    if node_type in (_NODE_FOLDER, _NODE_SEPARATOR):
        return None
    uri = entry.text("uri")
    if not uri:
        raise ValueError("the bookmark has no uri")
    if node_type != _NODE_BOOKMARK and "type" not in entry:
        entry.errors.append(ValueError("the bookmark has no type"))
    names: List[str] = []
    while path is not None and len(names) < MAX_FOLDER_LEVELS:
        path, name = path
        names.append(name)
    if path is not None:
        entry.errors.append(ValueError(f"the bookmark is below more than {MAX_FOLDER_LEVELS} folders"))
    try:
        folder_path = limit.join("/", names[::-1])
    except ValueError as error:
        entry.errors.append(error)
        folder_path = ""
    return FirefoxBookmark(
        url=uri,
        title=title or "",
        folder_path=folder_path,
        guid=entry.text("guid"),
        # PRTime, as in the database
        date_added_utc=prtime_to_iso(entry.number("dateAdded")),
        date_modified_utc=prtime_to_iso(entry.number("lastModified")),
        bookmark_type="url",
    )


def get_bookmark_backup_stats(file_path: Path) -> FirefoxBookmarkStats:
    """
    Get statistics from Firefox bookmark backup without full parsing.

    Args:
        file_path: Path to .jsonlz4 bookmark backup file

    Returns:
        FirefoxBookmarkStats with counts
    """
    stats = FirefoxBookmarkStats()

    try:
        data = file_path.read_bytes()
        json_data = decompress_mozlz4(data)
        backup = json.loads(json_data)

        def count_nodes(node):
            node_type = node.get("type", "")
            if node_type == "text/x-moz-place":
                stats.bookmark_count += 1
            elif node_type == "text/x-moz-place-container":
                stats.folder_count += 1

            for child in node.get("children", []):
                count_nodes(child)

        count_nodes(backup)
    except Exception:
        pass

    return stats


def extract_backup_timestamp(filename: str) -> Optional[str]:
    """
    Extract timestamp from bookmark backup filename.

    Firefox backup filenames follow the pattern:
    bookmarks-YYYY-MM-DD_####_<hash>.jsonlz4

    Args:
        filename: Backup filename (e.g., "bookmarks-2024-01-15_1234_abcd1234.jsonlz4")

    Returns:
        ISO 8601 date string (e.g., "2024-01-15") or None if not parseable
    """
    import re
    match = re.match(r"bookmarks-(\d{4}-\d{2}-\d{2})_", filename)
    if match:
        return match.group(1)
    return None
