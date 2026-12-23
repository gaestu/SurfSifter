"""
Chromium Cookie SQLite database parser.

Parses the Cookies database from Chromium-based browsers (Chrome, Edge, Brave, Opera).
All Chromium browsers use an identical schema, so one parser works for all.

Features:
- Full cookie metadata extraction
- Encrypted value detection (DPAPI on Windows, Keychain on macOS)
- SameSite attribute parsing with unknown value tracking
- Schema warning support for unknown columns
- WebKit timestamp conversion

Usage:
    from extractors.browser.chromium.cookies._parsers import (
        parse_cookies,
        get_cookie_stats,
        ChromiumCookie,
    )

    with safe_sqlite_connect(cookies_path) as conn:
        for cookie in parse_cookies(conn):
            print(f"{cookie.host_key}: {cookie.name}")
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import Any, Dict, Iterator, Optional, Set, TYPE_CHECKING

from core.logging import get_logger
from ...._shared.sqlite_helpers import safe_execute, table_exists
from ...._shared.timestamps import webkit_to_datetime, webkit_to_iso
from ...._shared.unread_parts import (
    PartNotRead,
    UnreadParts,
    column_list,
    read_rows,
    require_tables,
    table_columns,
)
from ._schemas import (
    KNOWN_COOKIES_COLUMNS,
    KNOWN_SAMESITE_VALUES,
    LEGACY_COLUMN_ALIASES,
    get_samesite_name,
)

LOGGER = get_logger("extractors.chromium.cookies.parsers")

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector


# Columns added with the versions 5, 6 and 8 of the database (version 7 added
# encrypted_value; net/extras/sqlite/sqlite_persistent_cookie_store.cc). One
# that is not in the file is read as NULL.
_OPTIONAL_COOKIE_COLUMNS = ("is_persistent", "has_expires", "priority", "samesite")


# =============================================================================
# Data Classes
# =============================================================================

@dataclass
class ChromiumCookie:
    """A single Chromium cookie record with full forensic context."""

    # Core cookie data
    host_key: str
    name: str
    value: str
    path: Optional[str]

    # Timestamps (converted from WebKit format)
    creation_utc: Optional[datetime]
    creation_utc_iso: Optional[str]
    expires_utc: Optional[datetime]
    expires_utc_iso: Optional[str]
    last_access_utc: Optional[datetime]
    last_access_utc_iso: Optional[str]

    # Security flags; None: the value could not be read
    is_secure: Optional[bool]
    is_httponly: Optional[bool]
    samesite: Optional[str]      # Human-readable string
    samesite_raw: Optional[int]  # Original integer value for forensic record

    # Persistence
    is_persistent: bool
    has_expires: bool
    priority: int

    # Encryption
    encrypted_value: Optional[bytes]
    is_encrypted: bool


# =============================================================================
# Parsing Functions
# =============================================================================

def discover_and_warn_unknown_columns(
    conn: sqlite3.Connection,
    warning_collector: Optional["ExtractionWarningCollector"],
    source_file: str,
) -> None:
    """
    Discover unknown columns in the cookies table and add warnings.

    Args:
        conn: SQLite connection to Cookies database
        warning_collector: Optional collector for schema warnings
        source_file: Source file path for warning context
    """
    if warning_collector is None:
        return

    if not table_exists(conn, "cookies"):
        return

    try:
        # Get actual columns from database
        cursor = conn.execute("PRAGMA table_info(cookies)")
        actual_columns = {row[1] for row in cursor.fetchall()}

        # Find columns we don't know about
        unknown_columns = actual_columns - KNOWN_COOKIES_COLUMNS

        # Also check for columns we know about but don't parse
        # (these are informational, not warnings)
        from ._schemas import KNOWN_BUT_NOT_PARSED_COLUMNS
        truly_unknown = unknown_columns - KNOWN_BUT_NOT_PARSED_COLUMNS

        # Report truly unknown columns as warnings
        for col in truly_unknown:
            warning_collector.add_unknown_column(
                table_name="cookies",
                column_name=col,
                column_type="unknown",  # PRAGMA doesn't give type reliably
                source_file=source_file,
                artifact_type="cookies",
            )

        # Report known-but-not-parsed columns as info
        for col in (unknown_columns & KNOWN_BUT_NOT_PARSED_COLUMNS):
            warning_collector.add_warning(
                warning_type="unknown_column",
                item_name=col,
                severity="info",
                category="database",
                artifact_type="cookies",
                source_file=source_file,
                item_value="Known column not currently extracted",
            )

    except Exception:
        # Don't fail extraction if column discovery fails
        pass


def parse_cookies(
    conn: sqlite3.Connection,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    source_file: Optional[str] = None,
    unread: Optional[UnreadParts] = None,
) -> Iterator[ChromiumCookie]:
    """
    Parse Chromium Cookies database.

    Args:
        conn: SQLite connection to Cookies database
        warning_collector: Optional collector for schema warnings
        source_file: Source file path for warning context
        unread: Takes the rows and values that could not be read (#233).
            Without it they raise ``PartNotRead``.

    Yields:
        ChromiumCookie records ordered by creation_utc DESC (in the order of
        the file when a part of the table is damaged)

    Raises:
        PartNotRead: The file has no table ``cookies`` or the table has not
            the columns every version has, the check for them or the query
            failed, or reading stopped after some rows. A table with no row
            yields nothing and raises nothing.

    Note:
        Chromium cookies may have encrypted_value (DPAPI on Windows, Keychain on macOS).
        If encrypted_value is non-empty and value is empty, the cookie is encrypted.
    """
    require_tables(conn, "cookies")

    # Discover unknown columns for schema warnings
    if warning_collector and source_file:
        discover_and_warn_unknown_columns(conn, warning_collector, source_file)

    # Chromium <67 and CefSharp use "secure" instead of "is_secure" etc.
    columns = table_columns(conn, "cookies")
    for name in ("is_secure", "is_httponly"):
        if columns.isdisjoint((name, *LEGACY_COLUMN_ALIASES[name])):
            raise PartNotRead(f"the table cookies has no column {name}")
    flags = column_list(
        columns, ("is_secure", "is_httponly", *_OPTIONAL_COOKIE_COLUMNS), older=LEGACY_COLUMN_ALIASES
    )
    # As a blob: the column can be declared as text
    encrypted = (
        "CAST(encrypted_value AS BLOB) AS encrypted_value" if "encrypted_value" in columns
        else "NULL AS encrypted_value"
    )

    # Track samesite values we encounter
    found_samesite_values: Set[Optional[int]] = set()
    # No SameSite attribute, in a database that is too old to have the column
    without_samesite = None if "samesite" in columns or "firstpartyonly" in columns else -1

    for cookie in read_rows(
        conn,
        f"""
        SELECT host_key, name, value, path, creation_utc, expires_utc, last_access_utc,
            {flags}, {encrypted}
        FROM cookies
        """,
        "cookies",
        partial(_cookie_from_row, without_samesite=without_samesite),
        order_by="creation_utc DESC",
        texts=("host_key", "name"), side_texts=("value", "path"),
        side_numbers=(
            "creation_utc", "expires_utc", "last_access_utc",
            "is_secure", "is_httponly", *_OPTIONAL_COOKIE_COLUMNS,
        ),
        unread=unread, part="cookies",
    ):
        found_samesite_values.add(cookie.samesite_raw)
        yield cookie

    # Report unknown samesite values
    if warning_collector and source_file:
        unknown_samesite = found_samesite_values - KNOWN_SAMESITE_VALUES - {None}
        for value in unknown_samesite:
            warning_collector.add_unknown_enum_value(
                enum_name="samesite",
                enum_value=value,
                source_file=source_file,
                artifact_type="cookies",
            )


def _cookie_from_row(row: Dict[str, Any], *, without_samesite: Optional[int]) -> ChromiumCookie:
    """The cookie of a row of the cookies query; ``without_samesite`` is
    stored where the row has no SameSite value."""
    for name in ("host_key", "name"):
        if row[name] is None:
            raise TypeError(f"{name} is NULL")
    samesite_raw = without_samesite if row["samesite"] is None else row["samesite"]
    encrypted_value = row["encrypted_value"]
    is_encrypted = bool(encrypted_value and not row["value"])
    # What Chromium sets for the rows of an older database: has_expires 1,
    # persistent 1, medium priority
    has_expires = row["has_expires"] is None or bool(row["has_expires"])
    is_persistent = row["is_persistent"] is None or bool(row["is_persistent"])
    return ChromiumCookie(
        host_key=row["host_key"],
        name=row["name"],
        value=row["value"] or "",
        path=row["path"],
        creation_utc=webkit_to_datetime(row["creation_utc"]),
        creation_utc_iso=webkit_to_iso(row["creation_utc"]),
        expires_utc=webkit_to_datetime(row["expires_utc"]) if has_expires else None,
        expires_utc_iso=webkit_to_iso(row["expires_utc"]) if has_expires else None,
        last_access_utc=webkit_to_datetime(row["last_access_utc"]),
        last_access_utc_iso=webkit_to_iso(row["last_access_utc"]),
        is_secure=None if row["is_secure"] is None else bool(row["is_secure"]),
        is_httponly=None if row["is_httponly"] is None else bool(row["is_httponly"]),
        samesite=None if samesite_raw is None else get_samesite_name(samesite_raw),
        samesite_raw=samesite_raw,
        is_persistent=is_persistent,
        has_expires=has_expires,
        priority=1 if row["priority"] is None else row["priority"],
        encrypted_value=encrypted_value if is_encrypted else None,
        is_encrypted=is_encrypted,
    )


def get_cookie_stats(conn: sqlite3.Connection) -> Dict[str, Any]:
    """
    Get quick statistics from Cookies database.

    Args:
        conn: SQLite connection to Cookies database

    Returns:
        Dict with cookie_count, encrypted_count, domain_count
    """
    stats: Dict[str, Any] = {
        "cookie_count": 0,
        "encrypted_count": 0,
        "domain_count": 0,
    }

    if not table_exists(conn, "cookies"):
        return stats

    try:
        rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM cookies")
        stats["cookie_count"] = rows[0]["cnt"] if rows else 0

        rows = safe_execute(conn, """
            SELECT COUNT(*) as cnt FROM cookies
            WHERE encrypted_value IS NOT NULL AND LENGTH(encrypted_value) > 0
        """)
        stats["encrypted_count"] = rows[0]["cnt"] if rows else 0

        rows = safe_execute(conn, "SELECT COUNT(DISTINCT host_key) as cnt FROM cookies")
        stats["domain_count"] = rows[0]["cnt"] if rows else 0
    except Exception:
        pass

    return stats


# =============================================================================
# Re-exports for backward compatibility
# =============================================================================
# These are re-exported in the parent _parsers.py module

__all__ = [
    "ChromiumCookie",
    "parse_cookies",
    "get_cookie_stats",
]
