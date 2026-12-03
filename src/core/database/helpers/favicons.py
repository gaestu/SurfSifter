"""
Favicon database helper functions.

This module provides CRUD operations for favicons, favicon_mappings, and top_sites tables.

Extracted from db.py during database refactor.
"""
from __future__ import annotations

import sqlite3
from typing import Any, Dict, Iterable, List, NamedTuple, Optional

from ..schema import FilterOp, TABLE_SCHEMAS
from .generic import delete_by_run, get_rows, insert_row, insert_rows

__all__ = [
    # Favicons
    "FaviconInsert",
    "insert_favicon",
    "insert_favicon_with_status",
    "insert_favicons",
    "get_favicons",
    "get_favicon_by_hash",
    "get_favicon_by_id",
    "delete_favicons_by_run",
    "get_favicon_stats",
    # Favicon mappings
    "insert_favicon_mapping",
    "insert_favicon_mappings",
    "get_favicon_mappings",
    "delete_favicon_mappings_by_run",
    # Top sites
    "insert_top_site",
    "insert_top_sites",
    "get_top_sites",
    "get_top_sites_stats",
    "delete_top_sites_by_run",
]


# ============================================================================
# Favicons
# ============================================================================

class FaviconInsert(NamedTuple):
    """Result of :func:`insert_favicon_with_status`."""

    favicon_id: Optional[int]
    """Id of the written row, or of the existing row of a deduplicated icon.
    None when no row was written and no row with the same key exists."""

    inserted: bool
    """True only when this call wrote a row."""


def insert_favicon(
    conn: sqlite3.Connection,
    evidence_id: int,
    browser: str,
    icon_url: str,
    **kwargs,
) -> Optional[int]:
    """
    Insert a single favicon entry.

    Favicons are deduplicated by SHA256 hash within each source database and
    run: evidence, browser, source path, partition and run id (index
    idx_favicons_dedup_source_run; #112, #131). The same icon in another
    database, for example the same path on another partition, or in another
    run of the same database gets a row of its own.
    Icon data is stored on disk only (not in DB) - use extracted_path for location.

    Use :func:`insert_favicon_with_status` to know whether a row was written,
    for example to count the favicons of a run (#116).

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        browser: Browser name
        icon_url: Favicon URL
        **kwargs: Optional fields:
            - profile: Browser profile name
            - icon_md5: MD5 hash of icon data
            - icon_sha256: SHA256 hash of icon data
            - icon_type: 1=favicon, 2=touch_icon, 4=touch_precomposed
            - width, height: Icon dimensions in pixels
            - last_updated_utc, last_requested_utc: Timestamps
            - run_id, source_path, partition_index, fs_type
            - logical_path, forensic_path, notes

    Returns:
        Row ID of inserted favicon (or existing if deduplicated); None when
        no row was written and no row with the same key exists
    """
    return insert_favicon_with_status(
        conn, evidence_id, browser, icon_url, **kwargs
    ).favicon_id


def insert_favicon_with_status(
    conn: sqlite3.Connection,
    evidence_id: int,
    browser: str,
    icon_url: str,
    **kwargs,
) -> FaviconInsert:
    """
    Insert a single favicon entry and tell whether a row was written.

    Takes the same arguments as :func:`insert_favicon`. ``favicons`` is
    written with INSERT OR IGNORE, so an icon that is already stored with the
    same key (idx_favicons_dedup_source_run) writes no row; its existing row
    is returned with ``inserted=False``. Callers count only ``inserted`` rows
    and map pages to ``favicon_id`` (#116). The key has the run id, so the
    returned row is always one of the same run, and deleting the favicons of
    another run never removes the mappings of this one (#131).

    A row is also ignored when a NOT NULL column is empty (for example no
    source path or run id). ``favicon_id`` is then None, unless a row with
    the same key exists; it is never the id of a row of another key.

    Returns:
        FaviconInsert(favicon_id, inserted)
    """
    record = {
        "browser": browser,
        "profile": kwargs.get("profile"),
        "icon_url": icon_url,
        "icon_md5": kwargs.get("icon_md5"),
        "icon_sha256": kwargs.get("icon_sha256"),
        "icon_type": kwargs.get("icon_type"),
        "width": kwargs.get("width"),
        "height": kwargs.get("height"),
        "icon_data": None,  # Not stored in DB - icons saved to disk only
        "last_updated_utc": kwargs.get("last_updated_utc"),
        "last_requested_utc": kwargs.get("last_requested_utc"),
        "run_id": kwargs.get("run_id"),
        "source_path": kwargs.get("source_path"),
        "partition_index": kwargs.get("partition_index"),
        "fs_type": kwargs.get("fs_type"),
        "logical_path": kwargs.get("logical_path"),
        "forensic_path": kwargs.get("forensic_path"),
        "notes": kwargs.get("notes"),
    }
    row_id = insert_row(conn, TABLE_SCHEMAS["favicons"], evidence_id, record)

    # changes() counts the rows of this INSERT only (not of triggers). After
    # an ignored INSERT OR IGNORE it is 0, while lastrowid still holds the id
    # of an earlier insert on this connection.
    if conn.execute("SELECT changes()").fetchone()[0] > 0:
        return FaviconInsert(row_id, True)

    # Ignored: return the existing row of a deduplicated icon. The lookup
    # uses the key of idx_favicons_dedup_source_run, so the row is the one of
    # this source database and run, never one of another browser, path,
    # partition (#112) or run (#131).
    sha256 = kwargs.get("icon_sha256")
    if sha256 and record["source_path"] is not None and record["run_id"] is not None:
        partition_index = record["partition_index"]
        row = conn.execute(
            "SELECT id FROM favicons WHERE evidence_id = ? AND browser = ?"
            " AND source_path = ? AND COALESCE(partition_index, -1) = ?"
            " AND run_id = ? AND icon_sha256 = ?",
            (
                evidence_id,
                browser,
                record["source_path"],
                -1 if partition_index is None else partition_index,
                record["run_id"],
                sha256,
            ),
        ).fetchone()
        if row:
            return FaviconInsert(row[0], False)
    return FaviconInsert(None, False)


def insert_favicons(conn: sqlite3.Connection, evidence_id: int, favicons: Iterable[Dict[str, Any]]) -> int:
    """Insert multiple favicons in batch."""
    return insert_rows(conn, TABLE_SCHEMAS["favicons"], evidence_id, favicons)


def get_favicons(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    browser: Optional[str] = None,
    icon_type: Optional[str] = None,
    limit: int = 1000,
) -> List[Dict[str, Any]]:
    """Retrieve favicons for an evidence."""
    filters: Dict[str, Any] = {}
    if browser:
        filters["browser"] = (FilterOp.EQ, browser)
    if icon_type:
        filters["icon_type"] = (FilterOp.EQ, icon_type)
    return get_rows(conn, TABLE_SCHEMAS["favicons"], evidence_id, filters=filters or None, limit=limit)


def get_favicon_by_hash(conn: sqlite3.Connection, evidence_id: int, sha256: str) -> Optional[Dict[str, Any]]:
    """Get favicon by SHA256 hash."""
    row = conn.execute(
        "SELECT * FROM favicons WHERE evidence_id = ? AND icon_sha256 = ?",
        (evidence_id, sha256)
    ).fetchone()
    return dict(row) if row else None


def delete_favicons_by_run(conn: sqlite3.Connection, evidence_id: int, run_id: str) -> int:
    """Delete favicons from a specific run."""
    return delete_by_run(conn, TABLE_SCHEMAS["favicons"], evidence_id, run_id)


# ============================================================================
# Favicon Mappings
# ============================================================================

def insert_favicon_mapping(
    conn: sqlite3.Connection,
    evidence_id: int,
    favicon_id: int,
    page_url: str,
    **kwargs,
) -> None:
    """
    Insert a single favicon mapping entry.

    Maps page URLs to their favicon icons.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        favicon_id: Parent favicon ID (FK to favicons.id)
        page_url: Page URL that uses this favicon
        **kwargs: Optional fields (run_id, etc.)
    """
    record = {
        "favicon_id": favicon_id,
        "page_url": page_url,
        "run_id": kwargs.get("run_id"),
        "tags": kwargs.get("tags"),
        "notes": kwargs.get("notes"),
    }
    insert_row(conn, TABLE_SCHEMAS["favicon_mappings"], evidence_id, record)


def insert_favicon_mappings(conn: sqlite3.Connection, evidence_id: int, mappings: Iterable[Dict[str, Any]]) -> int:
    """Insert multiple favicon mappings in batch."""
    return insert_rows(conn, TABLE_SCHEMAS["favicon_mappings"], evidence_id, mappings)


def get_favicon_mappings(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    favicon_id: Optional[int] = None,
    page_url: Optional[str] = None,
    limit: int = 5000,
) -> List[Dict[str, Any]]:
    """Retrieve favicon mappings for an evidence."""
    filters: Dict[str, Any] = {}
    if favicon_id is not None:
        filters["favicon_id"] = (FilterOp.EQ, favicon_id)
    if page_url:
        filters["page_url"] = (FilterOp.LIKE, f"%{page_url}%")
    return get_rows(conn, TABLE_SCHEMAS["favicon_mappings"], evidence_id, filters=filters or None, limit=limit)


def delete_favicon_mappings_by_run(conn: sqlite3.Connection, evidence_id: int, run_id: str) -> int:
    """Delete favicon mappings from a specific run."""
    return delete_by_run(conn, TABLE_SCHEMAS["favicon_mappings"], evidence_id, run_id)


# ============================================================================
# Top Sites
# ============================================================================

def insert_top_site(
    conn: sqlite3.Connection,
    evidence_id: int,
    browser: str,
    url: str,
    **kwargs,
) -> None:
    """
    Insert a single top site entry.

    Top sites are frequently visited sites shown on new tab pages.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        browser: Browser name
        url: Top site URL
        **kwargs: Optional fields (profile, title, url_rank, etc.)
    """
    record = {
        "browser": browser,
        "profile": kwargs.get("profile"),
        "url": url,
        "title": kwargs.get("title"),
        "url_rank": kwargs.get("url_rank"),
        "redirect_urls": kwargs.get("redirect_urls"),  # JSON array
        "last_forced_time_utc": kwargs.get("last_forced_time_utc"),
        "run_id": kwargs.get("run_id"),
        "source_path": kwargs.get("source_path"),
        "discovered_by": kwargs.get("discovered_by"),
        "partition_index": kwargs.get("partition_index"),
        "fs_type": kwargs.get("fs_type"),
        "logical_path": kwargs.get("logical_path"),
        "forensic_path": kwargs.get("forensic_path"),
        "tags": kwargs.get("tags"),
        "notes": kwargs.get("notes"),
    }
    insert_row(conn, TABLE_SCHEMAS["top_sites"], evidence_id, record)


def insert_top_sites(conn: sqlite3.Connection, evidence_id: int, sites: Iterable[Dict[str, Any]]) -> int:
    """Insert multiple top sites in batch."""
    return insert_rows(conn, TABLE_SCHEMAS["top_sites"], evidence_id, sites)


def get_top_sites(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    browser: Optional[str] = None,
    limit: int = 100,
) -> List[Dict[str, Any]]:
    """Retrieve top sites for an evidence, ordered by rank."""
    filters: Dict[str, Any] = {}
    if browser:
        filters["browser"] = (FilterOp.EQ, browser)

    # Custom query to order by url_rank
    conditions = ["evidence_id = ?"]
    params: List[Any] = [evidence_id]
    if browser:
        conditions.append("browser = ?")
        params.append(browser)
    params.append(limit)

    rows = conn.execute(
        f"SELECT * FROM top_sites WHERE {' AND '.join(conditions)} ORDER BY url_rank LIMIT ?",
        params
    ).fetchall()
    return [dict(row) for row in rows]


def delete_top_sites_by_run(conn: sqlite3.Connection, evidence_id: int, run_id: str) -> int:
    """Delete top sites from a specific run."""
    return delete_by_run(conn, TABLE_SCHEMAS["top_sites"], evidence_id, run_id)


# ============================================================================
# Additional Functions
# ============================================================================

def get_favicon_by_id(conn: sqlite3.Connection, evidence_id: int, favicon_id: int) -> Optional[Dict[str, Any]]:
    """Get favicon by ID."""
    row = conn.execute(
        "SELECT * FROM favicons WHERE evidence_id = ? AND id = ?",
        (evidence_id, favicon_id)
    ).fetchone()
    return dict(row) if row else None


def get_favicon_stats(
    conn: sqlite3.Connection,
    evidence_id: int,
) -> Dict[str, Any]:
    """Get favicon statistics.

    Returns counts of favicons by browser and type.
    """
    result: Dict[str, Any] = {}

    # Total favicons
    cur = conn.execute(
        "SELECT COUNT(*) FROM favicons WHERE evidence_id = ?",
        (evidence_id,),
    )
    result["total_favicons"] = cur.fetchone()[0]

    # By browser
    cur = conn.execute(
        """
        SELECT browser, COUNT(*) as count
        FROM favicons
        WHERE evidence_id = ?
        GROUP BY browser
        ORDER BY count DESC
        """,
        (evidence_id,),
    )
    result["by_browser"] = {row[0]: row[1] for row in cur.fetchall()}

    # By icon type
    cur = conn.execute(
        """
        SELECT icon_type, COUNT(*) as count
        FROM favicons
        WHERE evidence_id = ?
        GROUP BY icon_type
        ORDER BY count DESC
        """,
        (evidence_id,),
    )
    result["by_type"] = {row[0]: row[1] for row in cur.fetchall()}

    # Total mappings
    cur = conn.execute(
        "SELECT COUNT(*) FROM favicon_mappings WHERE evidence_id = ?",
        (evidence_id,),
    )
    result["total_mappings"] = cur.fetchone()[0]

    return result


def get_top_sites_stats(
    conn: sqlite3.Connection,
    evidence_id: int,
) -> Dict[str, Any]:
    """Get top sites statistics.

    Returns counts of top sites by browser.
    """
    result: Dict[str, Any] = {}

    # Total top sites
    cur = conn.execute(
        "SELECT COUNT(*) FROM top_sites WHERE evidence_id = ?",
        (evidence_id,),
    )
    result["total_top_sites"] = cur.fetchone()[0]

    # By browser
    cur = conn.execute(
        """
        SELECT browser, COUNT(*) as count
        FROM top_sites
        WHERE evidence_id = ?
        GROUP BY browser
        ORDER BY count DESC
        """,
        (evidence_id,),
    )
    result["by_browser"] = {row[0]: row[1] for row in cur.fetchall()}

    return result
