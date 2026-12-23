"""
Firefox Favicons parser functions.

This module contains parser functions for extracting favicon data from
Firefox favicons.sqlite databases. Supports both modern (Firefox 55+)
and legacy (Firefox < 55) schemas.

All parsers accept an optional ExtractionWarningCollector to report:
- Unknown columns in known tables
- Unknown enum/token values
- Parse errors

What cannot be read is added to an optional ``UnreadParts`` (#233); without
one a parser raises ``PartNotRead``.
"""

from __future__ import annotations

import hashlib
import sqlite3
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple, TYPE_CHECKING

from core.logging import get_logger
from extractors._shared.extraction_warnings import warn_unknown_schema
from extractors._shared.unread_parts import (
    PartNotRead,
    TextLimit,
    UnreadParts,
    column_list,
    has_table,
    id_key,
    read_all,
    read_rows,
    require_tables,
    table_columns,
    value_not_read,
)

from ._schemas import (
    KNOWN_FAVICONS_TABLES,
    FAVICONS_TABLE_PATTERNS,
    ICON_ROOT_TYPES,
    get_known_columns_for_table,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

LOGGER = get_logger("extractors.browser.firefox.favicons._parsers")

# Maximum icon size to store (1MB)
MAX_ICON_SIZE_BYTES = 1 * 1024 * 1024

# favicons.icon_type; Firefox does not tell touch icons from others
_ICON_TYPE_FAVICON = 1


# =============================================================================
# Schema Discovery
# =============================================================================

def _report_unknown_root_values(
    found_values: Set[Any],
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"],
) -> None:
    from extractors._shared.extraction_warnings import track_unknown_values

    track_unknown_values(
        ICON_ROOT_TYPES, found_values - {None},
        warning_collector=warning_collector,
        value_name="ICON_ROOT_TYPE",
        source_file=source_file,
        artifact_type="favicons",
    )


# =============================================================================
# Icons
# =============================================================================

def _icon_rows(
    conn: sqlite3.Connection, query: str, table: str, unread: Optional[UnreadParts]
) -> Iterator[Dict[str, Any]]:
    """
    The icons of ``query`` (id, icon_url, width, root and the three columns
    of ``_PICTURE``).

    ``data`` is None for an icon without a picture (Firefox knows its address
    only) and for one whose picture cannot be stored. The latter is counted
    as an icon not read; its address and its pages are kept.
    """
    def icon(row: Dict[str, Any]) -> Dict[str, Any]:
        data = row["data"]
        if data is None and row["data_type"] != "null":
            error = (
                ValueError(f"the picture has {row['data_size']} bytes, more than {MAX_ICON_SIZE_BYTES}")
                if row["data_type"] == "blob"
                else TypeError(f"the picture is of the type {row['data_type']}, not a blob")
            )
            if unread is None:
                raise error
            unread.rows("icons").add(error)
        return {
            "id": row["id"],
            "icon_url": row["icon_url"],
            "width": row["width"],
            "root": row["root"],
            "icon_type": _ICON_TYPE_FAVICON,
            "data": data,
            "icon_sha256": None if data is None else hashlib.sha256(data).hexdigest(),
            "icon_md5": None if data is None else hashlib.md5(data).hexdigest(),
        }

    yield from read_rows(
        conn, query, table, icon,
        side_texts=("icon_url",), side_numbers=("width", "root"),
        limit=TextLimit.of(conn), unread=unread, part="icons",
    )


# A picture that is too large is not read into memory
_PICTURE = f"""
    typeof(data) AS data_type,
    CASE WHEN typeof(data) = 'blob' THEN length(data) END AS data_size,
    CASE WHEN typeof(data) = 'blob' AND length(data) <= {MAX_ICON_SIZE_BYTES} THEN data END AS data
"""


def parse_moz_icons(
    conn: sqlite3.Connection,
    source_file: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse moz_icons table (Firefox 55+).

    Returns list of icon records with:
    - id: Original icon ID (for mapping)
    - icon_url: URL of the icon
    - width: Icon width in pixels
    - root: 1 for the /favicon.ico of a site, which is used for all its pages
    - icon_type: 1 (favicon)
    - data: Binary icon data; None when there is none, or none that is stored
    - icon_sha256: SHA256 hash of icon data
    - icon_md5: MD5 hash of icon data
    """
    def rows() -> Iterator[Dict[str, Any]]:
        require_tables(conn, "moz_icons")
        root = column_list(table_columns(conn, "moz_icons"), ("root",))
        yield from _icon_rows(
            conn, f"SELECT id, icon_url, width, {root}, {_PICTURE} FROM moz_icons", "moz_icons", unread
        )

    records = read_all(rows(), "icons", unread)
    _report_unknown_root_values({record["root"] for record in records}, source_file, warning_collector)
    return records


def parse_moz_favicons_legacy(
    conn: sqlite3.Connection, *, unread: Optional[UnreadParts] = None
) -> List[Dict[str, Any]]:
    """
    Parse legacy moz_favicons table (Firefox < 55).

    Returns the records of ``parse_moz_icons``; the table has no dimensions.
    """
    records = read_all(
        _icon_rows(
            conn, f"SELECT id, url AS icon_url, NULL AS width, NULL AS root, {_PICTURE} FROM moz_favicons",
            "moz_favicons", unread,
        ),
        "icons", unread,
    )
    LOGGER.info("Parsed %d favicons from legacy moz_favicons table", len(records))
    return records


# =============================================================================
# Pages
# =============================================================================

def parse_page_mappings(
    conn: sqlite3.Connection, *, unread: Optional[UnreadParts] = None
) -> List[Dict[str, Any]]:
    """
    Parse page-to-icon mappings from moz_icons_to_pages and moz_pages_w_icons.

    Returns list of mapping records with:
    - icon_id: Reference to moz_icons.id
    - page_url: Page URL associated with this icon
    """
    def mapping(row: Dict[str, Any]) -> Dict[str, Any]:
        if row["page_url"] is None:
            raise ValueError("the page of an icon has no URL in moz_pages_w_icons")
        return row

    def rows() -> Iterator[Dict[str, Any]]:
        require_tables(conn, "moz_icons_to_pages", "moz_pages_w_icons")
        yield from read_rows(
            conn,
            """
            SELECT itp.icon_id AS icon_id, p.page_url AS page_url
            FROM moz_icons_to_pages itp
            LEFT JOIN moz_pages_w_icons p ON p.id = itp.page_id AND p.rowid = itp.page_id
            """,
            "moz_icons_to_pages and moz_pages_w_icons",
            mapping,
            texts=("page_url",), limit=TextLimit.of(conn), unread=unread, part="page mappings",
        )

    return read_all(rows(), "page mappings", unread)


# =============================================================================
# High-Level Parser
# =============================================================================

def parse_favicons_database(
    conn: sqlite3.Connection,
    source_file: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], bool]:
    """
    Parse a Firefox favicons.sqlite database.

    Automatically detects schema version and parses appropriately. The icons
    and the page mappings are read independently (#233).

    Args:
        conn: SQLite connection to favicons.sqlite
        source_file: Source file path for warnings
        warning_collector: Optional warning collector
        unread: Takes what of the file could not be read

    Returns:
        Tuple of (icons, page_mappings, is_legacy)
        - icons: List of icon records
        - page_mappings: List of page-to-icon mapping records
        - is_legacy: True if legacy schema was used

    Raises:
        PartNotRead: The file has the tables of neither schema; without
            ``unread`` as soon as something cannot be read
    """
    warn_unknown_schema(
        warning_collector, conn, source_file, "favicons",
        known_tables=KNOWN_FAVICONS_TABLES, patterns=FAVICONS_TABLE_PATTERNS,
        known_columns={
            table: get_known_columns_for_table(table)
            for table in ("moz_icons", "moz_icons_to_pages", "moz_pages_w_icons", "moz_favicons")
        },
    )

    # Try modern schema first (Firefox 55+)
    modern, legacy = has_table(conn, "moz_icons"), has_table(conn, "moz_favicons")
    if not modern and not legacy:
        raise PartNotRead("the file has no table moz_icons and no table moz_favicons")
    if modern:
        icons = parse_moz_icons(conn, source_file, warning_collector=warning_collector, unread=unread)
        mappings = parse_page_mappings(conn, unread=unread)
        if unread is None or not unread.has("icons"):
            ids = {id_key(icon["id"]) for icon in icons}
            for mapping in mappings:
                if id_key(mapping["icon_id"]) not in ids:
                    value_not_read(
                        ValueError("moz_icons has no row for the icon of a page"), "page mappings", unread
                    )
        if icons or mappings or not legacy:
            return icons, mappings, False

    # Legacy schema doesn't have separate page mappings
    # (handled via places.sqlite moz_places.favicon_id)
    return parse_moz_favicons_legacy(conn, unread=unread), [], True
