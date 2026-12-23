"""
Chromium Favicons & Top Sites Parsers.

This module contains the parsing logic for:
- Favicons SQLite database (favicons, favicon_bitmaps, icon_mapping tables)
- Top Sites SQLite database (top_sites, thumbnails tables)

All parsers accept an optional ExtractionWarningCollector to report:
- Unknown tables in the databases
- Unknown columns in known tables
- Unknown icon_type values
- Parse errors

Extracted from extractor.py with schema warning support
"""
from __future__ import annotations

import hashlib
import io
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Set, Tuple

from extractors._shared.sqlite_helpers import open_copy_readonly
from extractors._shared.unread_parts import (
    PartNotRead,
    UnreadParts,
    column_list,
    has_table,
    read_all,
    read_rows,
    require_tables,
    table_columns,
)
from core.logging import get_logger

from .._parsers import domain_and_scheme
from ._schemas import (
    ICON_TYPES,
    KNOWN_FAVICONS_DB_TABLES,
    KNOWN_TOP_SITES_DB_TABLES,
    KNOWN_FAVICON_BITMAPS_COLUMNS,
    KNOWN_ICON_MAPPING_COLUMNS,
    KNOWN_TOP_SITES_TABLE_COLUMNS,
    KNOWN_THUMBNAILS_COLUMNS,
    FAVICON_TABLE_PATTERNS,
    TOP_SITES_TABLE_PATTERNS,
    FAVICONS_DB_COLUMN_MAP,
    TOP_SITES_DB_COLUMN_MAP,
    get_icon_type_name,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector
    from extractors.callbacks import ExtractorCallbacks

LOGGER = get_logger("extractors.browser.chromium.favicons.parsers")

# Maximum icon size to store (1MB)
MAX_ICON_SIZE_BYTES = 1 * 1024 * 1024


# =============================================================================
# WebKit Timestamp Conversion
# =============================================================================

def webkit_to_iso8601(webkit_time: Optional[int]) -> Optional[str]:
    """
    Convert WebKit timestamp (microseconds since 1601) to ISO 8601.

    Args:
        webkit_time: WebKit timestamp in microseconds since January 1, 1601

    Returns:
        ISO 8601 formatted string, or None if invalid/zero
    """
    if webkit_time is None or webkit_time == 0:
        return None
    try:
        # WebKit timestamp is microseconds since Jan 1, 1601
        # Unix epoch is Jan 1, 1970
        # Difference is 11644473600 seconds
        unix_seconds = (webkit_time / 1_000_000) - 11644473600
        dt = datetime.fromtimestamp(unix_seconds, tz=timezone.utc)
        return dt.isoformat()
    except (ValueError, OSError, OverflowError):
        return None


# =============================================================================
# Image Format Detection
# =============================================================================

def detect_image_extension(data: bytes) -> str:
    """
    Detect image format from magic bytes and return appropriate extension.

    Args:
        data: Raw image bytes

    Returns:
        File extension (without dot): png, jpg, gif, webp, bmp, ico, svg, or bin
    """
    if len(data) < 8:
        return "ico"

    # PNG: 89 50 4E 47 0D 0A 1A 0A
    if data[:8] == b'\x89PNG\r\n\x1a\n':
        return "png"
    # JPEG: FF D8 FF
    if data[:3] == b'\xff\xd8\xff':
        return "jpg"
    # GIF: GIF87a or GIF89a
    if data[:6] in (b'GIF87a', b'GIF89a'):
        return "gif"
    # WebP: RIFF....WEBP
    if data[:4] == b'RIFF' and len(data) >= 12 and data[8:12] == b'WEBP':
        return "webp"
    # BMP: BM
    if data[:2] == b'BM':
        return "bmp"
    # ICO: 00 00 01 00
    if data[:4] == b'\x00\x00\x01\x00':
        return "ico"
    # SVG: starts with <svg or <?xml (check first 100 bytes for svg tag)
    text_start = data[:100].lower()
    if b'<svg' in text_start or (b'<?xml' in text_start and b'svg' in text_start):
        return "svg"

    # Default to bin for unknown binary data
    return "bin"


# =============================================================================
# Schema Discovery Utilities
# =============================================================================

def discover_unknown_tables(
    cursor: sqlite3.Cursor,
    known_tables: Set[str],
    patterns: List[str],
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"],
    artifact_type: str,
) -> None:
    """
    Discover and report unknown tables in a SQLite database.

    Args:
        cursor: SQLite cursor
        known_tables: Set of table names we know about
        patterns: Patterns to filter relevant unknown tables
        source_file: Source file path for context
        warning_collector: Optional collector for warnings
        artifact_type: Artifact type for warning context (e.g., "favicons")
    """
    if not warning_collector:
        return

    try:
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        all_tables = {row[0] for row in cursor.fetchall()}

        unknown_tables = all_tables - known_tables

        for table_name in unknown_tables:
            # Check if table name matches any pattern (might be relevant)
            table_lower = table_name.lower()
            is_relevant = any(p in table_lower for p in patterns)

            if is_relevant:
                # Get column info for context
                try:
                    cursor.execute(f"PRAGMA table_info({table_name})")
                    columns = [row[1] for row in cursor.fetchall()]
                except Exception:
                    columns = []

                warning_collector.add_unknown_table(
                    table_name=table_name,
                    columns=columns,
                    source_file=source_file,
                    artifact_type=artifact_type,
                )
    except Exception as e:
        LOGGER.debug("Error discovering unknown tables: %s", e)


def discover_unknown_columns(
    cursor: sqlite3.Cursor,
    table_name: str,
    known_columns: Set[str],
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"],
    artifact_type: str,
) -> None:
    """
    Discover and report unknown columns in a table.

    Args:
        cursor: SQLite cursor
        table_name: Table to check
        known_columns: Set of column names we parse
        source_file: Source file path for context
        warning_collector: Optional collector for warnings
        artifact_type: Artifact type for warning context
    """
    if not warning_collector:
        return

    try:
        cursor.execute(f"PRAGMA table_info({table_name})")
        column_info = cursor.fetchall()

        for col in column_info:
            col_name = col[1]
            col_type = col[2]

            if col_name not in known_columns:
                warning_collector.add_unknown_column(
                    table_name=table_name,
                    column_name=col_name,
                    column_type=col_type,
                    source_file=source_file,
                    artifact_type=artifact_type,
                )
    except Exception as e:
        LOGGER.debug("Error discovering unknown columns in %s: %s", table_name, e)


def track_unknown_icon_types(
    found_types: Set[int],
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"],
) -> None:
    """
    Track and report unknown icon_type values.

    Args:
        found_types: Set of icon_type values found during parsing
        source_file: Source file path for context
        warning_collector: Optional collector for warnings
    """
    if not warning_collector:
        return

    for icon_type in found_types:
        if icon_type not in ICON_TYPES:
            warning_collector.add_unknown_token_type(
                token_type=icon_type,
                source_file=source_file,
                artifact_type="favicons",
            )


# =============================================================================
# Favicon Database Parsing
# =============================================================================

def parse_favicons_database(
    db_path: Path,
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    run_id: str,
    browser: str,
    profile: str,
    file_info: Dict[str, Any],
    output_dir: Path,
    extractor_name: str,
    extractor_version: str,
    callbacks: Optional["ExtractorCallbacks"] = None,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> Tuple[int, int, List[Dict[str, Any]]]:
    """
    Parse a Chromium Favicons SQLite database.

    What cannot be read is added to ``unread`` and reported, the rest is
    stored (#233). The URL of a page whose icon has no picture, or whose
    icon could not be read, is in the ``url_list``; it has no mapping, as
    there is no icon to point to.

    Returns:
        Tuple of (favicon_count, mapping_count, url_list)

    Raises:
        PartNotRead: Something could not be read and nothing was; without
            ``unread`` as soon as something cannot be read
    """
    from core.database import insert_favicon_mappings, insert_favicon_with_status

    favicon_count = 0
    mapping_count = 0
    url_list: List[Dict[str, Any]] = []

    source_file = file_info.get("source_path", db_path.name)

    def add_url(url: Optional[str], context: str, timestamp: Optional[str]) -> None:
        # No deduplication
        if url:
            domain, scheme = domain_and_scheme(url)
            url_list.append({
                "url": url,
                "domain": domain,
                "scheme": scheme,
                "context": f"{context}:{browser}:{profile}",
                "timestamp": timestamp,
            })

    try:
        # Read-only: an open that may write would move the -wal into the
        # copy and delete it (#151)
        conn = open_copy_readonly(db_path, callbacks=callbacks)
        try:
            cursor = conn.cursor()
            discover_unknown_tables(
                cursor, KNOWN_FAVICONS_DB_TABLES, FAVICON_TABLE_PATTERNS,
                source_file, warning_collector, "favicons"
            )
            for table, known_columns in (
                ("favicon_bitmaps", KNOWN_FAVICON_BITMAPS_COLUMNS),
                ("icon_mapping", KNOWN_ICON_MAPPING_COLUMNS),
            ):
                discover_unknown_columns(
                    cursor, table, known_columns, source_file, warning_collector, "favicons"
                )
            icons = read_all(_icon_rows(conn, unread), "icons", unread)
            pages = read_all(_page_rows(conn, unread), "page mappings", unread)
        finally:
            conn.close()
        if unread is not None:
            unread.raise_if_nothing(icons, pages)
            unread.report(callbacks, LOGGER)

        # Report unknown icon types
        track_unknown_icon_types(
            {icon["icon_type"] for icon in icons if icon["icon_type"] is not None},
            source_file, warning_collector,
        )

        # Map icon_id -> favicon DB id
        icon_id_map: Dict[int, int] = {}

        # A picture is stored once: the row of an icon with an address goes
        # before one without. A write error is not caught here; the caller
        # takes the file back
        for icon in sorted(icons, key=lambda icon: not icon["icon_url"]):
            icon_data = icon["image_data"]
            icon_sha256 = hashlib.sha256(icon_data).hexdigest()
            icon_md5 = hashlib.md5(icon_data).hexdigest()
            icon_url = icon["icon_url"] or ""
            last_updated = webkit_to_iso8601(icon["last_updated"])

            # Write icon to disk
            ext = detect_image_extension(icon_data)
            icon_dir = output_dir / "icons" / browser / icon_sha256[:2]
            icon_dir.mkdir(parents=True, exist_ok=True)
            icon_path = icon_dir / f"{icon_sha256}.{ext}"
            icon_path.write_bytes(icon_data)

            # Relative path for storage
            rel_path = f"chromium_favicons/icons/{browser}/{icon_sha256[:2]}/{icon_sha256}.{ext}"

            # Insert favicon record (no icon_data, only disk path).
            # A bitmap already stored from this database writes no
            # row; its pages are mapped to the existing row, but it
            # is not counted again (#116).
            favicon_id, inserted = insert_favicon_with_status(
                evidence_conn, evidence_id,
                browser=browser,
                icon_url=icon_url,
                profile=profile,
                icon_md5=icon_md5,
                icon_sha256=icon_sha256,
                icon_type=icon["icon_type"],
                width=icon["width"],
                height=icon["height"],
                last_updated_utc=last_updated,
                last_requested_utc=webkit_to_iso8601(icon["last_requested"]),
                run_id=run_id,
                source_path=source_file,
                partition_index=file_info.get("partition_index"),
                fs_type=file_info.get("fs_type"),
                logical_path=source_file,
                forensic_path=source_file,
                notes=f"Saved to: {rel_path}",
            )

            if favicon_id:
                if inserted:
                    favicon_count += 1
                if icon["icon_id"] is not None:
                    icon_id_map[icon["icon_id"]] = favicon_id

                # Cross-post to images table
                _cross_post_favicon_to_images(
                    evidence_conn, evidence_id, run_id,
                    icon_data, icon_md5, icon_sha256, icon_url,
                    browser, profile, file_info, output_dir,
                    extractor_name, extractor_version,
                )
                add_url(icon_url, "favicon_icon", last_updated)

        mappings = []
        for page_url, icon_id in pages:
            if icon_id in icon_id_map:
                mappings.append({
                    "favicon_id": icon_id_map[icon_id],
                    "page_url": page_url,
                    "browser": browser,
                    "profile": profile,
                    "run_id": run_id,
                })
            add_url(page_url, "favicon_page", None)
        if mappings:
            mapping_count = insert_favicon_mappings(evidence_conn, evidence_id, mappings)

    except Exception as e:
        LOGGER.error("Failed to parse favicons from %s: %s", db_path, e)
        if warning_collector:
            warning_collector.add_warning(
                warning_type="file_corrupt",
                category="database",
                severity="error",
                artifact_type="favicons",
                source_file=source_file,
                item_name="Favicons",
                item_value=str(e),
            )
        # Reported by the caller as a file that could not be ingested
        raise

    return favicon_count, mapping_count, url_list


def _icon_rows(conn: sqlite3.Connection, unread: Optional[UnreadParts]) -> Iterator[Dict[str, Any]]:
    """The icons that have a picture. A picture whose icon has no row in
    ``favicons`` is kept without address and type, and counted."""
    require_tables(conn, "favicons", "favicon_bitmaps")

    def icon(row: Dict[str, Any]) -> Dict[str, Any]:
        _check_picture(row["image_data"])
        if row["icon_id"] is not None and row["favicon_id"] is None:
            error = ValueError("the table favicons has no row for the icon of a picture")
            if unread is None:
                raise error
            unread.rows("icons", "value(s) of kept row(s)").add(error)
        # 0 is an icon without a type
        return {**row, "icon_type": 1 if row["icon_type"] == 0 else row["icon_type"]}

    optional = column_list(table_columns(conn, "favicon_bitmaps"), ("last_requested",), of="fb")
    yield from read_rows(
        conn,
        f"""
        SELECT fb.icon_id, fb.last_updated, fb.image_data, fb.width, fb.height,
            f.id AS favicon_id, f.url AS icon_url, f.icon_type, {optional}
        FROM favicon_bitmaps fb
        LEFT JOIN favicons f ON fb.icon_id = f.id
        WHERE fb.image_data IS NOT NULL
        """,
        "favicon_bitmaps and favicons",
        icon,
        side_texts=("icon_url",),
        side_numbers=("icon_id", "last_updated", "width", "height", "icon_type", "last_requested"),
        unread=unread, part="icons",
    )


def _check_picture(data: Any) -> None:
    """Raise for a picture that is not stored."""
    if not isinstance(data, bytes):
        raise TypeError(f"the picture is {type(data).__name__}, not a blob")
    if len(data) > MAX_ICON_SIZE_BYTES:
        raise ValueError(f"the picture has {len(data)} bytes, more than {MAX_ICON_SIZE_BYTES}")


def _page_rows(
    conn: sqlite3.Connection, unread: Optional[UnreadParts]
) -> Iterator[Tuple[str, Optional[int]]]:
    """Page URL and icon id of the pages with an icon."""
    require_tables(conn, "icon_mapping")
    yield from read_rows(
        conn, "SELECT page_url, icon_id FROM icon_mapping", "icon_mapping", _page_from_row,
        texts=("page_url",), side_numbers=("icon_id",), unread=unread, part="page mappings",
    )


def _page_from_row(row: Dict[str, Any]) -> Tuple[str, Optional[int]]:
    if row["page_url"] is None:
        raise TypeError("page_url is NULL")
    return row["page_url"], row["icon_id"]


# =============================================================================
# Top Sites Database Parsing
# =============================================================================

def parse_top_sites_database(
    db_path: Path,
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    run_id: str,
    browser: str,
    profile: str,
    file_info: Dict[str, Any],
    output_dir: Path,
    extractor_name: str,
    extractor_version: str,
    callbacks: Optional["ExtractorCallbacks"] = None,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> Tuple[int, List[Dict[str, Any]]]:
    """
    Parse a Chromium Top Sites SQLite database: the table ``top_sites``, in
    older versions ``thumbnails``.

    What cannot be read is added to ``unread`` and reported, the rest is
    stored (#233).

    Returns:
        Tuple of (count, url_list)

    Raises:
        PartNotRead: Something could not be read and nothing was; without
            ``unread`` as soon as something cannot be read
    """
    from core.database import insert_top_sites

    count = 0
    url_list: List[Dict[str, Any]] = []

    source_file = file_info.get("source_path", db_path.name)

    try:
        # Read-only: an open that may write would move the -wal into the
        # copy and delete it (#151)
        conn = open_copy_readonly(db_path, callbacks=callbacks)
        try:
            cursor = conn.cursor()
            discover_unknown_tables(
                cursor, KNOWN_TOP_SITES_DB_TABLES, TOP_SITES_TABLE_PATTERNS,
                source_file, warning_collector, "top_sites"
            )
            discover_unknown_columns(
                cursor, "top_sites", KNOWN_TOP_SITES_TABLE_COLUMNS,
                source_file, warning_collector, "top_sites"
            )
            sites = read_all(_top_site_rows(conn, unread), "top sites", unread)
            # The table of older versions
            if not sites:
                discover_unknown_columns(
                    cursor, "thumbnails", KNOWN_THUMBNAILS_COLUMNS,
                    source_file, warning_collector, "top_sites"
                )
                sites = read_all(_thumbnail_rows(conn, unread), "top sites", unread)
        finally:
            conn.close()
        if unread is not None:
            unread.raise_if_nothing(sites)
            unread.report(callbacks, LOGGER)

        # A write error is not caught here; the caller takes the file back
        records: List[Dict[str, Any]] = []
        for site in sites:
            record = {
                "browser": browser,
                "profile": profile,
                "url": site["url"],
                "title": site["title"],
                "url_rank": site["url_rank"],
                "run_id": run_id,
                "source_path": source_file,
                "partition_index": file_info.get("partition_index"),
                "fs_type": file_info.get("fs_type"),
                "logical_path": source_file,
                "forensic_path": source_file,
            }
            if "thumbnail" in site:
                record["last_forced_time_utc"] = webkit_to_iso8601(site["last_updated"])
                record["thumbnail_path"] = None
            thumbnail_data = site.get("thumbnail")
            if thumbnail_data:
                thumb_sha256 = hashlib.sha256(thumbnail_data).hexdigest()
                thumb_md5 = hashlib.md5(thumbnail_data).hexdigest()
                ext = detect_image_extension(thumbnail_data)

                # Write to disk
                thumb_dir = output_dir / "thumbnails" / browser / thumb_sha256[:2]
                thumb_dir.mkdir(parents=True, exist_ok=True)
                thumb_path = thumb_dir / f"{thumb_sha256}.{ext}"
                thumb_path.write_bytes(thumbnail_data)

                record["thumbnail_path"] = (
                    f"chromium_favicons/thumbnails/{browser}/{thumb_sha256[:2]}/{thumb_sha256}.{ext}"
                )

                # Cross-post thumbnail to images table
                _cross_post_thumbnail_to_images(
                    evidence_conn, evidence_id, run_id,
                    thumbnail_data, thumb_md5, thumb_sha256,
                    site["url"], browser, profile, file_info,
                    output_dir, extractor_name, extractor_version,
                )
            records.append(record)

        if records:
            count = insert_top_sites(evidence_conn, evidence_id, records)
            # Collect URLs (no deduplication)
            for record in records:
                if record["url"]:
                    domain, scheme = domain_and_scheme(record["url"])
                    url_list.append({
                        "url": record["url"],
                        "domain": domain,
                        "scheme": scheme,
                        "context": f"top_sites:{browser}:{profile}",
                        "timestamp": record.get("last_forced_time_utc"),
                    })

    except Exception as e:
        LOGGER.error("Failed to parse top sites from %s: %s", db_path, e)
        if warning_collector:
            warning_collector.add_warning(
                warning_type="file_corrupt",
                category="database",
                severity="error",
                artifact_type="top_sites",
                source_file=source_file,
                item_name="Top Sites",
                item_value=str(e),
            )
        # Reported by the caller as a file that could not be ingested
        raise

    return count, url_list


def _top_site_rows(conn: sqlite3.Connection, unread: Optional[UnreadParts]) -> Iterator[Dict[str, Any]]:
    """The rows of ``top_sites`` (database version 4 and later). A file has
    this table or ``thumbnails`` (components/history/core/browser/
    top_sites_database.cc)."""
    if not has_table(conn, "top_sites") and has_table(conn, "thumbnails"):
        return
    if not has_table(conn, "top_sites"):
        raise PartNotRead("the file has no table top_sites and no table thumbnails")
    yield from read_rows(
        conn, "SELECT url, title, url_rank FROM top_sites", "top_sites", _site_from_row,
        texts=("url",), side_texts=("title",), side_numbers=("url_rank",),
        unread=unread, part="top sites",
    )


def _thumbnail_rows(conn: sqlite3.Connection, unread: Optional[UnreadParts]) -> Iterator[Dict[str, Any]]:
    """The rows of ``thumbnails``, with the picture of the page; nothing in a
    file of a later version."""
    if not has_table(conn, "thumbnails"):
        return

    def site(row: Dict[str, Any]) -> Dict[str, Any]:
        _site_from_row(row)
        if row["thumbnail"] is not None:
            try:
                _check_picture(row["thumbnail"])
            except ValueError as error:
                if unread is None:
                    raise
                unread.rows("top sites", "picture(s)").add(error)
                row["thumbnail"] = None
        return row

    yield from read_rows(
        conn, "SELECT url, title, url_rank, thumbnail, last_updated FROM thumbnails", "thumbnails", site,
        texts=("url",), side_texts=("title",), side_numbers=("url_rank", "last_updated"),
        side_blobs=("thumbnail",),
        unread=unread, part="top sites",
    )


def _site_from_row(row: Dict[str, Any]) -> Dict[str, Any]:
    if row["url"] is None:
        raise TypeError("url is NULL")
    return row


# =============================================================================
# Cross-posting to Images Table
# =============================================================================

def _cross_post_favicon_to_images(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    run_id: str,
    icon_data: bytes,
    icon_md5: str,
    icon_sha256: str,
    icon_url: Optional[str],
    browser: str,
    profile: str,
    file_info: Dict[str, Any],
    output_dir: Path,
    extractor_name: str,
    extractor_version: str,
) -> None:
    """
    Cross-post a favicon icon to the images table for unified image analysis.
    """
    from core.database import insert_image_with_discovery
    from core.phash import compute_phash, compute_phash_prefix

    ext = detect_image_extension(icon_data)
    rel_path = f"chromium_favicons/icons/{browser}/{icon_sha256[:2]}/{icon_sha256}.{ext}"

    # Compute pHash (skip SVG and unknown formats)
    phash = None
    phash_prefix = None
    if ext not in ("svg", "bin"):
        try:
            phash = compute_phash(io.BytesIO(icon_data))
            if phash:
                phash_prefix = compute_phash_prefix(phash)
        except Exception as e:
            LOGGER.debug("pHash computation failed for favicon: %s", e)

    image_data = {
        "rel_path": rel_path,
        "filename": f"{icon_sha256}.{ext}",
        "md5": icon_md5,
        "sha256": icon_sha256,
        "phash": phash,
        "phash_prefix": phash_prefix,
        "file_type": ext,
        "size_bytes": len(icon_data),
        "notes": f"Favicon from {browser}/{profile}",
    }

    discovery_data = {
        "discovered_by": extractor_name,
        "run_id": run_id,
        "extractor_version": extractor_version,
        "source_path": file_info.get("source_path"),
        "cache_url": icon_url,
    }

    # A write error is not caught here; the caller takes the file back
    insert_image_with_discovery(evidence_conn, evidence_id, image_data, discovery_data)


def _cross_post_thumbnail_to_images(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    run_id: str,
    thumbnail_data: bytes,
    thumb_md5: str,
    thumb_sha256: str,
    page_url: Optional[str],
    browser: str,
    profile: str,
    file_info: Dict[str, Any],
    output_dir: Path,
    extractor_name: str,
    extractor_version: str,
) -> None:
    """
    Cross-post a top site thumbnail to the images table for unified image analysis.
    """
    from core.database import insert_image_with_discovery
    from core.phash import compute_phash, compute_phash_prefix

    ext = detect_image_extension(thumbnail_data)
    rel_path = f"chromium_favicons/thumbnails/{browser}/{thumb_sha256[:2]}/{thumb_sha256}.{ext}"

    # Compute pHash
    phash = None
    phash_prefix = None
    if ext not in ("svg", "bin"):
        try:
            phash = compute_phash(io.BytesIO(thumbnail_data))
            if phash:
                phash_prefix = compute_phash_prefix(phash)
        except Exception as e:
            LOGGER.debug("pHash computation failed for thumbnail: %s", e)

    image_data = {
        "rel_path": rel_path,
        "filename": f"{thumb_sha256}.{ext}",
        "md5": thumb_md5,
        "sha256": thumb_sha256,
        "phash": phash,
        "phash_prefix": phash_prefix,
        "file_type": ext,
        "size_bytes": len(thumbnail_data),
        "notes": f"Top Sites thumbnail from {browser}/{profile}",
    }

    discovery_data = {
        "discovered_by": extractor_name,
        "run_id": run_id,
        "extractor_version": extractor_version,
        "source_path": file_info.get("source_path"),
        "cache_url": page_url,
    }

    # A write error is not caught here; the caller takes the file back
    insert_image_with_discovery(evidence_conn, evidence_id, image_data, discovery_data)
