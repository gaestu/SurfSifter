"""
Firefox Downloads parsing utilities with schema warning support.

This module provides parsing functions for Firefox downloads from places.sqlite,
with integrated schema warning collection to detect unknown formats.

Features:
- Modern annotation-based downloads (Firefox v26+)
- Legacy moz_downloads table (Firefox < v26)
- PRTime timestamp conversion to ISO 8601
- Schema warning collection for unknown tables, annotations, and JSON keys

Usage:
    from extractors.browser.firefox.downloads._parsers import parse_downloads
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterator, Optional, Set, Tuple, TYPE_CHECKING
from urllib.parse import unquote

from extractors._shared.extraction_warnings import warn_unknown_schema
from extractors._shared.timestamps import prtime_to_iso, unix_milliseconds_to_iso
from extractors._shared.unread_json import JsonEntry, json_object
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
from ._schemas import (
    KNOWN_PLACES_TABLES,
    DOWNLOADS_TABLE_PATTERNS,
    KNOWN_DOWNLOAD_ANNOTATIONS,
    KNOWN_ANNOTATION_ATTRIBUTES,
    KNOWN_METADATA_KEYS,
    KNOWN_LEGACY_DOWNLOADS_COLUMNS,
    KNOWN_REPUTATION_VERDICTS,
    FIREFOX_STATE_MAP,
    get_state_label,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector


# =============================================================================
# Data Classes
# =============================================================================


@dataclass
class FirefoxDownload:
    """Single download record from Firefox."""

    url: str
    target_path: str
    filename: str

    # Timestamps (ISO 8601)
    start_time_utc: Optional[str]
    end_time_utc: Optional[str]

    # Size info
    total_bytes: Optional[int]
    received_bytes: Optional[int]

    # Status
    state: str  # complete, in_progress, cancelled, failed, etc.
    mime_type: Optional[str]
    referrer: Optional[str]

    # Forensic fields
    deleted: bool = False  # File was manually removed (from metaData.deleted)
    danger_type: Optional[str] = None  # reputationCheckVerdict if blocked


# =============================================================================
# Main Parsing Functions
# =============================================================================


def parse_downloads(
    db_path: Path,
    source_file: Optional[str] = None,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    *,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> Iterator[FirefoxDownload]:
    """
    Parse Firefox downloads from places.sqlite with schema warning support.

    Modern Firefox (v26+) uses moz_annos annotations.
    Legacy Firefox (< v26) uses moz_downloads table.

    Args:
        db_path: Path to places.sqlite
        source_file: Logical path for warning context (optional)
        warning_collector: Collector for schema warnings (optional)
        unread: Takes the rows, values and parts (details, referrers) that
            could not be read (#233). Without it they raise ``PartNotRead``.
        callbacks: Of the run; its log says when the copy was read with an
            open transaction rolled back

    Yields:
        FirefoxDownload records

    Raises:
        PartNotRead: The file could not be opened, has not the tables of
            either version, a query failed, or reading stopped after some
            rows. A file without a download yields nothing and raises nothing.
    """
    with open_copy(db_path, callbacks) as conn:
        warn_unknown_schema(
            warning_collector, conn, source_file or "places.sqlite", "downloads",
            known_tables=KNOWN_PLACES_TABLES, patterns=DOWNLOADS_TABLE_PATTERNS,
            known_columns={"moz_downloads": KNOWN_LEGACY_DOWNLOADS_COLUMNS},
        )

        found = _FoundValues()
        if has_table(conn, "moz_downloads"):
            # Legacy Firefox
            yield from _parse_legacy_downloads(conn, unread, found)
        else:
            # Modern Firefox with annotations
            yield from _parse_annotation_downloads(conn, source_file, warning_collector, unread, found)

        # Report collected warnings
        if warning_collector:
            _report_unknown_states(found.states, source_file, warning_collector)
            _report_unknown_metadata_keys(found.metadata_keys, source_file, warning_collector)
            _report_unknown_verdicts(found.verdicts, source_file, warning_collector)


@dataclass
class _FoundValues:
    """What the downloads of a file hold, for the schema warnings."""

    states: Set[Any] = field(default_factory=set)
    metadata_keys: Set[str] = field(default_factory=set)
    verdicts: Set[str] = field(default_factory=set)


# =============================================================================
# Schema Warning Helpers
# =============================================================================


def _check_unknown_annotations(
    found_names: Set[str],
    source_file: Optional[str],
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """Report unknown annotation attributes that might be download-related."""
    for attr_name in found_names - KNOWN_ANNOTATION_ATTRIBUTES:
        # Filter to download-related annotations
        if "download" in attr_name.lower():
            warning_collector.add_warning(
                warning_type="unknown_column",
                category="database",
                severity="warning",
                artifact_type="downloads",
                source_file=source_file or "places.sqlite",
                item_name=f"moz_anno_attributes.{attr_name}",
                item_value="unknown annotation attribute",
            )


def _report_unknown_metadata_keys(
    found_keys: Set[str],
    source_file: Optional[str],
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """Report unknown metadata keys after parsing all records."""
    unknown_keys = found_keys - KNOWN_METADATA_KEYS
    for key in unknown_keys:
        warning_collector.add_warning(
            warning_type="json_unknown_key",
            category="json",
            severity="info",
            artifact_type="downloads",
            source_file=source_file or "places.sqlite",
            item_name=f"metaData.{key}",
            item_value="unknown metadata key",
        )


def _report_unknown_states(
    found_states: Set[int],
    source_file: Optional[str],
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """Report unknown state codes after parsing all records."""
    known_states = set(FIREFOX_STATE_MAP.keys())
    unknown_states = found_states - known_states

    for state_code in unknown_states:
        warning_collector.add_unknown_token_type(
            token_type=state_code,
            source_file=source_file or "places.sqlite",
            artifact_type="downloads",
        )


def _report_unknown_verdicts(
    found_verdicts: Set[str],
    source_file: Optional[str],
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """Report unknown reputation verdicts after parsing."""
    unknown_verdicts = found_verdicts - KNOWN_REPUTATION_VERDICTS
    for verdict in unknown_verdicts:
        warning_collector.add_warning(
            warning_type="unknown_enum_value",
            category="database",
            severity="info",
            artifact_type="downloads",
            source_file=source_file or "places.sqlite",
            item_name="reputationCheckVerdict",
            item_value=verdict,
        )


# =============================================================================
# Annotation-based Parsing (Modern Firefox v26+)
# =============================================================================


_DESTINATION = "downloads/destinationFileURI"
_DETAILS = "downloads/metaData"


def _parse_annotation_downloads(
    conn: sqlite3.Connection,
    source_file: Optional[str],
    warning_collector: Optional["ExtractionWarningCollector"],
    unread: Optional[UnreadParts],
    found: _FoundValues,
) -> Iterator[FirefoxDownload]:
    """
    Parse downloads from modern Firefox moz_annos annotations (v26+).

    Firefox stores download metadata in two annotations of the page of the URL:
    - downloads/destinationFileURI: file:/// path to downloaded file
    - downloads/metaData: JSON with state, endTime, fileSize, deleted, reputationCheckVerdict

    Either can be there without the other: the second is written when the
    download ends, and it stays when Firefox could not add the first. The
    details, the referrers and the downloads are read independently.
    """
    require_tables(conn, "moz_annos", "moz_places", "moz_anno_attributes")

    limit = TextLimit.of(conn)
    # Id -> name. The names are added with the first download of the profile
    names = list(_annotation_names(conn, limit))
    if warning_collector:
        _check_unknown_annotations({name for _, name in names if name}, source_file, warning_collector)
    attributes = {name: row_id for row_id, name in names if name in (_DESTINATION, _DETAILS)}
    if len(attributes) < 2:
        try:
            _count_unnamed_annotations(conn, {id_key(row_id) for row_id, name in names if name}, unread)
        except PartNotRead as error:
            # With one of the names, there are downloads to read
            if not attributes or unread is None:
                raise
            unread.add("annotations without a name", error)
    if not attributes:
        return
    destination_id, details_id = attributes.get(_DESTINATION), attributes.get(_DETAILS)

    # Page -> content of downloads/metaData
    details = dict(read_all(read_rows(
        conn, "SELECT place_id, content FROM moz_annos WHERE anno_attribute_id = ?", "moz_annos",
        lambda row: (id_key(row["place_id"]), row["content"]), (details_id,),
        side_texts=("content",), limit=limit, unread=unread, part="downloads",
    ), "details of the downloads", unread))
    referrers = dict(read_all(_referrer_rows(conn, limit, unread), "referrers of the downloads", unread))

    def download(row: Dict[str, Any]) -> FirefoxDownload:
        if not row["url"]:
            raise ValueError("the download has no URL in moz_places")
        target_path = _path_of_uri(row["destination"])
        referrer = referrers.get(id_key(row["place_id"]))
        try:
            limit.take(referrer)
        except ValueError as error:
            value_not_read(error, "downloads", unread)
            referrer = None
        record = FirefoxDownload(
            url=row["url"],
            target_path=target_path,
            filename=_extract_filename(target_path),
            # Firefox doesn't store the start; Places has the visit when the
            # download was started
            start_time_utc=prtime_to_iso(row["last_visit_date"]),
            end_time_utc=None,
            total_bytes=None,
            received_bytes=None,
            state="unknown",
            mime_type=None,  # Not stored in annotations
            referrer=referrer,
        )
        content = details.get(id_key(row["place_id"]))
        if content is not None:
            # Counted for each row: many can have the details of one page
            try:
                limit.take(content)
            except ValueError as error:
                value_not_read(error, "downloads", unread)
            else:
                _add_details(record, content, unread, found)
        return record

    yield from read_rows(
        conn,
        """
        SELECT a.place_id AS place_id, p.url AS url, p.last_visit_date AS last_visit_date,
            CASE WHEN a.anno_attribute_id = :destination THEN a.content END AS destination
        FROM moz_annos a
        LEFT JOIN moz_places p ON p.id = a.place_id AND p.rowid = a.place_id
        WHERE a.anno_attribute_id = :destination
            OR (a.anno_attribute_id = :details AND (a.place_id IS NULL OR a.place_id NOT IN (
                SELECT place_id FROM moz_annos WHERE anno_attribute_id = :destination AND place_id IS NOT NULL
            )))
        """,
        "moz_annos and moz_places",
        download,
        {"destination": destination_id, "details": details_id},
        texts=("url",), side_texts=("destination",), side_numbers=("last_visit_date",),
        limit=limit, unread=unread, part="downloads",
    )


def _annotation_names(conn: sqlite3.Connection, limit: TextLimit) -> Iterator[Tuple[Any, Optional[str]]]:
    """Id and name of the annotations; None for a name that is not a text in
    the encoding of the database."""
    [encoding] = read_rows(conn, "PRAGMA encoding", "the encoding", lambda row: row["encoding"])

    def id_and_name(row: Dict[str, Any]) -> Tuple[Any, Optional[str]]:
        try:
            return row["id"], None if row["name"] is None else row["name"].decode(encoding)
        except UnicodeDecodeError:
            return row["id"], None

    return read_rows(
        conn, "SELECT id, CAST(name AS BLOB) AS name FROM moz_anno_attributes", "moz_anno_attributes",
        id_and_name, limit=limit,
    )


def _count_unnamed_annotations(
    conn: sqlite3.Connection, named: Set[str], unread: Optional[UnreadParts]
) -> None:
    """The name of an annotation that says "download" is missing, as in a
    profile without a download: annotations whose id is not in ``named`` may
    be downloads."""
    count = sum(read_rows(
        conn, "SELECT anno_attribute_id AS id, count(*) AS rows FROM moz_annos GROUP BY anno_attribute_id",
        "moz_annos", lambda row: 0 if id_key(row["id"]) in named else row["rows"],
    ))
    if count:
        value_not_read(
            ValueError(f"{count} annotation(s) have no readable name in moz_anno_attributes"),
            "downloads", unread, "file(s)",
        )


def _add_details(
    record: FirefoxDownload, content: str, unread: Optional[UnreadParts], found: _FoundValues
) -> None:
    """What ``downloads/metaData`` says about a download."""
    try:
        entry = JsonEntry(json_object(json.loads(content), _DETAILS), name=_DETAILS)
    except (PartNotRead, RecursionError, ValueError) as error:
        entry = JsonEntry({}, errors=[error])
    found.metadata_keys.update(entry.keys())

    state = entry.number("state")
    if state is not None:
        found.states.add(state)
        record.state = get_state_label(state)
    # When the download finished or stopped (JavaScript milliseconds)
    record.end_time_utc = unix_milliseconds_to_iso(entry.number("endTime"))
    # Final size on disk; partial downloads are not tracked
    record.total_bytes = record.received_bytes = entry.number("fileSize")
    # The file was manually removed via browser UI
    record.deleted = bool(entry.flag("deleted"))
    # Block reason if the download was flagged
    record.danger_type = entry.text("reputationCheckVerdict")
    if record.danger_type:
        found.verdicts.add(record.danger_type)
    entry.hand_over(unread, "downloads", "row(s)")


def _referrer_rows(
    conn: sqlite3.Connection, limit: TextLimit, unread: Optional[UnreadParts]
) -> Iterator[Tuple[str, str]]:
    """
    Page of a download -> URL of the page it was started from.

    Downloads create a visit with transition=7 (TRANSITION_DOWNLOAD).
    The from_visit points to the page that initiated the download.
    """
    require_tables(conn, "moz_historyvisits")
    yield from read_rows(
        conn,
        """
        SELECT v.place_id AS place_id, p.url AS url
        FROM moz_historyvisits v
        JOIN moz_historyvisits v2 ON v2.id = v.from_visit AND v2.rowid = v.from_visit
        JOIN moz_places p ON p.id = v2.place_id AND p.rowid = v2.place_id
        WHERE v.visit_type = 7
        ORDER BY v.id
        """,
        "moz_historyvisits and moz_places",
        lambda row: (id_key(row["place_id"]), row["url"]),
        texts=("url",), limit=limit, unread=unread, part="referrers of the downloads",
    )


# =============================================================================
# Legacy Parsing (Firefox < v26)
# =============================================================================


# The states of nsIDownloadManager; the annotations use the same numbers but 9
_LEGACY_STATE_MAP = {**FIREFOX_STATE_MAP, 9: "blocked_policy"}

_LEGACY_TEXTS = ("name", "target", "referrer", "mimeType")
_LEGACY_NUMBERS = ("startTime", "endTime", "state", "currBytes", "maxBytes")


def _parse_legacy_downloads(
    conn: sqlite3.Connection,
    unread: Optional[UnreadParts],
    found: _FoundValues,
) -> Iterator[FirefoxDownload]:
    """Parse downloads from legacy Firefox moz_downloads table."""
    def download(row: Dict[str, Any]) -> FirefoxDownload:
        if not row["source"]:
            raise ValueError("the download has no source")
        target_path = _path_of_uri(row["target"])
        state = row["state"]
        if state is not None:
            found.states.add(state)
        return FirefoxDownload(
            url=row["source"],
            target_path=target_path,
            filename=row["name"] or _extract_filename(target_path),
            start_time_utc=prtime_to_iso(row["starttime"]),
            end_time_utc=prtime_to_iso(row["endtime"]),
            total_bytes=row["maxbytes"],
            received_bytes=row["currbytes"],
            state="unknown" if state is None else _LEGACY_STATE_MAP.get(state, f"unknown_{state}"),
            mime_type=row["mimetype"],
            referrer=row["referrer"],
        )

    columns = column_list(table_columns(conn, "moz_downloads"), (*_LEGACY_TEXTS, *_LEGACY_NUMBERS))
    yield from read_rows(
        conn,
        f"SELECT source, {columns} FROM moz_downloads",
        "moz_downloads",
        download,
        texts=("source",),
        side_texts=[name.lower() for name in _LEGACY_TEXTS],
        side_numbers=[name.lower() for name in _LEGACY_NUMBERS],
        limit=TextLimit.of(conn), unread=unread, part="downloads",
    )


# =============================================================================
# Utility Functions
# =============================================================================


def _path_of_uri(uri: Optional[str]) -> str:
    """The path of a file:/// URI; another text as it is."""
    if uri and uri.startswith("file:///"):
        return unquote(uri[7:])
    return uri or ""


def _extract_filename(path: str) -> str:
    """Extract filename from a path (Windows or Unix)."""
    if not path:
        return ""

    # Handle both Windows backslashes and Unix forward slashes
    if '\\' in path:
        parts = path.split('\\')
    else:
        parts = path.split('/')

    return parts[-1] if parts else ""
