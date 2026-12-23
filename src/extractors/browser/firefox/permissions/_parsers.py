"""
Firefox Permissions parsing functions.

Modular parsers for Firefox permissions.sqlite and content-prefs.sqlite files.
These parsers are used by the extractor during ingestion phase.

Features:
- permissions.sqlite moz_perms table parsing (moz_hosts before Firefox 42)
- content-prefs.sqlite parsing (groups/settings/prefs)
- Schema warning support for unknown tables/columns
- Unknown permission type tracking
"""

from __future__ import annotations

import math
import sqlite3
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple, TYPE_CHECKING

from core.database import UNUSABLE_END_NOTE
from extractors._shared.extraction_warnings import warn_unknown_schema
from extractors._shared.timestamps import unix_milliseconds_to_iso, unix_to_iso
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
    KNOWN_PERMISSIONS_TABLES,
    KNOWN_MOZ_PERMS_COLUMNS,
    KNOWN_CONTENT_PREFS_TABLES,
    KNOWN_GROUPS_COLUMNS,
    KNOWN_SETTINGS_COLUMNS,
    KNOWN_PREFS_COLUMNS,
    PERMISSIONS_TABLE_PATTERNS,
    CONTENT_PREFS_TABLE_PATTERNS,
    FIREFOX_PERMISSION_VALUES,
    FIREFOX_PERMISSION_TYPE_MAP,
    CONTENT_PREF_TYPE_MAP,
    get_permission_value_name,
    normalize_permission_type,
    get_expire_type_name,
    normalize_content_pref_type,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector


def _record(file_entry: Dict[str, Any], file_path: Path, run_id: str, discovered_by: str) -> Dict[str, Any]:
    """The values every record of a file has."""
    return {
        "browser": file_entry.get("browser", "firefox"),
        "profile": file_entry.get("profile", "default"),
        "run_id": run_id,
        "source_path": file_entry.get("logical_path", str(file_path)),
        "discovered_by": discovered_by,
        "partition_index": file_entry.get("partition_index"),
        "fs_type": file_entry.get("fs_type"),
        "logical_path": file_entry.get("logical_path", ""),
        "forensic_path": file_entry.get("forensic_path"),
    }


def _track_values(
    warning_collector: Optional["ExtractionWarningCollector"],
    source_file: str,
    artifact_type: str,
    known: Dict[Any, str],
    found: Set[Any],
    value_name: str,
) -> None:
    if warning_collector is None:
        return
    from extractors._shared.extraction_warnings import track_unknown_values

    track_unknown_values(
        warning_collector=warning_collector,
        known_mapping=known,
        found_values=found - {None},
        value_name=value_name,
        source_file=source_file,
        artifact_type=artifact_type,
    )


# =============================================================================
# permissions.sqlite Parsing
# =============================================================================

# expireType and expireTime came with version 2 of the database and
# modificationTime with version 4 (PermissionManager.cpp)
_PERMISSION_NUMBERS = ("permission", "expireType", "expireTime", "modificationTime")


def parse_permissions_file(
    file_path: Path,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> List[Dict[str, Any]]:
    """
    Parse Firefox permissions.sqlite and return permission records.

    Args:
        file_path: Path to extracted permissions.sqlite file
        file_entry: Manifest entry with browser, profile, logical_path, etc.
        run_id: Current extraction run ID
        discovered_by: Extractor identification string
        warning_collector: Optional collector for schema warnings
        unread: Takes what of the file could not be read (#233); the records
            read are returned. Without it that raises ``PartNotRead``.
        callbacks: Of the run; its log says when the copy was read with an
            open transaction rolled back

    Returns:
        List of permission record dicts ready for database insertion
    """
    source_file = file_entry.get("logical_path", str(file_path))
    common = _record(file_entry, file_path, run_id, discovered_by)
    found_permission_values: Set[Any] = set()
    found_permission_types: Set[str] = set()

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        for name in ("origin", "type"):
            if row[name] is None:
                raise TypeError(f"{name} is NULL")
        found_permission_types.add(row["type"])
        found_permission_values.add(row["permission"])
        # Milliseconds, unlike most times of Firefox (#256)
        expires_at_utc = unix_milliseconds_to_iso(row["expiretime"])
        has_end = row["expiretime"] != 0 and row["expiretime_type"] != "null"
        return {
            **common,
            "origin": row["origin"],
            "permission_type": normalize_permission_type(row["type"]),
            "permission_value": get_permission_value_name(row["permission"]),
            "raw_type": row["type"],
            "raw_value": row["permission"],
            "granted_at_utc": unix_milliseconds_to_iso(row["modificationtime"]),
            "expires_at_utc": expires_at_utc,
            "expires_type": get_expire_type_name(row["expiretype"]),
            "notes": UNUSABLE_END_NOTE if has_end and not expires_at_utc else None,
        }

    def rows() -> Iterator[Dict[str, Any]]:
        with open_copy(file_path, callbacks) as conn:
            # Firefox < 42 has moz_hosts. Later versions keep it beside
            # moz_perms as a backup from before the change
            table = "moz_perms" if has_table(conn, "moz_perms") else "moz_hosts"
            if table == "moz_hosts" and not has_table(conn, "moz_hosts"):
                raise PartNotRead("the file has no table moz_perms and no table moz_hosts")
            warn_unknown_schema(
                warning_collector, conn, source_file, "permissions",
                known_tables=KNOWN_PERMISSIONS_TABLES, patterns=PERMISSIONS_TABLE_PATTERNS,
                known_columns={table: KNOWN_MOZ_PERMS_COLUMNS},
            )
            columns = table_columns(conn, table)
            if columns.isdisjoint(("origin", "host")):
                raise PartNotRead(f"the table {table} has no column origin")
            # A permission from before the column has no end
            expire_type = "expireType" if "expiretype" in columns else "0 AS expireType"
            others = column_list(
                columns, [name for name in ("origin", *_PERMISSION_NUMBERS) if name != "expireType"],
                older={"origin": ("host",)},
            )
            end_type = "typeof(expireTime)" if "expiretime" in columns else "'null'"
            yield from read_rows(
                conn,
                f"SELECT type, {expire_type}, {others}, {end_type} AS expiretime_type FROM {table}",
                table,
                record,
                texts=("origin", "type"),
                side_numbers=[name.lower() for name in _PERMISSION_NUMBERS],
                limit=TextLimit.of(conn), unread=unread, part="permissions",
            )

    records = read_all(rows(), "permissions", unread)
    for known, found, name in (
        (FIREFOX_PERMISSION_VALUES, found_permission_values, "permission_value"),
        (FIREFOX_PERMISSION_TYPE_MAP, found_permission_types, "permission_type"),
    ):
        _track_values(warning_collector, source_file, "permissions", known, found, name)
    return records


# =============================================================================
# content-prefs.sqlite Parsing
# =============================================================================

# The parts of the file beside the settings
_SITES = "sites of the site settings"
_SETTING_NAMES = "names of the site settings"


def parse_content_prefs_file(
    file_path: Path,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> List[Dict[str, Any]]:
    """
    Parse Firefox content-prefs.sqlite and return preference records.

    content-prefs.sqlite stores site-specific preferences like:
    - browser.zoom.siteSpecific (zoom level per site)
    - media.autoplay.default (autoplay policy)
    - permissions.default.* (default permission states)

    These are stored as permission records with appropriate type normalization.
    The names of the sites and of the settings have tables of their own and
    are read independently of the settings.

    Args:
        file_path: Path to extracted content-prefs.sqlite file
        file_entry: Manifest entry with browser, profile, logical_path, etc.
        run_id: Current extraction run ID
        discovered_by: Extractor identification string
        warning_collector: Optional collector for schema warnings
        unread: Takes what of the file could not be read (#233); the records
            read are returned. Without it that raises ``PartNotRead``.
        callbacks: Of the run; its log says when the copy was read with an
            open transaction rolled back

    Returns:
        List of permission record dicts ready for database insertion
    """
    source_file = file_entry.get("logical_path", str(file_path))
    common = _record(file_entry, file_path, run_id, discovered_by)
    found_setting_names: Set[str] = set()

    def rows() -> Iterator[Dict[str, Any]]:
        with open_copy(file_path, callbacks) as conn:
            warn_unknown_schema(
                warning_collector, conn, source_file, "content_prefs",
                known_tables=KNOWN_CONTENT_PREFS_TABLES, patterns=CONTENT_PREFS_TABLE_PATTERNS,
                known_columns={"groups": KNOWN_GROUPS_COLUMNS, "settings": KNOWN_SETTINGS_COLUMNS, "prefs": KNOWN_PREFS_COLUMNS},
            )
            require_tables(conn, "prefs")
            sites = _names_by_id(conn, "groups", _SITES, unread)
            names = _names_by_id(conn, "settings", _SETTING_NAMES, unread)

            limit = TextLimit.of(conn)

            def name_of(found: Dict[str, str], row_id: Any, table: str, part: str) -> str:
                """The name of a site or a setting; "" when it is not known. A
                table that was not read is reported as a part of the file."""
                key = id_key(row_id)
                if key not in found and not (unread is not None and unread.has(part)):
                    value_not_read(ValueError(f"{table} has no row for a site setting"), "site settings", unread)
                name = found.get(key, "")
                limit.take(name)
                return name

            def record(row: Dict[str, Any]) -> Dict[str, Any]:
                # A setting without a group is one for all sites
                origin = "" if row["groupid"] is None else name_of(sites, row["groupid"], "groups", _SITES)
                setting_name = name_of(names, row["settingid"], "settings", _SETTING_NAMES) or "unknown"
                found_setting_names.add(setting_name)
                value = row["value"]
                if isinstance(value, float) and not math.isfinite(value):
                    value_not_read(ValueError(f"value is {value}, no number"), "site settings", unread)
                    value = None
                return {
                    **common,
                    "origin": origin,
                    "permission_type": normalize_content_pref_type(setting_name),
                    "permission_value": _normalize_content_pref_value(setting_name, value),
                    "raw_type": setting_name,
                    "raw_value": value,
                    # Seconds, with a fraction (#256)
                    "granted_at_utc": unix_to_iso(row["timestamp"]),
                    "expires_at_utc": None,  # content-prefs don't expire
                    "expires_type": "permanent",
                }

            timestamp = column_list(table_columns(conn, "prefs"), ("timestamp",))
            yield from read_rows(
                conn,
                f"SELECT groupID, settingID, value, {timestamp} FROM prefs",
                "prefs",
                record,
                side_values=("value",), side_numbers=("timestamp",),
                unread=unread, part="site settings",
            )

    records = read_all(rows(), "site settings", unread)
    _track_values(
        warning_collector, source_file, "content_prefs",
        CONTENT_PREF_TYPE_MAP, found_setting_names, "content_pref_setting",
    )
    return records


def _names_by_id(
    conn: sqlite3.Connection, table: str, part: str, unread: Optional[UnreadParts]
) -> Dict[str, str]:
    """Id -> name of ``groups`` or ``settings``."""
    def rows() -> Iterator[Tuple[str, str]]:
        require_tables(conn, table)
        yield from read_rows(
            conn, f'SELECT id, name FROM "{table}"', table,
            lambda row: (id_key(row["id"]), row["name"] or ""),
            side_texts=("name",), limit=TextLimit.of(conn), unread=unread, part=part,
        )

    return dict(read_all(rows(), part, unread))


def _normalize_content_pref_value(setting_name: str, value: Any) -> str:
    """
    Normalize content-prefs values to human-readable strings.

    Args:
        setting_name: The preference setting name
        value: The raw preference value

    Returns:
        Human-readable string representation
    """
    if value is None:
        return "unknown"

    # Zoom levels (stored as float multiplier, e.g., 1.1 = 110%)
    if "zoom" in setting_name.lower():
        try:
            zoom_pct = float(value) * 100
            return f"{zoom_pct:.0f}%"
        except (ValueError, TypeError, OverflowError):
            return str(value)

    # Boolean-like integer values
    if isinstance(value, (int, float)):
        int_value = int(value)
        if int_value == 0:
            return "disabled"
        elif int_value == 1:
            return "enabled"
        elif int_value == 2:
            return "allow"
        elif int_value == 3:
            return "block"

    return str(value)
