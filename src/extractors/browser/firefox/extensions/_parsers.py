"""
Parsing of extensions.json and addons.json of a Firefox profile.

What of a file cannot be read is left out and counted in an ``UnreadParts``
(#233); without one the first such thing raises ``PartNotRead``. Unknown keys
become extraction warnings.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from extractors._shared.unread_json import JsonEntry, json_type, list_at, load_json_object, read_entries
from extractors._shared.unread_parts import PartNotRead, TextLimit, UnreadParts

from ._schemas import (
    KNOWN_ADDON_KEYS,
    KNOWN_ADDONS_JSON_ADDON_KEYS,
    KNOWN_EXTENSIONS_JSON_ROOT_KEYS,
    KNOWN_SIGNED_STATES,
    should_skip_addon_type,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

# What an add-on counts of the ``TextLimit``: the JSON text of one can have a
# few characters, its record takes over a thousand bytes
_RECORD_SIZE = 1000

# Mozilla allows 255 characters
_LONGEST_ID = 255


# =============================================================================
# Main Parsing Functions
# =============================================================================

def parse_extensions_json(
    file_path: Path,
    browser: str,
    profile: str,
    file_entry: Dict[str, Any],
    listing_urls: Dict[str, str],
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    The add-ons of an extensions.json.

    Args:
        file_path: Path to extracted extensions.json file
        browser: Browser identifier (firefox, tor, etc.)
        profile: Profile name
        file_entry: File metadata dict from manifest
        listing_urls: What ``parse_addons_json`` gives for the addons.json of
            the same profile: the homepage of an add-on that names none
        warning_collector: Optional warning collector for schema discovery
        unread: Takes the add-ons and values that could not be read (#233)

    Raises:
        PartNotRead: The file has no list of add-ons, or something of it
            could not be read and there is no add-on
        ValueError, OSError: The file could not be read
    """
    source_file = file_entry.get("logical_path", str(file_path))
    data = load_json_object(file_path)
    addons = _addons_of(data)
    if warning_collector:
        _check_unknown_keys(
            data, KNOWN_EXTENSIONS_JSON_ROOT_KEYS, warning_collector, source_file, "extensions.json root",
        )
    limit = TextLimit(file_path.stat().st_size)

    def extension(_index: int, entry: JsonEntry) -> Optional[Dict[str, Any]]:
        info = parse_firefox_addon(entry, browser, profile, source_file, warning_collector=warning_collector)
        if info is None:
            return None
        limit.take_size(_RECORD_SIZE)
        return {
            **info,
            "homepage_url": info["homepage_url"] or listing_urls.get(info["extension_id"]),
            "partition_index": file_entry.get("partition_index"),
            "fs_type": file_entry.get("fs_type"),
            "forensic_path": file_entry.get("forensic_path"),
        }

    extensions = read_entries(enumerate(addons), extension, part="add-ons", unread=unread)
    if unread is not None:
        unread.raise_if_nothing(extensions)
    return extensions


def parse_addons_json(
    file_path: Path,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    source_file: Optional[str] = None,
    unread: Optional[UnreadParts] = None,
) -> Dict[str, str]:
    """
    The pages of the add-ons on addons.mozilla.org, by the id of the add-on.

    Raises:
        PartNotRead: The file has no list of add-ons, or something of it
            could not be read and there is no add-on
        ValueError, OSError: The file could not be read
    """
    src_file = source_file or str(file_path)

    def listing(_index: int, entry: JsonEntry) -> tuple[str, Optional[str]]:
        addon_id = _id_of(entry)
        if warning_collector:
            _check_unknown_keys(
                entry.data, KNOWN_ADDONS_JSON_ADDON_KEYS, warning_collector, src_file, f"addons.json addon {_short_id(entry)}",
            )
        return addon_id, entry.text("amoListingURL")

    entries = read_entries(
        enumerate(_addons_of(load_json_object(file_path))), listing, part="add-ons", unread=unread
    )
    if unread is not None:
        unread.raise_if_nothing(entries)
    return {addon_id: url for addon_id, url in entries if url}


def _addons_of(data: Dict[str, Any]) -> List[Any]:
    """The list both files always have, also when it is empty."""
    if data.get("addons") is None:
        raise PartNotRead("the file has no list of add-ons (addons)")
    return list_at(data, "addons")


def _id_of(entry: JsonEntry) -> str:
    addon_id = entry.data.get("id")
    if addon_id is not None and not isinstance(addon_id, str):
        raise PartNotRead(f"id is {json_type(addon_id)}, not a text")
    if not addon_id:
        raise PartNotRead("the add-on has no id")
    return addon_id


def _short_id(entry: JsonEntry) -> str:
    """The id for the text of a warning. It goes into the warning of every
    unknown key of the add-on, so a long one is cut."""
    return str(entry.data.get("id"))[:_LONGEST_ID]


def parse_firefox_addon(
    entry: JsonEntry,
    browser: str,
    profile: str,
    source_path: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
) -> Optional[Dict[str, Any]]:
    """
    Parse a Firefox addon entry from extensions.json.

    Args:
        entry: The add-on; takes the values that could not be used
        browser: Browser identifier
        profile: Profile name
        source_path: Source file path for provenance
        warning_collector: Optional warning collector

    Returns:
        Parsed extension info dict or None if should be skipped

    Raises:
        PartNotRead: The add-on has no id
    """
    if warning_collector:
        # Of the types that are skipped too
        _check_unknown_keys(
            entry.data, KNOWN_ADDON_KEYS, warning_collector, source_path, f"addon[{_short_id(entry)}]",
        )

    # Skip system/builtin addons
    addon_type = entry.text("type")
    if should_skip_addon_type(addon_type):
        return None

    addon_id = _id_of(entry)
    signed_state = entry.integer("signedState")
    if warning_collector and signed_state is not None and signed_state not in KNOWN_SIGNED_STATES:
        warning_collector.add_warning(
            warning_type="unknown_enum_value",
            category="json",
            severity="info",
            artifact_type="extensions",
            source_file=source_path,
            item_name="signedState",
            item_value=str(signed_state),
        )

    try:
        locale = entry.object("defaultLocale")
    except PartNotRead as error:
        entry.errors.append(error)
        locale = JsonEntry({})

    # Firefox always writes active; None: the value could not be read
    active = entry.flag("active") if entry.data.get("active") is not None else False
    return {
        "browser": browser,
        "profile": profile,
        "extension_id": addon_id,
        "version": entry.text("version"),
        "name": locale.text("name") or entry.text("name") or "Unknown",
        "description": locale.text("description") or entry.text("description"),
        # A text; the other files of Firefox have an object with name and url
        "author": locale.value("creator"),
        "homepage_url": entry.text("homepageURL"),
        "enabled": None if active is None else int(active),
        "permissions": entry.list("permissions"),
        "host_permissions": [],
        "source_path": source_path,
        "logical_path": source_path,
        "signed_state": signed_state,
        "addon_type": addon_type,
        "install_time_utc": ms_to_iso8601(entry.number("installDate")),
        "update_time_utc": ms_to_iso8601(entry.number("updateDate")),
    }


# =============================================================================
# Time Conversion Helpers
# =============================================================================

def ms_to_iso8601(ms: Optional[int]) -> Optional[str]:
    """
    Convert milliseconds since 1970 to ISO 8601.

    Args:
        ms: Milliseconds since epoch

    Returns:
        ISO 8601 timestamp string or None
    """
    if ms is None or ms == 0:
        return None
    try:
        # Guard against negative or extremely large values
        if ms < 0 or ms > 253402300799999:  # Year 9999
            return None
        unix_seconds = ms / 1000
        dt = datetime.fromtimestamp(unix_seconds, tz=timezone.utc)
        return dt.isoformat()
    except (ValueError, OSError, OverflowError):
        return None


# =============================================================================
# Schema Warning Helpers
# =============================================================================

def _check_unknown_keys(
    data: Dict[str, Any],
    known_keys: set,
    warning_collector: "ExtractionWarningCollector",
    source_file: str,
    context: str,
) -> None:
    """
    Check for unknown keys in a dict and add warnings.

    Args:
        data: Dict to check
        known_keys: Set of known/expected keys
        warning_collector: Warning collector
        source_file: Source file path
        context: Context description for warning
    """
    unknown_keys = set(data.keys()) - known_keys
    for key in sorted(unknown_keys):
        warning_collector.add_warning(
            warning_type="json_unknown_key",
            category="json",
            severity="info",
            artifact_type="extensions",
            source_file=source_file,
            item_name=f"{context}.{key}",
            item_value=str(type(data[key]).__name__),
        )
