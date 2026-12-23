"""
Chromium Sync Data parsing utilities.

This module provides parsing functions for extracting sync account info,
device inventory, and sync settings from Chromium Preferences JSON.

Data Format:
- Chromium stores sync data in Preferences JSON file
- Sections: account_info, google.services, sync (contains device list)
- Extended sections: signin, protection_request_schedule
- Timestamps: Chrome internal format (microseconds since Windows epoch)
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from core.logging import get_logger
from extractors._shared.unread_json import JsonEntry, list_at, object_at, part_at, read_entries
from extractors._shared.unread_parts import PartNotRead, UnreadParts

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

from ._schemas import (
    KNOWN_ACCOUNT_INFO_KEYS,
    KNOWN_GOOGLE_SERVICES_KEYS,
    KNOWN_SYNC_KEYS,
    KNOWN_DEVICE_KEYS,
    KNOWN_SIGNIN_KEYS,
    KNOWN_PROTECTION_KEYS,
    KNOWN_PROFILE_KEYS,
)

__all__ = [
    "chrome_timestamp_to_iso",
    "parse_chromium_sync",
    "discover_unknown_sync_keys",
]

LOGGER = get_logger(__name__)


def chrome_timestamp_to_iso(timestamp: Optional[int]) -> Optional[str]:
    """Convert Chrome internal timestamp to ISO 8601.

    Chrome uses microseconds since Jan 1, 1601 (Windows FILETIME epoch).

    Args:
        timestamp: Chrome timestamp (microseconds since 1601-01-01)

    Returns:
        ISO 8601 formatted datetime string, or None if invalid
    """
    if not timestamp:
        return None
    try:
        # Convert from Chrome epoch to Unix epoch
        unix_seconds = timestamp / 1_000_000 - 11644473600
        if unix_seconds < 0:
            return None
        dt = datetime.fromtimestamp(unix_seconds, tz=timezone.utc)
        return dt.isoformat()
    except (ValueError, OSError, OverflowError):
        return None


def parse_chromium_sync(
    data: Dict[str, Any],
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    source_file: Optional[str] = None,
    unread: Optional[UnreadParts] = None,
) -> Dict[str, Any]:
    """Parse Chromium browser sync data from Preferences JSON.

    Extracts:
    - Account info from account_info array
    - Google services fallback account data
    - Sync settings and enabled types
    - Device inventory from sync.devices
    - Sign-in state and restrictions
    - Account protection status

    Args:
        data: Parsed Preferences JSON dictionary
        warning_collector: Optional collector for schema warnings
        source_file: Source file path for warning context
        unread: Takes the accounts, devices and values that could not be read
            (#233); without it the first one raises ``PartNotRead``

    Returns:
        Dictionary with 'accounts', 'devices', and 'metadata' keys

    Raises:
        PartNotRead: Something could not be read, and there is neither an
            account nor a device
    """
    result: Dict[str, Any] = {
        "accounts": [],
        "devices": [],
        "metadata": {
            "signin_allowed": None,
            "protection_info": None,
            "profile_name": None,
            "profile_exit_type": None,
        },
    }

    # Track unknown keys for warnings
    if warning_collector:
        discover_unknown_sync_keys(data, warning_collector, source_file)

    # Extract sign-in state (forensically relevant)
    signin_section = data.get("signin", {})
    if isinstance(signin_section, dict):
        result["metadata"]["signin_allowed"] = signin_section.get("allowed", True)

    # Extract protection_request_schedule info
    protection = data.get("protection_request_schedule", {})
    if isinstance(protection, dict) and protection:
        result["metadata"]["protection_info"] = {
            "last_refresh_time": protection.get("last_refresh_time"),
            "next_request_time": protection.get("next_request_time"),
        }

    # Extract profile metadata
    profile = data.get("profile", {})
    if isinstance(profile, dict):
        result["metadata"]["profile_name"] = profile.get("name")
        result["metadata"]["profile_exit_type"] = profile.get("exit_type")

    # Account info from account_info array
    accounts = result["accounts"]
    accounts += read_entries(
        enumerate(part_at(list_at, data, "account_info", part="account_info", unread=unread)),
        _account, part="accounts", unread=unread,
    )

    # Google services section (fallback if account_info empty)
    google_services = part_at(object_at, data, "google", "services", part="google.services", unread=unread)
    if google_services:
        # Only add if we have an email and it's not already in accounts
        accounts += [
            account
            for account in read_entries(
                [("google.services", google_services)], _google_services_account, part="accounts", unread=unread
            )
            if not any(other["email"] == account["email"] for other in accounts)
        ]

    # Sync settings and types
    try:
        sync_prefs = object_at(data, "sync")
    except PartNotRead as error:
        if unread is None:
            raise
        unread.add("sync settings and devices", error)
        sync_prefs = {}
        for account in accounts:
            # Not known then; a no stays, the section cannot make it a yes
            if account["sync_enabled"]:
                account["sync_enabled"] = None
    if sync_prefs and accounts:
        _add_sync_settings(accounts, sync_prefs, unread)

    # Device info from sync section
    sync_account_id = accounts[0]["account_id"] if accounts else ""

    def device(device_id: str, entry: JsonEntry) -> Dict[str, Any]:
        return {
            "device_id": device_id,
            "device_name": _text(entry, "name", "Unknown"),
            "device_type": _text(entry, "type", "unknown"),
            "os_type": _text(entry, "os"),
            "chrome_version": _text(entry, "chrome_version"),
            "last_updated": chrome_timestamp_to_iso(entry.integer("last_updated_timestamp")),
            "sync_account_id": sync_account_id,
            "send_tab_to_self_enabled": entry.data.get("send_tab_to_self_receiving_enabled", False),
            "raw_data": entry.data,
        }

    result["devices"] += read_entries(
        part_at(object_at, sync_prefs, "devices", part="sync.devices", unread=unread).items(),
        device, part="devices", unread=unread,
    )

    if unread is not None:
        unread.raise_if_nothing(accounts, result["devices"])
    return result


def _text(entry: JsonEntry, name: str, default: str = "") -> Optional[str]:
    return entry.text(name) if name in entry else default


def _account(_index: int, entry: JsonEntry) -> Dict[str, Any]:
    """The record of one entry of account_info."""
    return {
        "account_id": _text(entry, "account_id"),
        "email": _text(entry, "email"),
        "display_name": _text(entry, "full_name" if "full_name" in entry else "given_name"),
        "gaia_id": _text(entry, "gaia"),
        "hosted_domain": entry.data.get("hd", ""),  # G Suite domain
        "is_child_account": entry.data.get("is_child_account", False),
        "is_under_advanced_protection": entry.data.get("is_under_advanced_protection", False),
        "profile_path": "",
        "last_sync_time": None,
        "sync_enabled": True,
        "synced_types": [],
        "raw_data": entry.data,
    }


def _google_services_account(_key: str, entry: JsonEntry) -> Optional[Dict[str, Any]]:
    """The account of google.services; None when it names no email."""
    email = _text(entry, "username")
    if entry.errors:
        raise entry.errors[0]
    if not email:
        return None
    signin = entry.object("signin")
    allowed = signin.flag("allowed") if "allowed" in signin else True
    return {
        "account_id": _text(entry, "account_id"),
        "email": email,
        "display_name": "",
        "gaia_id": _text(entry, "last_gaia_id"),
        "hosted_domain": "",
        "is_child_account": False,
        "is_under_advanced_protection": False,
        "profile_path": "",
        "last_sync_time": None,
        "sync_enabled": allowed,
        "synced_types": [],
        "raw_data": entry.data,
    }


def _add_sync_settings(
    accounts: List[Dict[str, Any]], sync_prefs: Dict[str, Any], unread: Optional[UnreadParts]
) -> None:
    """Add the settings of the section sync, which hold for every account."""
    entry = JsonEntry(sync_prefs, name="sync")
    # Whether the setup is completed: None when the value cannot be used
    completed = entry.flag("has_setup_completed")
    if completed is None and not entry.errors:
        completed = False
    last_sync_time = chrome_timestamp_to_iso(entry.integer("last_synced_time"))
    entry.hand_over(unread, "accounts")

    synced_types = [key for key, value in sync_prefs.items() if value is True]
    for account in accounts:
        account["synced_types"] = synced_types
        account["last_sync_time"] = last_sync_time
        # None: one of the two could not be read, and the other does not say no
        both = (account["sync_enabled"], completed)
        account["sync_enabled"] = False if False in both else None if None in both else True


def discover_unknown_sync_keys(
    data: Dict[str, Any],
    warning_collector: "ExtractionWarningCollector",
    source_file: Optional[str] = None,
) -> None:
    """Discover unknown keys in sync-related sections for schema warnings.

    Checks:
    - account_info array items
    - google.services section
    - sync section
    - sync.devices items
    - signin section
    - protection_request_schedule section
    - profile section (limited keys, )

    Args:
        data: Parsed Preferences JSON dictionary
        warning_collector: Collector to add warnings to
        source_file: Source file path for warning context
    """
    # Check account_info items
    account_info = data.get("account_info", [])
    if isinstance(account_info, list):
        for acc in account_info:
            if isinstance(acc, dict):
                unknown_keys = set(acc.keys()) - KNOWN_ACCOUNT_INFO_KEYS
                for key in sorted(unknown_keys):
                    warning_collector.add_warning(
                        warning_type="json_unknown_key",
                        category="json",
                        severity="info",
                        artifact_type="sync_data",
                        source_file=source_file,
                        item_name=f"account_info.{key}",
                        item_value=str(type(acc[key]).__name__),
                    )

    # Check google.services section
    google = data.get("google")
    google_services = google.get("services") if isinstance(google, dict) else None
    if isinstance(google_services, dict):
        unknown_keys = set(google_services.keys()) - KNOWN_GOOGLE_SERVICES_KEYS
        for key in sorted(unknown_keys):
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                category="json",
                severity="info",
                artifact_type="sync_data",
                source_file=source_file,
                item_name=f"google.services.{key}",
                item_value=str(type(google_services[key]).__name__),
            )

    # Check sync section (top-level keys only)
    sync_prefs = data.get("sync", {})
    if isinstance(sync_prefs, dict):
        unknown_keys = set(sync_prefs.keys()) - KNOWN_SYNC_KEYS
        for key in sorted(unknown_keys):
            # Skip device IDs which are dynamic
            if key != "devices":
                warning_collector.add_warning(
                    warning_type="json_unknown_key",
                    category="json",
                    severity="info",
                    artifact_type="sync_data",
                    source_file=source_file,
                    item_name=f"sync.{key}",
                    item_value=str(type(sync_prefs[key]).__name__),
                )

    # Check device objects
    devices = sync_prefs.get("devices") if isinstance(sync_prefs, dict) else None
    if isinstance(devices, dict):
        for device_id, device_data in devices.items():
            if isinstance(device_data, dict):
                unknown_keys = set(device_data.keys()) - KNOWN_DEVICE_KEYS
                for key in sorted(unknown_keys):
                    warning_collector.add_warning(
                        warning_type="json_unknown_key",
                        category="json",
                        severity="info",
                        artifact_type="sync_data",
                        source_file=source_file,
                        item_name=f"sync.devices.*.{key}",
                        item_value=str(type(device_data[key]).__name__),
                    )

    # Check signin section
    signin_section = data.get("signin", {})
    if isinstance(signin_section, dict):
        unknown_keys = set(signin_section.keys()) - KNOWN_SIGNIN_KEYS
        for key in sorted(unknown_keys):
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                category="json",
                severity="info",
                artifact_type="sync_data",
                source_file=source_file,
                item_name=f"signin.{key}",
                item_value=str(type(signin_section[key]).__name__),
            )

    # Check protection_request_schedule section
    protection = data.get("protection_request_schedule", {})
    if isinstance(protection, dict):
        unknown_keys = set(protection.keys()) - KNOWN_PROTECTION_KEYS
        for key in sorted(unknown_keys):
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                category="json",
                severity="info",
                artifact_type="sync_data",
                source_file=source_file,
                item_name=f"protection_request_schedule.{key}",
                item_value=str(type(protection[key]).__name__),
            )

    # Check profile section (limited forensically relevant keys, )
    profile = data.get("profile", {})
    if isinstance(profile, dict):
        # Only warn about keys we explicitly track - profile section has many keys
        # that aren't relevant to sync/account forensics
        for key in ["name", "exit_type", "exited_cleanly"]:
            if key not in profile and key in KNOWN_PROFILE_KEYS:
                # This is fine, not all keys are always present
                pass
