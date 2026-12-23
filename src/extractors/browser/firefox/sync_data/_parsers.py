"""
Firefox Sync Data parsing utilities.

This module provides parsing functions for extracting sync account info and
device registration from Firefox signedInUser.json files.

Data Format:
- Firefox stores sync data in signedInUser.json (JSON format)
- Main section: accountData with email, uid, device info
- Tokens indicate sync features: sessionToken, keyFetchToken, etc.

Initial implementation with schema warning support
"""

from __future__ import annotations

import json
from typing import Any, Dict, Optional, TYPE_CHECKING

from extractors._shared.unread_json import JsonEntry, json_object, object_at, part_at
from extractors._shared.unread_parts import PartNotRead, UnreadParts

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

from ._schemas import (
    KNOWN_ROOT_KEYS,
    KNOWN_ACCOUNT_DATA_KEYS,
    KNOWN_DEVICE_KEYS,
    SYNCED_TYPE_INDICATORS,
    ARTIFACT_TYPE,
)

__all__ = [
    "load_signed_in_user",
    "parse_firefox_sync",
    "discover_unknown_sync_keys",
]



def load_signed_in_user(text: str) -> Dict[str, Any]:
    """
    The object of a signedInUser.json. Firefox writes ``null`` when the user
    signs out: that is an empty object here.

    Raises:
        ValueError: The text is no JSON
        PartNotRead: It is something else than an object
    """
    data = json.loads(text)
    return {} if data is None else json_object(data, "the content of the file")


def parse_firefox_sync(
    data: Dict[str, Any],
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    source_file: Optional[str] = None,
    unread: Optional[UnreadParts] = None,
) -> Dict[str, Any]:
    """Parse Firefox sync data from signedInUser.json.

    Firefox signedInUser.json contains:
    - accountData.email - User email (cleartext)
    - accountData.uid - Firefox Account UID
    - accountData.displayName - Display name if set
    - accountData.verified - Email verification status
    - accountData.profilePath - Local profile path
    - accountData.sessionToken - Active session indicator
    - accountData.keyFetchToken - Key sync indicator
    - accountData.unwrapBKey - Encryption key state
    - accountData.device.{id,name,type} - Device registration
    - accountData.device.pushEndpointExpired - Push notification state
    - accountData.device.availableCommands - Enabled sync commands

    Without ``accountData`` the user is logged out: no account and no fault.

    Args:
        data: Parsed signedInUser.json dictionary
        warning_collector: Optional collector for schema warnings
        source_file: Source file path for warning context
        unread: Takes the parts and values that could not be read (#233);
            without it the first one raises ``PartNotRead``

    Returns:
        Dictionary with 'accounts' and 'devices' keys

    Raises:
        PartNotRead: Something could not be read, and there is neither an
            account nor a device
    """
    result: Dict[str, Any] = {"accounts": [], "devices": []}

    # Track unknown keys for warnings
    if warning_collector:
        discover_unknown_sync_keys(data, warning_collector, source_file)

    account_data = part_at(object_at, data, "accountData", part="accountData", unread=unread)
    if account_data:
        device = part_at(object_at, account_data, "device", part="device", unread=unread)
        account = _account(data, account_data, device, unread)
        if account is not None:
            result["accounts"].append(account)
        if device:
            result["devices"].append(_device(device, account["account_id"] if account else "", unread))

    if unread is not None:
        unread.raise_if_nothing(result["accounts"], result["devices"])
    return result


def _text(entry: JsonEntry, name: str, default: str = "") -> Optional[str]:
    """``default`` when it is not there, None when it cannot be used."""
    return default if entry.data.get(name) is None else entry.text(name)


def _account(
    data: Dict[str, Any], account_data: Dict[str, Any], device: Dict[str, Any], unread: Optional[UnreadParts]
) -> Optional[Dict[str, Any]]:
    """The record of the account; None when neither its e-mail nor its uid can
    be read."""
    entry = JsonEntry(account_data, name="accountData")
    email, uid = _text(entry, "email"), _text(entry, "uid")
    if not email and not uid:
        reason = f": {entry.errors[0]}" if entry.errors else ""
        error = PartNotRead(f"accountData has no email and no uid{reason}")
        if unread is None:
            raise error
        unread.add("account", error)
        return None

    # List of synced/enabled types based on available tokens
    synced_types = [name for key, name in SYNCED_TYPE_INDICATORS.items() if account_data.get(key)]
    if device.get("availableCommands"):
        synced_types.append("remote_commands")

    # Some versions store the profile path at root level
    profile_path = _text(entry, "profilePath")
    if profile_path == "":
        profile_path = _text(JsonEntry(data, errors=entry.errors), "profilePath")

    account = {
        "account_id": uid,
        "email": email,
        "display_name": _text(entry, "displayName"),
        "gaia_id": "",  # Chrome-specific, not used in Firefox
        "profile_path": profile_path,
        "last_sync_time": None,  # Not directly available in signedInUser.json
        # None: the value could not be read
        "sync_enabled": False if account_data.get("verified") is None else entry.flag("verified"),
        "synced_types": synced_types,
        "raw_data": account_data,
    }
    entry.hand_over(unread, "account")
    return account


def _device(device: Dict[str, Any], account_id: Optional[str], unread: Optional[UnreadParts]) -> Dict[str, Any]:
    """The record of the device registration."""
    entry = JsonEntry(device, name="device")
    commands: Dict[str, Any] = {}
    try:
        commands = object_at(device, "availableCommands")
    except PartNotRead as error:
        entry.errors.append(error)
    record = {
        "device_id": _text(entry, "id"),
        "device_name": _text(entry, "name"),
        "device_type": _text(entry, "type", "desktop"),
        "os_type": "",  # Not directly available in Firefox sync
        "browser_version": "",  # Not directly available
        "last_updated": None,
        "sync_account_id": account_id,
        "push_expired": device.get("pushEndpointExpired", False),
        "capabilities": list(commands),
        "raw_data": device,
    }
    entry.hand_over(unread, "device")
    return record


def discover_unknown_sync_keys(
    data: Dict[str, Any],
    warning_collector: "ExtractionWarningCollector",
    source_file: Optional[str] = None,
) -> None:
    """Discover unknown keys in signedInUser.json for schema warnings.

    Checks:
    - Root-level keys
    - accountData section keys
    - accountData.device section keys

    Args:
        data: Parsed signedInUser.json dictionary
        warning_collector: Collector to add warnings to
        source_file: Source file path for warning context
    """
    # Check root-level keys
    if isinstance(data, dict):
        unknown_root = set(data.keys()) - KNOWN_ROOT_KEYS
        for key in sorted(unknown_root):
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                category="json",
                severity="info",
                artifact_type=ARTIFACT_TYPE,
                source_file=source_file,
                item_name=f"root.{key}",
                item_value=str(type(data[key]).__name__),
            )

    # Check accountData section
    account_data = data.get("accountData", {})
    if isinstance(account_data, dict):
        unknown_keys = set(account_data.keys()) - KNOWN_ACCOUNT_DATA_KEYS
        for key in sorted(unknown_keys):
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                category="json",
                severity="info",
                artifact_type=ARTIFACT_TYPE,
                source_file=source_file,
                item_name=f"accountData.{key}",
                item_value=str(type(account_data[key]).__name__),
            )

        # Check device section within accountData
        device_data = account_data.get("device", {})
        if isinstance(device_data, dict):
            unknown_device_keys = set(device_data.keys()) - KNOWN_DEVICE_KEYS
            for key in sorted(unknown_device_keys):
                warning_collector.add_warning(
                    warning_type="json_unknown_key",
                    category="json",
                    severity="info",
                    artifact_type=ARTIFACT_TYPE,
                    source_file=source_file,
                    item_name=f"accountData.device.{key}",
                    item_value=str(type(device_data[key]).__name__),
                )
