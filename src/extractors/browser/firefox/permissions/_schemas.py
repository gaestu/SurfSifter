"""
Firefox Permissions schema definitions and type mappings.

This module defines known tables, columns, and permission type mappings
for Firefox permissions.sqlite and content-prefs.sqlite databases.
Used by extractors to detect unknown schema elements via extraction warnings.

Schema Sources:
- permissions.sqlite: moz_perms table (Firefox 42+, 'origin'), moz_hosts before ('host')
- content-prefs.sqlite: groups, settings, prefs tables

Times (#256), as the source of Firefox writes them:
- moz_perms and moz_hosts, expireTime and modificationTime: milliseconds
  since 1970, "PR_Now() / 1000" (extensions/permissions/PermissionManager.cpp,
  before extensions/cookie/nsPermissionManager.cpp; the change from moz_hosts
  to moz_perms copied the values)
- prefs.timestamp: seconds since 1970 with a fraction, "Date.now() / 1000"
  (toolkit/components/contentprefs/ContentPrefService2.sys.mjs), 0 for a
  preference from before the column

References:
- Firefox source: extensions/permissions/
- MDN: https://developer.mozilla.org/en-US/docs/Web/API/Permissions_API
"""

from __future__ import annotations

from typing import Dict, List, Optional, Set


# =============================================================================
# permissions.sqlite Schema
# =============================================================================

# Known tables in permissions.sqlite
KNOWN_PERMISSIONS_TABLES: Set[str] = {
    "moz_perms",           # Main permissions table
    "moz_hosts",           # Firefox < 42; later a backup from before the change
    "moz_hosts_is_backup",  # Marks moz_hosts as this backup
    "moz_perms_v6",        # Backup of a moz_perms that was made again
    "moz_origin_interactions",  # Last interaction with a site, to expire permissions
    "sqlite_sequence",     # SQLite internal
}

# Patterns to filter unknown tables (for schema discovery)
PERMISSIONS_TABLE_PATTERNS: List[str] = [
    "perm",
    "host",
    "origin",
]

# Known columns in moz_perms table
# Modern schema (Firefox 42+)
KNOWN_MOZ_PERMS_COLUMNS: Set[str] = {
    "id",
    "origin",              # Modern: full origin URL
    "host",                # Legacy: hostname only
    "type",                # Permission type string
    "permission",          # Permission value (1=allow, 2=block, etc.)
    "expireType",          # See EXPIRE_TYPE_MAP
    "expireTime",          # Milliseconds since 1970, 0 = none
    "modificationTime",    # Milliseconds since 1970, when the permission was set
    "appId",               # moz_hosts only
    "isInBrowserElement",  # moz_hosts only
}


# =============================================================================
# content-prefs.sqlite Schema
# =============================================================================

# Known tables in content-prefs.sqlite
KNOWN_CONTENT_PREFS_TABLES: Set[str] = {
    "groups",              # Origin/host groups
    "settings",            # Setting name definitions
    "prefs",               # Actual preference values
    "sqlite_sequence",     # SQLite internal
}

# Patterns to filter unknown tables
CONTENT_PREFS_TABLE_PATTERNS: List[str] = [
    "pref",
    "group",
    "setting",
]

# Known columns in content-prefs tables
KNOWN_GROUPS_COLUMNS: Set[str] = {"id", "name"}
KNOWN_SETTINGS_COLUMNS: Set[str] = {"id", "name"}
KNOWN_PREFS_COLUMNS: Set[str] = {"id", "groupID", "settingID", "value", "timestamp"}


# =============================================================================
# Firefox Permission Value Mappings
# =============================================================================

# Permission values from Firefox source
# Source: nsIPermissionManager.idl, nsICookiePermission.idl (8) and
# nsIHttpsOnlyModePermission.idl (9 and 10)
FIREFOX_PERMISSION_VALUES: Dict[int, str] = {
    0: "unknown",          # UNKNOWN_ACTION
    1: "allow",            # ALLOW_ACTION
    2: "block",            # DENY_ACTION
    3: "prompt",           # PROMPT_ACTION (deprecated in most permission types)
    8: "allow_session",    # ACCESS_SESSION (cookie)
    9: "allow_session",    # LOAD_INSECURE_ALLOW_SESSION (https-only-load-insecure)
    10: "allow",           # LOAD_INSECURE_ALLOW (https-only-load-insecure)
}


# =============================================================================
# Firefox Permission Type Mappings
# =============================================================================

# Maps Firefox permission type strings to normalized names
# Source: Various Firefox components that register permission types
FIREFOX_PERMISSION_TYPE_MAP: Dict[str, str] = {
    # Geolocation
    "geo": "geolocation",

    # Notifications
    "desktop-notification": "notifications",

    # Media
    "camera": "camera",
    "microphone": "microphone",
    "speaker-selection": "speaker_selection",
    "midi": "midi",
    "midi-sysex": "midi_sysex",

    # Storage
    "persistent-storage": "persistent_storage",
    "indexedDB": "indexeddb",
    "storage-access": "storage_access",

    # Cookies and tracking
    "cookie": "cookies",
    "3rdPartyStorage": "third_party_storage",
    "3rdPartyFrameStorage": "third_party_frame_storage",

    # UI
    "popup": "popup",
    "focus-tab-by-prompt": "focus_tab",
    "fullscreen": "fullscreen",
    "pointerLock": "pointer_lock",

    # Installation
    "install": "install",
    "xr": "webxr",

    # Autoplay
    "autoplay-media": "autoplay",
    "autoplay-media-audible": "autoplay_audible",
    "autoplay-media-inaudible": "autoplay_inaudible",

    # Security
    "https-only-load-insecure": "https_only_exception",
    "https-only-load-insecure-pbm": "https_only_exception_private",

    # Canvas
    "canvas": "canvas_extraction",

    # Screen capture
    "screen": "screen_capture",

    # Clipboard
    "clipboard-read": "clipboard_read",
    "clipboard-write": "clipboard_write",

    # Web Authentication
    "publickey-credentials-get": "webauthn",

    # File system
    "file-handle-write": "file_write",
}


# =============================================================================
# Content-Prefs Mappings
# =============================================================================

# Maps content-prefs setting names to permission-like types
CONTENT_PREF_TYPE_MAP: Dict[str, str] = {
    # Zoom
    "browser.content.full-zoom": "zoom",
    "browser.zoom.siteSpecific": "zoom",

    # Autoplay
    "media.autoplay.default": "autoplay",
    "media.autoplay.allow-muted": "autoplay_muted",
    "media.autoplay.ask-permission": "autoplay_ask",

    # Default permissions
    "permissions.default.camera": "camera_default",
    "permissions.default.microphone": "microphone_default",
    "permissions.default.geo": "geolocation_default",
    "permissions.default.desktop-notification": "notifications_default",

    # Downloads
    "browser.download.lastDir": "downloads_last_dir",
    "browser.download.folderList": "downloads_folder_list",
    "browser.download.useDownloadDir": "downloads_use_dir",

    # Privacy
    "network.http.referer.spoofSource": "referer_spoof",
    "privacy.trackingprotection.enabled": "tracking_protection",
    "privacy.donottrackheader.enabled": "do_not_track",

    # Security
    "security.mixed_content.block_active_content": "mixed_content_block",
    "security.OCSP.enabled": "ocsp_enabled",
}


# =============================================================================
# Expire Type Mappings
# =============================================================================

EXPIRE_TYPE_MAP: Dict[int, str] = {
    0: "permanent",        # EXPIRE_NEVER
    1: "session",          # EXPIRE_SESSION - expires when browser closes
    2: "expiring",         # EXPIRE_TIME - expires at expireTime
    3: "policy",           # EXPIRE_POLICY - set by enterprise policy
    4: "session_tab",      # EXPIRE_SESSION_TAB - expires with the tab
}


# =============================================================================
# Helper Functions
# =============================================================================

def get_permission_value_name(value: Optional[int]) -> str:
    """Get human-readable name for permission value (None: not readable)."""
    if value is None:
        return "unknown"
    return FIREFOX_PERMISSION_VALUES.get(value, f"unknown_{value}")


def normalize_permission_type(raw_type: str) -> str:
    """Normalize Firefox permission type to standard name."""
    return FIREFOX_PERMISSION_TYPE_MAP.get(raw_type, raw_type)


def get_expire_type_name(expire_type: Optional[int]) -> str:
    """Get human-readable name for expire type (None: not readable)."""
    if expire_type is None:
        return "unknown"
    return EXPIRE_TYPE_MAP.get(expire_type, f"unknown_{expire_type}")


def normalize_content_pref_type(setting_name: str) -> str:
    """Map content-prefs setting name to permission-like type."""
    return CONTENT_PREF_TYPE_MAP.get(setting_name, setting_name)
