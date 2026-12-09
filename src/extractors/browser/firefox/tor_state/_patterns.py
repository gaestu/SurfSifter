"""
Tor Browser file path patterns.

Defines the Tor Data directory paths where Tor-specific artifacts are stored.
These paths are separate from the Firefox profile paths (TorBrowser/Data/Browser)
and contain the Tor daemon configuration and state.

Artifacts include:
- torrc, torrc-defaults: Tor configuration
- state: Tor state with timestamps and guards
- cached-*: Relay/circuit cache files
- control_auth_cookie: Controller authentication
- geoip, geoip6: IP geolocation databases
- pt_state/: Pluggable transport state
- keys/: Cryptographic keys

Initial implementation (extracted from extractor.py)
"""
from __future__ import annotations

import string
from typing import Dict, List, Optional, Tuple

from core.database.helpers.sql_utils import escape_like

from .._patterns import FIREFOX_BROWSERS, root_to_like

__all__ = [
    "TOR_DATA_ROOTS",
    "OTHER_TOR_DATA_FOLDERS",
    "NO_TOR_DATA_FOLDER",
    "tor_data_root_of",
    "tor_profile_roots",
    "get_tor_data_like_patterns",
    "in_tor_data_folder",
    "TOR_ARTIFACT_PATTERNS",
    "TOR_CONFIG_FILES",
    "TOR_STATE_FILES",
    "TOR_CACHE_FILES",
    "get_all_tor_patterns",
]


# The Tor data folder lies beside the profile folder of Tor Browser:
# Data/Tor beside Data/Browser (the bundle, the Tor Browser 3.x layout) and
# TorBrowser-Data/Tor beside TorBrowser-Data/Browser (macOS). Tor State takes
# its folders from the Tor Browser profile roots of firefox/_patterns.py, so
# that it searches the bundles the Firefox extractors search (#170). That
# module imports no extractor package, so importing it here makes no cycle.
_DATA_FOLDER_NAMES = ("Data", "TorBrowser-Data")

# Profile roots whose Tor data folder is not beside the profile folder
OTHER_TOR_DATA_FOLDERS: Dict[str, str] = {
    # Tor Browser for Android: tor gets the folder "tor" in the files folder
    # of the app as DataDirectory (TorAndroidIntegration.java in the Tor
    # Browser source). Not checked on a device.
    "*/org.torproject.torbrowser*/files": "*/org.torproject.torbrowser*/files/tor",
}

# Profile roots without a Tor data folder of Tor Browser, with the reason
NO_TOR_DATA_FOLDER: Dict[str, str] = {
    "*/.tor-browser": (
        "Tails: Tor Browser uses the tor service that Tails starts on its own; "
        "tor does not keep its files in a folder of Tor Browser"
    ),
}


def tor_data_root_of(profile_root: str) -> Optional[str]:
    """
    The Tor data folder that belongs to a Tor Browser profile root.

    ``…/Data/Browser`` gives ``…/Data/Tor`` and ``…/TorBrowser-Data/Browser``
    gives ``…/TorBrowser-Data/Tor``; a root of ``OTHER_TOR_DATA_FOLDERS``
    gives its entry there. A leading ``/`` is dropped.

    Returns:
        The root of the Tor data folder, or None for a root without one
        (``NO_TOR_DATA_FOLDER``) or of another form
    """
    root = profile_root.lstrip("/")
    if root in OTHER_TOR_DATA_FOLDERS:
        return OTHER_TOR_DATA_FOLDERS[root]
    parent, _, last = root.rpartition("/")
    if last == "Browser" and parent.rpartition("/")[2] in _DATA_FOLDER_NAMES:
        return f"{parent}/Tor"
    return None


def tor_profile_roots() -> List[str]:
    """The Tor Browser profile roots of firefox/_patterns.py, each once,
    without a leading ``/``."""
    return list(dict.fromkeys(root.lstrip("/") for root in FIREFOX_BROWSERS["tor"]["profile_roots"]))


# Tor data folder roots (NOT the Browser profile - that's in firefox/_patterns.py).
# These contain the Tor daemon files, not Firefox browser data. Built from
# the Tor Browser profile roots, in their order (#170).
TOR_DATA_ROOTS: List[str] = list(dict.fromkeys(
    data_root for data_root in map(tor_data_root_of, tor_profile_roots()) if data_root
))


def _root_tail(root: str) -> str:
    """A root without its leading ``*/`` (any folders before it)."""
    root = root.lstrip("/")
    return root[2:] if root.startswith("*/") else root


def get_tor_data_like_patterns(subdir: Optional[str] = None) -> List[str]:
    """
    SQL ``LIKE`` path patterns (``ESCAPE '\\'``) for the file list search.

    One pattern per root: ``%<root>/%``, or ``%<root>/<subdir>/%`` for the
    files in a subfolder (``keys``, ``pt_state``), the root text escaped
    (``root_to_like``) and without its leading ``*/``. The patterns find more
    than the Tor data folders (``NotTorBrowser/Data/Tor/…``), because a
    pattern cannot say that the root starts the path or a folder name: a
    match must also pass ``in_tor_data_folder``.

    Pass the patterns with ``path_patterns_are_like=True``.
    """
    suffix = f"/{escape_like(subdir)}/%" if subdir else "/%"
    return list(dict.fromkeys(f"%{root_to_like(_root_tail(root))}{suffix}" for root in TOR_DATA_ROOTS))


# Upper to lower case for the ASCII letters only, as SQLite LIKE compares them
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def _root_segments(subdir: Optional[str]) -> List[Tuple[str, List[str]]]:
    """
    Every root as the text it starts with (after a ``/``) and the texts that
    follow it, one after the other, split at each ``*``; the last ends with
    ``/`` or ``/<subdir>/``. Lower case (ASCII letters).
    """
    sub = f"/{subdir.translate(_ASCII_LOWER)}/" if subdir else "/"
    segments: List[Tuple[str, List[str]]] = []
    for root in TOR_DATA_ROOTS:
        parts = _root_tail(root).translate(_ASCII_LOWER).split("*")
        parts[-1] += sub
        segments.append(("/" + parts[0], parts[1:]))
    return segments


_ROOT_SEGMENTS: Dict[Optional[str], List[Tuple[str, List[str]]]] = {}


def in_tor_data_folder(path: str, subdir: Optional[str] = None) -> bool:
    """
    Tell whether a file list path lies below a Tor data folder root.

    The root must start the path or follow a ``/`` (a path with or without a
    leading ``/``; ``NotTorBrowser/Data/Tor`` is no root), and the path must
    go on below it (``Data/Torrent`` is no Tor data folder). The file may lie
    in a subfolder of the root at any depth. With ``subdir``, the path must
    go on with that folder right below the root (``Data/Tor/keys/…``).
    """
    # A root starts the path or follows a "/"; "*" stands for any text, a
    # line break too, as "%" in the LIKE pattern; ASCII letters in any case,
    # as SQLite LIKE compares them. The path is searched from left to right
    # without going back (the first place of each text after the one
    # before), so the time grows with the length of the path only.
    segments = _ROOT_SEGMENTS.get(subdir)
    if segments is None:
        segments = _ROOT_SEGMENTS[subdir] = _root_segments(subdir)
    text = "/" + path.translate(_ASCII_LOWER)
    for first, rest in segments:
        position = text.find(first)
        if position < 0:
            continue
        position += len(first)
        for segment in rest:
            position = text.find(segment, position)
            if position < 0:
                break
            position += len(segment)
        else:
            return True
    return False


# Artifact patterns relative to TOR_DATA_ROOTS
# These are the files we want to extract
TOR_ARTIFACT_PATTERNS: List[str] = [
    # Configuration files
    "torrc",
    "torrc-defaults",
    "torrc-defaults-impl",

    # State file
    "state",

    # Authentication
    "control_auth_cookie",

    # Cache files (relay/circuit info)
    "cached-*",

    # GeoIP databases
    "geoip",
    "geoip6",

    # Pluggable transport state
    "pt_state/*",

    # Cryptographic keys
    "keys/*",
]


# File classification groups for parsing
TOR_CONFIG_FILES = {"torrc", "torrc-defaults", "torrc-defaults-impl"}
TOR_STATE_FILES = {"state"}
TOR_CACHE_FILES = {
    "cached-certs",
    "cached-microdesc",
    "cached-microdescs",
    "cached-microdescs.new",
    "cached-consensus",
}


def get_all_tor_patterns() -> List[str]:
    """
    Generate all full patterns by combining roots with artifact patterns.

    Returns:
        List of full glob patterns for discovery
    """
    patterns = []
    for root in TOR_DATA_ROOTS:
        for artifact in TOR_ARTIFACT_PATTERNS:
            patterns.append(f"{root}/{artifact}")
    return patterns


def classify_tor_file(path: str) -> str:
    """
    Classify a Tor file based on its path/name.

    Args:
        path: File path

    Returns:
        File type classification
    """
    from pathlib import Path
    name = Path(path).name.lower()

    if name.startswith("torrc"):
        return "torrc"
    if name == "state" or name.startswith("state."):
        return "state"
    if name.startswith("cached-"):
        return "cached"
    if name == "control_auth_cookie":
        return "control_auth_cookie"
    if name in ("geoip", "geoip6"):
        return name
    if "/pt_state/" in path.replace("\\", "/"):
        return "pt_state"
    if "/keys/" in path.replace("\\", "/"):
        return "keys"
    return "other"
