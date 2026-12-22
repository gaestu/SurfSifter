"""
Firefox browser family file path patterns.

Covers: Firefox, Firefox ESR, Tor Browser (all use Gecko engine).
Firefox uses randomized profile names (e.g., abc123.default-release).

Note: Firefox stores different data in different locations:
- Profile data (history, cookies, etc.) -> AppData/Roaming
- Cache data -> AppData/Local

ESR Detection:
Firefox ESR (Extended Support Release) shares identical profile paths with
regular Firefox. The 'firefox_esr' entry exists ONLY for labeling purposes
(detect_browser_from_path() returns 'firefox_esr' for ESR profiles).
It has no roots of its own: the search for it uses the roots of 'firefox'
(see _profile_roots(); #136), and the files found are then labeled by their
path:
- Profile names ending with ".default-esr"
- Installation paths containing "Firefox ESR" (enterprise deployments)
A run of a Firefox extractor searches 'firefox' and 'firefox_esr' together
(LABEL_ONLY_BROWSERS; #142, #162).

Future Consideration (Firefox Forks):
Other Gecko-based browsers could be added if forensic need arises:
- Waterfox (privacy-focused fork, uses ~/.waterfox or AppData/Waterfox)
- LibreWolf (hardened Firefox fork, uses ~/.librewolf)
- Pale Moon (legacy fork, uses ~/.moonchild productions/pale moon)
- GNU IceCat (FSF rebranding)
These share the Firefox database format but use distinct profile paths.

Usage:
    from extractors.browser.firefox._patterns import (
        FIREFOX_BROWSERS,
        FIREFOX_ARTIFACTS,
        get_patterns,
    )

    # Get all history patterns for Firefox
    patterns = get_patterns("firefox", "history")

    # Get all history patterns for all Firefox browsers (with unique patterns)
    all_patterns = get_all_patterns("history")
"""

from __future__ import annotations

import re
import string
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from core.database.helpers.sql_utils import escape_like


def _with_absolute_variants(paths: List[str]) -> List[str]:
    """
    Expand root patterns to include both relative and absolute forms.

    file_list rows from SleuthKit commonly contain absolute paths
    (e.g., "/Users/alice/..."), while some iterators are relative.
    """
    expanded: List[str] = []
    seen: set[str] = set()

    for path in paths:
        for candidate in (path, f"/{path}" if not path.startswith("/") else path):
            if candidate not in seen:
                seen.add(candidate)
                expanded.append(candidate)

    return expanded


# Browser-specific profile root paths
# Keys are browser identifiers, values are display name and profile roots
FIREFOX_BROWSERS: Dict[str, Dict[str, Any]] = {
    "firefox": {
        "display_name": "Mozilla Firefox",
        "profile_roots": [
            # Windows (profile data in Roaming)
            "Users/*/AppData/Roaming/Mozilla/Firefox/Profiles",
            # macOS
            "Users/*/Library/Application Support/Firefox/Profiles",
            # Linux
            "home/*/.mozilla/firefox",
            # The same folders anywhere (#136): Windows XP (Documents and
            # Settings/<user>/Application Data), Microsoft Store Firefox
            # (AppData/Local/Packages/Mozilla.Firefox_<id>/LocalCache/Roaming),
            # Windows.old; Linux root user (/root), system users, Snap, Flatpak
            "*/Mozilla/Firefox/Profiles",
            "*/.mozilla/firefox",
            # Linux, XDG base directories (Firefox 147 and later, for a user
            # without a ~/.mozilla folder): ~/.config/mozilla/firefox, also
            # below Snap's folder; Flatpak has its own config folder
            "*/.config/mozilla/firefox",
            "*/.var/app/org.mozilla.firefox/config/mozilla/firefox",
            # Firefox Portable (PortableApps.com): this folder is the profile.
            # Also the other editions (FirefoxPortableESR, ...Developer,
            # ...Nightly)
            "*/FirefoxPortable*/Data/profile",
            # Android (data/data/<package> or data/user/<n>/<package>;
            # org.mozilla.firefox, org.mozilla.firefox_beta, org.mozilla.fenix):
            # places.sqlite is in "files" itself, the other profile files in
            # files/mozilla/<profile>
            "*/org.mozilla.firefox*/files",
            "*/org.mozilla.fenix*/files",
        ],
        # Cache is stored in Local, not Roaming on Windows
        "cache_roots": [
            # Windows (cache in Local)
            "Users/*/AppData/Local/Mozilla/Firefox/Profiles",
            # macOS (cache in Caches directory)
            "Users/*/Library/Caches/Firefox/Profiles",
            # Linux (cache typically with profile)
            "home/*/.cache/mozilla/firefox",
            "home/*/.mozilla/firefox",  # Fallback
        ],
    },
    "firefox_esr": {
        "display_name": "Firefox ESR",
        # LABEL-ONLY ENTRY: ESR uses identical paths to regular Firefox.
        # This entry exists so detect_browser_from_path() can return "firefox_esr"
        # for profiles with .default-esr naming or "Firefox ESR" in installation path.
        # A search for it uses the roots of "firefox" (_ROOTS_OF, #136).
        "profile_roots": [],  # Empty - the roots of "firefox" are used
        "cache_roots": [],    # Empty - the roots of "firefox" are used
    },
    "tor": {
        "display_name": "Tor Browser",
        # Tor State takes its Tor data folders from these roots (#170, see
        # tor_state/_patterns.py): a root that ends in Data/Browser or
        # TorBrowser-Data/Browser gives Data/Tor or TorBrowser-Data/Tor; any
        # other root needs an entry in OTHER_TOR_DATA_FOLDERS or
        # NO_TOR_DATA_FOLDER there, or a test fails.
        "profile_roots": [
            # Windows (portable bundle)
            "Users/*/Desktop/Tor Browser/Browser/TorBrowser/Data/Browser",
            "Users/*/Downloads/Tor Browser/Browser/TorBrowser/Data/Browser",
            "Users/*/AppData/Local/Tor Browser/Browser/TorBrowser/Data/Browser",
            # Windows portable (generic)
            "*/Tor Browser/Browser/TorBrowser/Data/Browser",
            "*/TorBrowser/Browser/TorBrowser/Data/Browser",
            # macOS
            "Applications/Tor Browser.app/Contents/Resources/TorBrowser/Data/Browser",
            "Users/*/Applications/Tor Browser.app/Contents/Resources/TorBrowser/Data/Browser",
            # macOS, data outside the application bundle: in the user's
            # Library when the application is in /Applications, otherwise in a
            # TorBrowser-Data folder next to the application
            "Users/*/Library/Application Support/TorBrowser-Data/Browser",
            "*/TorBrowser-Data/Browser",
            # Linux
            "home/*/tor-browser*/Browser/TorBrowser/Data/Browser",
            "home/*/.tor-browser/Browser/TorBrowser/Data/Browser",
            # Tails: the profile is ~/.tor-browser/profile.default
            "*/.tor-browser",
            # The bundle layout anywhere (#136): a bundle folder with another
            # name, a system install (/opt/tor-browser), torbrowser-launcher
            "*/TorBrowser/Data/Browser",
            # Tor Browser 3.x: Data/Browser directly in the bundle folder
            "*/Tor Browser/Data/Browser",
            "*/tor-browser*/Data/Browser",
            "*/TorBrowser.app/Data/Browser",
            "*/TorBrowser_*.app/Data/Browser",
            # Android (org.torproject.torbrowser, ..._alpha), see Firefox
            "*/org.torproject.torbrowser*/files",
        ],
        # Tor Browser keeps cache with profile (same roots)
        "cache_roots": None,  # Use profile_roots
    },
}


for browser_info in FIREFOX_BROWSERS.values():
    profile_roots = browser_info.get("profile_roots")
    if isinstance(profile_roots, list) and profile_roots:
        browser_info["profile_roots"] = _with_absolute_variants(profile_roots)

    cache_roots = browser_info.get("cache_roots")
    if isinstance(cache_roots, list) and cache_roots:
        browser_info["cache_roots"] = _with_absolute_variants(cache_roots)


# Artifact paths relative to profile root
# Firefox uses wildcard (*) for randomized profile names (abc123.default-release)
# Tor Browser uses profile.default/profile.default-release under TorBrowser/Data/Browser/
FIREFOX_ARTIFACTS: Dict[str, List[str]] = {
    "history": [
        # places.sqlite contains both history and bookmarks
        "*/places.sqlite",
        "*/places.sqlite-wal",  # WAL mode journal
        "*/places.sqlite-shm",  # Shared memory index
        # For Tor Browser (fixed profile path)
        "places.sqlite",
    ],
    "cookies": [
        "*/cookies.sqlite",
        "*/cookies.sqlite-wal",
        "*/cookies.sqlite-shm",
        "cookies.sqlite",  # Tor Browser
    ],
    "bookmarks": [
        # Bookmarks stored in same database as history
        "*/places.sqlite",
        "places.sqlite",  # Tor Browser
    ],
    "bookmark_backups": [
        # Automatic bookmark backups (jsonlz4 compressed JSON)
        # Contains historical/deleted bookmarks not in current places.sqlite
        # Filename format: bookmarks-YYYY-MM-DD_####_<hash>.jsonlz4
        "*/bookmarkbackups/*.jsonlz4",
        "bookmarkbackups/*.jsonlz4",  # Tor Browser
    ],
    "downloads": [
        # Downloads tracked via annotations in places.sqlite
        # Modern Firefox uses moz_annos, legacy uses moz_downloads
        "*/places.sqlite",
        "places.sqlite",  # Tor Browser
    ],
    "autofill": [
        "*/formhistory.sqlite",
        "*/logins.json",
        "*/key4.db",
        "*/key3.db",  # Legacy NSS key store (< Firefox 58)
        "*/signons.sqlite",  # Legacy credential store (< Firefox 32)
        "formhistory.sqlite",  # Tor Browser
        "logins.json",
        "key4.db",  # Tor Browser
    ],
    "sessions": [
        "*/sessionstore.jsonlz4",
        "*/sessionstore-backups/recovery.jsonlz4",
        "*/sessionstore-backups/recovery.baklz4",
        "*/sessionstore-backups/previous.jsonlz4",
        "*/sessionstore-backups/upgrade.jsonlz4-*",  # Post-upgrade session backup
        # Legacy uncompressed (Firefox < 56)
        "*/sessionstore.js",
        "*/sessionstore-backups/recovery.js",
        "*/sessionstore-backups/previous.js",
        # Tor Browser (fixed profile path)
        "sessionstore.jsonlz4",
        "sessionstore-backups/recovery.jsonlz4",
        "sessionstore-backups/recovery.baklz4",
        "sessionstore-backups/previous.jsonlz4",
        "sessionstore-backups/upgrade.jsonlz4-*",
    ],
    "permissions": [
        "*/permissions.sqlite",
        "*/content-prefs.sqlite",
        "permissions.sqlite",  # Tor Browser
    ],
    "extensions": [
        "*/extensions.json",
        "*/addons.json",
        "extensions.json",  # Tor Browser
    ],
    "local_storage": [
        "*/webappsstore.sqlite",
        "*/storage/default/*/ls/*.sqlite",
        "webappsstore.sqlite",  # Tor Browser
    ],
    "session_storage": [
        # Firefox session storage is mostly ephemeral
    ],
    "indexeddb": [
        "*/storage/default/*/idb/*.sqlite",
    ],
    "transport_security": [
        # HSTS preload data - HIGH forensic value!
        # Contains cleartext domains even after history clearing
        "*/SiteSecurityServiceState.txt",
        "SiteSecurityServiceState.txt",  # Tor Browser
    ],
    "favicons": [
        "*/favicons.sqlite",
        "*/favicons.sqlite-wal",
        "*/favicons.sqlite-shm",
        "favicons.sqlite",  # Tor Browser
    ],
    "sync_data": [
        "*/signedInUser.json",
        "*/weave/*",
        "signedInUser.json",  # Tor Browser
    ],
    "config": [
        "*/prefs.js",
        "*/user.js",
        "prefs.js",  # Tor Browser
        "user.js",   # Tor Browser
    ],
    "cache": [
        # Firefox cache2 format (main entry files only)
        # doomed/* and trash/* are handled separately as supporting files
        "*/cache2/entries/*",
        "cache2/entries/*",  # Tor Browser
    ],
    "cache_index": [
        # Cache2 binary index — contains metadata for ALL cache entries
        # including evicted/deleted, HIGH forensic value
        "*/cache2/index",
        "cache2/index",  # Tor Browser
    ],
    "cache_journal": [
        # Journal (dirty/removed entries since last index flush)
        "*/cache2/index.log",
        "cache2/index.log",  # Tor Browser
    ],
    "cache_doomed": [
        # Entries marked for deletion but not yet removed
        "*/cache2/doomed/*",
        "cache2/doomed/*",  # Tor Browser
    ],
    "cache_trash": [
        # Recently deleted cache files (trash has numbered sub-dirs)
        "*/cache2/trash/*/*",
        "cache2/trash/*/*",  # Tor Browser
    ],
}

# Artifacts that use cache_roots instead of profile_roots
CACHE_ARTIFACTS = {"cache", "cache_index", "cache_journal", "cache_doomed", "cache_trash"}

# Label-only entries -> the browser they belong to. Firefox ESR has the
# profile folders of Firefox; its files are told apart afterwards, by
# detect_browser_from_path(), and the label is a best guess from the profile
# name. A search for a label-only entry uses the roots of that browser (#136).
LABEL_ONLY_BROWSERS: Dict[str, str] = {"firefox_esr": "firefox"}
_ROOTS_OF: Dict[str, str] = LABEL_ONLY_BROWSERS


def _profile_roots(browser: str, cache: bool = False) -> List[str]:
    """
    Roots searched for a browser: its own, or for a label-only entry
    (``firefox_esr``) those of the browser it is a label of.

    Args:
        browser: Browser key from ``FIREFOX_BROWSERS``
        cache: True for the cache roots (falling back to the profile roots
            when a browser has none of its own)
    """
    browser_info = FIREFOX_BROWSERS[_ROOTS_OF.get(browser, browser)]
    if cache:
        return list(browser_info.get("cache_roots") or browser_info["profile_roots"])
    return list(browser_info["profile_roots"])


def root_to_like(root: str) -> str:
    """
    Turn a root glob into an SQL ``LIKE`` pattern for ``ESCAPE '\\'``.

    A ``*`` becomes ``%``; everything else is matched as written: ``\\``,
    ``%`` and ``_`` are escaped (``tor-browser_en-US``: an unescaped ``_``
    matches any character). A leading ``/`` is dropped.

    Raises:
        ValueError: for a root with ``?`` or ``[``: no root uses them, and
            they would be literal characters here but wildcards in a glob.
    """
    if "?" in root or "[" in root:
        raise ValueError(f"Root {root!r} has '?' or '[': only '*' is supported")
    return "%".join(escape_like(part) for part in root.lstrip("/").split("*"))


def root_tail(root: str) -> str:
    """A root without its leading ``/`` and ``*/`` (any folders before it)."""
    root = root.lstrip("/")
    return root[2:] if root.startswith("*/") else root


# Upper to lower case for the ASCII letters only, as SQLite LIKE compares them
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)

# A root for below_root(): the text it starts with (after a "/") and the
# texts that follow it, one after the other
RootSegments = List[Tuple[str, List[str]]]


def root_segments(roots: Iterable[str], subdir: Optional[str] = None) -> RootSegments:
    """
    Prepare roots for ``below_root``.

    Every root becomes the text it starts with (after a ``/``) and the texts
    that follow it, one after the other, split at each ``*``; the last ends
    with ``/``, or with ``/<subdir>/`` when ``subdir`` is given. Lower case
    (ASCII letters). A leading ``/`` or ``*/`` of a root is dropped
    (``root_tail``): the root may follow any folders.
    """
    sub = f"/{subdir.translate(_ASCII_LOWER)}/" if subdir else "/"
    segments: RootSegments = []
    for root in dict.fromkeys(map(root_tail, roots)):
        parts = root.translate(_ASCII_LOWER).split("*")
        parts[-1] += sub
        segments.append(("/" + parts[0], parts[1:]))
    return segments


def below_root(path: str, segments: RootSegments) -> bool:
    """
    Tell whether a file list path lies below one of the roots.

    A root must start the path or follow a ``/`` (a path with or without a
    leading ``/``; ``MyUsers/…`` is not below ``Users/…``), and the path must
    go on below it (``Data/Torrent`` is not below ``Data/Tor``). A ``*`` of a
    root stands for any text, also across folders and a line break, as ``%``
    in the ``LIKE`` pattern of the root; ASCII letters in any case, as SQLite
    ``LIKE`` compares them. So a path found by the ``LIKE`` pattern of a root
    is kept when the root starts a folder name there.

    The path is searched from left to right without going back (the first
    place of each text after the one before), so the time grows with the
    length of the path only.

    Args:
        path: File list path
        segments: The roots, from ``root_segments``
    """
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


def _search_roots(browsers: Iterable[str]) -> List[str]:
    """The profile roots of the given browsers (unknown keys ignored), each once."""
    roots: List[str] = []
    for browser in browsers:
        if browser in FIREFOX_BROWSERS:
            roots.extend(_profile_roots(browser))
    return list(dict.fromkeys(roots))


# The roots of profile_root_check, per list of browsers
_CHECK_SEGMENTS: Dict[Tuple[str, ...], RootSegments] = {}


def profile_root_check(browsers: Iterable[str]) -> Callable[[str], bool]:
    """
    The check that a file list path lies below a profile root of the given
    browsers, with the root at the start of a folder name (``below_root``).

    The ``LIKE`` patterns of ``get_profile_root_like_patterns`` and
    ``get_artifact_like_patterns`` cannot say that a root starts the path or
    follows a ``/``, so they find more (``MyUsers/…``). Pass this check as
    ``path_check`` to ``discover_from_file_list()`` with them (#195).

    Args:
        browsers: Browser keys, as for ``get_profile_root_like_patterns``
    """
    key = tuple(browsers)
    segments = _CHECK_SEGMENTS.get(key)
    if segments is None:
        segments = _CHECK_SEGMENTS[key] = root_segments(_search_roots(key))

    def check(path: str) -> bool:
        return below_root(path, segments)

    return check


def get_profile_root_like_patterns(browsers: Iterable[str]) -> List[str]:
    """
    SQL ``LIKE`` path patterns for the profile roots of the given browsers.

    The file list search of the Firefox extractors uses these patterns, so
    that every extractor finds the profiles in every root (#136). One
    pattern per root: ``%<root>/%``, the root without its leading ``/`` and
    ``*/`` (``root_tail``, ``root_to_like``). It matches a file below the
    root, in a path with or without a leading ``/`` and below any other
    folder (``Windows.old/Users/...``). It also matches a path in which the
    root follows other text in a folder name (``MyUsers/...``): pass
    ``profile_root_check(browsers)`` as ``path_check`` (#195). SQLite
    ``LIKE`` ignores the case of ASCII letters; the roots are ASCII.

    Pass the patterns with ``path_patterns_are_like=True`` to
    ``discover_from_file_list()``.

    Args:
        browsers: Browser keys. ``firefox_esr`` gives the roots of
            ``firefox``; unknown keys are ignored.

    Returns:
        The patterns in root order, without duplicates. Empty if no browser
        of the Firefox family is given: the caller must then not query the
        file list, because an empty list of path patterns means no path
        filter at all.
    """
    return list(dict.fromkeys(f"%{root_to_like(root_tail(root))}/%" for root in _search_roots(browsers)))


def get_artifact_like_patterns(browsers: Iterable[str], artifact: str) -> List[str]:
    """
    SQL ``LIKE`` path patterns for the artifact paths of ``FIREFOX_ARTIFACTS``
    below the profile roots of the given browsers.

    One pattern per root and artifact path: ``%<root>/<artifact path>``, the
    root without its leading ``/`` and ``*/`` and the text escaped
    (``root_to_like``). Like the patterns of
    ``get_profile_root_like_patterns``, they need ``profile_root_check`` as
    ``path_check`` (#195). Only the profile roots are used, never the cache
    roots.

    Returns:
        The patterns in root order, without duplicates; empty if no browser
        of the Firefox family is given (see ``get_profile_root_like_patterns``).

    Raises:
        ValueError: for an artifact that ``FIREFOX_ARTIFACTS`` does not have
    """
    if artifact not in FIREFOX_ARTIFACTS:
        raise ValueError(f"Unknown artifact: {artifact}. Valid: {list(FIREFOX_ARTIFACTS.keys())}")
    return list(dict.fromkeys(
        f"%{root_to_like(root_tail(root) + '/' + artifact_path)}"
        for root in _search_roots(browsers)
        for artifact_path in FIREFOX_ARTIFACTS[artifact]
    ))


def get_patterns(browser: str, artifact: str) -> List[str]:
    """
    Generate full glob patterns for a browser/artifact combination.

    Args:
        browser: Browser key (firefox, firefox_esr, tor)
        artifact: Artifact key (history, cookies, bookmarks, etc.)

    Returns:
        List of glob patterns for the browser/artifact combination

    Example:
        >>> patterns = get_patterns("firefox", "history")
        >>> # Returns:
        >>> # [
        >>> #   "Users/*/AppData/Roaming/Mozilla/Firefox/Profiles/*/places.sqlite",
        >>> #   "Users/*/Library/Application Support/Firefox/Profiles/*/places.sqlite",
        >>> #   ...
        >>> # ]

        >>> patterns = get_patterns("firefox", "cache")
        >>> # Returns cache patterns using AppData/Local (not Roaming):
        >>> # [
        >>> #   "Users/*/AppData/Local/Mozilla/Firefox/Profiles/*/cache2/entries/*",
        >>> #   ...
        >>> # ]
    """
    if browser not in FIREFOX_BROWSERS:
        raise ValueError(f"Unknown browser: {browser}. Valid: {list(FIREFOX_BROWSERS.keys())}")

    if artifact not in FIREFOX_ARTIFACTS:
        raise ValueError(f"Unknown artifact: {artifact}. Valid: {list(FIREFOX_ARTIFACTS.keys())}")

    # Use cache_roots for cache artifacts, profile_roots for everything else.
    # A label-only browser (firefox_esr) gets the roots of firefox (#136).
    roots = _profile_roots(browser, cache=artifact in CACHE_ARTIFACTS)

    patterns = []
    for root in roots:
        for artifact_path in FIREFOX_ARTIFACTS[artifact]:
            patterns.append(f"{root}/{artifact_path}")

    return patterns


def get_all_patterns(artifact: str) -> List[str]:
    """
    Generate full glob patterns for all Firefox browsers for an artifact.

    A label-only entry (firefox_esr) adds the patterns of firefox again; they
    are removed as duplicates. Uses dict.fromkeys() to preserve order.

    Args:
        artifact: Artifact key (history, cookies, bookmarks, etc.)

    Returns:
        List of unique glob patterns for all Firefox browsers
    """
    patterns = []
    for browser in FIREFOX_BROWSERS:
        browser_patterns = get_patterns(browser, artifact)
        patterns.extend(browser_patterns)
    # Deduplicate (preserves order)
    return list(dict.fromkeys(patterns))


def get_browser_display_name(browser: str) -> str:
    """Get human-readable browser name."""
    if browser not in FIREFOX_BROWSERS:
        return browser.title()
    return FIREFOX_BROWSERS[browser]["display_name"]


def get_all_browsers() -> List[str]:
    """Get list of all supported Firefox browser keys."""
    return list(FIREFOX_BROWSERS.keys())


def extract_profile_from_path(path: str) -> str:
    """
    Extract Firefox profile name from a path.

    Firefox profiles have randomized names like:
    - abc123def.default-release
    - xyz789.default

    Args:
        path: Full path containing Firefox profile

    Returns:
        Profile name or "Default" if not found

    Example:
        >>> extract_profile_from_path(
        ...     "Users/John/AppData/Roaming/Mozilla/Firefox/Profiles/abc123.default-release/places.sqlite"
        ... )
        'abc123.default-release'
    """
    import re

    # Look for profile pattern after Profiles/ or .mozilla/firefox/
    # Profile names: <random>.<profile_type> (e.g., abc123.default-release)
    patterns = [
        r"Profiles/([^/]+)/",
        r"\.mozilla/firefox/([^/]+)/",
        r"config/mozilla/firefox/([^/]+)/",  # Linux, XDG base directories
        r"TorBrowser[/-]Data/Browser/([^/]+)/",  # bundle, and macOS TorBrowser-Data
        r"(profile\.[^/]+)",  # Tor Browser profile.* (default, default-release, etc.)
    ]

    for pattern in patterns:
        match = re.search(pattern, path)
        if match:
            return match.group(1) if match.lastindex else "default"

    return "Default"


# The layout of Tor Browser itself, lower case: the bundle on every system
# (TorBrowser/Data/Browser, TorBrowser/Data/Tor) and the data folder outside
# the application bundle on macOS (TorBrowser-Data/Browser, TorBrowser-Data/Tor).
# No other browser has these folders in a row, so they count wherever they are.
_TOR_LAYOUTS = (
    ("torbrowser", "data", "browser"),
    ("torbrowser", "data", "tor"),
    ("torbrowser-data", "browser"),
    ("torbrowser-data", "tor"),
)
# Folders Tor Browser is installed in or keeps its data in, lower case:
# "Tor Browser" (Windows, Tails), "Tor Browser.app" (macOS), "TorBrowser.app"
# (macOS, old bundles), ".tor-browser" (Linux), and the folders of the layouts
# above on their own.
_TOR_FOLDER_NAMES = frozenset({
    "tor browser", "tor browser.app", "torbrowser", "torbrowser.app", "torbrowser-data", ".tor-browser",
})
# Linux bundle folder (tor-browser, tor-browser_en-US, tor-browser-linux64-13.0),
# old macOS bundle (TorBrowser_en-US.app) and the Android package
# (org.torproject.torbrowser, ..._alpha)
_TOR_FOLDER_PREFIXES = ("tor-browser", "torbrowser_", "org.torproject.torbrowser")
# The folder below one of these is the folder of a user. Its name says
# nothing about the browser ("victor-browser", "mentor-browser").
_USER_PARENT_FOLDERS = frozenset({"users", "home", "documents and settings"})
# A Firefox profiles folder. What lies below it belongs to that Firefox
# profile, whatever it is named (an extension "tor-browser-...@...").
_FIREFOX_PROFILE_PARENTS = (("mozilla", "firefox"), (".mozilla", "firefox"), ("firefox", "profiles"))


def is_tor_browser_path(path: str) -> bool:
    """
    Tell whether a path lies in a Tor Browser installation or its data folder.

    The path is split into its components (case ignored, ``\\`` as ``/``).

    1. The layout of Tor Browser counts wherever it is: the components
       ``TorBrowser/Data/Browser`` or ``TorBrowser/Data/Tor`` in a row (the
       bundle on every system), or ``TorBrowser-Data/Browser`` or
       ``TorBrowser-Data/Tor`` (macOS, data outside the application). A
       bundle stays a bundle in a folder named ``home`` or ``Mozilla/Firefox``.
    2. Without that layout, the name of one folder decides: ``Tor Browser``,
       ``Tor Browser.app``, ``TorBrowser``, ``TorBrowser.app``,
       ``TorBrowser-Data`` or ``.tor-browser``, or a name that starts with
       ``tor-browser``, ``TorBrowser_`` (old macOS bundles) or
       ``org.torproject.torbrowser`` (Android).

    For the second rule, two kinds of components are not looked at:

    - the folder of the user (the one below ``Users``, ``home`` or
      ``Documents and Settings``), so a user named ``mentor-browser`` or even
      ``tor-browser`` does not make a Firefox profile a Tor Browser profile;
    - everything from a Firefox profiles folder on (``Mozilla/Firefox``,
      ``.mozilla/firefox``, ``Firefox/Profiles``): a file or folder inside a
      Firefox profile is named by the profile's content, not by the browser.

    A part of a longer name does not count (``victor-browser``).

    Args:
        path: File or folder path, relative or absolute

    Returns:
        True for a Tor Browser path
    """
    parts = [part for part in path.replace("\\", "/").lower().split("/") if part]

    for layout in _TOR_LAYOUTS:
        size = len(layout)
        if any(tuple(parts[start:start + size]) == layout for start in range(len(parts) - size + 1)):
            return True

    for index in range(len(parts) - 1):
        if (parts[index], parts[index + 1]) in _FIREFOX_PROFILE_PARENTS:
            parts = parts[:index]
            break

    for index, part in enumerate(parts):
        if index > 0 and parts[index - 1] in _USER_PARENT_FOLDERS:
            continue
        if part in _TOR_FOLDER_NAMES or part.startswith(_TOR_FOLDER_PREFIXES):
            return True
    return False


def detect_browser_from_path(path: str) -> str:
    """
    Detect which Firefox-family browser from a file path.

    Detection logic:
    - Tor Browser: Identified by the folders of its installation, see
      is_tor_browser_path() (not by a part of a user name)
    - Firefox ESR: Identified by:
      - Profile name ending with ".default-esr" or containing "-esr"
      - Installation path containing "Firefox ESR" (enterprise deployments)
    - Firefox: Default for all other Firefox paths

    Note: Firefox and Firefox ESR share identical profile root paths
    (e.g., ~/.mozilla/firefox, AppData/Roaming/Mozilla/Firefox/Profiles).
    ESR detection relies on heuristics and is best-effort. The profile
    suffix ".default-esr" is common but not guaranteed for ESR installs.

    Args:
        path: Full file path

    Returns:
        Browser key (firefox, firefox_esr, tor)
    """
    path_lower = path.lower()

    # Tor Browser detection - most specific patterns first
    if is_tor_browser_path(path):
        return "tor"

    # Firefox ESR detection - check installation path and profile naming
    # Enterprise/managed installs may use "Firefox ESR" directory
    if "firefox esr" in path_lower:
        return "firefox_esr"

    # Check for ESR profile naming convention
    # ESR profiles typically have names like "abc123.default-esr" or "profile.default-esr"
    # Also check for "-esr" anywhere in profile name (e.g., "abc123.custom-esr-profile")
    esr_profile_patterns = [
        r"profiles/[^/]*\.default-esr[^/]*/",  # Windows/macOS: .default-esr
        r"profiles/[^/]*-esr[^/]*/",            # Windows/macOS: -esr anywhere in profile
        r"\.mozilla/firefox/[^/]*\.default-esr[^/]*/",  # Linux: .default-esr
        r"\.mozilla/firefox/[^/]*-esr[^/]*/",           # Linux: -esr anywhere
        r"config/mozilla/firefox/[^/]*-esr[^/]*/",       # Linux, XDG base directories
    ]
    for pattern in esr_profile_patterns:
        if re.search(pattern, path_lower):
            return "firefox_esr"

    # Default to regular Firefox
    return "firefox"


def get_artifact_patterns(browser: str, artifact: str) -> List[str]:
    """
    Alias for get_patterns() for consistency with other modules.

    Args:
        browser: Browser key (firefox, firefox_esr, tor)
        artifact: Artifact key (history, cookies, bookmarks, autofill, etc.)

    Returns:
        List of glob patterns for the browser/artifact combination
    """
    return get_patterns(browser, artifact)


# -------------------------------------------------------------------------
# Cache path classification and discovery helpers
# -------------------------------------------------------------------------

# Maps FIREFOX_ARTIFACTS cache keys → extractor artifact_type values.
# The ``cache`` key uses ``cache_firefox`` as its artifact_type to distinguish
# regular entry files from other cache artifacts in manifests and the DB.
_CACHE_ARTIFACT_TYPE_MAP: Dict[str, str] = {
    "cache": "cache_firefox",
    "cache_index": "cache_index",
    "cache_journal": "cache_journal",
    "cache_doomed": "cache_doomed",
    "cache_trash": "cache_trash",
}


def classify_cache_path(file_path: str) -> str:
    """Classify a cache2 file path into its extractor artifact type.

    Determines which ``FIREFOX_ARTIFACTS`` cache key a given path belongs to
    and returns the corresponding artifact type used in manifests and the
    evidence database.

    The mapping (see ``_CACHE_ARTIFACT_TYPE_MAP``):

    ================== ================= ======================================
    Artifact key       Artifact type     Distinctive segment
    ================== ================= ======================================
    ``cache``          ``cache_firefox`` ``cache2/entries/…``
    ``cache_index``    ``cache_index``   path ends with ``cache2/index``
    ``cache_journal``  ``cache_journal`` path ends with ``cache2/index.log``
    ``cache_doomed``   ``cache_doomed``  path contains ``cache2/doomed/``
    ``cache_trash``    ``cache_trash``   path contains ``cache2/trash/``
    ================== ================= ======================================

    Args:
        file_path: Full path (e.g. from ``file_list`` or manifest).

    Returns:
        One of the artifact type strings listed above.
    """
    # Normalise separators for cross-platform matching
    norm = file_path.replace("\\", "/").lower()

    # Most-specific checks first — order matters.
    if norm.endswith("/cache2/index"):
        return "cache_index"
    if norm.endswith("/cache2/index.log"):
        return "cache_journal"
    if "/cache2/doomed/" in norm:
        return "cache_doomed"
    if "/cache2/trash/" in norm:
        return "cache_trash"
    # Default: regular entry in cache2/entries/
    return "cache_firefox"


def get_cache_discovery_patterns() -> List[str]:
    """Return broad SQL LIKE patterns for discovering all cache2 files.

    Derives patterns from the ``CACHE_ARTIFACTS`` keys in
    ``FIREFOX_ARTIFACTS``.  Each artifact's glob patterns are converted to
    SQL LIKE wildcards (``*`` → ``%``) with a leading ``%/`` so they match
    any prefix path.

    The returned patterns are suitable for passing as ``path_patterns`` to
    ``extractors._shared.file_list_discovery.discover_from_file_list()``.

    Returns:
        De-duplicated list of SQL LIKE patterns, e.g.::

            ["%/cache2/entries/%", "%/cache2/index", "%/cache2/index.log",
             "%/cache2/doomed/%", "%/cache2/trash/%"]
    """
    seen: set[str] = set()
    patterns: List[str] = []

    for key in CACHE_ARTIFACTS:
        for artifact_glob in FIREFOX_ARTIFACTS.get(key, []):
            norm = artifact_glob.replace("\\", "/")
            idx = norm.lower().find("cache2/")
            if idx < 0:
                idx = norm.lower().find("cache2")
                if idx < 0:
                    continue

            suffix = norm[idx:]
            # Glob → SQL LIKE
            sql_suffix = suffix.replace("*", "%")
            # Collapse redundant %/% sequences (e.g. trash/%/% → trash/%)
            while "/%/%" in sql_suffix:
                sql_suffix = sql_suffix.replace("/%/%", "/%")
            sql_pattern = f"%/{sql_suffix}"

            if sql_pattern not in seen:
                seen.add(sql_pattern)
                patterns.append(sql_pattern)

    return patterns
