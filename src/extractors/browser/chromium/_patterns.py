"""
Chromium browser family file path patterns.

Covers all Chromium-based browsers:
- Google Chrome (Stable, Beta, Dev, Canary)
- Chromium (open-source)
- Microsoft Edge (Stable, Beta, Dev, Canary)
- Brave (Stable, Beta, Nightly)
- Opera (Stable, GX), Opera Beta and Opera Developer, searched in both
  layouts: Default/Profile * subdirectories, and artifacts directly under the
  profile root, the older layout of Opera (#13, #210)
- Vivaldi, Vivaldi Snapshot, Yandex Browser, Naver Whale, Comodo Dragon and
  Comet (#13)

Each browser has different install paths. The patterns of every browser take
the Default/Profile * subdirectories; those of the four Opera keys also take
artifacts directly under the profile root.

The profile roots of the browsers added in #13 are from documentation (vendor
help pages, browser source code, package metadata), third-party articles
(Naver Whale and the Opera channels on Windows) and forum posts; they were not
checked against an image. Only the systems for which such a source names a folder
have a root: Naver Whale and Comodo Dragon Windows only, Comet Windows and
macOS, Vivaldi Snapshot macOS and Linux.

The module also holds ``EmbeddedRootPaths``, the embedded root paths that
``_parsers.detect_browser_from_path`` matches a file against (#130). It is
here because this module imports no extractor module: ``_embedded_discovery`` cannot
import ``_parsers`` without an import cycle (``_parsers`` imports the
history, cookies and bookmarks packages, whose extractors import
``_embedded_discovery``).

Usage:
    from extractors.browser.chromium._patterns import (
        CHROMIUM_BROWSERS,
        CHROMIUM_ARTIFACTS,
        get_patterns,
    )

    # Get all history patterns for Chrome
    patterns = get_patterns("chrome", "history")

    # Get all history patterns for all Chromium browsers
    all_patterns = get_all_patterns("history")
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List

from core.evidence_fs import PathSearch, escape_glob


def _with_absolute_variants(paths: List[str]) -> List[str]:
    """
    Expand root patterns to include both relative and absolute forms.

    SleuthKit-based file_list rows are commonly stored as absolute paths
    (e.g., "/Users/alice/..."), while some filesystem iterators match
    relative paths ("Users/alice/..."). Keeping both variants improves
    discovery consistency across modes.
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
# Keys are browser identifiers, values are display name, profile roots, and structure type
#
# flat_profile: If True, artifacts are stored directly under profile_root only
#               (no browser of the table has it since #210)
#               If False/missing, artifacts are under profile_root/Default/ or profile_root/Profile */
# older_flat_layout: If True (with flat_profile False), the patterns cover both
#               layouts: Default/Profile * and directly under profile_root (the
#               older layout of Opera); Opera, Opera GX, Opera Beta and Opera
#               Developer
CHROMIUM_BROWSERS: Dict[str, Dict[str, Any]] = {
    # =========================================================================
    # Google Chrome (all channels)
    # =========================================================================
    "chrome": {
        "display_name": "Google Chrome",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Google/Chrome/User Data",
            # macOS
            "Users/*/Library/Application Support/Google/Chrome",
            # Linux
            "home/*/.config/google-chrome",
        ],
        "cache_roots": [
            # macOS cache location
            "Users/*/Library/Caches/Google/Chrome",
            # Linux cache location
            "home/*/.cache/google-chrome",
        ],
    },
    "chrome_beta": {
        "display_name": "Google Chrome Beta",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Google/Chrome Beta/User Data",
            # macOS
            "Users/*/Library/Application Support/Google/Chrome Beta",
            # Linux
            "home/*/.config/google-chrome-beta",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Google/Chrome Beta",
            "home/*/.cache/google-chrome-beta",
        ],
    },
    "chrome_dev": {
        "display_name": "Google Chrome Dev",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Google/Chrome Dev/User Data",
            # macOS
            "Users/*/Library/Application Support/Google/Chrome Dev",
            # Linux (uses "unstable" suffix)
            "home/*/.config/google-chrome-unstable",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Google/Chrome Dev",
            "home/*/.cache/google-chrome-unstable",
        ],
    },
    "chrome_canary": {
        "display_name": "Google Chrome Canary",
        "profile_roots": [
            # Windows (uses SxS = Side-by-Side)
            "Users/*/AppData/Local/Google/Chrome SxS/User Data",
            # macOS
            "Users/*/Library/Application Support/Google/Chrome Canary",
            # Linux (rare, but exists)
            "home/*/.config/google-chrome-canary",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Google/Chrome Canary",
            "home/*/.cache/google-chrome-canary",
        ],
    },
    # =========================================================================
    # Chromium (open-source browser)
    # =========================================================================
    "chromium": {
        "display_name": "Chromium",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Chromium/User Data",
            # macOS
            "Users/*/Library/Application Support/Chromium",
            # Linux
            "home/*/.config/chromium",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Chromium",
            "home/*/.cache/chromium",
        ],
    },
    # =========================================================================
    # Microsoft Edge (all channels)
    # =========================================================================
    "edge": {
        "display_name": "Microsoft Edge",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Microsoft/Edge/User Data",
            # macOS
            "Users/*/Library/Application Support/Microsoft Edge",
            # Linux
            "home/*/.config/microsoft-edge",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Microsoft Edge",
            "home/*/.cache/microsoft-edge",
        ],
    },
    "edge_beta": {
        "display_name": "Microsoft Edge Beta",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Microsoft/Edge Beta/User Data",
            # macOS
            "Users/*/Library/Application Support/Microsoft Edge Beta",
            # Linux
            "home/*/.config/microsoft-edge-beta",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Microsoft Edge Beta",
            "home/*/.cache/microsoft-edge-beta",
        ],
    },
    "edge_dev": {
        "display_name": "Microsoft Edge Dev",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Microsoft/Edge Dev/User Data",
            # macOS
            "Users/*/Library/Application Support/Microsoft Edge Dev",
            # Linux
            "home/*/.config/microsoft-edge-dev",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Microsoft Edge Dev",
            "home/*/.cache/microsoft-edge-dev",
        ],
    },
    "edge_canary": {
        "display_name": "Microsoft Edge Canary",
        "profile_roots": [
            # Windows (uses SxS = Side-by-Side)
            "Users/*/AppData/Local/Microsoft/Edge SxS/User Data",
            # macOS
            "Users/*/Library/Application Support/Microsoft Edge Canary",
            # Linux (rare)
            "home/*/.config/microsoft-edge-canary",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Microsoft Edge Canary",
            "home/*/.cache/microsoft-edge-canary",
        ],
    },
    # =========================================================================
    # Brave Browser (all channels)
    # =========================================================================
    "brave": {
        "display_name": "Brave",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/BraveSoftware/Brave-Browser/User Data",
            # macOS
            "Users/*/Library/Application Support/BraveSoftware/Brave-Browser",
            # Linux
            "home/*/.config/BraveSoftware/Brave-Browser",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/BraveSoftware/Brave-Browser",
            "home/*/.cache/BraveSoftware/Brave-Browser",
        ],
    },
    "brave_beta": {
        "display_name": "Brave Beta",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/BraveSoftware/Brave-Browser-Beta/User Data",
            # macOS
            "Users/*/Library/Application Support/BraveSoftware/Brave-Browser-Beta",
            # Linux
            "home/*/.config/BraveSoftware/Brave-Browser-Beta",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/BraveSoftware/Brave-Browser-Beta",
            "home/*/.cache/BraveSoftware/Brave-Browser-Beta",
        ],
    },
    "brave_nightly": {
        "display_name": "Brave Nightly",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/BraveSoftware/Brave-Browser-Nightly/User Data",
            # macOS
            "Users/*/Library/Application Support/BraveSoftware/Brave-Browser-Nightly",
            # Linux
            "home/*/.config/BraveSoftware/Brave-Browser-Nightly",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/BraveSoftware/Brave-Browser-Nightly",
            "home/*/.cache/BraveSoftware/Brave-Browser-Nightly",
        ],
    },
    # =========================================================================
    # Opera and Opera GX (#210)
    # Both layouts (older_flat_layout): Default/Profile * below the root, and
    # the files directly in the root, where Opera kept them before.
    # - Opera: Mozilla bug 1971702 reports the profile in
    #   "Opera Stable\Default" from version 104.0.4944.23 on and in
    #   "Opera Stable" in version 103 (Windows paths only). A post on the
    #   Opera forum (topic 66572) reports that the move copies the profile
    #   files into Default/ and leaves the old files in the root, and a post in
    #   topic 74529 the profile in Default/ in Opera 114 where Opera 99 had it
    #   in the root.
    # - Opera GX: a post on the Opera forum (topic 74529) says that Opera GX
    #   still uses the old layout, and Firefox's migrator reads Opera GX in the
    #   flat layout only; no source shows Default/ for Opera GX.
    # - macOS and Linux: no source names the profile folder with or without
    #   Default/; the layout of Windows is assumed there.
    # Where a version writes one layout only, the patterns of the other match
    # nothing. Not checked against an image or an installation.
    # =========================================================================
    "opera": {
        "display_name": "Opera",
        "older_flat_layout": True,
        "profile_roots": [
            # Windows - Opera Stable
            "Users/*/AppData/Roaming/Opera Software/Opera Stable",
            # macOS
            "Users/*/Library/Application Support/com.operasoftware.Opera",
            # Linux
            "home/*/.config/opera",
        ],
        "cache_roots": [
            "Users/*/AppData/Local/Opera Software/Opera Stable",
            "Users/*/Library/Caches/com.operasoftware.Opera",
            "home/*/.cache/opera",
        ],
    },
    "opera_gx": {
        "display_name": "Opera GX",
        "older_flat_layout": True,
        "profile_roots": [
            # Windows - Opera GX Stable
            "Users/*/AppData/Roaming/Opera Software/Opera GX Stable",
            # macOS
            "Users/*/Library/Application Support/com.operasoftware.OperaGX",
            # Linux (rare)
            "home/*/.config/opera-gx",
        ],
        "cache_roots": [
            "Users/*/AppData/Local/Opera Software/Opera GX Stable",
            "Users/*/Library/Caches/com.operasoftware.OperaGX",
            "home/*/.cache/opera-gx",
        ],
    },
    # =========================================================================
    # Opera Beta and Developer channels (#13)
    # Both layouts: Opera (stable) moved the profile into Default/ below the
    # root in version 104 (Mozilla bug 1971702), and posts on the Opera forum
    # report the same move for Beta and Developer (Developer 102); before,
    # the files were directly in the root (older_flat_layout), and posts on
    # the Opera forum report left-over flat files beside Default/ after the
    # move.
    # Paths from documentation, third-party articles and forum posts (the
    # Linux roots from forum posts only), not checked against an image.
    # =========================================================================
    "opera_beta": {
        "display_name": "Opera Beta",
        "older_flat_layout": True,
        "profile_roots": [
            # Windows (folder name "Opera Next")
            "Users/*/AppData/Roaming/Opera Software/Opera Next",
            # macOS
            "Users/*/Library/Application Support/com.operasoftware.OperaNext",
            # Linux
            "home/*/.config/opera-beta",
        ],
        "cache_roots": [
            "Users/*/AppData/Local/Opera Software/Opera Next",
            "Users/*/Library/Caches/com.operasoftware.OperaNext",
        ],
    },
    "opera_developer": {
        "display_name": "Opera Developer",
        "older_flat_layout": True,
        "profile_roots": [
            # Windows
            "Users/*/AppData/Roaming/Opera Software/Opera Developer",
            # macOS
            "Users/*/Library/Application Support/com.operasoftware.OperaDeveloper",
            # Linux
            "home/*/.config/opera-developer",
        ],
        "cache_roots": [
            "Users/*/AppData/Local/Opera Software/Opera Developer",
            "Users/*/Library/Caches/com.operasoftware.OperaDeveloper",
        ],
    },
    # =========================================================================
    # Other Chromium-based browsers (#13)
    # Paths from documentation, third-party articles and forum posts
    # (.cache/vivaldi and .cache/vivaldi-snapshot from forum posts only), not
    # checked against an image.
    # =========================================================================
    "vivaldi": {
        "display_name": "Vivaldi",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Vivaldi/User Data",
            # macOS
            "Users/*/Library/Application Support/Vivaldi",
            # Linux
            "home/*/.config/vivaldi",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Vivaldi",
            "home/*/.cache/vivaldi",
        ],
    },
    "vivaldi_snapshot": {
        "display_name": "Vivaldi Snapshot",
        "profile_roots": [
            # Windows: no root of its own is documented
            # macOS
            "Users/*/Library/Application Support/Vivaldi Snapshot",
            # Linux
            "home/*/.config/vivaldi-snapshot",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Vivaldi Snapshot",
            "home/*/.cache/vivaldi-snapshot",
        ],
    },
    "yandex": {
        "display_name": "Yandex Browser",
        "profile_roots": [
            # Windows
            "Users/*/AppData/Local/Yandex/YandexBrowser/User Data",
            # macOS
            "Users/*/Library/Application Support/Yandex/YandexBrowser",
            # Linux: the Russian version of the vendor's help page names
            # ~/.config/yandex-browser/ for the profile, and in its section on
            # restoring a deleted profile ~/.cache/yandex-browser/ as the
            # folder of the profile folders (Default, Profile N); a profile
            # root, so that profile files there are found (its cache is in
            # the cache patterns of the profile roots)
            "home/*/.config/yandex-browser",
            "home/*/.cache/yandex-browser",
        ],
    },
    "naver_whale": {
        "display_name": "Naver Whale",
        "profile_roots": [
            # Windows (macOS and Linux paths not confirmed by a source)
            "Users/*/AppData/Local/Naver/Naver Whale/User Data",
        ],
    },
    "comodo_dragon": {
        "display_name": "Comodo Dragon",
        "profile_roots": [
            # Windows only
            "Users/*/AppData/Local/Comodo/Dragon/User Data",
        ],
    },
    "comet": {
        "display_name": "Comet",
        "profile_roots": [
            # Windows: the folder of Perplexity's help center, and the one
            # reported from an installation
            "Users/*/AppData/Local/Comet/User Data",
            "Users/*/AppData/Local/Perplexity/Comet/User Data",
            # macOS (no Linux version)
            "Users/*/Library/Application Support/Comet",
        ],
        "cache_roots": [
            "Users/*/Library/Caches/Comet",
        ],
    },
}


for browser_info in CHROMIUM_BROWSERS.values():
    browser_info["profile_roots"] = _with_absolute_variants(browser_info["profile_roots"])
    if "cache_roots" in browser_info:
        browser_info["cache_roots"] = _with_absolute_variants(browser_info["cache_roots"])


# Profile subdirectory patterns for browsers with multi-profile support
# Used by get_patterns() for non-flat browsers
PROFILE_PATTERNS: List[str] = [
    "Default",
    "Profile *",
    "Guest Profile",
    "System Profile",
]


ROOT_SCOPED_ARTIFACTS = {"local_state"}


# Artifact paths relative to profile directory
# For the flat layout, these are relative to profile_root directly
# For the Default/Profile * layout, these are prefixed with each PROFILE_PATTERN
CHROMIUM_ARTIFACTS: Dict[str, List[str]] = {
    "history": [
        "History",
    ],
    "cookies": [
        "Cookies",
        # Chrome 96+ moved cookies to Network/ subdirectory
        "Network/Cookies",
    ],
    "bookmarks": [
        "Bookmarks",
    ],
    "downloads": [
        # Downloads are stored in the History database
        "History",
    ],
    "autofill": [
        "Web Data",
        "Login Data",
    ],
    "sessions": [
        # Legacy location (Chrome < 100)
        "Current Session",
        "Current Tabs",
        "Last Session",
        "Last Tabs",
        # New location (Chrome 100+) - timestamped files in Sessions/ subdirectory
        "Sessions/Session_*",
        "Sessions/Tabs_*",
    ],
    "permissions": [
        "Preferences",
    ],
    "preferences": [
        # Alias for Preferences file - used by sync_data and other extractors
        # that need the full Preferences JSON (not just permissions section)
        "Preferences",
    ],
    "local_state": [
        "Local State",
    ],
    "extensions": [
        "Extensions",
        "Secure Preferences",
    ],
    # The files that hold extensions.settings, the state of the extensions:
    # Secure Preferences (Chrome and Edge on Windows and macOS) and
    # Preferences (Chromium on Linux) (#160)
    "extension_state": [
        "Secure Preferences",
        "Preferences",
    ],
    "local_storage": [
        "Local Storage/leveldb",
        # Old-format .localstorage SQLite files (pre-LevelDB CefSharp/CEF)
        # live directly under Local Storage/, not in a leveldb/ subdirectory
        "Local Storage",
    ],
    "session_storage": [
        "Session Storage",
    ],
    "indexeddb": [
        "IndexedDB",
    ],
    "media_history": [
        "Media History",
    ],
    "favicons": [
        "Favicons",
        "Favicons-journal",
    ],
    "top_sites": [
        "Top Sites",
        "Top Sites-journal",
    ],
    "sync_data": [
        "Sync Data",
    ],
    "transport_security": [
        "TransportSecurity",
        "Network/TransportSecurity",
    ],
    "cache": [
        # Modern Simple Cache format (Cache_Data/)
        "Cache/Cache_Data",
        # Legacy Blockfile format (Cache/)
        "Cache",
        # Application Cache (HTML5 AppCache, removed in Chrome 93/2021)
        # Contains a SQLite Index with URLs and a blockfile sub-cache
        "Application Cache/Cache",
        "Application Cache/Index",
    ],
    # Service Worker CacheStorage: the folder of the caches of every origin
    # (CacheStorage/<origin>/<cache>/{index, *_0, ...}). It lies in the
    # profile folder, so it is searched below profile_roots only (#162)
    "cache_storage": [
        "Service Worker/CacheStorage",
    ],
}


def get_patterns_for_root(root_path: str, artifact: str, flat_profile: bool = False) -> List[str]:
    """
    Generate artifact glob patterns anchored to an arbitrary profile root.

    This is primarily used for embedded Chromium discovery where the root path
    is discovered dynamically from file_list records instead of static browser
    definitions.

    The root is a path from the evidence, so it is escaped: a ``*``, ``?`` or
    ``[`` in one of its folder names stands for that character, and the
    patterns match below this root only. They are patterns for
    ``EvidenceFS.iter_paths``, not for a file list query.

    Args:
        root_path: Dynamic root path (for example ".../SomeApp/User Data")
        artifact: Artifact key (history, cookies, bookmarks, etc.)
        flat_profile: If True, artifacts are resolved directly under root_path
            (flat profile layout). If False, patterns include PROFILE_PATTERNS.

    Returns:
        List of glob patterns anchored under root_path.
    """
    relative_patterns = get_root_relative_patterns(artifact, flat_profile=flat_profile)

    normalized_root = normalize_root_path(root_path)
    if not normalized_root:
        return []

    escaped_root = escape_glob(normalized_root)
    return [f"{escaped_root}/{pattern}" for pattern in relative_patterns]


def normalize_root_path(root_path: str) -> str:
    """Root path with ``/`` only and none at its end (wildcard characters not escaped)."""
    return str(root_path).replace("\\", "/").rstrip("/")


def embedded_root_match_key(root) -> str:
    """
    Root path as ``detect_browser_from_path`` compares it: lower case, ``/``
    only, no leading or trailing ``/``. Not the same as
    ``normalize_root_path``, which builds file list patterns. Chromium Cache
    compares the files it walks below a root with the root the same way.
    """
    return str(root).lower().replace("\\", "/").strip("/")


class EmbeddedRootPaths:
    """
    Embedded Chromium root paths, normalised once for
    ``detect_browser_from_path`` (#130).

    A path belongs to a root when it is the root or below it, that is when
    the root is the path itself or the text before one of its ``/``. The
    roots are kept in a set, so the test is one lookup per folder level of
    the path, whatever the number of roots. A lookup is done only for the
    lengths that a root has.

    Build it once per discovery (``EmbeddedRootPathIndex`` gives one per
    partition), not once per file.
    """

    __slots__ = ("_roots", "_lengths")

    def __init__(self, root_paths: Iterable[str] = ()):
        roots = {embedded_root_match_key(root) for root in root_paths}
        roots.discard("")
        self._roots = frozenset(roots)
        self._lengths = frozenset(len(root) for root in roots)

    def __bool__(self) -> bool:
        return bool(self._roots)

    def __len__(self) -> int:
        return len(self._roots)

    def contains_path(self, normalized_path: str) -> bool:
        """
        True if the path is a root or below one.

        ``normalized_path`` is normalised as in ``detect_browser_from_path``:
        lower case, ``/`` only, no ``//``, no leading or trailing ``/``.
        """
        roots = self._roots
        lengths = self._lengths
        if len(normalized_path) in lengths and normalized_path in roots:
            return True
        slash = normalized_path.find("/")
        while slash != -1:
            if slash in lengths and normalized_path[:slash] in roots:
                return True
            slash = normalized_path.find("/", slash + 1)
        return False


def get_root_relative_patterns(artifact: str, flat_profile: bool = False) -> List[str]:
    """
    Artifact glob patterns relative to a profile root, without the root.

    ``get_patterns_for_root(root, ...)`` is the escaped root, ``"/"`` and the
    pattern for each of these, in the same order. They are the same for every root, so one
    file list query with them can search many roots at once (#100).

    Args:
        artifact: Artifact key (history, cookies, bookmarks, etc.)
        flat_profile: If True, artifacts are directly under the root; if
            False, patterns include PROFILE_PATTERNS.
    """
    if artifact not in CHROMIUM_ARTIFACTS:
        raise ValueError(f"Unknown artifact: {artifact}. Valid: {list(CHROMIUM_ARTIFACTS.keys())}")

    artifact_paths = CHROMIUM_ARTIFACTS[artifact]
    if artifact in ROOT_SCOPED_ARTIFACTS or flat_profile:
        return list(artifact_paths)
    return [
        f"{profile_pattern}/{artifact_path}"
        for profile_pattern in PROFILE_PATTERNS
        for artifact_path in artifact_paths
    ]


def get_patterns(browser: str, artifact: str) -> List[str]:
    """
    Generate full glob patterns for a browser/artifact combination.

    Standard Chromium browsers (Chrome, Edge, Brave, ...) get the patterns
    below the Default/Profile * subdirectories. A browser with
    ``older_flat_layout`` (Opera, Opera GX, Opera Beta and Opera Developer)
    also gets the patterns directly under the profile root, the older layout
    of Opera. A browser with ``flat_profile`` would get the patterns directly
    under the profile root only.

    Args:
        browser: Browser key (chrome, edge, brave, opera, chromium, etc.)
        artifact: Artifact key (history, cookies, bookmarks, etc.)

    Returns:
        List of glob patterns for the browser/artifact combination

    Example:
        >>> patterns = get_patterns("chrome", "history")
        >>> # Returns:
        >>> # [
        >>> #   "Users/*/AppData/Local/Google/Chrome/User Data/Default/History",
        >>> #   "Users/*/AppData/Local/Google/Chrome/User Data/Profile */History",
        >>> #   "Users/*/AppData/Local/Google/Chrome/User Data/Guest Profile/History",
        >>> #   "Users/*/Library/Application Support/Google/Chrome/Default/History",
        >>> #   ...
        >>> # ]

        >>> patterns = get_patterns("opera", "history")
        >>> # Returns (both layouts, per root):
        >>> # [
        >>> #   "Users/*/AppData/Roaming/Opera Software/Opera Stable/Default/History",
        >>> #   "Users/*/AppData/Roaming/Opera Software/Opera Stable/Profile */History",
        >>> #   "Users/*/AppData/Roaming/Opera Software/Opera Stable/Guest Profile/History",
        >>> #   "Users/*/AppData/Roaming/Opera Software/Opera Stable/System Profile/History",
        >>> #   "Users/*/AppData/Roaming/Opera Software/Opera Stable/History",
        >>> #   ...
        >>> # ]
    """
    if browser not in CHROMIUM_BROWSERS:
        raise ValueError(f"Unknown browser: {browser}. Valid: {list(CHROMIUM_BROWSERS.keys())}")

    if artifact not in CHROMIUM_ARTIFACTS:
        raise ValueError(f"Unknown artifact: {artifact}. Valid: {list(CHROMIUM_ARTIFACTS.keys())}")

    browser_info = CHROMIUM_BROWSERS[browser]
    is_flat = browser_info.get("flat_profile", False)
    # A browser with an older flat layout gets the patterns of both layouts
    # (the four Opera keys, #13, #210)
    layouts = (False, True) if browser_info.get("older_flat_layout") else (is_flat,)

    if artifact == "cache":
        roots = list(browser_info["profile_roots"])
        roots.extend(browser_info.get("cache_roots", []))
        profile_roots = list(dict.fromkeys(roots))  # de-duplicate while preserving order
    else:
        profile_roots = browser_info["profile_roots"]

    patterns = []
    for profile_root in profile_roots:
        for flat in layouts:
            # Flat (Opera-style): artifacts directly under the profile root;
            # otherwise (Chrome/Edge/Brave-style) under Default/Profile */etc.
            for relative in get_root_relative_patterns(artifact, flat_profile=flat):
                patterns.append(f"{profile_root}/{relative}")

    # Root scoped artifacts (Local State) are the same in both layouts
    return list(dict.fromkeys(patterns))


def get_all_patterns(artifact: str) -> List[str]:
    """
    Generate full glob patterns for all Chromium browsers for an artifact.

    Args:
        artifact: Artifact key (history, cookies, bookmarks, etc.)

    Returns:
        List of glob patterns for all Chromium browsers
    """
    patterns = []
    for browser in CHROMIUM_BROWSERS:
        patterns.extend(get_patterns(browser, artifact))
    return patterns


def searched_patterns_label(browser: str) -> str:
    """Who the patterns of a browser key belong to, for ``searched_patterns_line``:
    the name of the browser, or the embedded roots for ``chromium_embedded``."""
    if browser in CHROMIUM_BROWSERS:
        return get_browser_display_name(browser)
    return "Embedded Chromium roots"


def searched_patterns_line(label: str, what: str, patterns: Iterable[str], search: PathSearch) -> str:
    """
    One line for the run log about the patterns searched for one browser:
    how many were searched, how many found something and how many could not
    be searched (#225). The patterns that found something get lines of
    their own where they are used.

    Args:
        label: Who the patterns belong to (the name of the browser)
        what: What the patterns find ("cache folder", "extension manifest")
        patterns: The patterns of the browser
        search: The ``PathSearch`` that holds them
    """
    searched = list(dict.fromkeys(patterns))
    with_result = sum(1 for pattern in searched if search.paths.get(pattern))
    failed = sum(1 for pattern in searched if pattern in search.errors)
    line = f"{label}: {len(searched):d} {what} patterns searched, {with_result:d} with a result"
    if failed:
        line += f", {failed:d} could not be searched"
    return line


def get_browser_display_name(browser: str) -> str:
    """Get human-readable browser name."""
    if browser not in CHROMIUM_BROWSERS:
        return browser.title()
    return CHROMIUM_BROWSERS[browser]["display_name"]


def get_all_browsers() -> List[str]:
    """Get list of all supported Chromium browser keys."""
    return list(CHROMIUM_BROWSERS.keys())


def get_artifact_patterns(browser: str, artifact: str) -> List[str]:
    """
    Alias for get_patterns() for consistency with other modules.

    Args:
        browser: Browser key (chrome, edge, brave, opera, chromium, etc.)
        artifact: Artifact key (history, cookies, bookmarks, autofill, etc.)

    Returns:
        List of glob patterns for the browser/artifact combination
    """
    return get_patterns(browser, artifact)


def is_flat_profile_browser(browser: str) -> bool:
    """
    Check if a browser uses flat profile structure (no Default/ subdir).

    Args:
        browser: Browser key

    Returns:
        True if the browser has ``flat_profile`` (artifacts directly under
        the profile root only; no browser of the table since #210).
        False for a browser with ``older_flat_layout`` (Opera, Opera GX,
        Opera Beta and Opera Developer): its patterns have Default/Profile *
        and the flat layout.
    """
    if browser not in CHROMIUM_BROWSERS:
        return False
    return CHROMIUM_BROWSERS[browser].get("flat_profile", False)
