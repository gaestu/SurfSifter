"""
Chromium SQLite database parsers.

Shared parsing logic for Chromium browser databases (History, Cookies, etc.).
All Chromium browsers use identical schemas, so one parser works for all.

History and Search Terms parsing moved to history/_parser.py for modularity.
        Cookie parsing moved to cookies/_parsers.py.
        Bookmark parsing moved to bookmarks/_parser.py.
        This module re-exports for backward compatibility.

Usage:
    from extractors.browser.chromium._parsers import (
        parse_history_visits,
        parse_cookies,
        parse_keyword_search_terms,
    )

    with safe_sqlite_connect(history_path) as conn:
        visits = list(parse_history_visits(conn))
"""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Iterator, Optional, Dict, Any, List, Tuple, Union
from urllib.parse import urlparse

from ..._shared.sqlite_helpers import safe_execute, table_exists
from ..._shared.timestamps import webkit_to_datetime, webkit_to_iso
from ..._shared.unread_parts import (
    PartNotRead,
    UnreadParts,
    column_list,
    read_rows,
    require_tables,
    table_columns,
)
from ._patterns import EmbeddedRootPaths


def domain_and_scheme(url: str) -> Tuple[Optional[str], Optional[str]]:
    """Domain and scheme of a URL; (None, None) for one that is malformed
    ("http://[x"): the URL is stored all the same."""
    try:
        parsed = urlparse(url)
    except ValueError:
        return None, None
    return parsed.netloc or None, parsed.scheme or None


# ===========================================================================
# Path Utilities (Chromium-wide)
# ===========================================================================

_PROFILE_MARKERS = {"default", "guest profile", "system profile"}

# Profile and cache roots of Opera Beta and Developer (#13) and of Opera and
# Opera GX (#210): the root folder and the folders its parent may have, in
# lower case
_OPERA_CHANNEL_ROOTS = {
    "opera stable": {"opera software"},
    "opera gx stable": {"opera software"},
    "opera": {".config", ".cache"},
    "opera-gx": {".config", ".cache"},
    "com.operasoftware.opera": {"application support", "caches"},
    "com.operasoftware.operagx": {"application support", "caches"},
    "opera next": {"opera software"},
    "opera developer": {"opera software"},
    "opera-beta": {".config"},
    "opera-developer": {".config"},
    "com.operasoftware.operanext": {"application support", "caches"},
    "com.operasoftware.operadeveloper": {"application support", "caches"},
}


def _opera_channel_profile(parts: List[str], lower_parts: List[str]) -> Optional[str]:
    """Profile of a file below a root of Opera, Opera GX, Opera Beta or
    Opera Developer, else None.

    A file in Default, Profile *, Guest Profile or System Profile below the
    root gets that folder; a file of the flat layout (directly below the
    root, the older layout of Opera) gets the name of the root folder, so
    that it is told apart from the profile in Default/ beside it.
    """
    for idx in range(1, len(parts) - 1):
        parents = _OPERA_CHANNEL_ROOTS.get(lower_parts[idx])
        if parents is None or lower_parts[idx - 1] not in parents:
            continue
        below = lower_parts[idx + 1]
        if below in _PROFILE_MARKERS or below.startswith("profile "):
            return parts[idx + 1]
        return parts[idx]
    return None



def detect_browser_from_path(
    path,
    embedded_roots: Optional[Union[Iterable[str], EmbeddedRootPaths]] = None,
) -> Optional[str]:
    """
    Detect which Chromium browser a file belongs to based on path.

    Args:
        path: Full path to a file (str or Path)
        embedded_roots: Embedded root paths of the file's partition. Pass an
            ``EmbeddedRootPaths`` built once per discovery: a list is
            normalised again in every call (#130).

    Returns:
        Browser key (chrome family variants, edge family variants, brave
        family variants, chromium, opera/opera_gx/opera_beta/opera_developer,
        vivaldi/vivaldi_snapshot, yandex, naver_whale, comodo_dragon, comet)
        or None if not recognized.
        Returns "chromium_embedded" when embedded_roots are provided and path
        falls under one of those roots.
    """
    path_lower = str(path).lower().replace("\\", "/")
    while "//" in path_lower:
        path_lower = path_lower.replace("//", "/")

    # The browsers of #13 first, each checked with substrings of the folders
    # of its roots, which match anywhere in a path (as the older checks below
    # do): a looser check below ("/chromium/", "google-chrome",
    # "/.config/opera", ...) must not take a file of theirs because a folder
    # above the root (a user folder, for example) has such a name.
    if (
        "/opera software/opera developer/" in path_lower
        or "/com.operasoftware.operadeveloper/" in path_lower
        or "/.config/opera-developer/" in path_lower
    ):
        return "opera_developer"
    if (
        "/opera software/opera next/" in path_lower
        or "/com.operasoftware.operanext/" in path_lower
        or "/.config/opera-beta/" in path_lower
    ):
        return "opera_beta"
    if (
        "/application support/vivaldi snapshot/" in path_lower
        or "/library/caches/vivaldi snapshot/" in path_lower
        or "/.config/vivaldi-snapshot/" in path_lower
        or "/.cache/vivaldi-snapshot/" in path_lower
    ):
        return "vivaldi_snapshot"
    # "/vivaldi/user data/" also takes a "User Data" folder in a folder named
    # Vivaldi elsewhere; that one is not in the patterns, is found as an
    # embedded root, and is named Vivaldi only by the extractors that
    # recognise the browser by path
    if (
        "/vivaldi/user data/" in path_lower
        or "/application support/vivaldi/" in path_lower
        or "/library/caches/vivaldi/" in path_lower
        or "/.config/vivaldi/" in path_lower
        or "/.cache/vivaldi/" in path_lower
    ):
        return "vivaldi"
    if (
        "/yandex/yandexbrowser/" in path_lower
        or "/.config/yandex-browser/" in path_lower
        or "/.cache/yandex-browser/" in path_lower
    ):
        return "yandex"
    if "/naver/naver whale/" in path_lower:
        return "naver_whale"
    if "/comodo/dragon/" in path_lower:
        return "comodo_dragon"
    if (
        "/appdata/local/comet/" in path_lower
        or "/perplexity/comet/" in path_lower
        or "/application support/comet/" in path_lower
        or "/library/caches/comet/" in path_lower
    ):
        return "comet"

    # Chrome channels
    if "/google/chrome sxs/" in path_lower or "/google/chrome canary/" in path_lower or "google-chrome-canary" in path_lower:
        return "chrome_canary"
    if "/google/chrome beta/" in path_lower or "google-chrome-beta" in path_lower:
        return "chrome_beta"
    if "/google/chrome dev/" in path_lower or "google-chrome-unstable" in path_lower:
        return "chrome_dev"
    if "/google/chrome/" in path_lower or "google-chrome" in path_lower:
        return "chrome"

    # Edge channels
    if "/microsoft/edge sxs/" in path_lower or "/microsoft/edge canary/" in path_lower or "microsoft-edge-canary" in path_lower:
        return "edge_canary"
    if "/microsoft/edge beta/" in path_lower or "microsoft-edge-beta" in path_lower:
        return "edge_beta"
    if "/microsoft/edge dev/" in path_lower or "microsoft-edge-dev" in path_lower:
        return "edge_dev"
    if "/microsoft/edge/" in path_lower or "microsoft-edge" in path_lower:
        return "edge"

    # Brave channels
    if "/bravesoftware/brave-browser-nightly/" in path_lower or "brave-browser-nightly" in path_lower:
        return "brave_nightly"
    if "/bravesoftware/brave-browser-beta/" in path_lower or "brave-browser-beta" in path_lower:
        return "brave_beta"
    if "/bravesoftware/brave-browser/" in path_lower or "/brave-browser" in path_lower:
        return "brave"

    # The roots of Opera GX and Opera first (#210), with the whole folder
    # name: "/.config/opera" is the start of "/.config/opera-gx", and the
    # looser checks below take "opera gx" in a user folder name. Each of
    # these texts also matches a looser check below, so a path that is not
    # Opera or Opera GX there is not taken here either.
    if (
        "/opera software/opera gx stable/" in path_lower
        or "/com.operasoftware.operagx/" in path_lower
        or "/.config/opera-gx/" in path_lower
    ):
        return "opera_gx"
    if (
        "/opera software/opera stable/" in path_lower
        or "/com.operasoftware.opera/" in path_lower
        or "/.config/opera/" in path_lower
    ):
        return "opera"
    if "opera gx" in path_lower or "operagx" in path_lower or "com.operasoftware.operagx" in path_lower:
        return "opera_gx"
    if "/opera software/" in path_lower or "/.config/opera" in path_lower or "com.operasoftware.opera" in path_lower:
        return "opera"
    if "/chromium/" in path_lower or "appdata/local/chromium/user data" in path_lower or "/.config/chromium/" in path_lower:
        return "chromium"

    if embedded_roots:
        if not isinstance(embedded_roots, EmbeddedRootPaths):
            embedded_roots = EmbeddedRootPaths(embedded_roots)
        if embedded_roots.contains_path(path_lower.strip("/")):
            return "chromium_embedded"

    return None


# The folders of Edge on macOS, lower case
_EDGE_MACOS_FOLDERS = {
    "microsoft edge": "edge",
    "microsoft edge beta": "edge_beta",
    "microsoft edge dev": "edge_dev",
    "microsoft edge canary": "edge_canary",
}
# Profile and cache roots that detect_browser_from_path does not know, lower
# case. The extractors that store its result name the files below them
# otherwise, so it is not changed for the cache only.
_CACHE_FOLDERS_NOT_DETECTED = tuple(
    (f"/{parent}/{folder}/", browser)
    for parent, folders in (
        ("application support", _EDGE_MACOS_FOLDERS),
        ("library/caches", _EDGE_MACOS_FOLDERS),
        (".cache", {"opera": "opera", "opera-gx": "opera_gx"}),
        # Opera as Flatpak: no root of the table, found as an embedded root
        ("com.opera.opera/config", {"opera": "opera"}),
        ("com.opera.opera/cache", {"opera": "opera"}),
    )
    for folder, browser in folders.items()
)
# What says nothing about the browser: the image name in front of a forensic
# path (a blockfile row has it as "E01:/", with one "/"), and the folder of a
# user (not a dot folder: a home folder that was copied without the user)
_IMAGE_PREFIX = re.compile(r"/e01://?[^/]*/[^/]*/")
_USER_FOLDER = re.compile(r"(?<=/)(users|home|documents and settings)/[^/.][^/]*/")


def detect_cache_browser_from_path(path) -> Optional[str]:
    """
    Detect the Chromium browser of a cache file or folder by its path (#247).

    As ``detect_browser_from_path``, but every root of ``CHROMIUM_BROWSERS``
    gives its browser, also Edge on macOS and the cache folder of Opera and
    Opera GX on Linux. Chromium Cache takes the browser from the pattern that
    found the folder; this is for a row that has the path only. The name of the
    user and of the image do not count.

    Args:
        path: Path of the file, or of its folder with a ``/`` at the end; with
            or without a leading ``/``, or a forensic path (``E01://…``)

    Returns:
        Browser key, or None if the path names no browser
    """
    path_lower = f"/{path}".lower().replace("\\", "/")
    path_lower = _USER_FOLDER.sub(r"\1/user/", _IMAGE_PREFIX.sub("/", path_lower, count=1))
    for folder, browser in _CACHE_FOLDERS_NOT_DETECTED:
        if folder in path_lower:
            return browser
    return detect_browser_from_path(path_lower)


def extract_profile_from_path(path: str) -> Optional[str]:
    """
    Extract Chromium profile name from a file path.

    Args:
        path: Full path to a file in a Chromium profile (str or Path)

    Returns:
        Profile name (e.g., "Default", "Profile 1"), or None if not detected

    Examples:
        >>> extract_profile_from_path("Users/john/AppData/Local/Google/Chrome/User Data/Profile 1/History")
        "Profile 1"
        >>> extract_profile_from_path("home/user/.config/google-chrome/Default/History")
        "Default"
    """
    path_str = str(path).replace("\\", "/")
    while "//" in path_str:
        path_str = path_str.replace("//", "/")

    parts = path_str.split("/")
    lower_parts = [part.lower() for part in parts]
    artifact_markers = {
        "history",
        "cookies",
        "bookmarks",
        "preferences",
        "web data",
        "login data",
        "transportsecurity",
        "sync data",
        "media history",
        "extensions",
        "cache",
        "network",
        "local storage",
        "session storage",
        "indexeddb",
        "favicons",
        "top sites",
    }

    # The Opera keys first (#13, #210): no folder above their root (a user
    # folder named like a profile marker or a Linux root) may decide
    opera_channel_profile = _opera_channel_profile(parts, lower_parts)
    if opera_channel_profile is not None:
        return opera_channel_profile

    # Look for browser-specific markers and extract profile
    try:
        # Windows/macOS: "User Data/Default/History" or "User Data/Profile 1/History"
        if "User Data" in parts:
            idx = parts.index("User Data")
            if idx + 1 < len(parts):
                candidate = parts[idx + 1]
                if candidate.lower() in artifact_markers:
                    return "Default"
                return candidate

    except (ValueError, IndexError):
        pass

    for idx, part in enumerate(parts):
        lower_part = lower_parts[idx]
        if lower_part in _PROFILE_MARKERS or lower_part.startswith("profile "):
            return part

    linux_profile_roots = {
        "google-chrome",
        "google-chrome-beta",
        "google-chrome-unstable",
        "google-chrome-canary",
        "microsoft-edge",
        "microsoft-edge-beta",
        "microsoft-edge-dev",
        "microsoft-edge-canary",
        "chromium",
        "brave-browser",
        "brave-browser-beta",
        "brave-browser-nightly",
        "opera",
        "opera-gx",
    }
    for idx, lower_part in enumerate(lower_parts):
        if lower_part not in linux_profile_roots:
            continue
        if idx + 1 >= len(parts):
            continue
        candidate = parts[idx + 1]
        if candidate.lower() in artifact_markers:
            return "Default"
        return candidate

    for opera_dir in ("Opera Stable", "Opera GX Stable"):
        if opera_dir in parts:
            return opera_dir

    for opera_bundle in ("com.operasoftware.Opera", "com.operasoftware.OperaGX"):
        if opera_bundle in parts:
            return "Default"

    if any(marker in lower_parts for marker in artifact_markers):
        return "Default"

    return None


# ===========================================================================
# History Parsing (delegated to history/_parser.py)
# ===========================================================================
# History parsing moved to history/_parser.py for modularity.
# These re-exports maintain backward compatibility.

from .history._parser import (
    HistoryVisit,
    SearchTerm,
    parse_history_visits,
    parse_history_urls,
    get_history_stats,
    parse_keyword_search_terms,
    get_search_terms_stats,
)


# ===========================================================================
# Cookie Parsing (delegated to cookies/_parsers.py)
# ===========================================================================
# Cookie parsing moved to cookies/_parsers.py for modularity.
# These re-exports maintain backward compatibility.

from .cookies._parsers import (
    ChromiumCookie,
    parse_cookies,
    get_cookie_stats,
)

# Re-export SameSite mapping for backward compatibility
from .cookies._schemas import SAMESITE_VALUES as SAMESITE_MAP


# ===========================================================================
# Bookmark Parsing (JSON format)
# ===========================================================================
# NOTE: Bookmark parsing has been moved to bookmarks/_parser.py for modularity.
# These re-exports maintain backward compatibility.

from .bookmarks._parser import (
    ChromiumBookmark,
    parse_bookmarks_json,
    get_bookmark_stats as get_bookmark_stats_json,
)

# Alias for backward compatibility
__all_bookmark_exports__ = ["ChromiumBookmark", "parse_bookmarks_json", "get_bookmark_stats_json"]


# ===========================================================================
# Download Parsing
# ===========================================================================

@dataclass
class ChromiumDownload:
    """A single Chromium download record."""
    id: int
    target_path: str
    start_time: Optional[datetime]
    start_time_iso: Optional[str]
    end_time: Optional[datetime]
    end_time_iso: Optional[str]
    received_bytes: int
    total_bytes: int
    state: str
    danger_type: str
    opened: bool
    last_access_time: Optional[datetime]
    last_access_time_iso: Optional[str]
    referrer: Optional[str]
    tab_url: Optional[str]
    tab_referrer_url: Optional[str]
    mime_type: Optional[str]
    original_mime_type: Optional[str]
    url_chain: List[str]
    # False when a URL of the chain could not be read: the last one in
    # url_chain is then not known to be the address the file came from
    url_chain_complete: bool = True


# Chromium download state mapping
DOWNLOAD_STATE_MAP = {
    0: "in_progress",
    1: "complete",
    2: "cancelled",
    3: "interrupted",
    4: "interrupted_network",
}

# Chromium danger type mapping
DANGER_TYPE_MAP = {
    0: "not_dangerous",
    1: "dangerous_file",
    2: "dangerous_url",
    3: "dangerous_content",
    4: "maybe_dangerous_content",
    5: "uncommon_content",
    6: "user_validated",
    7: "dangerous_host",
    8: "potentially_unwanted",
    9: "allowlisted_by_policy",
}


# Columns of ``downloads`` that not every version of Chromium has; one that is
# not in the file is read as NULL
_OPTIONAL_DOWNLOAD_COLUMNS = (
    "last_access_time",
    "referrer",
    "tab_url",
    "tab_referrer_url",
    "mime_type",
    "original_mime_type",
)


def parse_downloads(
    conn: sqlite3.Connection,
    *,
    unread: Optional[UnreadParts] = None,
) -> Iterator[ChromiumDownload]:
    """
    Parse Chromium History database downloads.

    Args:
        conn: SQLite connection to History database
        unread: Takes the rows and the URL chains that could not be read
            (#233). Without it they raise ``PartNotRead``.

    Yields:
        ChromiumDownload records ordered by start_time DESC (in the order of
        the file when a part of the table is damaged)

    Raises:
        PartNotRead: The file has no table ``downloads``, the check for it
            or the query on it failed, or reading stopped after some rows.
            A table with no row yields nothing and raises nothing.

    Note:
        Downloads are stored in the History database, not a separate file.
        URL chain provides redirect history for forensic analysis. A download
        whose chain cannot be read is yielded with the URLs read before the
        error and ``url_chain_complete`` False.
    """
    require_tables(conn, "downloads")
    optional = column_list(table_columns(conn, "downloads"), _OPTIONAL_DOWNLOAD_COLUMNS)
    query = f"""
        SELECT
            id,
            target_path,
            start_time,
            end_time,
            received_bytes,
            total_bytes,
            state,
            danger_type,
            opened,
            {optional}
        FROM downloads
    """

    has_url_chains: Optional[bool] = None
    for download in read_rows(
        conn, query, "downloads", _download_from_row,
        order_by="start_time DESC",
        side_texts=("target_path", "referrer", "tab_url", "tab_referrer_url", "mime_type", "original_mime_type"),
        unread=unread, part="downloads",
    ):
        if has_url_chains is None:
            # Every file with these columns has the URL chains in a table of
            # their own
            try:
                require_tables(conn, "downloads_url_chains")
                has_url_chains = True
            except PartNotRead as error:
                if unread is None:
                    raise
                unread.add("URL chains", error)
                has_url_chains = False
        download.url_chain_complete = has_url_chains and _read_url_chain(conn, download, unread)
        yield download


def _read_url_chain(
    conn: sqlite3.Connection, download: ChromiumDownload, unread: Optional[UnreadParts]
) -> bool:
    """Put the URLs of the download into its ``url_chain``; False when one
    of them could not be read (then counted in ``unread``)."""
    urls = unread.rows("URL chains", "URL(s)") if unread is not None else None
    not_read_before = urls.count if urls is not None else 0
    try:
        download.url_chain.extend(read_rows(
            conn,
            "SELECT url FROM downloads_url_chains WHERE id = ? ORDER BY chain_index",
            "downloads_url_chains",
            _chain_url,
            (download.id,),
            texts=("url",), unread=unread, part="URL chains", unit="URL(s)",
        ))
    except PartNotRead as error:
        if unread is None:
            raise
        unread.rows("URL chains", "chain(s)").add(error)
        return False
    return urls is None or urls.count == not_read_before


def _chain_url(row: Dict[str, Any]) -> str:
    if row["url"] is None:
        raise TypeError("url is NULL")
    return row["url"]


def _download_from_row(row: Dict[str, Any]) -> ChromiumDownload:
    """The download of a row of the downloads query, without its URL chain."""
    end_time = row["end_time"] or None
    last_access_time = row["last_access_time"] or None
    return ChromiumDownload(
        id=row["id"],
        target_path=row["target_path"] or "",
        start_time=webkit_to_datetime(row["start_time"]),
        start_time_iso=webkit_to_iso(row["start_time"]),
        end_time=webkit_to_datetime(end_time) if end_time else None,
        end_time_iso=webkit_to_iso(end_time) if end_time else None,
        received_bytes=row["received_bytes"] or 0,
        total_bytes=row["total_bytes"] or 0,
        state=DOWNLOAD_STATE_MAP.get(row["state"], f"unknown_{row['state']}"),
        danger_type=DANGER_TYPE_MAP.get(row["danger_type"], f"unknown_{row['danger_type']}"),
        opened=bool(row["opened"]),
        last_access_time=webkit_to_datetime(last_access_time) if last_access_time else None,
        last_access_time_iso=webkit_to_iso(last_access_time) if last_access_time else None,
        referrer=row["referrer"],
        tab_url=row["tab_url"],
        tab_referrer_url=row["tab_referrer_url"],
        mime_type=row["mime_type"],
        original_mime_type=row["original_mime_type"],
        url_chain=[],
    )


def get_download_stats(conn: sqlite3.Connection) -> Dict[str, int]:
    """Get quick statistics from downloads table."""
    stats = {"download_count": 0, "complete_count": 0, "dangerous_count": 0}

    if not table_exists(conn, "downloads"):
        return stats

    rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM downloads")
    stats["download_count"] = rows[0]["cnt"] if rows else 0

    rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM downloads WHERE state = 1")
    stats["complete_count"] = rows[0]["cnt"] if rows else 0

    rows = safe_execute(conn, "SELECT COUNT(*) as cnt FROM downloads WHERE danger_type > 0")
    stats["dangerous_count"] = rows[0]["cnt"] if rows else 0

    return stats
