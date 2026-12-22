"""
Cache directory discovery utilities.

Scans evidence filesystems to find Chromium browser cache directories
(both disk cache and Service Worker CacheStorage).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple, TYPE_CHECKING

from core.evidence_fs import escape_glob
from core.logging import get_logger
from extractors._shared.log_text import log_safe
from .._patterns import (
    CHROMIUM_BROWSERS,
    embedded_root_match_key,
    get_patterns,
    get_patterns_for_root,
    get_browser_display_name,
    normalize_root_path,
    searched_patterns_line,
)
from .._parsers import extract_profile_from_path as _extract_profile_from_path_shared
from .._search_failures import report_failed_patterns, report_search_failure
from ._workers import get_cache_file_type

if TYPE_CHECKING:
    from core.evidence_fs import PathSearch
    from ....callbacks import ExtractorCallbacks

LOGGER = get_logger("extractors.cache_simple.discovery")

# Files collected from each CacheStorage cache directory (glob patterns).
# Includes both simple cache format and legacy blockfile format.
CACHE_STORAGE_FILE_PATTERNS = [
    "[0-9a-f]*_0",  # Simple cache entry files (metadata)
    "[0-9a-f]*_1",  # Simple cache entry files (data)
    "[0-9a-f]*_s",  # Sparse entry files
    "f_*",           # External data files (both formats)
    "index",         # Index file (both formats)
    "the-real-index",  # Simple cache index in index-dir/ (#162)
    "data_*",        # Legacy blockfile data files
]

# The same files as file name patterns for a file list query, which does not
# support character classes: "[0-9a-f]*_0" becomes "*_0" (matches more, never less).
CACHE_STORAGE_FILE_LIST_NAMES = [
    pattern.replace("[0-9a-f]", "") for pattern in CACHE_STORAGE_FILE_PATTERNS
]

# Files that make an embedded root a cache folder of its own (CEF/CefSharp
# flat layout): the cache index, blockfile data (data_0 … data_3) and the
# external files of the blockfile cache (f_ and six hex digits)
FLAT_ROOT_CACHE_MARKER = re.compile(r"^(?:index|data_[0-3]|f_[0-9a-f]{6})$")

# The simple cache index below a cache folder; the walk of a cache folder
# found by a pattern copies it too (Cache_Data/index-dir/the-real-index)
SIMPLE_CACHE_REAL_INDEX = "index-dir/the-real-index"


def discover_cache_directories(
    evidence_fs,
    browsers: List[str],
    callbacks: "ExtractorCallbacks",
    embedded_roots: Optional[List[str]] = None,
    discovery_notes: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """
    Scan evidence for Chromium browser cache directories.

    Uses chromium/_patterns for comprehensive browser coverage including
    beta/dev/canary channels and open-source Chromium. Both the disk cache
    and Service Worker CacheStorage are searched, for every browser and
    below every embedded root (#162).

    The filesystem is searched once for the folder patterns of all browsers
    and roots (``EvidenceFS.search_paths``), not once per pattern (#225).
    The browser of a found folder is the browser of the pattern that found
    it, and the folders are returned in the order of the browsers and of
    their patterns. The run log gets one line per browser and per root, and
    a line for each pattern that found something.

    Args:
        evidence_fs: Evidence filesystem
        browsers: List of browser keys to scan (from CHROMIUM_BROWSERS)
        callbacks: Progress callbacks
        embedded_roots: Embedded Chromium roots on this filesystem; their
            files get the browser ``chromium_embedded``
        discovery_notes: If given, a search that failed adds its note here,
            for ``record_discovery_notes`` (the run becomes partial); without
            it the note goes to the run log as a warning. The disk cache
            patterns of a browser (or root) that failed give one note (#232)

    Returns:
        List of dicts: [
            {
                "path": "/Users/john/Library/Caches/Google/Chrome/Default/Cache/Cache_Data",
                "browser": "chrome",
                "profile": "Default",
                "partition_index": 2,
                "fs_type": "apfs",
                "cache_type": "disk_cache" or "cache_storage",
                "files": [
                    {"path": "...", "filename": "f_000001", "size": 16384},
                    ...
                ]
            },
            ...
        ]
    """
    cache_directories = []

    # (browser key, patterns of the disk cache folders, patterns of the
    # CacheStorage origin folders), in the order they are searched
    known: List[Tuple[str, List[str], List[str]]] = []
    for browser in browsers:
        if browser not in CHROMIUM_BROWSERS:
            callbacks.on_log(f"Unknown browser: {browser}", "warning")
            continue
        known.append((
            browser,
            # Cache patterns from the chromium/_patterns module
            get_patterns(browser, "cache"),
            # Service Worker CacheStorage below the profile roots, both
            # layouts where the browser has both (#162)
            cache_storage_origin_patterns(get_patterns(browser, "cache_storage")),
        ))

    # The same for every embedded root; both layouts (WebView2
    # .../EBWebView/Default/..., CEF .../cache/...; #162)
    roots: List[Tuple[str, List[str], List[str]]] = []
    for root in embedded_roots or []:
        roots.append((
            root,
            [
                pattern
                for flat_profile in (False, True)
                for pattern in get_patterns_for_root(root, "cache", flat_profile=flat_profile)
            ],
            cache_storage_origin_patterns([
                pattern
                for flat_profile in (False, True)
                for pattern in get_patterns_for_root(root, "cache_storage", flat_profile=flat_profile)
            ]),
        ))

    # One search of the filesystem for all of them (#225)
    search = evidence_fs.search_paths([
        pattern
        for _key, cache_patterns, storage_patterns in known + roots
        for pattern in (*cache_patterns, *storage_patterns)
    ])

    for browser, cache_patterns, storage_patterns in known:
        callbacks.on_log(searched_patterns_line(
            get_browser_display_name(browser), "cache folder",
            [*cache_patterns, *storage_patterns], search,
        ))
        failed: Dict[str, Exception] = {}
        for pattern in cache_patterns:
            dirs = scan_cache_pattern(
                evidence_fs, pattern, browser, "disk_cache", callbacks,
                search=search, failures=failed,
            )
            cache_directories.extend(dirs)
        report_failed_patterns(
            get_browser_display_name(browser), "disk cache folder",
            cache_patterns, failed, discovery_notes, callbacks,
        )

        cache_directories.extend(discover_cache_storage_directories(
            evidence_fs,
            browser,
            storage_patterns,
            callbacks,
            failures=discovery_notes,
            search=search,
        ))

    for root, cache_patterns, storage_patterns in roots:
        callbacks.on_log(searched_patterns_line(
            f"Embedded root '{log_safe(root)}'", "cache folder",
            [*cache_patterns, *storage_patterns], search,
        ))
        failed = {}
        for pattern in cache_patterns:
            dirs = scan_cache_pattern(
                evidence_fs, pattern, "chromium_embedded", "disk_cache", callbacks,
                search=search, failures=failed,
            )
            cache_directories.extend(dirs)
        report_failed_patterns(
            f"Embedded root '{root}'", "disk cache folder",
            cache_patterns, failed, discovery_notes, callbacks,
        )

        # CefSharp/CEF flat layouts: the cache data (index,
        # data_0 … data_3, f_*) may reside directly inside the
        # embedded root itself rather than in a Cache/ subdir. Only
        # the cache files of the root are taken, not the rest of the
        # profile below it (#129).
        dirs = scan_flat_cache_root(
            evidence_fs, root, "chromium_embedded", callbacks, failures=discovery_notes
        )
        cache_directories.extend(dirs)

        cache_directories.extend(discover_cache_storage_directories(
            evidence_fs,
            "chromium_embedded",
            storage_patterns,
            callbacks,
            failures=discovery_notes,
            search=search,
        ))

    return cache_directories


def cache_storage_origin_patterns(folder_patterns: List[str]) -> List[str]:
    """
    Patterns of the origin folders of the CacheStorage folders
    (``.../Service Worker/CacheStorage/*``), as
    ``discover_cache_storage_directories`` takes them.

    Args:
        folder_patterns: Patterns of the CacheStorage folders (artifact
            ``cache_storage`` of chromium/_patterns)
    """
    return list(dict.fromkeys(f"{pattern}/*" for pattern in folder_patterns))


def _cache_storage_failure(
    failures: Optional[List[str]],
    callbacks: "ExtractorCallbacks",
    what: str,
    error: object,
    exc_info: Exception,
) -> None:
    """
    Record a CacheStorage search that failed (#162), see
    ``report_search_failure``. ``error`` is the text for the note,
    ``exc_info`` the exception.
    """
    report_search_failure(
        f"Service Worker CacheStorage: {what} could not be searched: {error}",
        exc_info, failures, callbacks,
    )


def scan_cache_pattern(
    evidence_fs,
    pattern: str,
    browser: str,
    cache_type: str,
    callbacks: "ExtractorCallbacks",
    search: Optional["PathSearch"] = None,
    failures: Optional[Dict[str, Exception]] = None,
) -> List[Dict[str, Any]]:
    """
    Scan a single cache pattern and return matching directories with files.

    The pattern (e.g., "Cache/Cache_Data") identifies cache directories.
    We then enumerate files inside those directories to get actual cache entries.

    Args:
        evidence_fs: Evidence filesystem
        pattern: Glob pattern to match cache directory
        browser: Browser name
        cache_type: "disk_cache" or "cache_storage"
        callbacks: Progress callbacks
        search: A search of ``evidence_fs`` that holds the pattern
            (``EvidenceFS.search_paths``); without it the pattern is
            searched here. The run log gets a line only for a pattern that
            found something (#225)
        failures: If given, the error of a pattern that could not be searched
            completely is added here under the pattern, for the one note of
            the caller (#232): the search failed, or the files of a folder it
            found could not be listed. Without it the error goes to the run
            log as a warning

    Returns:
        List of cache directory info dicts with their files
    """
    if failures is None:
        own_failures: Dict[str, Exception] = {}
        cache_directories = scan_cache_pattern(
            evidence_fs, pattern, browser, cache_type, callbacks,
            search=search, failures=own_failures,
        )
        report_failed_patterns(
            get_browser_display_name(browser), "cache folder", [pattern], own_failures, None, callbacks,
        )
        return cache_directories

    # Step 1: Find cache directories matching the pattern
    # The pattern points to directories (e.g., "Cache/Cache_Data"), not files
    if search is None:
        search = evidence_fs.search_paths([pattern])
    error = search.errors.get(pattern)
    if error is not None:
        failures[pattern] = error
        return []
    dir_matches = search.paths[pattern]
    if not dir_matches:
        return []
    callbacks.on_log(f"Pattern '{pattern}': {len(dir_matches)} cache directories found")

    # Step 2: For each cache directory, enumerate the files inside
    all_files: List[str] = []
    for cache_dir_path in dir_matches:
        dir_files: List[str] = []
        try:
            for file_path in evidence_fs.walk_directory(cache_dir_path):
                dir_files.append(file_path)
        except Exception as walk_error:
            # The files below the folder are not all known: the pattern
            # counts as failed. What the walk gave before the error is kept,
            # and the other folders of the pattern are still read (#232)
            LOGGER.debug("walk_directory failed for %s: %s", cache_dir_path, walk_error)
            failures.setdefault(pattern, walk_error)
            if not dir_files:
                # The walk gave nothing: the entries of the folder itself
                try:
                    dir_files = list(evidence_fs.iter_paths(f"{escape_glob(cache_dir_path)}/*"))
                except Exception as list_error:
                    LOGGER.debug("Listing %s failed too: %s", cache_dir_path, list_error)
        all_files.extend(dir_files)

    callbacks.on_log(f"Pattern '{pattern}': {len(all_files)} cache files found")
    return _group_files_by_directory(all_files, browser, cache_type, callbacks)


def scan_flat_cache_root(
    evidence_fs,
    root: str,
    browser: str,
    callbacks: "ExtractorCallbacks",
    failures: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """
    Cache files lying directly in an embedded Chromium root (CEF/CefSharp
    flat layout).

    Unlike ``scan_cache_pattern()``, this does not take every file below the
    folder: the root is the whole profile of the application, with History,
    Cookies, Local Storage and so on (#129). Taken are the files directly in
    the root whose name ``get_cache_file_type()`` knows, and the simple cache
    index ``index-dir/the-real-index``. The root counts as a cache folder only
    if it holds a cache index or blockfile data directly (``index``,
    ``data_0`` … ``data_3``, ``f_`` and six hex digits); otherwise nothing is
    returned, and a line goes to the run log.

    The root is walked by its path, not looked up as a glob pattern. If the
    walk fails, the cache files it gave before the error are kept (#232).

    Args:
        evidence_fs: Evidence filesystem
        root: Embedded root path, as discovered in the file list
        browser: Browser name for the results
        callbacks: Progress callbacks
        failures: If given, the note of a walk that failed is added here;
            see ``report_search_failure`` (#232)

    Returns:
        Cache directory info dicts, as ``scan_cache_pattern()`` gives them
    """
    # The walk takes the path as the file list gives it (case kept); the
    # walked files are compared with the root without case
    walk_path = normalize_root_path(root).strip("/")
    root_key = embedded_root_match_key(root)
    if not walk_path or not root_key:
        return []

    # The root is looked for in each walked path, not only at its start: on
    # directory evidence opened through a symlink, MountedFS gives the files
    # relative to the unresolved folder ("../real/<root>/index")
    anchor = f"/{root_key}/"
    cache_files: List[str] = []
    marker_found = False
    walk_failed = False
    try:
        for file_path in evidence_fs.walk_directory(walk_path):
            key = f"/{embedded_root_match_key(file_path)}"
            position = key.find(anchor)
            if position < 0:
                continue
            relative = key[position + len(anchor):]
            if "/" not in relative:
                name = Path(file_path).name
                if get_cache_file_type(name) == "unknown":
                    continue
                if FLAT_ROOT_CACHE_MARKER.match(name):
                    marker_found = True
                cache_files.append(file_path)
            elif relative == SIMPLE_CACHE_REAL_INDEX:
                cache_files.append(file_path)
    except Exception as e:
        report_search_failure(
            f"Error scanning embedded root '{root}' for cache files: {e}", e, failures, callbacks,
        )
        walk_failed = True

    if not marker_found:
        # After a failed walk it is not known whether the root holds them
        if not walk_failed:
            callbacks.on_log(
                f"Embedded root '{log_safe(root)}': no cache index or block files directly in the root"
            )
        return []

    callbacks.on_log(
        f"Embedded root '{log_safe(root)}': {len(cache_files)} cache files directly in the root"
    )
    return _group_files_by_directory(cache_files, browser, "disk_cache", callbacks)


def _group_files_by_directory(
    file_paths: List[str],
    browser: str,
    cache_type: str,
    callbacks: "ExtractorCallbacks",
) -> List[Dict[str, Any]]:
    """Group cache files by their parent folder, one cache directory info dict each."""
    dirs_map: Dict[str, Dict[str, Any]] = {}
    for file_path in file_paths:
        path_obj = Path(file_path)

        profile = extract_profile_from_path(file_path, browser)

        # Cache directory is parent of file
        cache_dir = str(path_obj.parent)

        if cache_dir not in dirs_map:
            dirs_map[cache_dir] = {
                "path": cache_dir,
                "browser": browser,
                "profile": profile,
                "cache_type": cache_type,
                "files": [],
            }

        dirs_map[cache_dir]["files"].append({
            "path": file_path,
            "filename": path_obj.name,
        })

    # Add discovered directories to results
    cache_directories = []
    for cache_dir_info in dirs_map.values():
        cache_type_label = "CacheStorage" if cache_type == "cache_storage" else "cache"
        callbacks.on_log(
            f"Found {browser} {cache_type_label}: {cache_dir_info['profile']} "
            f"({len(cache_dir_info['files'])} files)"
        )
        cache_directories.append(cache_dir_info)
    return cache_directories


def discover_cache_storage_directories(
    evidence_fs,
    browser: str,
    patterns: List[str],
    callbacks: "ExtractorCallbacks",
    failures: Optional[List[str]] = None,
    search: Optional["PathSearch"] = None,
) -> List[Dict[str, Any]]:
    """
    Two-step CacheStorage discovery: find origin dirs, then scan for cache files.

    CacheStorage structure:
        Service Worker/CacheStorage/{origin_hash}/{cache_id}/
            - index
            - index-dir/the-real-index
            - [0-9a-f]*_0, [0-9a-f]*_1, [0-9a-f]*_s (entry files)
            - f_* (external data files)

    Step 1: Glob CacheStorage/* to find origin directories, over all
    patterns; an origin found by two patterns (the relative and the
    absolute form of a root) is searched once
    Step 2: For each origin, in sorted order, glob for actual cache files;
    the filesystem is searched once for the files of all origins (#225)

    Args:
        evidence_fs: Evidence filesystem
        browser: Browser name
        patterns: CacheStorage patterns (e.g., "Users/*/AppData/.../CacheStorage/*")
        callbacks: Progress callbacks
        failures: If given, the note of a search that failed is added here:
            one per pattern of step 1, one per origin folder of step 2 (its
            other searches go on); see ``_cache_storage_failure``
        search: A search of ``evidence_fs`` that holds ``patterns``
            (``EvidenceFS.search_paths``); without it they are searched here

    Returns:
        List of cache directory info dicts with files
    """
    # Step 1: Find origin directories (CacheStorage/* matches)
    if search is None:
        search = evidence_fs.search_paths(patterns)
    origin_dirs: Set[str] = set()
    for pattern in patterns:
        error = search.errors.get(pattern)
        if error is not None:
            _cache_storage_failure(
                failures, callbacks, f"the pattern '{pattern}'", error, exc_info=error
            )
            continue
        for match in search.paths[pattern]:
            origin_path = _cache_storage_origin(match)
            if origin_path:
                origin_dirs.add(origin_path)

    if not origin_dirs:
        return []

    callbacks.on_log(f"Found {len(origin_dirs):d} CacheStorage origins for {browser}")

    # The searches below every origin, in the order they are read; one
    # search of the filesystem for all of them (#225)
    searches_below: Dict[str, List[str]] = {}
    for origin_dir in sorted(origin_dirs):
        # The origin folder is a path found in the evidence, not a
        # pattern: only what follows it holds wildcards
        origin_pattern = escape_glob(origin_dir)
        searches_below[origin_dir] = [
            search_pattern
            for file_pattern in CACHE_STORAGE_FILE_PATTERNS
            # Fixed depth: {origin}/*/{file_pattern} covers {origin}/{cache_id}/{file}
            # Also check {origin}/*/*/{file_pattern} for index-dir/the-real-index
            for search_pattern in (
                f"{origin_pattern}/*/{file_pattern}",
                f"{origin_pattern}/*/*/{file_pattern}",
            )
        ]
    file_search = evidence_fs.search_paths([
        search_pattern
        for search_patterns in searches_below.values()
        for search_pattern in search_patterns
    ])

    cache_directories: List[Dict[str, Any]] = []
    # Step 2: For each origin, scan for cache directories with actual files
    # CacheStorage structure: {origin}/{cache_id}/{cache_files}
    # Files are at fixed depth - no need for recursive ** patterns. Sorted:
    # the order of the manifest does not depend on the order of a set (#162)
    for origin_dir, search_patterns in searches_below.items():
        # Scan for cache files inside this origin
        dirs_map: Dict[str, Dict[str, Any]] = {}
        # A search that fails does not stop the other searches of the
        # origin; the origin gets one note, and the run is partial (#162)
        origin_errors: List[Exception] = []

        for search_pattern in search_patterns:
            error = file_search.errors.get(search_pattern)
            if error is not None:
                origin_errors.append(error)
                LOGGER.debug(
                    "CacheStorage search %s failed: %s",
                    log_safe(search_pattern), log_safe(error), exc_info=error,
                )
                continue
            for file_path in file_search.paths[search_pattern]:
                path_obj = Path(file_path)
                cache_dir = str(path_obj.parent)

                if cache_dir not in dirs_map:
                    # Extract profile from path
                    profile = extract_profile_from_path(
                        file_path, browser
                    )
                    dirs_map[cache_dir] = {
                        "path": cache_dir,
                        "browser": browser,
                        "profile": profile,
                        "cache_type": "cache_storage",
                        "files": [],
                    }

                # Avoid duplicate files
                existing_paths = {f["path"] for f in dirs_map[cache_dir]["files"]}
                if file_path not in existing_paths:
                    dirs_map[cache_dir]["files"].append({
                        "path": file_path,
                        "filename": path_obj.name,
                    })

        if origin_errors:
            error = origin_errors[0]
            if len(origin_errors) > 1:
                error = f"{error} (and {len(origin_errors) - 1:d} more failed searches)"
            _cache_storage_failure(
                failures, callbacks, f"the origin folder '{origin_dir}'", error,
                exc_info=origin_errors[0],
            )

        # Add discovered directories with files
        for cache_dir_info in dirs_map.values():
            if cache_dir_info["files"]:  # Only add if has files
                callbacks.on_log(
                    f"Found {browser} CacheStorage: {cache_dir_info['profile']} "
                    f"({len(cache_dir_info['files'])} files)"
                )
                cache_directories.append(cache_dir_info)

    return cache_directories


def _cache_storage_origin(match: str) -> Optional[str]:
    """
    The origin folder (``.../CacheStorage/<origin>``) of a path found below
    a CacheStorage folder, in the form the path has; None if there is none.

    The LAST ``CacheStorage`` of the path counts (nested layouts).
    """
    parts = str(match).split("/")
    cs_indices = [i for i, part in enumerate(parts) if part == "CacheStorage"]
    if not cs_indices:
        return None
    cs_idx = cs_indices[-1]
    if len(parts) <= cs_idx + 1 or not parts[cs_idx + 1]:
        return None
    return "/".join(parts[:cs_idx + 2])


def extract_profile_from_path(file_path: str, browser: str) -> str:
    """Extract profile name from cache file path using shared Chromium parser."""
    return _extract_profile_from_path_shared(file_path) or "Default"
