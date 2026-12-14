"""
Embedded Chromium root discovery and artifact lookup helpers.

This module discovers Chromium-like roots from file_list signals and provides
helpers to run artifact discovery with embedded-root scoped patterns.
"""

from __future__ import annotations

import fnmatch
import hashlib
import re
import string
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from core.database.helpers.sql_utils import escape_like
from core.logging import get_logger

from ..._shared.file_list_discovery import (
    FileListDiscoveryResult,
    FileListMatch,
    discover_from_file_list,
    glob_to_sql_like,
)
from ._patterns import (
    CHROMIUM_BROWSERS,
    EmbeddedRootPaths,
    get_root_relative_patterns,
    normalize_root_path,
)

if TYPE_CHECKING:
    from ...callbacks import ExtractorCallbacks

LOGGER = get_logger("extractors.browser.chromium.embedded_discovery")

# SQLite rejects a LIKE pattern longer than 50,000 bytes (its default
# SQLITE_MAX_LIKE_PATTERN_LENGTH). The root path comes from the evidence,
# for example from an imported file list. A root whose patterns would be
# longer was left out instead of failing the whole discovery (#109). Since
# #100 the root path is no longer part of a query, but such a root is still
# left out, so that the files found stay the same.
MAX_EMBEDDED_PATTERN_BYTES = 40_000

# Above this number of embedded roots, a warning goes to the evidence log
# (#100). The roots are found from two files per folder, so their number is
# controlled by the evidence.
EMBEDDED_ROOT_WARNING_LIMIT = 200

# SQLite LIKE ignores case only for ASCII letters (#100)
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


_SIGNAL_PATH_PATTERNS = [
    "%/Network/Cookies",
    "%/Cookies",
    "%/History",
    "%/Web Data",
    "%/Preferences",
    "%/Visited Links",
    "%/Cache/Cache_Data/index",
    "%/Cache/index",
    "%/Local Storage/leveldb/%",
    "%/Local Storage/%.localstorage",
    "%/Session Storage/%",
]

_PROFILE_MARKERS = {"default", "guest profile", "system profile"}
_ARTIFACT_SUFFIXES = {
    "cookies": ["/network/cookies", "/cookies"],
    "history": ["/history"],
    "web_data": ["/web data"],
    "preferences": ["/preferences"],
    "visited_links": ["/visited links"],
    "cache": ["/cache/cache_data/index", "/cache/index"],
}

# Artifacts where patterns point to directories containing files
# (e.g., LevelDB databases, extension folders) rather than single files
_DIRECTORY_ARTIFACTS = frozenset({
    "local_storage",
    "session_storage",
    "indexeddb",
    "cache",
    "cache_storage",  # CacheStorage/<origin>/<cache>/ holds the cache files
    "extensions",  # Extensions/ directory contains extension subdirectories
    "sync_data",   # Sync Data/ directory contains LevelDB subdirectory
})


@dataclass(frozen=True)
class EmbeddedRoot:
    """Embedded Chromium root candidate accepted by multi-signal detection."""

    root_path: str
    partition_index: Optional[int]
    signals: List[str]
    signal_count: int


def _normalize_path(path: str) -> str:
    normalized = str(path).replace("\\", "/")
    while "//" in normalized:
        normalized = normalized.replace("//", "/")
    return normalized.rstrip("/")


def _match_known_browser_root(path: str) -> bool:
    normalized = _normalize_path(path).lstrip("/").lower()

    known_roots: List[str] = []
    for info in CHROMIUM_BROWSERS.values():
        known_roots.extend(info.get("profile_roots", []))
        known_roots.extend(info.get("cache_roots", []))

    for pattern in known_roots:
        normalized_pattern = _normalize_path(pattern).lstrip("/").lower()
        if (
            fnmatch.fnmatch(normalized, normalized_pattern)
            or fnmatch.fnmatch(normalized, f"{normalized_pattern}/*")
        ):
            return True
    return False


def _detect_signal(file_path: str, file_name: str) -> Optional[str]:
    lower_path = _normalize_path(file_path).lower()
    lower_name = (file_name or "").lower()

    if any(lower_path.endswith(suffix) for suffix in _ARTIFACT_SUFFIXES["cookies"]):
        return "cookies"
    if any(lower_path.endswith(suffix) for suffix in _ARTIFACT_SUFFIXES["history"]):
        return "history"
    if any(lower_path.endswith(suffix) for suffix in _ARTIFACT_SUFFIXES["web_data"]):
        return "web_data"
    if any(lower_path.endswith(suffix) for suffix in _ARTIFACT_SUFFIXES["preferences"]):
        return "preferences"
    if any(lower_path.endswith(suffix) for suffix in _ARTIFACT_SUFFIXES["visited_links"]):
        return "visited_links"
    if any(lower_path.endswith(suffix) for suffix in _ARTIFACT_SUFFIXES["cache"]):
        return "cache"
    if "/local storage/leveldb/" in lower_path:
        return "local_storage"
    # Old CefSharp/CEF format: Local Storage/*.localstorage (SQLite, pre-LevelDB)
    if "/local storage/" in lower_path and lower_path.endswith(".localstorage"):
        return "local_storage"
    if "/session storage/" in lower_path:
        return "session_storage"

    if lower_name == "cookies":
        return "cookies"
    if lower_name == "history":
        return "history"
    if lower_name == "web data":
        return "web_data"
    if lower_name == "preferences":
        return "preferences"
    if lower_name == "visited links":
        return "visited_links"
    if lower_name == "index" and ("/cache/" in lower_path or "/leveldb/" in lower_path):
        return "cache"

    return None


def _extract_profile_root(file_path: str, signal: str) -> Optional[str]:
    normalized = _normalize_path(file_path)
    lower_path = normalized.lower()

    # Cache signals: extract the directory containing the index file rather
    # than stripping the full "/cache/index" suffix.  In CefSharp/CEF flat
    # layouts the blockfile data (data_0 … data_3, index, f_*) lives
    # directly inside the profile root which may itself be called "cache".
    # Stripping only "/index" ensures the derived root matches the same
    # directory where Cookies / Visited Links reside.
    if signal == "cache":
        if lower_path.endswith("/index"):
            return normalized[: -len("/index")].rstrip("/")
        return None

    if signal in _ARTIFACT_SUFFIXES:
        for suffix in _ARTIFACT_SUFFIXES[signal]:
            if lower_path.endswith(suffix):
                return normalized[: -len(suffix)].rstrip("/")

    if signal == "local_storage":
        marker = "/local storage/leveldb/"
        idx = lower_path.find(marker)
        if idx >= 0:
            return normalized[:idx].rstrip("/")
        # Old CefSharp/CEF format: Local Storage/*.localstorage
        marker_old = "/local storage/"
        idx = lower_path.find(marker_old)
        if idx >= 0:
            return normalized[:idx].rstrip("/")

    if signal == "session_storage":
        marker = "/session storage/"
        idx = lower_path.find(marker)
        if idx >= 0:
            return normalized[:idx].rstrip("/")

    return None


def _derive_embedded_root(profile_root: str) -> str:
    parts = _normalize_path(profile_root).split("/")
    if not parts:
        return _normalize_path(profile_root)

    last_part = parts[-1]
    last_lower = last_part.lower()
    if last_lower in _PROFILE_MARKERS or last_lower.startswith("profile "):
        return "/".join(parts[:-1]).rstrip("/")
    return "/".join(parts).rstrip("/")


def _dedupe_patterns(patterns: Iterable[str]) -> List[str]:
    seen: Set[str] = set()
    ordered: List[str] = []
    for pattern in patterns:
        if pattern not in seen:
            seen.add(pattern)
            ordered.append(pattern)
    return ordered


def skipped_root_note(root: EmbeddedRoot) -> str:
    """
    Note for an embedded root that is left out of a file list search because
    its path is too long for a query (``MAX_EMBEDDED_PATTERN_BYTES``).

    Files below the root may exist; ``record_discovery_notes`` puts the note
    into the run log and the manifest and makes the run ``partial`` (#109).
    """
    # The SHA-256 of the whole path tells apart two roots whose paths start
    # alike and have the same length: each gets its own note
    path_hash = hashlib.sha256(root.root_path.encode("utf-8", "surrogatepass")).hexdigest()
    return (
        f"Embedded Chromium root on partition {root.partition_index} not searched "
        f"through the file list: its path is too long for a query "
        f"({len(root.root_path)} characters, starts with {root.root_path[:80]!r}, "
        f"SHA-256 of the path {path_hash[:16]})"
    )


def is_pattern_too_long(pattern: str) -> bool:
    """Return True if a LIKE pattern is too long to be queried (see MAX_EMBEDDED_PATTERN_BYTES)."""
    return len(pattern.encode("utf-8")) > MAX_EMBEDDED_PATTERN_BYTES


def discover_embedded_roots(
    evidence_conn,
    evidence_id: int,
    *,
    callbacks: Optional["ExtractorCallbacks"] = None,
) -> List[EmbeddedRoot]:
    """
    Discover embedded Chromium roots from file_list using multi-signal matching.

    Acceptance heuristic:
    - Group candidates by (partition_index, derived root path)
    - Require at least two distinct signal types for acceptance
    - Exclude candidates that already match known Chromium browser roots

    The number of roots found goes to the processing log and, with
    ``callbacks``, to the evidence log when at least one root is found:
    ``Found N embedded Chromium root(s) in the file list``, or above
    ``EMBEDDED_ROOT_WARNING_LIMIT`` roots a warning in its place (#100). An
    extractor calls this once per run and passes the roots on, so the count
    is logged once.

    Raises:
        FileListQueryError: If the file_list query fails. An empty list means
            that no embedded root was found.
    """
    result = discover_from_file_list(
        evidence_conn,
        evidence_id,
        path_patterns=_SIGNAL_PATH_PATTERNS,
        exclude_deleted=True,
    )

    signals_by_root: Dict[Tuple[Optional[int], str], Set[str]] = {}

    for match in result.get_all_matches():
        signal = _detect_signal(match.file_path, match.file_name)
        if signal is None:
            continue

        profile_root = _extract_profile_root(match.file_path, signal)
        if not profile_root:
            continue

        root_path = _derive_embedded_root(profile_root)
        if not root_path or _match_known_browser_root(root_path):
            continue

        key = (match.partition_index, root_path)
        signals_by_root.setdefault(key, set()).add(signal)

    embedded_roots: List[EmbeddedRoot] = []
    for (partition_index, root_path), signals in signals_by_root.items():
        if len(signals) < 2:
            continue
        signal_list = sorted(signals)
        embedded_roots.append(
            EmbeddedRoot(
                root_path=root_path,
                partition_index=partition_index,
                signals=signal_list,
                signal_count=len(signal_list),
            )
        )

    embedded_roots.sort(key=lambda item: (item.partition_index is None, item.partition_index, item.root_path))
    _log_root_count(len(embedded_roots), callbacks)
    return embedded_roots


def _log_root_count(count: int, callbacks: Optional["ExtractorCallbacks"]) -> None:
    """Log the number of embedded roots found; warn above the limit (#100)."""
    LOGGER.info("%d embedded Chromium root(s) found in the file list", count)
    if count > EMBEDDED_ROOT_WARNING_LIMIT:
        message = (
            f"{count:,} embedded Chromium roots found in the file list "
            f"(more than {EMBEDDED_ROOT_WARNING_LIMIT}): every Chromium extractor "
            f"searches each of them, which can make the extraction slow"
        )
        LOGGER.warning(message)
        if callbacks is not None:
            callbacks.on_log(message, "warning")
    elif count and callbacks is not None:
        callbacks.on_log(f"Found {count} embedded Chromium root(s) in the file list", "info")


def get_embedded_root_paths(
    embedded_roots: List[EmbeddedRoot],
    partition_index: Optional[int] = None,
) -> List[str]:
    """Return discovered embedded root paths, optionally filtered by partition."""
    roots = []
    for root in embedded_roots:
        if partition_index is not None and root.partition_index != partition_index:
            continue
        roots.append(root.root_path)
    return roots


class EmbeddedRootPathIndex:
    """
    Root paths of the embedded roots by partition, for
    ``detect_browser_from_path`` (#130).

    Build it once per discovery. ``for_partition(p)`` holds the roots that
    ``get_embedded_root_paths(roots, p)`` gives: every root for ``None``,
    otherwise the roots with that partition number. Each partition's paths
    are normalised once here, not once per file.
    """

    __slots__ = ("_all", "_by_partition", "_empty")

    def __init__(self, embedded_roots: Optional[Iterable[EmbeddedRoot]]):
        all_paths: List[str] = []
        paths_by_partition: Dict[int, List[str]] = {}
        for root in embedded_roots or ():
            all_paths.append(root.root_path)
            if root.partition_index is not None:
                paths_by_partition.setdefault(root.partition_index, []).append(root.root_path)
        self._all = EmbeddedRootPaths(all_paths)
        self._by_partition = {
            partition_index: EmbeddedRootPaths(paths)
            for partition_index, paths in paths_by_partition.items()
        }
        self._empty = EmbeddedRootPaths()

    def for_partition(self, partition_index: Optional[int]) -> EmbeddedRootPaths:
        """Root paths for the files of a partition (all roots for None)."""
        if partition_index is None:
            return self._all
        return self._by_partition.get(partition_index, self._empty)


def _merge_discovery_results(
    base: FileListDiscoveryResult,
    extra: FileListDiscoveryResult,
) -> FileListDiscoveryResult:
    merged: Dict[int, List[FileListMatch]] = {}
    seen: Dict[int, Set[Tuple[str, str, Optional[int]]]] = {}

    for result in (base, extra):
        for partition_idx, matches in result.matches_by_partition.items():
            merged.setdefault(partition_idx, [])
            seen.setdefault(partition_idx, set())

            for match in matches:
                key = (match.file_path, match.file_name, match.inode)
                if key in seen[partition_idx]:
                    continue
                seen[partition_idx].add(key)
                merged[partition_idx].append(match)

    total_matches = sum(len(matches) for matches in merged.values())
    return FileListDiscoveryResult(
        matches_by_partition=merged,
        total_matches=total_matches,
        partitions_with_matches=sorted(merged.keys()),
        query_info="merged_embedded_discovery",
        notes=base.notes + extra.notes,
    )


def _root_suffix_patterns(artifact: str) -> List[str]:
    """
    LIKE patterns of an artifact below an embedded root, without the root.

    The pattern of a root is ``<root>/<suffix>`` for each of these, as the
    per-root queries before #100 built it (default and flat profile layout;
    a trailing ``/%`` for directory artifacts).
    """
    patterns: List[str] = []
    for flat_profile in (False, True):
        for pattern in get_root_relative_patterns(artifact, flat_profile=flat_profile):
            sql_pattern = glob_to_sql_like(pattern)
            # For directory-based artifacts (storage, cache), ensure pattern
            # ends with wildcard to match files inside directories
            if artifact in _DIRECTORY_ARTIFACTS and not sql_pattern.endswith('%'):
                sql_pattern = sql_pattern.rstrip('/') + '/%'
            patterns.append(sql_pattern)
    return _dedupe_patterns(patterns)


def _like_regex_source(pattern: str) -> str:
    """
    Regex source that matches a whole string exactly when SQLite
    ``string LIKE pattern ESCAPE '\\'`` does.

    Compile it with ``re.DOTALL | re.IGNORECASE | re.ASCII``: ``%`` and ``_``
    also match a line break, and SQLite ignores case for ASCII letters only.
    """
    parts: List[str] = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if char == "\\":
            if index + 1 == len(pattern):
                # SQLite: an escape character at the end matches nothing
                return "(?!)"
            parts.append(re.escape(pattern[index + 1]))
            index += 2
            continue
        if char == "%":
            parts.append(".*")
        elif char == "_":
            parts.append(".")
        else:
            parts.append(re.escape(char))
        index += 1
    return "".join(parts)


def _compile_suffix_regex(suffix_patterns: Sequence[str]) -> "re.Pattern[str]":
    """One regex for the part of a path after its root and the ``/``."""
    source = "|".join(f"(?:{_like_regex_source(pattern)})" for pattern in suffix_patterns)
    return re.compile(source, re.DOTALL | re.IGNORECASE | re.ASCII)


def _ascii_lower(text: str) -> str:
    """Lower case for ASCII letters only, as SQLite LIKE compares (same length)."""
    return text.translate(_ASCII_LOWER)


class _RootIndex:
    """
    Embedded roots by partition and path, for finding the roots of a file
    without a loop over all roots (#100).

    A root is compared as text with the start of a path, ignoring the case of
    ASCII letters. A folder of a path is looked up only if a root of the
    partition has the length of its path, so a deep path costs little when
    no root is that long. A root that does not start with ``/`` can end
    anywhere before the ``/`` of the suffix: the per-root query put a ``%``
    in front of such a pattern. Such roots come only from file lists
    without a leading ``/`` (older imports, not ``fls``).

    With ``any_partition``, the roots match files of every partition (roots
    without a partition, searched without a partition filter).
    """

    def __init__(self, roots: Sequence[Tuple[EmbeddedRoot, str]], any_partition: bool = False):
        self._any_partition = any_partition
        # partition -> lower-cased root path -> positions of the roots
        self._absolute: Dict[Optional[int], Dict[str, List[int]]] = {}
        # partition -> length -> lower-cased root path -> positions
        self._relative: Dict[Optional[int], Dict[int, Dict[str, List[int]]]] = {}
        for position, (root, root_path) in enumerate(roots):
            partition = None if any_partition else root.partition_index
            key = _ascii_lower(root_path)
            if root_path.startswith("/"):
                self._absolute.setdefault(partition, {}).setdefault(key, []).append(position)
            else:
                (
                    self._relative.setdefault(partition, {})
                    .setdefault(len(key), {})
                    .setdefault(key, [])
                    .append(position)
                )
        self._absolute_lengths: Dict[Optional[int], Set[int]] = {
            partition: {len(key) for key in by_path}
            for partition, by_path in self._absolute.items()
        }
        self._relative_lengths: Dict[Optional[int], List[int]] = {
            partition: sorted(by_length)
            for partition, by_length in self._relative.items()
        }

    def find(self, match: FileListMatch, suffix_regex: "re.Pattern[str]") -> List[int]:
        """Positions of the roots whose patterns match the file, in root order."""
        partition = None if self._any_partition else match.partition_index
        absolute = self._absolute.get(partition, {})
        absolute_lengths = self._absolute_lengths.get(partition, set())
        relative = self._relative.get(partition, {})
        relative_lengths = self._relative_lengths.get(partition, [])
        if not absolute and not relative:
            return []

        path = match.file_path
        lower = _ascii_lower(path)
        found: Set[int] = set()
        slash = path.find("/")
        while slash != -1:
            # The roots that end right before this "/"
            positions: List[int] = []
            if slash in absolute_lengths:
                positions.extend(absolute.get(lower[:slash], ()))
            for length in relative_lengths:
                if length > slash:
                    break
                positions.extend(relative[length].get(lower[slash - length:slash], ()))
            if positions and suffix_regex.fullmatch(path, slash + 1):
                found.update(positions)
            slash = path.find("/", slash + 1)
        return sorted(found)


def _discover_in_roots(
    evidence_conn,
    evidence_id: int,
    roots: Sequence[Tuple[EmbeddedRoot, str]],
    suffix_patterns: Sequence[str],
    filename_patterns: Optional[List[str]],
) -> FileListDiscoveryResult:
    """
    Find the artifact files below the embedded roots with one file list
    search, whatever the number of roots (#100); a second one only for roots
    without a partition, which ``discover_embedded_roots`` never gives.

    The query has the suffix patterns without a root (``%/<suffix>``), so it
    returns every file that a per-root query would return, and others. Each
    row is then kept for the roots whose pattern ``<root>/<suffix>`` it
    matches on its partition. The matches are ordered by root, as the
    per-root queries returned them.

    Raises:
        FileListQueryError: If the file_list query fails.
    """
    suffix_regex = _compile_suffix_regex(suffix_patterns)
    matches_by_root: List[List[FileListMatch]] = [[] for _ in roots]

    # Roots with a partition are searched with a partition filter. A root
    # without one was searched without a filter, which also returns rows
    # without a partition (as 0): such roots get a query of their own, so
    # that those rows do not reach the roots of partition 0.
    positions_with_partition = [i for i, (root, _) in enumerate(roots) if root.partition_index is not None]
    positions_without_partition = [i for i, (root, _) in enumerate(roots) if root.partition_index is None]
    for positions, any_partition in (
        (positions_with_partition, False),
        (positions_without_partition, True),
    ):
        if not positions:
            continue
        candidates = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=filename_patterns,
            # Built with glob_to_sql_like: used as given, never converted again
            path_patterns=[f"%/{pattern}" for pattern in suffix_patterns],
            partition_filter=(
                None if any_partition else {roots[i][0].partition_index for i in positions}
            ),
            exclude_deleted=True,
            path_patterns_are_like=True,
        )
        index = _RootIndex([roots[i] for i in positions], any_partition=any_partition)
        for match in candidates.get_all_matches():
            for found in index.find(match, suffix_regex):
                matches_by_root[positions[found]].append(match)

    matches_by_partition: Dict[int, List[FileListMatch]] = {}
    for matches in matches_by_root:
        for match in matches:
            matches_by_partition.setdefault(match.partition_index, []).append(match)

    return FileListDiscoveryResult(
        matches_by_partition=matches_by_partition,
        total_matches=sum(len(matches) for matches in matches_by_partition.values()),
        partitions_with_matches=sorted(matches_by_partition),
        query_info="embedded_root_discovery",
    )


def discover_artifacts_with_embedded_roots(
    evidence_conn,
    evidence_id: int,
    *,
    artifact: str,
    filename_patterns: Optional[List[str]] = None,
    path_patterns: Optional[List[str]] = None,
    skipped_roots: Optional[List[EmbeddedRoot]] = None,
    embedded_roots: Optional[Sequence[EmbeddedRoot]] = None,
    callbacks: Optional["ExtractorCallbacks"] = None,
) -> Tuple[FileListDiscoveryResult, List[EmbeddedRoot]]:
    """
    Discover artifact files via file_list, including embedded Chromium roots.

    All embedded roots are searched with one file list search
    (``_discover_in_roots``), so the number of queries does not grow with the
    number of roots (#100). A root matches only files on its own partition.

    A root whose patterns are too long for a query is left out of the search.
    It is named in the result's ``notes`` (``skipped_root_note``), which the
    caller records with ``record_discovery_notes`` (#109). If
    ``skipped_roots`` is given, each root left out is also added to it.

    Args:
        embedded_roots: Roots from ``discover_embedded_roots``. An extractor
            that searches several artifacts discovers the roots once per run
            and passes them here; if None, they are discovered here.
        callbacks: Extractor callbacks; the evidence log gets the number of
            roots when they are discovered here (see ``discover_embedded_roots``).

    Returns:
        Tuple of (merged FileListDiscoveryResult, discovered embedded roots).

    Raises:
        FileListQueryError: If one of the file_list queries fails.
    """
    # For directory-based artifacts, ensure path patterns end with wildcard
    # so they match files inside the directory
    normalized_path_patterns = path_patterns
    if path_patterns and artifact in _DIRECTORY_ARTIFACTS:
        normalized_path_patterns = []
        for p in path_patterns:
            if not p.endswith('%'):
                p = p.rstrip('/') + '/%'
            normalized_path_patterns.append(p)

    base_result = discover_from_file_list(
        evidence_conn,
        evidence_id,
        filename_patterns=filename_patterns,
        path_patterns=normalized_path_patterns,
        exclude_deleted=True,
    )

    if embedded_roots is None:
        embedded_roots = discover_embedded_roots(evidence_conn, evidence_id, callbacks=callbacks)
    embedded_roots = list(embedded_roots)

    suffix_patterns = _root_suffix_patterns(artifact)
    merged_result = base_result
    searched: List[Tuple[EmbeddedRoot, str]] = []

    for root in embedded_roots:
        root_path = normalize_root_path(root.root_path)
        if not root_path:
            continue

        # The pattern the per-root query had; the root is no longer part of
        # a query, but a root too long for one is still left out (#109)
        if any(is_pattern_too_long(f"{escape_like(root_path)}/{suffix}") for suffix in suffix_patterns):
            note = skipped_root_note(root)
            LOGGER.warning(note)
            merged_result = replace(merged_result, notes=merged_result.notes + [note])
            if skipped_roots is not None:
                skipped_roots.append(root)
            continue

        searched.append((root, root_path))

    if searched:
        embedded_result = _discover_in_roots(
            evidence_conn,
            evidence_id,
            searched,
            suffix_patterns,
            filename_patterns,
        )
        merged_result = _merge_discovery_results(merged_result, embedded_result)

    return merged_result, embedded_roots
