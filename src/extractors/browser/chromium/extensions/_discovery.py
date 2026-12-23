"""
Chromium Extensions discovery functions.

This module handles discovery of extension manifests and metadata from
evidence filesystems. Supports all Chromium-based browsers.

Extracted from extractor.py, added partition tracking and warning support
"""
from __future__ import annotations

import json
from typing import Any, Callable, Dict, List, Optional, Tuple, TYPE_CHECKING

from .._patterns import (
    CHROMIUM_BROWSERS,
    get_artifact_patterns,
    get_patterns_for_root,
    searched_patterns_label,
    searched_patterns_line,
)
from .._parsers import extract_profile_from_path as _extract_profile_from_path_shared
from .._search_failures import report_failed_patterns
from ...._shared.listed_file_read import ListedRead, read_listed_file
from ...._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from ...._shared.unread_json import JsonEntry, json_object
from ...._shared.unread_parts import UnreadParts
from ._schemas import (
    EXTENSION_MANIFEST_PATTERN,
    PATH_SEPARATOR,
    KNOWN_MANIFEST_KEYS,
    PARSED_MANIFEST_KEYS,
)
from core.logging import get_logger

if TYPE_CHECKING:
    from core.evidence_fs import PathSearch
    from ....callbacks import ExtractorCallbacks
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

LOGGER = get_logger("extractors.browser.chromium.extensions.discovery")

# Browser, path, error, what was read -> what the ``files`` entry says of the copy
CopyUnread = Callable[[str, str, str, ListedRead], Dict[str, Any]]

# How a line about a manifest begins; the key is whether the extension is
# listed all the same (#233)
UNREAD_MANIFEST_MESSAGE = {
    False: "The extension is missing, its manifest could not be read:",
    True: "The extension manifest could not be read in full:",
}


def discover_extensions(
    evidence_fs,
    browsers: List[str],
    callbacks: "ExtractorCallbacks",
    *,
    embedded_roots: Optional[List[str]] = None,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    discovery_notes: Optional[List[str]] = None,
    unread_manifests: Optional[Dict[str, Dict[str, Any]]] = None,
    copy_unread: Optional[CopyUnread] = None,
) -> List[Dict[str, Any]]:
    """
    Discover all Chromium browser extensions from evidence.

    The filesystem is searched once for the manifest patterns of all
    browsers and embedded roots (``EvidenceFS.search_paths``), not once per
    pattern (#225). The browser of a manifest is the browser of the pattern
    that found it.

    Args:
        evidence_fs: Evidence filesystem interface
        browsers: List of browser keys to search
        callbacks: Extractor callbacks for progress/logging
        warning_collector: Optional warning collector for schema discovery
        discovery_notes: If given, one note per browser and per embedded root
            whose patterns could not all be searched is added here, for
            ``record_discovery_notes`` (the run becomes partial); without it
            the note goes to the run log as a warning (#232)
        unread_manifests: If given, each manifest that could not be read, or
            not in full, is added here under its path: ``error``,
            ``in_part`` (the extension is in the list, without the values
            that could not be used) and ``copy`` (what ``copy_unread``
            returned; None: the file could not be read). Without it they go
            to the run log as warnings (#233)
        copy_unread: Writes the copy of a manifest that was read and not
            parsed, called with the browser, the path, the error and what was
            read. The content is not kept

    Returns:
        List of extension info dicts with metadata and forensic provenance
    """
    extensions = []

    keys: List[Tuple[str, Optional[List[str]]]] = [
        (browser_key, None) for browser_key in browsers if browser_key in CHROMIUM_BROWSERS
    ]
    if embedded_roots:
        keys.append(("chromium_embedded", embedded_roots))

    search = evidence_fs.search_paths([
        pattern
        for browser_key, roots in keys
        for pattern in manifest_patterns(browser_key, roots)
    ])

    for browser_key, roots in keys:
        extensions.extend(
            discover_browser_extensions(
                evidence_fs,
                browser_key,
                callbacks,
                embedded_roots=roots,
                warning_collector=warning_collector,
                search=search,
                discovery_notes=discovery_notes,
                unread_manifests=unread_manifests,
                copy_unread=copy_unread,
            )
        )

    return extensions


def manifest_patterns(browser: str, embedded_roots: Optional[List[str]] = None) -> List[str]:
    """
    Patterns of the ``manifest.json`` files of the extensions of a browser
    key, or of the embedded roots for ``chromium_embedded``.
    """
    patterns: List[str] = []
    if browser in CHROMIUM_BROWSERS:
        try:
            patterns.extend(get_artifact_patterns(browser, "extensions"))
        except ValueError:
            pass

    if embedded_roots:
        for root in embedded_roots:
            patterns.extend(get_patterns_for_root(root, "extensions", flat_profile=False))
            patterns.extend(get_patterns_for_root(root, "extensions", flat_profile=True))

    # Add manifest.json suffix to extension directory patterns
    return [
        pattern if pattern.endswith("manifest.json") else f"{pattern}{EXTENSION_MANIFEST_PATTERN}"
        for pattern in patterns
    ]


def discover_browser_extensions(
    evidence_fs,
    browser: str,
    callbacks: "ExtractorCallbacks",
    *,
    embedded_roots: Optional[List[str]] = None,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    search: Optional["PathSearch"] = None,
    discovery_notes: Optional[List[str]] = None,
    unread_manifests: Optional[Dict[str, Dict[str, Any]]] = None,
    copy_unread: Optional[CopyUnread] = None,
) -> List[Dict[str, Any]]:
    """
    Discover extensions for a specific Chromium browser.

    Args:
        evidence_fs: Evidence filesystem interface
        browser: Browser key (chrome, edge, brave, opera, etc.)
        callbacks: Extractor callbacks for progress/logging
        warning_collector: Optional warning collector for schema discovery
        search: A search of ``evidence_fs`` that holds the patterns of
            ``manifest_patterns(browser, embedded_roots)``
            (``EvidenceFS.search_paths``); without it they are searched here
        discovery_notes: See ``discover_extensions``
        unread_manifests, copy_unread: See ``discover_extensions``

    Returns:
        List of extension info dicts
    """
    extensions = []

    patterns = manifest_patterns(browser, embedded_roots)
    if not patterns:
        return extensions

    if search is None:
        search = evidence_fs.search_paths(patterns)
    callbacks.on_log(
        searched_patterns_line(
            searched_patterns_label(browser), "extension manifest", patterns, search,
        ),
        "info",
    )

    # One note for the browser, or for each embedded root (#232)
    if embedded_roots:
        searched = [
            (f"Embedded root '{root}'", manifest_patterns(browser, [root])) for root in embedded_roots
        ]
    else:
        searched = [(searched_patterns_label(browser), patterns)]
    for label, label_patterns in searched:
        report_failed_patterns(
            label, "extension manifest", label_patterns, search.errors, discovery_notes, callbacks,
        )

    # Two patterns can find the same manifest (the patterns of a browser come
    # with and without a leading "/"): it is parsed, logged and checked for
    # unknown keys once
    parsed_paths: set[str] = set()

    def report_unread(path: str, error: str, *, in_part: bool, read: Optional[ListedRead] = None) -> None:
        if unread_manifests is not None:
            # A browser and an embedded root can find the same file
            if path in unread_manifests:
                return
            copied = copy_unread(browser, path, error, read) if read is not None and copy_unread else None
            unread_manifests[path] = {"error": error, "in_part": in_part, "copy": copied}
            return
        callbacks.on_log(
            f"{UNREAD_MANIFEST_MESSAGE[in_part]} {log_safe(path, EVIDENCE_TEXT_LIMIT)}: "
            f"{log_safe(error, EVIDENCE_TEXT_LIMIT)}",
            "warning",
        )

    for pattern in patterns:
        # A pattern that failed has no paths; it is in the note
        for path_str in search.paths[pattern]:
            if path_str in parsed_paths:
                continue
            parsed_paths.add(path_str)
            unread = UnreadParts("Extension manifest", path_str, "")
            read: Optional[ListedRead] = None
            try:
                # Found by a search of the partition, not by a file list row:
                # read by its path (#227)
                read = read_listed_file(evidence_fs, path_str)
                ext_info = _parse_extension_manifest(
                    read.content,
                    path_str,
                    browser,
                    warning_collector=warning_collector,
                    unread=unread,
                )
                if ext_info:
                    extensions.append(ext_info)
                    callbacks.on_log(f"Found {browser} extension: {ext_info['name']}", "info")
                    if unread:
                        report_unread(path_str, "; ".join(unread.reasons), in_part=True)

            except Exception as e:
                LOGGER.debug("Failed to parse extension at %s: %s", path_str, e)
                error = str(e) if read is not None else f"the file could not be read: {e}"
                report_unread(path_str, error, in_part=False, read=read)
                # Record parse error as warning
                if warning_collector:
                    warning_collector.add_json_parse_error(
                        filename=path_str,
                        error=str(e),
                    )

    return extensions


def _parse_extension_manifest(
    content: bytes,
    path_str: str,
    browser: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> Optional[Dict[str, Any]]:
    """
    Parse a single extension manifest.json file.

    Args:
        content: Content of the file
        path_str: Path to manifest.json in evidence
        browser: Browser key
        warning_collector: Optional warning collector for schema discovery
        unread: Takes the values that could not be used

    Returns:
        Extension info dict; None when the path is not the one of an
        extension

    Raises:
        ``ValueError`` or ``RecursionError`` (not JSON), or ``PartNotRead``:
        the file holds no object, or without ``unread`` a value that cannot
        be used
    """
    # A manifest is written by hand and can begin with a byte order mark
    manifest = json_object(
        json.loads(content.decode("utf-8-sig", errors="replace")), "the content of the file"
    )

    # Extract info from path
    path_parts = path_str.split(PATH_SEPARATOR)
    extension_id = None
    version = None
    profile = "Default"
    profile_dir = None
    partition_index = None

    # Find extension ID and version from path
    # Pattern: .../Extensions/{extension_id}/{version}/manifest.json
    for i, part in enumerate(path_parts):
        if part == "Extensions" and i + 2 < len(path_parts):
            extension_id = path_parts[i + 1]
            version = path_parts[i + 2]
            # The profile folder holds Extensions/ and Preferences (#115)
            profile_dir = PATH_SEPARATOR.join(path_parts[:i])
    profile = _extract_profile_from_path_shared(path_str) or "Default"

    # Try to extract partition index from path (if available)
    partition_index = _extract_partition_index(path_parts)

    if not extension_id:
        return None

    # What the rest of the extractor computes with has a type; the other
    # values are stored as they are
    entry = JsonEntry(manifest)
    name = entry.text("name")
    manifest_version = entry.integer("manifest_version")

    # Collect unknown manifest keys for schema warnings
    if warning_collector:
        _check_unknown_manifest_keys(manifest, manifest_version, path_str, warning_collector)

    # Build extension info dict
    ext_info = {
        "browser": browser,
        "profile": profile,
        "extension_id": extension_id,
        "version": version or entry.value("version"),
        "name": "Unknown" if name is None else name,
        "description": entry.value("description"),
        "author": entry.value("author"),
        "homepage_url": entry.value("homepage_url"),
        "manifest_version": manifest_version,
        # Texts, and objects for a permission with parameters
        # ({"fileSystem": ["write"]})
        "permissions": entry.list("permissions"),
        "host_permissions": list(entry.list("host_permissions")),
        "optional_permissions": entry.list("optional_permissions"),
        "content_scripts": entry.value("content_scripts"),
        "background": entry.value("background"),  # V2: scripts[], V3: service_worker
        "web_accessible_resources": entry.value("web_accessible_resources"),
        # New: Extract CSP and update_url for forensic analysis
        "content_security_policy": entry.value("content_security_policy"),
        "update_url": entry.text("update_url"),
        # Forensic provenance
        "source_path": path_str,
        "logical_path": path_str,
        "profile_dir": profile_dir,
        "partition_index": partition_index,
        # Unknown until an entry of Secure Preferences or Preferences gives
        # the state (#160)
        "enabled": None,
    }
    entry.hand_over(unread, "manifest", "extension")

    # Manifest V2 uses "permissions" for hosts too - separate them
    if ext_info["manifest_version"] == 2:
        host_patterns = [p for p in ext_info["permissions"] if isinstance(p, str) and _is_host_pattern(p)]
        ext_info["host_permissions"].extend(host_patterns)

    return ext_info


def _extract_partition_index(path_parts: List[str]) -> Optional[int]:
    """
    Extract partition index from evidence path if available.

    Looks for partition indicators in the path like "p0", "p1", "partition0", etc.

    Args:
        path_parts: Path split by separator

    Returns:
        Partition index or None if not found
    """
    import re

    for part in path_parts:
        # Match patterns like "p0", "p1", "partition0", "Partition 1"
        match = re.match(r'^(?:p|partition\s*)(\d+)$', part, re.IGNORECASE)
        if match:
            return int(match.group(1))

    return None


def _is_host_pattern(permission: str) -> bool:
    """
    Check if a permission string is a host pattern.

    Host patterns start with URL schemes or are special host permissions.

    Args:
        permission: Permission string to check

    Returns:
        True if permission is a host pattern
    """
    return (
        permission.startswith("http://") or
        permission.startswith("https://") or
        permission.startswith("*://") or
        permission.startswith("file://") or
        permission.startswith("ftp://") or
        permission == "<all_urls>"
    )


def _check_unknown_manifest_keys(
    manifest: Dict[str, Any],
    manifest_version: Optional[int],
    source_file: str,
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """
    Check manifest for unknown keys and record as warnings.

    Args:
        manifest: Parsed manifest.json dict
        manifest_version: Its version, for the context
        source_file: Source file path for warning context
        warning_collector: Warning collector instance
    """
    from extractors._shared.extraction_warnings import (
        CATEGORY_JSON,
        SEVERITY_INFO,
    )

    for key in manifest.keys():
        if key not in KNOWN_MANIFEST_KEYS:
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                category=CATEGORY_JSON,
                severity=SEVERITY_INFO,
                artifact_type="extensions",
                source_file=source_file,
                item_name=key,
                item_value=str(type(manifest[key]).__name__),
                context_json={"manifest_version": manifest_version},
            )


def extract_profile_from_path(path_str: str, browser: str = "") -> str:
    """
    Extract profile name from a Chromium path.

    Handles both standard Chromium profile structure (User Data/Profile *)
    and Opera-style flat profiles.

    Args:
        path_str: Full path string
        browser: Optional browser key for context

    Returns:
        Profile name (e.g., "Default", "Profile 1")
    """
    profile = _extract_profile_from_path_shared(path_str)
    if profile:
        return profile
    return "Default"
