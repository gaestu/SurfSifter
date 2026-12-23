"""
Chromium Bookmarks JSON parser.

Parses the Bookmarks JSON file from Chromium-based browsers (Chrome, Edge,
Brave, Opera) with schema discovery support for unknown keys detection.

The parser handles:
- Recursive folder tree traversal
- WebKit timestamp conversion (microseconds since 1601-01-01)
- Folder path reconstruction
- Unknown key detection via warning collector
- Root folders that are not known: their bookmarks are read too
- What cannot be read is added to ``unread`` (#233)

Usage:
    from extractors.browser.chromium.bookmarks._parser import (
        parse_bookmarks_json,
        get_bookmark_stats,
        ChromiumBookmark,
    )

    with open(bookmarks_path) as f:
        data = json.load(f)

    for bookmark in parse_bookmarks_json(data, warning_collector=collector, source_file="Bookmarks"):
        print(bookmark.name, bookmark.url)

Moved from _parsers.py with schema warning support
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Iterator, List, Optional, Tuple, TYPE_CHECKING

from extractors._shared.log_text import EVIDENCE_TEXT_LIMIT
from extractors._shared.unread_json import JsonEntry, json_type, object_at, read_entries
from extractors._shared.unread_parts import PartNotRead, UnreadParts
from ._schemas import (
    KNOWN_ROOT_KEYS,
    KNOWN_ROOT_FOLDER_KEYS,
    KNOWN_BOOKMARK_NODE_KEYS,
    KNOWN_BOOKMARK_TYPES,
    KNOWN_META_INFO_KEYS,
    KNOWN_ROOT_FOLDERS,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector


# =============================================================================
# Data Classes
# =============================================================================

@dataclass
class ChromiumBookmark:
    """A single Chromium bookmark record."""
    id: str
    name: Optional[str]  # None when it cannot be used
    url: Optional[str]  # None for folders
    date_added: Optional[datetime]
    date_added_iso: Optional[str]
    date_modified: Optional[datetime]
    date_modified_iso: Optional[str]
    bookmark_type: str  # "url" or "folder"
    folder_path: str  # e.g., "Bookmarks Bar/Tech/Dev"
    guid: Optional[str]
    date_last_used: Optional[datetime] = None
    date_last_used_iso: Optional[str] = None


# =============================================================================
# Main Parser Functions
# =============================================================================

def parse_bookmarks_json(
    data: Dict[str, Any],
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    source_file: Optional[str] = None,
    unread: Optional[UnreadParts] = None,
) -> Iterator[ChromiumBookmark]:
    """
    Parse Chromium Bookmarks JSON file.

    Args:
        data: Parsed JSON dict from Bookmarks file
        warning_collector: Optional collector for schema warnings
        source_file: Source file path for warning context
        unread: Takes what of the file could not be read; without it that
            raises ``PartNotRead``

    Yields:
        ChromiumBookmark records (both URLs and folders)

    Raises:
        PartNotRead: The file has no root folders

    Note:
        Chromium stores bookmarks as JSON with nested folder structure.
        Root folders: bookmark_bar, other, synced (mobile). A fork can have
        more of them; their folder path starts with the key in the file.
    """
    # Discover unknown root-level keys
    if warning_collector:
        _discover_root_level_unknowns(data, warning_collector, source_file)

    if data.get("roots") is None:
        raise PartNotRead("the file has no entry roots")
    roots = object_at(data, "roots")

    # Discover unknown root folders
    if warning_collector:
        _discover_unknown_root_folders(roots, warning_collector, source_file)

    has_folder = False
    for folder_path, node in _root_folders(roots, unread):
        has_folder = True
        yield from _parse_folder(
            node, folder_path, warning_collector=warning_collector, source_file=source_file, unread=unread
        )
    if not has_folder and not unread:
        raise PartNotRead("the entry roots holds no folder")


def get_bookmark_stats(data: Dict[str, Any]) -> Dict[str, int]:
    """
    Get quick statistics from parsed Bookmarks JSON.

    Args:
        data: Parsed JSON dict from Bookmarks file

    Returns:
        Dict with bookmark_count, folder_count, url_count
    """
    stats = {"bookmark_count": 0, "folder_count": 0, "url_count": 0}

    for bookmark in parse_bookmarks_json(data):
        stats["bookmark_count"] += 1
        if bookmark.bookmark_type == "folder":
            stats["folder_count"] += 1
        elif bookmark.bookmark_type == "url":
            stats["url_count"] += 1

    return stats


# =============================================================================
# Internal Parser Helpers
# =============================================================================

def _root_folders(roots: Dict[str, Any], unread: Optional[UnreadParts]) -> Iterator[Tuple[str, Dict[str, Any]]]:
    """
    The folders in ``roots`` with the start of their folder path: the known
    ones first, then those of a fork in the order of the file.

    Opera has an entry ``custom_root`` that is no folder and holds several
    (``speedDial``, ``trash``, ...). An object that is no folder and holds
    none is added to ``unread``; a plain value, an empty object and
    ``meta_info`` are no folders.
    """
    for key, display_name in KNOWN_ROOT_FOLDERS.items():
        node = roots.get(key)
        if isinstance(node, dict):
            if node:
                yield display_name, node
        elif node is not None:
            _not_read(unread, f"folder {display_name}", f"it is {json_type(node)}, not an object")

    for key, node in roots.items():
        if key in KNOWN_ROOT_FOLDERS or not _may_be_folder(key, node):
            continue
        if _is_folder(node):
            yield key, node
            continue
        for inner_key, inner in node.items():
            if not _may_be_folder(inner_key, inner):
                continue
            path = f"{key}/{inner_key}"
            if _is_folder(inner):
                yield path, inner
            else:
                _not_read(unread, f"folder {path}", "it is an object without children")
        if not any(isinstance(inner, dict) for inner_key, inner in node.items() if inner_key != "meta_info"):
            _not_read(unread, f"folder {key}", "it is an object without children")


def _may_be_folder(key: str, node: Any) -> bool:
    return isinstance(node, dict) and bool(node) and key != "meta_info"


def _is_folder(node: Dict[str, Any]) -> bool:
    return "children" in node or node.get("type") == "folder"


def _not_read(unread: Optional[UnreadParts], part: str, reason: str) -> None:
    if unread is None:
        raise PartNotRead(f"{part}: {reason}")
    unread.add(part, PartNotRead(reason))


# A folder path as (path of the folder above, name). The texts of many paths
# together can be a thousand times the size of the file, so one is made only
# for the record that is being read.
_Path = Tuple[Optional[tuple], str]


def _path_text(path: Optional[_Path]) -> str:
    names = []
    while path is not None:
        path, name = path
        names.append(name)
    while names and not names[-1]:
        names.pop()
    return "/".join(reversed(names))


def _parse_folder(
    root: Any,
    root_path: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    source_file: Optional[str] = None,
    unread: Optional[UnreadParts] = None,
) -> Iterator[ChromiumBookmark]:
    """
    A bookmark node and everything below it, in the order of the file.

    Args:
        root: Bookmark node
        root_path: Folder path of the node
        warning_collector: Optional collector for schema warnings
        source_file: Source file path for warning context
        unread: Counts what cannot be used

    Yields:
        ChromiumBookmark records
    """
    def record(path: _Path, entry: JsonEntry) -> ChromiumBookmark:
        folder_path = _path_text(path)
        if warning_collector:
            _discover_node_unknowns(entry.data, warning_collector, source_file, folder_path)
        return _bookmark(folder_path, entry)

    # Nodes still to read, the next one last
    nodes: List[Tuple[_Path, Any]] = [((None, root_path), root)]
    while nodes:
        path, node = nodes.pop()
        yield from read_entries([(path, node)], record, part="bookmarks", unread=unread)
        if not isinstance(node, dict):
            continue
        children = node.get("children")
        if isinstance(children, list):
            name = node.get("name")
            child_path = (path, name if isinstance(name, str) else "")
            nodes.extend((child_path, child) for child in reversed(children))
        elif children is not None or node.get("type") == "folder":
            error = TypeError(f"children is {json_type(children)}, not a list")
            if unread is None:
                raise PartNotRead(f"the content of a folder could not be read: {error}")
            unread.rows("bookmarks", "content(s) of a folder").add(error)


def _bookmark(folder_path: str, entry: JsonEntry) -> ChromiumBookmark:
    """The record of one node; the times are WebKit times, stored as text."""
    added = entry.webkit_time("date_added")
    modified = entry.webkit_time("date_modified")
    last_used = entry.webkit_time("date_last_used")
    bookmark = ChromiumBookmark(
        id=entry.data.get("id", ""),
        name=entry.text("name"),
        url=entry.text("url"),
        date_added=added,
        date_added_iso=added.isoformat() if added else None,
        date_modified=modified,
        date_modified_iso=modified.isoformat() if modified else None,
        bookmark_type=entry.text("type") or "",
        folder_path=folder_path,
        guid=entry.text("guid"),
        date_last_used=last_used,
        date_last_used_iso=last_used.isoformat() if last_used else None,
    )
    if entry.data.get("type") is None:
        entry.errors.append(ValueError("a bookmark has no type"))
    if bookmark.bookmark_type == "url" and entry.data.get("url") is None:
        entry.errors.append(ValueError("a bookmark has no url"))
    return bookmark


# =============================================================================
# Schema Discovery Helpers
# =============================================================================

def _discover_root_level_unknowns(
    data: Dict[str, Any],
    warning_collector: "ExtractionWarningCollector",
    source_file: Optional[str],
) -> None:
    """Discover unknown keys at the root level of Bookmarks JSON."""
    unknown_keys = set(data.keys()) - KNOWN_ROOT_KEYS

    for key in sorted(unknown_keys):
        value = data[key]
        warning_collector.add_warning(
            warning_type="json_unknown_key",
            category="json",
            severity="info",
            artifact_type="bookmarks",
            source_file=source_file,
            item_name=f"root.{key}",
            item_value=_describe_value(value),
            context_json={"key_path": key},
        )


def _discover_unknown_root_folders(
    roots: Dict[str, Any],
    warning_collector: "ExtractionWarningCollector",
    source_file: Optional[str],
) -> None:
    """Discover unknown root folders in the 'roots' object."""
    unknown_folders = set(roots.keys()) - KNOWN_ROOT_FOLDER_KEYS

    for folder_name in sorted(unknown_folders):
        folder_data = roots[folder_name]
        warning_collector.add_warning(
            warning_type="json_unknown_key",
            category="json",
            severity="warning",  # Unknown root folder is more significant
            artifact_type="bookmarks",
            source_file=source_file,
            item_name=f"roots.{folder_name}",
            item_value=_describe_folder(folder_data),
            context_json={"folder_name": folder_name},
        )


def _discover_node_unknowns(
    node: Dict[str, Any],
    warning_collector: "ExtractionWarningCollector",
    source_file: Optional[str],
    folder_path: str,
) -> None:
    """Discover an unknown type and unknown keys of a bookmark node."""
    node_type = node.get("type")
    if isinstance(node_type, str) and node_type and node_type not in KNOWN_BOOKMARK_TYPES:
        warning_collector.add_warning(
            warning_type="unknown_enum_value",
            category="json",
            severity="warning",
            artifact_type="bookmarks",
            source_file=source_file,
            item_name="bookmark_type",
            item_value=node_type,
            context_json={"folder_path": _cut(folder_path), "node_id": _cut(node.get("id"))},
        )

    unknown_keys = set(node.keys()) - KNOWN_BOOKMARK_NODE_KEYS

    for key in sorted(unknown_keys):
        value = node[key]
        warning_collector.add_warning(
            warning_type="json_unknown_key",
            category="json",
            severity="info",
            artifact_type="bookmarks",
            source_file=source_file,
            item_name=f"node.{key}",
            item_value=_describe_value(value),
            context_json={
                "folder_path": _cut(folder_path),
                "node_id": _cut(node.get("id")),
                "node_name": _cut(node.get("name")),
            },
        )

    # Also check meta_info if present
    if "meta_info" in node and isinstance(node["meta_info"], dict):
        _discover_unknown_meta_info_keys(
            node["meta_info"],
            warning_collector,
            source_file,
            folder_path,
            node.get("id"),
        )


def _discover_unknown_meta_info_keys(
    meta_info: Dict[str, Any],
    warning_collector: "ExtractionWarningCollector",
    source_file: Optional[str],
    folder_path: str,
    node_id: Optional[str],
) -> None:
    """Discover unknown keys in a bookmark's meta_info object."""
    unknown_keys = set(meta_info.keys()) - KNOWN_META_INFO_KEYS

    for key in sorted(unknown_keys):
        value = meta_info[key]
        warning_collector.add_warning(
            warning_type="json_unknown_key",
            category="json",
            severity="info",
            artifact_type="bookmarks",
            source_file=source_file,
            item_name=f"meta_info.{key}",
            item_value=_describe_value(value),
            context_json={
                "folder_path": _cut(folder_path),
                "node_id": _cut(node_id),
            },
        )


def _cut(value: Any) -> Any:
    """A value of the context, a long text cut: the warnings of a run are all
    in memory until its end, and the whole path is in the table of the
    bookmarks."""
    if isinstance(value, (dict, list)):
        return json_type(value)
    if isinstance(value, str) and len(value) > EVIDENCE_TEXT_LIMIT:
        return value[:EVIDENCE_TEXT_LIMIT] + "…"
    return value


def _describe_value(value: Any) -> str:
    """Create a brief description of a value for logging."""
    if value is None:
        return "null"
    elif isinstance(value, bool):
        return str(value).lower()
    elif isinstance(value, (int, float)):
        return str(value)
    elif isinstance(value, str):
        if len(value) <= 50:
            return f'"{value}"'
        return f'"{value[:47]}..." (len={len(value)})'
    elif isinstance(value, list):
        return f"array[{len(value)}]"
    elif isinstance(value, dict):
        return f"object{{{len(value)} keys}}"
    else:
        return type(value).__name__


def _describe_folder(folder_data: Any) -> str:
    """Create a brief description of a folder node."""
    if not isinstance(folder_data, dict):
        return _describe_value(folder_data)

    children = folder_data.get("children", [])
    child_count = len(children) if isinstance(children, list) else 0
    folder_type = folder_data.get("type", "unknown")

    return f"folder(type={folder_type}, children={child_count})"
