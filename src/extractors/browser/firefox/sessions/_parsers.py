"""
Parsing functions for the session files of Firefox.

- ``load_session_file``: the JSON object of a session file, compressed or not
- ``parse_session_data``: its windows, tabs, pages, closed tabs and form data
- ``collect_all_urls``: every address of them (no deduplication)

What of a file cannot be read is left out and counted in an ``UnreadParts``
(#233); without one the first such thing raises ``PartNotRead``.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, TypeVar, TYPE_CHECKING
from urllib.parse import urlparse

from core.database.helpers.firefox_profiles import user_context_id_or_none
from core.database.helpers.sql_utils import bindable_record
from extractors._shared.unread_json import (
    JsonEntry,
    UnusableLimit,
    json_object,
    json_type,
    list_at,
    object_at,
    part_at,
    read_entries,
)
from extractors._shared.unread_parts import PartNotRead, TextLimit, UnreadParts, row_not_read

from .._parsers import MOZLZ4_MAGIC, decompressed_limit, load_mozlz4_json
from ._schemas import (
    KNOWN_SESSION_KEYS,
    KNOWN_WINDOW_KEYS,
    KNOWN_TAB_KEYS,
    KNOWN_ENTRY_KEYS,
    IGNORED_KEY_PATTERNS,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

T = TypeVar("T")
Record = Dict[str, Any]

# What a record counts of the ``TextLimit`` beside its texts: the JSON text of
# a tab can have two characters, its record takes over a thousand bytes
_RECORD_SIZE = 1000

# The most bytes a session file may have decompressed, unless the file itself
# is large (largest_decompressed). Sessions with thousands of tabs have some
# ten MB
_MOST_DECOMPRESSED = 128 * 1024 * 1024


# =============================================================================
# Timestamp Helpers
# =============================================================================

def ms_to_iso8601(ms: Optional[int]) -> Optional[str]:
    """Convert milliseconds since 1970 to ISO 8601 string."""
    if ms is None or ms == 0:
        return None

    try:
        unix_seconds = ms / 1000
        dt = datetime.fromtimestamp(unix_seconds, tz=timezone.utc)
        return dt.isoformat()
    except (ValueError, OSError, OverflowError):
        return None


# =============================================================================
# Reading the file
# =============================================================================

def load_session_file(file_path: Path) -> Tuple[Dict[str, Any], int]:
    """
    The JSON object of a session file, and the length of its JSON text.

    Firefox 56 and later compress the file (``.jsonlz4``, ``.baklz4``),
    earlier versions wrote plain JSON (``.js``), some with ``sessionstore =``
    before it. The content decides, not the name. A file whose first bytes
    are damaged is decompressed all the same.

    Raises:
        ValueError: The file cannot be decompressed or holds no JSON
        PartNotRead: The file holds something else than an object, or an
            empty one
    """
    data = file_path.read_bytes()
    if data.startswith(MOZLZ4_MAGIC):
        session, size = _decompressed(data)
    else:
        text = data.decode("utf-8-sig", errors="replace")
        size = len(text)
        if text.startswith("sessionstore"):
            text = text[max(text.find("{"), 0):]
        try:
            session = json.loads(text)
        except RecursionError as error:
            raise ValueError("the JSON text is nested too deep") from error
        except ValueError as error:
            try:
                session, size = _decompressed(MOZLZ4_MAGIC + data[8:])
            except ValueError:
                raise ValueError(f"the file is neither compressed nor JSON: {error}") from error
    if not json_object(session, "the content of the file"):
        raise PartNotRead("the file holds an empty object")
    return session, size


def _decompressed(data: bytes) -> Tuple[Any, int]:
    session = load_mozlz4_json(data, errors="replace", limit=decompressed_limit(len(data), most=_MOST_DECOMPRESSED))
    # The length the file gives; load_mozlz4_json has checked it
    return session, int.from_bytes(data[8:12], "little")


# =============================================================================
# Schema Warning Discovery
# =============================================================================

def discover_unknown_session_keys(
    session_data: Dict[str, Any],
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
) -> None:
    """
    Report the unknown keys of the session, of its first window, of the first
    tab there and of the first page there to the warning collector.
    """
    if not warning_collector:
        return

    def first(data: Dict[str, Any], key: str) -> Dict[str, Any]:
        found = data.get(key)
        found = found[0] if isinstance(found, list) and found else None
        return found if isinstance(found, dict) else {}

    window = first(session_data, "windows")
    tab = first(window, "tabs")
    entry = first(tab, "entries")
    for name, data, known_keys in (
        ("session", session_data, KNOWN_SESSION_KEYS),
        ("window", window, KNOWN_WINDOW_KEYS),
        ("tab", tab, KNOWN_TAB_KEYS),
        ("entry", entry, KNOWN_ENTRY_KEYS),
    ):
        for key, value in data.items():
            if key in known_keys or any(pattern in key for pattern in IGNORED_KEY_PATTERNS):
                continue
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                item_name=f"{name}.{key}",
                item_value=str(type(value).__name__),
                severity="info",
                category="json",
                artifact_type="sessions",
                source_file=source_file,
            )


# =============================================================================
# Session Data Parsing
# =============================================================================

def parse_session_data(
    session_data: Dict[str, Any],
    file_entry: Dict[str, Any],
    run_id: str,
    browser: str,
    profile: str,
    discovered_by: str,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    *,
    json_size: int = 0,
    unread: Optional[UnreadParts] = None,
) -> Dict[str, List[Record]]:
    """
    Parse Firefox session data into database records.

    Args:
        session_data: Parsed session JSON
        file_entry: File metadata from manifest
        run_id: Extraction run ID
        browser: Browser key
        profile: Profile name
        discovered_by: Discovery provenance string
        warning_collector: Optional schema warning collector
        json_size: Length of the JSON text, for the limit of the records
        unread: Takes what could not be read (#233)

    Returns:
        Dict with keys: windows, tabs, history, closed_tabs, form_data

    Raises:
        PartNotRead: Something could not be read, and there is no record
    """
    if warning_collector:
        discover_unknown_session_keys(session_data, file_entry.get("logical_path", ""), warning_collector)

    session = _Session(
        {
            "browser": browser,
            "profile": profile,
            "run_id": run_id,
            "source_path": file_entry.get("logical_path", ""),
            "discovered_by": discovered_by,
            "partition_index": file_entry.get("partition_index"),
            "fs_type": file_entry.get("fs_type"),
            "logical_path": file_entry.get("logical_path", ""),
            "forensic_path": file_entry.get("forensic_path"),
        },
        TextLimit(json_size),
        unread,
    )
    session.read(session_data)
    if unread is not None:
        unread.raise_if_nothing(*session.records.values())
    return session.records


class _Session:
    """The records of one session file."""

    def __init__(self, provenance: Record, limit: TextLimit, unread: Optional[UnreadParts]) -> None:
        self.provenance = provenance
        self.limit = limit
        self.unread = unread
        self.unusable = UnusableLimit()
        self.records: Dict[str, List[Record]] = {
            "windows": [], "tabs": [], "history": [], "closed_tabs": [], "form_data": [],
        }

    def read(self, data: Dict[str, Any]) -> None:
        # Firefox always writes the list; one without a window is no fault
        if data.get("windows") is None:
            self._not_read("windows", PartNotRead("the file has no list of windows (windows)"))
        self._read(
            "windows", part_at(list_at, data, "windows", part="windows", unread=self.unread), self._window
        )
        self._read(
            "closed windows",
            part_at(list_at, data, "_closedWindows", part="closed windows", unread=self.unread),
            self._closed_window,
        )

    # -- the parts -----------------------------------------------------

    def _window(self, window_index: int, entry: JsonEntry) -> None:
        self._add(
            "windows",
            window_id=window_index,
            selected_tab_index=_from_one(entry, "selected", missing=-1),
            window_type="normal",
            session_type="current",
        )

        def tab(tab_index: int, tab_entry: JsonEntry) -> None:
            self._tab(window_index, tab_index, tab_entry)

        self._read("tabs", self._inside(list_at, entry, "tabs", "tabs", always=True), tab)
        self._read("closed tabs", self._inside(list_at, entry, "_closedTabs", "closed tabs"), self._closed_tab)

    def _tab(self, window_index: int, tab_index: int, entry: JsonEntry) -> None:
        pages = self._inside(list_at, entry, "entries", "pages of tabs", always=True)
        # The page the tab shows. One that cannot be read is counted as a page
        current = _from_one(entry, "index", missing=0)
        page = None
        if current is not None and pages:
            if 0 <= current < len(pages):
                page = pages[current]
            else:
                entry.errors.append(ValueError(f"index is {current + 1}, and the tab has {len(pages)} page(s)"))
        page = JsonEntry(page if isinstance(page, dict) else {})
        tab_url = page.text("url") or ""
        pinned = entry.flag("pinned") if entry.data.get("pinned") is not None else False
        group_id = entry.data.get("groupId")
        self._add(
            "tabs",
            window_id=window_index,
            tab_index=tab_index,
            url=tab_url,
            title=page.text("title") if page.data.get("title") is not None else "",
            pinned=None if pinned is None else int(pinned),
            group_id=entry.text("groupId") if isinstance(group_id, str) else entry.number("groupId"),
            last_accessed_utc=ms_to_iso8601(entry.number("lastAccessed")),
            created_at_utc=ms_to_iso8601(entry.number("createdAt")),
            user_context_id=_container(entry),
        )

        def history(page_index: int, page_entry: JsonEntry) -> None:
            self._page(window_index, tab_index, page_index, page_entry, tab_url)

        self._read("pages of tabs", pages, history)

    def _page(
        self, window_index: int, tab_index: int, page_index: int, entry: JsonEntry, tab_url: str
    ) -> None:
        url, title = _address(entry)
        self._add(
            "history",
            tab_id=None,  # Resolved after tab insert
            _window_id=window_index,
            _tab_index=tab_index,
            nav_index=page_index,
            url=url,
            title=title,
            transition_type=entry.text("triggeringPrincipal_base64"),
            timestamp_utc=ms_to_iso8601(entry.number("lastAccessed") or entry.number("lastModified")),
        )
        self._form_data(entry, url if "url" in entry else tab_url, title)

    def _form_data(self, page: JsonEntry, url: str, title: Optional[str]) -> None:
        """
        The form fields of a page.

        ``formdata`` has the values by the id of the element (``id``) and by
        its XPath (``xpath``), and the text of an editor (``innerHTML``).
        """
        form = self._inside(object_at, page, "formdata", "form data")
        fields = [
            (field_type, name, group)
            for field_type in ("id", "xpath")
            for group in [JsonEntry(self._inside(object_at, JsonEntry(form, name="formdata"), field_type, "form data"))]
            for name in group.keys()
        ]
        fields.append(("innerHTML", "innerHTML", JsonEntry(form, name="formdata")))
        for field_type, name, group in fields:
            value = group.value(name)
            try:
                if group.errors:
                    raise group.errors.pop()
                if not value:  # Skip empty values
                    continue
                self._add(
                    "form_data",
                    url=url,
                    page_title=title,
                    field_type=field_type,
                    field_name="richtext_content" if field_type == "innerHTML" else name,
                    field_value=_stringify_form_value(value),
                )
            except ValueError as error:
                row_not_read(error, "form data", self.unread, "record(s)")

    def _closed_tab(self, _index: int, entry: JsonEntry) -> None:
        self._add_closed_tab(entry.object("state"), entry.number("closedAt"))

    def _closed_window(self, _index: int, entry: JsonEntry) -> None:
        window_closed_at = entry.number("closedAt")

        def tab(_tab_index: int, tab_entry: JsonEntry) -> None:
            self._add_closed_tab(tab_entry, tab_entry.number("closedAt") or window_closed_at)

        self._read("closed tabs", self._inside(list_at, entry, "tabs", "closed tabs", always=True), tab)

    def _add_closed_tab(self, tab: JsonEntry, closed_at: Optional[float]) -> None:
        """The record of a closed tab: its last page. Firefox keeps tabs of
        closed windows that have no page; they give no record."""
        pages = tab.data.get("entries")
        if not isinstance(pages, list):
            raise PartNotRead(
                "the tab has no list of pages (entries)" if pages is None
                else f"entries is {json_type(pages)}, not a list"
            )
        if not pages:
            return
        url, title = _address(JsonEntry(json_object(pages[-1], "the last page"), name="entries", errors=tab.errors))
        self._add(
            "closed_tabs",
            url=url,
            title=title,
            closed_at_utc=ms_to_iso8601(closed_at),
            original_window_id=None,
            original_tab_index=_index(tab, "index"),
            user_context_id=_container(tab),
        )

    # -- helpers -------------------------------------------------------

    def _add(self, kind: str, **values: Any) -> None:
        """One more record; ``ValueError`` when the file gives too much."""
        self.limit.take_size(_RECORD_SIZE + sum(len(value) for value in values.values() if isinstance(value, str)))
        self.records[kind].append(bindable_record({**self.provenance, **values}))

    def _read(self, part: str, entries: List[Any], convert: Callable[[int, JsonEntry], None]) -> None:
        read_entries(enumerate(entries), convert, part=part, unread=self.unread, limit=self.unusable)

    def _inside(self, get: Callable[..., T], entry: JsonEntry, name: str, part: str, *, always: bool = False) -> T:
        """What ``get`` (``list_at`` or ``object_at``) finds under ``name`` of
        one entry of many; something of another type is counted. So is one
        that is not there and that Firefox ``always`` writes."""
        try:
            if always and entry.data.get(name) is None:
                raise PartNotRead(f"there is no {name}")
            return get(entry.data, name)
        except PartNotRead as error:
            row_not_read(error, part, self.unread, "list(s)" if get is list_at else "object(s)")
            return get({}, name)

    def _not_read(self, part: str, error: PartNotRead) -> None:
        if self.unread is None:
            raise error
        self.unread.add(part, error)


def _from_one(entry: JsonEntry, name: str, *, missing: int) -> Optional[int]:
    """An index Firefox counts from 1, counted from 0. ``missing`` when it is
    not there, None when it cannot be used."""
    if entry.data.get(name) is None:
        return missing
    index = _index(entry, name)
    return None if index is None else index - 1


def _index(entry: JsonEntry, name: str) -> Optional[int]:
    if entry.data.get(name) == "":
        entry.errors.append(ValueError(f"{name} is an empty text"))
    return entry.integer(name)


def _address(page: JsonEntry) -> Tuple[str, Optional[str]]:
    """Address and title of a page. A page whose address cannot be used is a
    record that cannot be used."""
    url = page.data.get("url")
    if url is not None and not isinstance(url, str):
        raise TypeError(f"url is {json_type(url)}, not a text")
    return url or "", "" if page.data.get("title") is None else page.text("title")


def _container(tab: JsonEntry) -> Optional[int]:
    """The number of the container of a tab."""
    value = tab.data.get("userContextId")
    number = user_context_id_or_none(value)
    if number is None and value is not None:
        tab.errors.append(ValueError("userContextId is not the number of a container"))
    return number


def _stringify_form_value(value: Any) -> str:
    """Convert form value to string, handling various types."""
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


# =============================================================================
# URL Collection (No Deduplication)
# =============================================================================

def collect_all_urls(
    tab_records: List[Record],
    history_records: List[Record],
    closed_tab_records: List[Record],
    profile: str,
    run_id: str,
    discovered_by: str,
    file_entry: Dict[str, Any],
) -> List[Record]:
    """
    Collect ALL URLs from session data for insertion to urls table.

    NO DEDUPLICATION - every URL occurrence is preserved with its timestamp
    for complete forensic record. Investigators can deduplicate in the UI
    if needed.
    """
    url_records = []
    for source_type, time_column, records in (
        ("session_tab", "last_accessed_utc", tab_records),
        ("session_history", "timestamp_utc", history_records),
        ("closed_tab", "closed_at_utc", closed_tab_records),
    ):
        for record in records:
            url = record["url"]
            if not url or url.startswith(("about:", "chrome:", "moz-extension:", "resource:")):
                continue
            try:
                parsed = urlparse(url)
                domain, scheme = parsed.netloc, parsed.scheme
            except ValueError:
                domain = scheme = ""
            url_records.append({
                "url": url,
                "domain": domain,
                "scheme": scheme,
                "title": record["title"] or "",
                "discovered_by": discovered_by,
                "first_seen_utc": record[time_column],
                "last_seen_utc": record[time_column],
                "source_path": file_entry.get("logical_path", ""),
                "notes": f"Firefox session ({source_type}, profile: {profile})",
                "run_id": run_id,
            })
    return url_records
