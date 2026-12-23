"""
Chromium debug.log parser for embedded artifact extraction.

Parses Chromium/CEF/CefSharp ``debug.log`` files to extract URLs from
CONSOLE log entries and other HTTP references.

Log Format (Chromium ``base/logging.h``):

    Old (CefSharp ≤ 75):
        [MMDD/HHMMSS:SEVERITY:source(line)] message

    New (Chromium 76+), the ids only when the application asks for them:
        [PID:TID:MMDD/HHMMSS.mmm:SEVERITY:source(line)] message

The ids are also accepted between the time and the severity.

CONSOLE entries additionally include::

    "js message", source: URL (line)
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, TextIO, Tuple

from ...._shared.unread_parts import PartNotRead, RowsNotRead

# ---------------------------------------------------------------------------
# Regex patterns
# ---------------------------------------------------------------------------

# Match the header of a Chromium log line. A number is limited: int() refuses
# one with thousands of digits, and the texts are those of a web page.
_LOG_HEADER_RE = re.compile(
    r"^\["
    r"(?:(?P<pid>\d{1,10}):(?P<tid>\d{1,10}):)?"           # optional PID:TID:
    r"(?P<date>\d{4})/(?P<time>\d{6})"           # MMDD/HHMMSS
    r"(?:\.(?P<ms>\d+))?"                        # optional .mmm (milliseconds)
    r":"                                          # separator
    r"(?:(?P<pid_after>\d{1,10}):(?P<tid_after>\d{1,10}):)?"
    r"(?P<severity>\w+)"
    r":(?P<source>[^\]]+)"                        # source(line)
    r"\]\s?"                                      # ] and optional space
)

# "source: URL (line)" at end of CONSOLE entries. What stands before it is not
# in the pattern: a long run of spaces there would be tried from every one.
_CONSOLE_SOURCE_RE = re.compile(
    r"source:\s+(https?://\S+)\s+\((\d{1,10})\)\s*$"
)

# HTTP(S) URLs anywhere in text.  Terminates at typical delimiters.
_HTTP_URL_RE = re.compile(r"https?://[^\s<>\"'`,;\]{}]+")


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class DebugLogEntry:
    """A single parsed Chromium debug.log entry (possibly multi-line)."""

    line_number: int
    date_code: str           # "MMDD"  e.g. "0607"
    time_code: str           # "HHMMSS" e.g. "155418"
    severity: str            # INFO, WARNING, ERROR, FATAL
    source_location: str     # "CONSOLE(3)" or "backend_impl.cc(1037)"
    message: str
    milliseconds: Optional[str] = None
    pid: Optional[int] = None
    tid: Optional[int] = None
    # Populated for CONSOLE entries that include a "source:" directive
    console_source_url: Optional[str] = None
    console_source_line: Optional[int] = None
    # All HTTP(S) URLs found in the message body (excluding console_source_url)
    message_urls: List[str] = field(default_factory=list)

    @property
    def is_console(self) -> bool:
        """True if this entry originated from a JavaScript console message."""
        return self.source_location.upper().startswith("CONSOLE")


# ---------------------------------------------------------------------------
# Low-level helpers
# ---------------------------------------------------------------------------

def _iter_raw_entries(
    lines: Iterable[str], before_first: Optional[RowsNotRead] = None
) -> Iterator[Tuple[int, str]]:
    """
    Yield ``(line_number, full_text)`` for each log entry.

    Chromium log entries start with ``[MMDD/HHMMSS…`` and may span multiple
    lines.  Continuation lines (those that do *not* start with a new header)
    are appended to the current entry. ``before_first`` counts the lines with
    a text before the first entry.
    """
    current_line_no: Optional[int] = None
    current_text: Optional[str] = None

    for line_no, line in enumerate(lines, start=1):
        if _LOG_HEADER_RE.match(line):
            # New entry — yield whatever we accumulated so far
            if current_text is not None:
                yield current_line_no, current_text  # type: ignore[arg-type]
            current_line_no = line_no
            current_text = line.rstrip("\n\r")
        elif current_text is not None:
            # Continuation of current entry
            current_text += "\n" + line.rstrip("\n\r")
        elif before_first is not None and not line.isspace():
            before_first.add("not the header of a log entry")

    # Flush the last accumulated entry
    if current_text is not None:
        yield current_line_no, current_text  # type: ignore[arg-type]


def _clean_url(url: str) -> str:
    """Strip trailing punctuation that is not part of the URL."""
    return url.rstrip(".,;:")


# ---------------------------------------------------------------------------
# Entry parser
# ---------------------------------------------------------------------------

def parse_entry(line_number: int, text: str) -> Optional[DebugLogEntry]:
    """Parse a single (possibly multi-line) log entry into a *DebugLogEntry*."""
    m = _LOG_HEADER_RE.match(text)
    if m is None:
        return None

    message = text[m.end():]

    pid = m["pid"] or m["pid_after"]
    tid = m["tid"] or m["tid_after"]
    entry = DebugLogEntry(
        line_number=line_number,
        date_code=m["date"],
        time_code=m["time"],
        severity=m["severity"],
        source_location=m["source"],
        message=message,
        milliseconds=m["ms"],
        pid=int(pid) if pid else None,
        tid=int(tid) if tid else None,
    )

    # For CONSOLE entries, extract the ``source:`` URL directive
    if entry.is_console:
        source_match = _CONSOLE_SOURCE_RE.search(message)
        if source_match:
            entry.console_source_url = _clean_url(source_match.group(1))
            entry.console_source_line = int(source_match.group(2))

    # Extract all HTTP(S) URLs from the message body.
    # Exclude the console_source_url that was already captured above.
    urls = _HTTP_URL_RE.findall(message)
    cleaned: List[str] = []
    for u in urls:
        u = _clean_url(u)
        if u and u != entry.console_source_url:
            cleaned.append(u)
    entry.message_urls = cleaned

    return entry


# ---------------------------------------------------------------------------
# File-level parser
# ---------------------------------------------------------------------------

def _parse_stream(stream: TextIO, before_first: RowsNotRead) -> List[DebugLogEntry]:
    """Parse all log entries from an open text stream."""
    entries = [
        entry
        for line_no, text in _iter_raw_entries(stream, before_first)
        if (entry := parse_entry(line_no, text)) is not None
    ]
    if before_first.count and not entries:
        raise PartNotRead("no log entry recognised")
    return entries


def parse_debuglog(
    source: "TextIO | Path | str", *, before_first: Optional[RowsNotRead] = None
) -> List[DebugLogEntry]:
    """
    Parse a Chromium ``debug.log`` file or stream.

    Args:
        source: File path (str or *Path*), or an already-open text stream.
        before_first: Counts the lines with a text before the first entry.
            They are no fault: a log can be cut off at its start (#233).

    Returns:
        List of parsed *DebugLogEntry* objects.

    Raises:
        PartNotRead: The file has content, but no log entry. An empty log is
            no fault.
    """
    before_first = RowsNotRead() if before_first is None else before_first
    if isinstance(source, (str, Path)):
        # A log can begin with a byte order mark
        with open(source, "r", encoding="utf-8-sig", errors="replace") as stream:
            return _parse_stream(stream, before_first)
    return _parse_stream(source, before_first)


# ---------------------------------------------------------------------------
# URL extraction
# ---------------------------------------------------------------------------

def extract_urls(entries: List[DebugLogEntry]) -> List[Dict[str, object]]:
    """
    Extract unique URLs from parsed debug.log entries.

    Returns a list of dicts suitable for batch insertion into the ``urls``
    table.  Each URL appears **once**; metadata reflects its first and last
    occurrence plus total count.

    Keys in each dict:
        url, source_context, severity, source_location,
        first_seen, last_seen, occurrence_count
    """
    url_info: Dict[str, Dict[str, object]] = {}

    for entry in entries:
        # CONSOLE source URLs (highest confidence)
        if entry.console_source_url:
            _track_url(url_info, entry.console_source_url, entry, "console_source")

        # Message-body URLs
        for url in entry.message_urls:
            _track_url(url_info, url, entry, "message_body")

    return list(url_info.values())


def _track_url(
    url_info: Dict[str, Dict[str, object]],
    url: str,
    entry: DebugLogEntry,
    context_type: str,
) -> None:
    """Track a single URL occurrence, maintaining first/last/count."""
    url = _clean_url(url)
    if not url:
        return

    time_str = f"{entry.date_code}/{entry.time_code}"

    if url not in url_info:
        url_info[url] = {
            "url": url,
            "source_context": context_type,
            "severity": entry.severity,
            "source_location": entry.source_location,
            "first_seen": time_str,
            "last_seen": time_str,
            "occurrence_count": 1,
        }
    else:
        info = url_info[url]
        info["last_seen"] = time_str
        info["occurrence_count"] = int(info["occurrence_count"]) + 1  # type: ignore[arg-type]
