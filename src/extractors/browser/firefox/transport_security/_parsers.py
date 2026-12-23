"""
Firefox Transport Security parser functions.

This module contains parser functions for Firefox SiteSecurityServiceState.txt.
Each parser handles timestamp conversion and warning collection.

Initial parser extraction from extractor.py
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple, TYPE_CHECKING
from urllib.parse import parse_qsl

from ._schemas import (
    KNOWN_ENTRY_TYPES,
    KNOWN_STATE_VALUES,
    STATE_TO_MODE,
    PRTIME_DAYS_TO_SECONDS,
    MIN_LINE_FIELDS,
    EXPECTED_DATA_PARTS,
    WARNING_CATEGORY,
    WARNING_ARTIFACT_TYPE,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

from core.database.helpers.sql_utils import SQLITE_INT_MAX, SQLITE_INT_MIN
from extractors._shared.unread_parts import TextLimit, UnreadParts, row_not_read, value_not_read

# The part of the file, for what of it could not be read
_PART = "HSTS entries"

# 9999-12-31T23:59:59 UTC, the last time that can be shown as a date
_LAST_SECOND = 253402300799

# What a line counts of the ``TextLimit`` beside its text: one can have six
# characters, its record takes hundreds of bytes. Firefox keeps about 1,000
# entries.
_RECORD_SIZE = 1000


# =============================================================================
# Timestamp Conversion Functions
# =============================================================================

def days_since_epoch_to_iso8601(days: int) -> Optional[str]:
    """
    Convert Firefox PRTime days since epoch to ISO 8601.

    Firefox SiteSecurityServiceState.txt stores last_access as integer days
    since Unix epoch (PRTime / 86400000000).

    Args:
        days: Days since Unix epoch

    Returns:
        ISO 8601 timestamp string or None if invalid
    """
    if not days or days <= 0:
        return None
    try:
        unix_seconds = days * PRTIME_DAYS_TO_SECONDS
        # Sanity check: should be between 1970 and 2100
        if unix_seconds < 0 or unix_seconds > 4102444800:  # 2100-01-01
            return None
        dt = datetime.fromtimestamp(unix_seconds, tz=timezone.utc)
        return dt.isoformat()
    except (ValueError, OSError, OverflowError):
        return None


def ms_to_unix_seconds(ms: int) -> Optional[float]:
    """
    Convert milliseconds since epoch to Unix seconds with validation: up to
    the year 9999. A site can ask for any time, and one far ahead is usual.

    Args:
        ms: Milliseconds since Unix epoch

    Returns:
        Unix timestamp in seconds or None if out of range
    """
    if not ms or ms <= 0:
        return None
    try:
        unix_seconds = ms / 1000
        if unix_seconds > _LAST_SECOND:
            return None
        return unix_seconds
    except (ValueError, OverflowError):
        return None


def unix_to_iso8601(timestamp: float) -> Optional[str]:
    """
    Convert Unix timestamp (seconds) to ISO 8601 with validation.

    Args:
        timestamp: Unix timestamp in seconds

    Returns:
        ISO 8601 timestamp string or None if invalid
    """
    if not timestamp or timestamp <= 0:
        return None
    try:
        # Sanity check: should be between 1970 and 2100
        if timestamp < 0 or timestamp > 4102444800:  # 2100-01-01
            return None
        dt = datetime.fromtimestamp(timestamp, tz=timezone.utc)
        return dt.isoformat()
    except (ValueError, OSError, OverflowError):
        return None


# =============================================================================
# Origin Attributes
# =============================================================================

def split_origin_attributes(host_key: str) -> Tuple[str, str]:
    """
    Split the host part of a key into the host and its origin-attribute suffix.

    Firefox writes a non-default OriginAttributes suffix (``^key=value&...``)
    right after the host, for example
    ``tracker.example^partitionKey=%28https%2Cnews.example%29``. Like Firefox
    (``OriginAttributes::PopulateFromOrigin``), the key is split at the last
    ``^``.

    Args:
        host_key: The key without the ``:TYPE`` part

    Returns:
        (host, suffix); the suffix keeps its leading ``^`` and is empty when
        the key has none.
    """
    index = host_key.rfind('^')
    if index < 0:
        return host_key, ""
    return host_key[:index], host_key[index:]


def _escape_unprintable(text: str) -> str:
    """Write characters that are not printable, and the backslash, as escapes (``\\n``, ``\\x00``, ``\\\\``)."""
    return "".join(
        char if char.isprintable() and char != "\\" else char.encode("unicode_escape").decode("ascii")
        for char in text
    )


def format_origin_attributes(suffix: str) -> str:
    """
    Describe an origin-attribute suffix for notes.

    Returns the suffix as written in the file and, when decoding changes it,
    the decoded attributes in parentheses, for example
    ``^partitionKey=%28https%2Cnews.example%29 (partitionKey=(https,news.example))``.
    Values are decoded as Firefox's ``URLParams`` does (``+`` is a space,
    ``%XX`` a byte). Firefox writes a ``:`` in ``firstPartyDomain`` and
    ``partitionKey`` as ``+`` before encoding; that ``+`` is kept as decoded.
    A decoded character that is not printable (``%0A``, ``%00``, ...) is
    written as an escape (``\\n``, ``\\x00``), so a note stays one line.

    Args:
        suffix: The suffix with its leading ``^``, or an empty string

    Returns:
        The description, or an empty string when there is no suffix
    """
    if not suffix:
        return ""
    raw = suffix[1:] if suffix.startswith('^') else suffix
    pairs = parse_qsl(raw, keep_blank_values=True, errors="replace")
    decoded = "&".join(
        f"{_escape_unprintable(key)}={_escape_unprintable(value)}" for key, value in pairs
    )
    if not decoded or decoded == raw:
        return suffix
    return f"{suffix} ({decoded})"


# =============================================================================
# Line Parsing Functions
# =============================================================================

def parse_line(
    line: str,
    line_num: int,
    source_file: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    found_entry_types: Optional[Set[str]] = None,
    found_state_values: Optional[Set[int]] = None,
) -> Tuple[Dict[str, Any], List[ValueError]]:
    """
    Parse a single SiteSecurityServiceState line.

    Firefox format: <host>[^<origin attributes>]:<type>\\t<score>\\t<last_access>\\t<data>,
    the data being <expiry_ms>,<state>,<include_subdomains>[,<source>]

    The returned ``host`` has no origin-attribute suffix; the suffix is in
    ``origin_attributes`` (with its leading ``^``, empty if none).

    Args:
        line: Raw line from file
        line_num: Line number for error reporting
        source_file: Source file path for warnings
        warning_collector: Optional collector for schema warnings
        found_entry_types: Optional set to track found entry types
        found_state_values: Optional set to track found state values

    Returns:
        The entry, and an error for each of its values that cannot be used
        and is None there

    Raises:
        ValueError: The line is no entry
    """
    def refuse(problem: str, reason: str) -> ValueError:
        if warning_collector:
            warning_collector.add_warning(
                warning_type="format_error",
                category=WARNING_CATEGORY,
                severity="warning",
                artifact_type=WARNING_ARTIFACT_TYPE,
                source_file=source_file,
                item_name=f"line_{line_num}",
                item_value=problem,
                context_json={"line": line[:100]},  # Truncate for safety
            )
        return ValueError(f"line {line_num} {reason}")

    parts = line.split('\t')
    if len(parts) < MIN_LINE_FIELDS:
        raise refuse(f"insufficient_fields:{len(parts)}", f"has {len(parts)} field(s), not {MIN_LINE_FIELDS}")

    # Parse host:type
    match = re.match(r'^(.+):([^:]+)$', parts[0])
    if not match:
        raise refuse("invalid_host_type_format", "does not start with a host and a type")

    host, origin_attributes = split_origin_attributes(match.group(1))
    entry_type = match.group(2)
    if not host:
        raise refuse("empty_host", "has no host")

    # Track entry type for warning collection
    if found_entry_types is not None:
        found_entry_types.add(entry_type)

    data_parts = parts[3].split(',')
    errors: List[ValueError] = []

    def number(texts: List[str], index: int, name: str) -> Optional[int]:
        try:
            value = int(texts[index])
        except IndexError:
            errors.append(ValueError(f"line {line_num} has no {name}"))
            return None
        except ValueError:
            errors.append(ValueError(f"{name} of line {line_num} is no number"))
            return None
        if not SQLITE_INT_MIN <= value <= SQLITE_INT_MAX:
            errors.append(ValueError(f"{name} of line {line_num} has more than 64 bits"))
            return None
        return value

    # The score (parts[1]) is not stored; last_access is in days since 1970
    last_access_days = number(parts, 2, "last_access")
    expiry_ms = number(data_parts, 0, "expiry")
    state = number(data_parts, 1, "state")
    include_subdomains = number(data_parts, 2, "include_subdomains")
    if state is not None and found_state_values is not None:
        found_state_values.add(state)

    # Warn about unexpected data field format
    if warning_collector and len(data_parts) not in EXPECTED_DATA_PARTS:
        warning_collector.add_warning(
            warning_type="format_warning",
            category=WARNING_CATEGORY,
            severity="info",
            artifact_type=WARNING_ARTIFACT_TYPE,
            source_file=source_file,
            item_name=f"line_{line_num}_data_parts",
            item_value=f"expected_{EXPECTED_DATA_PARTS[0]}_got_{len(data_parts)}",
        )

    return {
        "host": host,
        "origin_attributes": origin_attributes,
        "entry_type": entry_type,
        "last_access_days": last_access_days,
        "last_access_iso": days_since_epoch_to_iso8601(last_access_days),
        "expiry_ms": expiry_ms,
        "expiry_seconds": ms_to_unix_seconds(expiry_ms),
        "state": state,
        "mode": STATE_TO_MODE.get(state),
        "include_subdomains": include_subdomains,
    }, errors


def track_unknown_entry_types(
    found_types: Set[str],
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"],
) -> None:
    """
    Report unknown entry types to warning collector.

    Args:
        found_types: Set of entry types found during parsing
        source_file: Source file path
        warning_collector: Warning collector instance
    """
    if not warning_collector or not found_types:
        return

    unknown_types = found_types - KNOWN_ENTRY_TYPES
    for entry_type in sorted(unknown_types):
        warning_collector.add_warning(
            warning_type="unknown_entry_type",
            category=WARNING_CATEGORY,
            severity="warning",
            artifact_type=WARNING_ARTIFACT_TYPE,
            source_file=source_file,
            item_name="entry_type",
            item_value=entry_type,
        )


def track_unknown_state_values(
    found_values: Set[int],
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"],
) -> None:
    """
    Report unknown state values to warning collector.

    Args:
        found_values: Set of state values found during parsing
        source_file: Source file path
        warning_collector: Warning collector instance
    """
    if not warning_collector or not found_values:
        return

    unknown_values = found_values - set(KNOWN_STATE_VALUES.keys())
    for value in sorted(unknown_values):
        warning_collector.add_warning(
            warning_type="unknown_state_value",
            category=WARNING_CATEGORY,
            severity="warning",
            artifact_type=WARNING_ARTIFACT_TYPE,
            source_file=source_file,
            item_name="state",
            item_value=str(value),
        )


# =============================================================================
# File Parsing Functions
# =============================================================================

def parse_transport_security_file(
    content: str,
    source_file: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse entire SiteSecurityServiceState.txt content.

    Args:
        content: File content as string
        source_file: Source file path for warnings
        warning_collector: Optional collector for schema warnings
        unread: Takes the lines and values that could not be read (#233);
            without it the first one raises ``PartNotRead``

    Returns:
        List of parsed entry dicts

    Raises:
        PartNotRead: The file has lines, and none could be read
    """
    entries = []
    limit = TextLimit(len(content))
    found_entry_types: Set[str] = set()
    found_state_values: Set[int] = set()

    for line_num, line in enumerate(content.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith('#'):
            continue

        try:
            limit.take_size(_RECORD_SIZE + len(line))
            entry, errors = parse_line(
                line,
                line_num,
                source_file,
                warning_collector=warning_collector,
                found_entry_types=found_entry_types,
                found_state_values=found_state_values,
            )
        except ValueError as error:
            row_not_read(error, _PART, unread, "line(s)")
            continue
        for error in errors:
            value_not_read(error, _PART, unread, "line(s)")
        entries.append(entry)

    # Track unknown types and values after parsing all lines
    track_unknown_entry_types(found_entry_types, source_file, warning_collector)
    track_unknown_state_values(found_state_values, source_file, warning_collector)

    if unread is not None:
        unread.raise_if_nothing(entries)
    return entries
