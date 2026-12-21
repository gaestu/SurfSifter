"""
Registry parser logic.

Handles parsing of offline registry hives using regipy and rule definitions.
"""

from __future__ import annotations

import codecs
import json
from collections import Counter
import re
import struct
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Dict, List, Any, Optional, Tuple, Union

from core.logging import get_logger
from . import shellbags
from .local_time import local_time_extra, local_value_text
from .names import iter_named_values, key_name
from .shimcache import ShimCacheEntry, parse_appcompatcache

LOGGER = get_logger("extractors.system.registry.parser")


# =============================================================================
# Timestamp Conversion Helpers
# =============================================================================

# Windows FILETIME epoch: January 1, 1601 UTC
# Unix epoch: January 1, 1970 UTC
# Difference in 100-nanosecond intervals
EPOCH_AS_FILETIME = 116444736000000000
HUNDREDS_OF_NS = 10000000


def filetime_to_datetime(filetime: Union[int, bytes]) -> Optional[datetime]:
    """
    Convert Windows FILETIME to datetime.

    FILETIME is a 64-bit value representing 100-nanosecond intervals
    since January 1, 1601 UTC.

    Args:
        filetime: Either an integer FILETIME value or 8 bytes (little-endian)

    Returns:
        datetime object in UTC, or None if conversion fails
    """
    try:
        if isinstance(filetime, bytes):
            if len(filetime) != 8:
                return None
            filetime = struct.unpack('<Q', filetime)[0]

        if filetime == 0:
            return None

        timestamp = (filetime - EPOCH_AS_FILETIME) / HUNDREDS_OF_NS
        return datetime.fromtimestamp(timestamp, tz=timezone.utc)
    except (ValueError, OSError, OverflowError):
        return None


def unix_timestamp_to_datetime(timestamp: int) -> Optional[datetime]:
    """
    Convert Unix timestamp to datetime.

    Args:
        timestamp: Unix timestamp (seconds since 1970-01-01)

    Returns:
        datetime object in UTC, or None if conversion fails
    """
    try:
        if timestamp == 0:
            return None
        return datetime.fromtimestamp(timestamp, tz=timezone.utc)
    except (ValueError, OSError, OverflowError):
        return None


def systemtime_to_datetime(data: bytes) -> Optional[datetime]:
    """
    Convert Windows SYSTEMTIME structure to datetime.

    SYSTEMTIME is a 16-byte structure containing:
        WORD wYear           (2 bytes)
        WORD wMonth          (2 bytes)
        WORD wDayOfWeek      (2 bytes)  - ignored
        WORD wDay            (2 bytes)
        WORD wHour           (2 bytes)
        WORD wMinute         (2 bytes)
        WORD wSecond         (2 bytes)
        WORD wMilliseconds   (2 bytes)

    Used in Windows registry for DateLastConnected, DateCreated in
    NetworkList\\Profiles keys. Windows writes these in the local time of
    the system, not in UTC (#187): the structure holds no zone, and the time
    is returned as read, without a zone. ``local_time`` works out its UTC
    from the time zone rules of the evidence.

    Args:
        data: 16 bytes of SYSTEMTIME structure (little-endian)

    Returns:
        datetime without a zone (the wall time as stored), or None if
        conversion fails
    """
    try:
        if not isinstance(data, bytes) or len(data) != 16:
            return None

        # Unpack 8 WORDs (unsigned 16-bit little-endian)
        year, month, day_of_week, day, hour, minute, second, ms = struct.unpack(
            '<8H', data
        )

        # Validate ranges
        if year < 1601 or year > 3000:
            return None
        if month < 1 or month > 12:
            return None
        if day < 1 or day > 31:
            return None
        if hour > 23 or minute > 59 or second > 59:
            return None

        return datetime(
            year=year,
            month=month,
            day=day,
            hour=hour,
            minute=minute,
            second=second,
            microsecond=ms * 1000,  # milliseconds to microseconds
        )
    except (ValueError, struct.error, OverflowError) as e:
        LOGGER.debug("SYSTEMTIME conversion failed: %s", e)
        return None


def coerce_reg_string(data: bytes) -> Optional[str]:
    """
    Best-effort decode of a registry value returned as raw bytes.

    Some registry values that are semantically REG_SZ / REG_EXPAND_SZ may be
    returned by the underlying parser as raw bytes (e.g. when the value type
    field is REG_NONE or when the cell data is read directly). This helper
    decodes such buffers to a readable string by:

    1. Trying UTF-16-LE up to the first NUL pair (Windows wide string).
    2. Falling back to UTF-8 / latin-1 with NUL-trim.

    Returns None if no printable text can be recovered. The caller is
    responsible for deciding whether to use the decoded string for display.
    """
    if not isinstance(data, bytes) or not data:
        return None

    # Try UTF-16-LE: find first NUL pair on an even boundary.
    try:
        end = len(data)
        for i in range(0, len(data) - 1, 2):
            if data[i] == 0 and data[i + 1] == 0:
                end = i
                break
        if end >= 2:
            text = data[:end].decode("utf-16-le", errors="strict")
            # Require at least one printable char to accept this decode.
            if text and any(ch.isprintable() and not ch.isspace() for ch in text):
                return text
    except (UnicodeDecodeError, ValueError):
        pass

    # Fall back to UTF-8 with NUL trim.
    try:
        text = data.split(b"\x00", 1)[0].decode("utf-8", errors="strict")
        if text and any(ch.isprintable() and not ch.isspace() for ch in text):
            return text
    except UnicodeDecodeError:
        pass

    return None


def format_datetime(dt: Optional[datetime], fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    """
    Format datetime to string.

    Args:
        dt: datetime object or None
        fmt: strftime format string

    Returns:
        Formatted string or empty string if dt is None
    """
    if dt is None:
        return ""
    return dt.strftime(fmt)


@dataclass(slots=True)
class RegistryFinding:
    """Registry finding data structure."""
    detector_id: str
    name: str
    value: str
    confidence: str
    provenance: str
    hive: str
    path: str
    extra_json: str | None = None


# =============================================================================
# What could not be read (#19, #216)
# =============================================================================

@dataclass(slots=True)
class HiveProblem:
    """
    Something in a hive that is there and could not be read, so that
    findings can be missing: ``subject`` names what (for example
    ``Key <path>`` or ``BAM/DAM key <path>``), ``detail`` what happened. The
    caller adds the hive it read.
    """
    subject: str
    detail: str


class HiveOpenError(Exception):
    """regipy could not open the hive file: none of its keys was read. The
    text says why."""


def _report(problems: Optional[List[HiveProblem]], subject: str, detail: str) -> None:
    """
    The one way the parser reports what it could not read: a warning in
    ``processing.log`` and, when the caller passed a list, a ``HiveProblem``
    in it. Several rules can pass the same key, so the list can hold the
    same problem more than once: the ingestion reports each once per hive
    (with a set; a check of the list here would take time that grows with
    the square of the number of problems a crafted hive can give).
    """
    LOGGER.warning("%s: %s", subject, detail)
    if problems is not None:
        problems.append(HiveProblem(subject=subject, detail=detail))


def _key_subject(path: str) -> str:
    """The subject of a report about the key at ``path`` (the walked path)."""
    return f"Key {path}" if path else "The root key"


def _count_of(key, name: str) -> Optional[int]:
    """``subkey_count`` or ``values_count`` of a key record; None when the
    key object has no such number."""
    count = getattr(key, name, None)
    if not isinstance(count, int) or isinstance(count, bool):
        return None
    return count


class _ListRead:
    """
    How far a list of a key (its subkeys or its values) was read: regipy
    hands over nothing, without an error, for a list of subkeys whose
    signature it does not know, and stops without an error at a value record
    it cannot parse; only the count in the key record shows it.
    """
    __slots__ = ("count", "read", "error")

    def __init__(self, count: Optional[int]):
        self.count = count
        self.read = 0
        self.error: Optional[Exception] = None

    def _of(self) -> str:
        return f" of {self.count}" if self.count is not None else ""

    def _short(self) -> bool:
        return self.count is not None and self.read < self.count

    def subkeys_detail(self) -> Optional[str]:
        """What a report of a list of subkeys not read in full says; None
        when it was read in full."""
        if self.error is not None:
            return (
                f"reading the list of its subkeys stopped after {self.read:d}{self._of()} "
                f"({type(self.error).__name__}: {self.error}); the keys below the others "
                f"were not read, and findings below them may be missing"
            )
        if self._short():
            return (
                f"{self.read:d} of its {self.count:d} subkeys could be read; the other "
                f"{self.count - self.read:d} were not read, and findings below them "
                f"may be missing"
            )
        return None

    def values_detail(self) -> Optional[str]:
        """What a report of a list of values not read in full says (the
        texts of BAM/DAM since #19); None when it was read in full."""
        if self.error is not None:
            return (
                f"reading its values stopped after {self.read:d}{self._of()} "
                f"({type(self.error).__name__}: {self.error}); the others were not "
                f"read, and entries among them may be missing"
            )
        if self._short():
            return (
                f"{self.read:d} of its {self.count:d} values could be read; the other "
                f"{self.count - self.read:d} were not read, and entries among them "
                f"may be missing"
            )
        return None


def _iter_subkeys_counted(key, listing: _ListRead):
    """
    The subkeys of ``key`` as regipy hands them over, counted in
    ``listing``; what regipy raises ends the iteration and is kept in
    ``listing.error``.
    """
    try:
        subkeys = key.iter_subkeys()
        if subkeys is None:
            return
        for subkey in subkeys:
            listing.read += 1
            yield subkey
    except Exception as e:
        listing.error = e


def _read_each_value(
    key,
    subject: str,
    problems: Optional[List[HiveProblem]],
    handle: Callable[[Any, Optional[str]], None],
) -> None:
    """
    Every value of ``key`` (read whole, ``trim_values=False``, #219) with its
    name as the hive stores it (``names.iter_named_values``, #213) to
    ``handle(value, name)``.

    A value whose handling raises is reported and the others are read. When
    regipy hands over fewer values than the key has (it stops at a value
    record it cannot read, skips a value whose large data it cannot read or
    whose data type is 0x200000) or reading the list raises, the values
    handed over are kept and that is reported.
    """
    listing = _ListRead(_count_of(key, "values_count"))
    try:
        for val, val_name in iter_named_values(key, trim_values=False):
            listing.read += 1
            try:
                handle(val, val_name)
            except Exception as e:
                _report(
                    problems, subject,
                    f"value {val_name!r} could not be processed "
                    f"({type(e).__name__}: {e}); no row was made for it",
                )
    except Exception as e:
        listing.error = e
    detail = listing.values_detail()
    if detail:
        _report(problems, subject, detail)


class _NamedValues:
    """
    Values of a key looked up by name with ``key.get_value``, as before
    #216. regipy's ``get_value`` returns None for a value that is not in the
    key and also when it stopped reading the key's values before it: the
    first time a value is missing (or ``get_value`` raises), the key's list
    of values is read once with ``_read_each_value``, which reports a list
    that cannot be read in full.
    """

    def __init__(self, key, subject: str, problems: Optional[List[HiveProblem]]):
        self._key = key
        self._subject = subject
        self._problems = problems
        self._checked = False

    def _check_list(self) -> None:
        if not self._checked:
            self._checked = True
            _read_each_value(self._key, self._subject, self._problems, lambda _v, _n: None)

    def get(self, name: str) -> Any:
        """The data of the value ``name`` (``key.get_value(name)``); None
        when it is not there or could not be read."""
        try:
            value = self._key.get_value(name)
        except Exception as e:
            LOGGER.debug("Value %r of %s could not be read: %s", name, self._subject, e)
            value = None
        if value is None:
            self._check_list()
        return value

    def read(self, name: str) -> Tuple[Any, Optional[bytes]]:
        """
        ``(data, inline)`` of the value ``name`` as ``_value_data`` gives
        them; ``(None, None)`` when it is not there or could not be read.

        ``get_value`` hands over the data without the value's type. Data of
        at most 4 bytes kept in the value record arrives as a number (#244):
        only for a number, the value is looked up again in the key's values
        the way ``get_value`` finds it (the first of that name), to learn
        its type. A number whose value is not found again stays the number.
        """
        data = self.get(name)
        if not isinstance(data, int) or isinstance(data, bool):
            return data, None
        try:
            for val in self._key.iter_values(trim_values=False):
                if getattr(val, "name", None) == name:
                    return _value_data(val)
        except Exception as e:
            LOGGER.debug("Type of value %r of %s could not be read: %s", name, self._subject, e)
        return data, None


def _report_values_without_row(
    problems: Optional[List[HiveProblem]],
    subject: str,
    what: str,
    reasons: "Counter[str]",
) -> None:
    """Values of a key that are there and gave no row because their data
    cannot be read as ``what``: one report per key, with the count of each
    reason."""
    total = sum(reasons.values())
    if not total:
        return
    listed = "; ".join(f"{reason}: {count:d}" for reason, count in sorted(reasons.items()))
    _report(
        problems, subject,
        f"{total:d} of its values could not be read as {what} ({listed}); "
        f"no rows were made for them",
    )


def _get_key_robust(hive, path: str, problems: Optional[List[HiveProblem]] = None):
    """
    Robustly get a registry key, handling path separators and case sensitivity.

    Args:
        hive: RegistryHive object
        path: Path string (e.g. "Microsoft\\Windows\\CurrentVersion")
        problems: Optional list for what could not be read (``HiveProblem``)

    Returns:
        RegistryKey object

    Raises:
        ValueError: If key not found. When a list of subkeys on the way
            could not be read in full and the key was not among the subkeys
            read, that is reported first (``_report``); a key that is not
            in a list read in full is not reported.

    Note:
        The key is found by a walk from the root, part by part, without
        regard to case. regipy's ``hive.get_key()`` is not used: it takes a
        path to start with ``\\`` and drops the first part of one that does
        not, so that ``Local Settings\\Software\\...`` gave the key
        ``Software\\...`` of the root when the hive has one (#17; before,
        it was asked first and the walk came after it failed, which it did
        for every path of the rules unless the rest of the path was a key),
        and it silently redirects ``WOW6432Node`` to the non-WOW path
        (mimicking Windows WOW64 redirection), which is incorrect for
        forensics.
    """
    # Normalize path separators
    path = path.replace("/", "\\")

    parts = [p for p in path.split("\\") if p]
    current_key = hive.root
    walked: List[str] = []

    for part in parts:
        found = None
        seen: List[str] = []
        listing = _ListRead(_count_of(current_key, "subkey_count"))
        for subkey in _iter_subkeys_counted(current_key, listing):
            name = key_name(subkey)
            if name.lower() == part.lower():
                found = subkey
                break
            if len(seen) <= 10:
                seen.append(name)

        if found is None:
            detail = listing.subkeys_detail()
            if detail:
                # The key may be among the subkeys that could not be read
                _report(problems, _key_subject("\\".join(walked)), detail)
                raise ValueError(
                    f"Key not found: {path} (failed at '{part}'): the list of "
                    f"subkeys could not be read in full"
                )
            # Detailed error for debugging (at most 10 names)
            avail_str = ", ".join(seen[:10]) + ("..." if len(seen) > 10 else "")
            raise ValueError(f"Key not found: {path} (failed at '{part}'). Available: {avail_str}")

        current_key = found
        walked.append(key_name(found))

    return current_key


def _resolve_wildcard_path(
    hive, path_pattern: str, problems: Optional[List[HiveProblem]] = None,
) -> List[tuple]:
    """
    Resolve a registry path pattern that may contain wildcards (*) at any position.

    Supports patterns like:
    - "Software\\Microsoft\\...\\UserAssist\\*\\Count" (mid-path wildcard)
    - "Software\\...\\Uninstall\\*" (trailing wildcard)
    - "Software\\Some\\Exact\\Path" (no wildcard)

    Each * expands to all subkeys at that level. Multiple wildcards are supported.

    Args:
        hive: RegistryHive object
        path_pattern: Path pattern with optional * wildcards
        problems: Optional list for what could not be read (``HiveProblem``)

    Returns:
        List of (resolved_path_str, key_object) tuples

    A key that is not in the hive is left out without a report. A list of
    subkeys on the way that cannot be read in full is reported when the keys
    the pattern looks for may be among the subkeys not read: always at a
    ``*``; at an exact part when the part was not among the subkeys read
    (the walk stops at the part it looks for, as regipy's does).
    """
    parts = [p for p in path_pattern.replace("/", "\\").split("\\") if p]

    if "*" not in parts:
        # No wildcards — resolve directly
        try:
            key = _get_key_robust(hive, path_pattern, problems)
            return [(path_pattern, key)]
        except ValueError as e:
            # Not in the hive, or reported by _get_key_robust
            LOGGER.debug("Failed to get key %s: %s", path_pattern, e)
            return []
        except Exception as e:
            _report(
                problems, _key_subject(path_pattern),
                f"could not be found ({type(e).__name__}: {e}); findings of it "
                f"may be missing",
            )
            return []

    # Recursive expansion of wildcards
    results: List[tuple] = []
    try:
        _expand_wildcard_parts(hive.root, parts, 0, [], results, problems)
    except Exception as e:
        # The keys found up to here are kept
        _report(
            problems, f"Keys of the pattern {path_pattern}",
            f"could not be walked in full ({type(e).__name__}: {e}); findings "
            f"below them may be missing",
        )
    return results


def _expand_wildcard_parts(
    current_key,
    parts: List[str],
    index: int,
    path_acc: List[str],
    results: List[tuple],
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Recursively expand wildcard parts in a registry path.

    Args:
        current_key: Current registry key object
        parts: List of path components (some may be '*')
        index: Current index into parts
        path_acc: Accumulated resolved path components
        results: Output list of (path_str, key) tuples
        problems: Optional list for what could not be read (see
            ``_resolve_wildcard_path``)
    """
    if index >= len(parts):
        # All parts resolved — add the current key
        results.append(("\\".join(path_acc), current_key))
        return

    part = parts[index]
    listing = _ListRead(_count_of(current_key, "subkey_count"))

    if part == "*":
        # Expand: iterate all subkeys at this level; the subkeys that could
        # be read are walked
        for subkey in _iter_subkeys_counted(current_key, listing):
            _expand_wildcard_parts(
                subkey, parts, index + 1,
                path_acc + [key_name(subkey)], results, problems,
            )
        detail = listing.subkeys_detail()
        if detail:
            _report(problems, _key_subject("\\".join(path_acc)), detail)
    else:
        # Exact match: case-insensitive lookup
        found = None
        for subkey in _iter_subkeys_counted(current_key, listing):
            if key_name(subkey).lower() == part.lower():
                found = subkey
                break

        if found is not None:
            _expand_wildcard_parts(
                found, parts, index + 1,
                path_acc + [key_name(found)], results, problems,
            )
        else:
            detail = listing.subkeys_detail()
            if detail:
                # The part may be among the subkeys that could not be read
                _report(problems, _key_subject("\\".join(path_acc)), detail)
            else:
                LOGGER.debug(
                    "Key part '%s' not found under %s", part, "\\".join(path_acc) or "(root)"
                )


def process_hive_file(
    hive_path: Path,
    target: Dict[str, Any],
    problems: Optional[List[HiveProblem]] = None,
) -> List[RegistryFinding]:
    """
    Process a local hive file against a target definition.

    Args:
        hive_path: Path to the local hive file
        target: Target definition from rules
        problems: Optional list; what is in the hive and could not be read
            (a key, a list of subkeys, a list of values, a value) is
            appended to it as a ``HiveProblem`` (``_report``). A key that is
            not in the hive is not reported.

    Returns:
        List of RegistryFinding objects: what could be read, also when
        problems were reported

    Raises:
        HiveOpenError: regipy could not open the hive
    """
    try:
        from regipy.registry import RegistryHive  # type: ignore
    except ImportError:
        LOGGER.error("regipy not installed")
        return []

    findings: List[RegistryFinding] = []

    try:
        hive = RegistryHive(str(hive_path))
    except Exception as e:
        LOGGER.warning("Hive %s could not be opened: %s", hive_path, e)
        raise HiveOpenError(f"{type(e).__name__}: {e}") from e

    try:
        for action in target.get("actions", []):
            if action.get("type") != "registry_reader":
                continue

            # Process keys
            for key_def in action.get("keys", []):
                key_path_pattern = key_def.get("path")
                if not key_path_pattern:
                    continue

                # Resolve wildcard patterns into concrete key paths
                resolved_paths = _resolve_wildcard_path(hive, key_path_pattern, problems)

                for resolved_path, resolved_key in resolved_paths:
                    try:
                        _process_registry_key(
                            resolved_key,
                            key_def,
                            target,
                            action,
                            str(hive_path),
                            findings,
                            resolved_path,
                            problems=problems,
                        )
                    except Exception as e:
                        _report(
                            problems, _key_subject(resolved_path),
                            f"could not be read ({type(e).__name__}: {e}); findings "
                            f"of it may be missing",
                        )

    except Exception as e:
        # The findings read up to here are kept
        _report(
            problems, "The analysis",
            f"stopped ({type(e).__name__}: {e}); findings of the keys after it "
            f"may be missing",
        )

    return findings


# Registry types whose data an ``extract_all_values`` key stores as hex
# (regipy 5.2.0 hands the data of each of these over as it does for
# REG_BINARY)
_BINARY_VALUE_TYPES = frozenset({
    "REG_BINARY",
    "REG_NONE",
    "REG_RESOURCE_LIST",
    "REG_RESOURCE_REQUIREMENTS_LIST",
})


def _process_registry_key(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
):
    """
    Process a single registry key and extract values. What is in the key
    and cannot be read is reported to ``problems`` (see
    ``process_hive_file``).
    """

    # Dispatch to custom handler if specified
    handler_name = key_def.get("custom_handler")
    if handler_name:
        handler = CUSTOM_HANDLERS.get(handler_name)
        if handler:
            handler(
                key, key_def, target, action, hive_path, findings, key_path_str,
                problems=problems,
            )
            return
        LOGGER.warning("Unknown custom handler: %s", handler_name)

    # Check if we need to extract specific values
    values_to_check = key_def.get("values", [])
    subject = _key_subject(key_path_str)

    # Check if this is a software entry (Uninstall key) - extract full metadata
    if key_def.get("extract_software_entry"):
        _process_software_entry(
            key, key_def, target, action, hive_path, findings, key_path_str,
            problems=problems,
        )
        return

    # Check if we need to extract all values (e.g. Run keys)
    if key_def.get("extract_all_values"):
        def all_values_entry(val, val_name) -> None:
            # Data of at most 4 bytes kept in the value record is read from
            # those 4 bytes, not stored as regipy's number (#244)
            val_content, inline = _value_data(val)

            if isinstance(val_content, bytes) and str(
                getattr(val, "value_type", "")
            ) in _BINARY_VALUE_TYPES:
                # Binary data is stored as hex, whole: what the row held
                # before #219 for data of at most 128 bytes
                display_content = val_content.hex()
                raw_for_json = display_content
            elif isinstance(val_content, bytes):
                decoded = coerce_reg_string(val_content)
                display_content = decoded if decoded is not None else val_content.hex()
                raw_for_json = val_content.hex()
            else:
                display_content = val_content
                raw_for_json = val_content

            findings.append(RegistryFinding(
                detector_id=target.get("name"),
                name=key_def.get("indicator", target.get("name")),
                value=str(display_content),
                confidence=str(key_def.get("confidence", 1.0)),
                provenance=action.get("provenance", "registry"),
                hive=hive_path,
                path=f"{key_path_str}\\{val_name}",
                extra_json=json.dumps({
                    "type": key_def.get("indicator"),
                    "value_name": val_name,
                    "raw_value": raw_for_json,
                    "key_last_modified": str(key.header.last_modified),
                    **_inline_extra(inline),
                }, default=str)
            ))

        # trim_values=False (in _read_each_value): regipy hands binary data
        # over as bytes and a text whole; by default it cuts binary data
        # after 128 bytes (as hex text) and a text after 256 characters (#219)
        _read_each_value(key, subject, problems, all_values_entry)
        return

    # If no values specified, maybe we just want to flag the key existence?
    if not values_to_check and key_def.get("extract"):
        # Just flag the key
        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=key_def.get("indicator", target.get("name")),
            value=key_name(key),
            confidence=str(key_def.get("confidence", 1.0)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=key_path_str,
            extra_json=json.dumps({"timestamp": str(key.header.last_modified)})
        ))
        return

    # A value that is missing because the key's list of values cannot be
    # read in full is reported (#216)
    key_values = _NamedValues(key, subject, problems)

    for val_def in values_to_check:
        val_name = val_def.get("name")
        val_regex = val_def.get("regex")

        # Data of at most 4 bytes kept in the value record is read from those
        # 4 bytes, not taken as regipy's number (#244)
        registry_value, inline = key_values.read(val_name)

        if registry_value is None:
            continue

        value_content = registry_value
        display_value = value_content  # Human-readable display value
        extra_data = _inline_extra(inline)  # Additional metadata for extra_json

        # Regex check (against the text read)
        if val_regex:
            if not re.match(val_regex, str(value_content)):
                continue

        # Type conversion for timestamps and special types
        value_type = val_def.get("type")

        if value_type == "unix_timestamp":
            # Unix timestamp (seconds since 1970)
            try:
                if isinstance(value_content, int):
                    dt = unix_timestamp_to_datetime(value_content)
                    if dt:
                        display_value = format_datetime(dt)
                        extra_data["timestamp_utc"] = dt.isoformat()
            except Exception:
                pass

        elif value_type == "filetime":
            # Windows FILETIME (100-ns intervals since 1601)
            try:
                dt = filetime_to_datetime(value_content)
                if dt:
                    display_value = format_datetime(dt)
                    extra_data["timestamp_utc"] = dt.isoformat()
            except Exception:
                pass

        elif value_type == "filetime_bytes":
            # FILETIME stored as raw bytes (e.g., ShutdownTime)
            try:
                if isinstance(value_content, bytes) and len(value_content) == 8:
                    dt = filetime_to_datetime(value_content)
                    if dt:
                        display_value = format_datetime(dt)
                        extra_data["timestamp_utc"] = dt.isoformat()
            except Exception:
                pass

        elif value_type == "systemtime_bytes":
            # SYSTEMTIME stored as raw 16 bytes (e.g., DateLastConnected,
            # DateCreated), in the local time of the system: stored as read,
            # its UTC is worked out at ingestion when the time zone of the
            # system is known (local_time.add_utc_to_local_times, #187)
            try:
                if isinstance(value_content, bytes) and len(value_content) == 16:
                    dt = systemtime_to_datetime(value_content)
                    if dt:
                        extra_data.update(local_time_extra(dt))
                        display_value = local_value_text(
                            dt, extra_data["timestamp_utc_missing"]
                        )
                    else:
                        # Keep raw hex representation for debugging
                        display_value = value_content.hex()
            except Exception:
                pass

        elif value_type == "profile_path":
            # Extract username from profile path (e.g., C:\Users\HP -> HP)
            try:
                if isinstance(value_content, str):
                    # Normalize path and extract username
                    path_str = value_content.replace("/", "\\")
                    parts = path_str.rstrip("\\").split("\\")
                    username = parts[-1] if parts else value_content
                    display_value = username
                    extra_data["profile_path"] = value_content
                    extra_data["username"] = username
            except Exception:
                pass

        # Generic safety net: if we still have raw bytes for a value with no
        # bytes-aware type handler, attempt to decode it as a Windows wide
        # string. Otherwise str(bytes) would emit a Python "b'\\x00...'" repr
        # into the report (see TimeZoneKeyName regression).
        if isinstance(display_value, bytes) and value_type not in {
            "filetime_bytes", "systemtime_bytes",
        }:
            decoded = coerce_reg_string(display_value)
            if decoded is not None:
                display_value = decoded
            else:
                # No readable text — fall back to a hex preview rather than
                # the bytes repr.
                display_value = display_value.hex()

        # Build extra_json with all metadata
        extra_json_data = {
            "type": val_def.get("indicator"),  # Semantic type
            "raw_value": (
                value_content
                if not isinstance(value_content, bytes)
                else value_content.hex()
            ),
            "key_last_modified": str(key.header.last_modified),
            **extra_data,  # Include any additional type-specific data
        }

        # Create finding
        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=val_def.get("indicator", target.get("name")),
            value=str(display_value),
            confidence=str(val_def.get("confidence", 1.0)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=f"{key_path_str}\\{val_name}",
            extra_json=json.dumps(extra_json_data, default=str)
        ))


# =============================================================================
# Software Entry Processing (Uninstall Keys)
# =============================================================================

# Registry values to extract for installed software
SOFTWARE_FIELDS = [
    "DisplayName",
    "Publisher",
    "DisplayVersion",
    "InstallDate",
    "InstallLocation",
    "InstallSource",
    "UninstallString",
    "EstimatedSize",
    "URLInfoAbout",
    "Comments",
]

# Forensically interesting software patterns (case-insensitive)
FORENSIC_SOFTWARE_PATTERNS = [
    "deep freeze",
    "faronics",
    "shadow defender",
    "reboot restore",
    "rollback rx",
    "time freeze",
    "toolwiz time freeze",
    "returnil",
    "steadystate",
    "ccleaner",
    "evidence eliminator",
    "privazer",
    "bleachbit",
]


def _process_software_entry(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process a software Uninstall key and extract full metadata.

    Extracts DisplayName, Publisher, Version, InstallDate, InstallLocation, etc.
    and stores them as a single finding with correlated extra_json.

    Args:
        key: Registry key object (the specific software subkey)
        key_def: Key definition from rules
        target: Target definition
        action: Action configuration
        hive_path: Path to the hive file
        findings: List to append findings to
        key_path_str: Full registry path string
        problems: Optional list for what could not be read; a value that is
            missing because the key's list of values cannot be read in full
            is reported (#216)
    """
    named_values = _NamedValues(key, _key_subject(key_path_str), problems)

    # Collect all software metadata from this key
    software_data: Dict[str, Any] = {
        "registry_key": key_name(key),  # The Uninstall subkey name (e.g., "Google Chrome")
        "key_last_modified": str(key.header.last_modified),
    }

    display_name = None
    # Hive value name -> hex of the 4 bytes of its value record, for each
    # field read from them (#244)
    inline_values: Dict[str, str] = {}

    try:
        for field_name in SOFTWARE_FIELDS:
            try:
                # Data of at most 4 bytes kept in the value record is read
                # from those 4 bytes, which are kept per value (#244)
                value, inline = named_values.read(field_name)
                if inline is not None:
                    inline_values[field_name] = inline.hex()
                if value is not None:
                    # Convert to appropriate type
                    if field_name == "EstimatedSize":
                        # Size in KB: a number (REG_DWORD) or a text of
                        # digits. Anything else (binary data, read as hex
                        # since #244) is kept as read, not as a size
                        if (
                            isinstance(value, int) and not isinstance(value, bool)
                        ) or (isinstance(value, str) and value.isascii() and value.isdigit()):
                            software_data["size_kb"] = value
                        else:
                            software_data["estimated_size_raw"] = (
                                value.hex() if isinstance(value, bytes) else str(value)
                            )
                    elif field_name == "InstallDate":
                        # YYYYMMDD format - parse if valid
                        software_data["install_date"] = str(value)
                        if len(str(value)) == 8:
                            try:
                                # Format as YYYY-MM-DD for readability
                                date_str = str(value)
                                software_data["install_date_formatted"] = (
                                    f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}"
                                )
                            except Exception:
                                pass
                    elif field_name == "DisplayName":
                        display_name = str(value)
                        software_data["name"] = display_name
                    elif field_name == "Publisher":
                        software_data["publisher"] = str(value)
                    elif field_name == "DisplayVersion":
                        software_data["version"] = str(value)
                    elif field_name == "InstallLocation":
                        software_data["install_location"] = str(value)
                    elif field_name == "InstallSource":
                        software_data["install_source"] = str(value)
                    elif field_name == "UninstallString":
                        software_data["uninstall_command"] = str(value)
                    elif field_name == "URLInfoAbout":
                        software_data["url"] = str(value)
                    elif field_name == "Comments":
                        software_data["comments"] = str(value)
            except Exception:
                continue
    except Exception as e:
        LOGGER.debug("Error reading software values from %s: %s", key_path_str, e)

    # Skip entries without DisplayName (likely orphan/system entries)
    if not display_name:
        return

    if inline_values:
        # regipy does not hand over how many of the 4 bytes are data
        software_data["data_inline_values"] = inline_values

    # Check for forensically interesting software
    is_forensic = False
    forensic_category = None
    display_name_lower = display_name.lower()
    publisher_lower = software_data.get("publisher", "").lower()

    for pattern in FORENSIC_SOFTWARE_PATTERNS:
        if pattern in display_name_lower or pattern in publisher_lower:
            is_forensic = True
            if "freeze" in pattern or "rollback" in pattern or "restore" in pattern:
                forensic_category = "system_restore"
            elif "cleaner" in pattern or "eliminator" in pattern or "privazer" in pattern or "bleachbit" in pattern:
                forensic_category = "anti_forensic"
            else:
                forensic_category = "forensic_interest"
            break

    if is_forensic:
        software_data["forensic_interest"] = True
        software_data["forensic_category"] = forensic_category

    # Determine if this is a 32-bit app on 64-bit Windows
    if "WOW6432Node" in key_path_str:
        software_data["architecture"] = "32-bit"

    # Create the finding
    findings.append(RegistryFinding(
        detector_id=target.get("name"),
        name=key_def.get("indicator", "system:installed_software"),
        value=display_name,
        confidence=str(key_def.get("confidence", 1.0)),
        provenance=action.get("provenance", "registry"),
        hive=hive_path,
        path=key_path_str,
        extra_json=json.dumps(software_data, default=str)
    ))


# =============================================================================
# Custom Handler Functions
# =============================================================================

def _process_typed_urls(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process IE/Legacy Edge TypedURLs key.

    Correlates URL values with timestamps from the sibling TypedURLsTime key.
    Each value (url1, url2, ...) has a matching FILETIME timestamp.

    A list of values of either key that cannot be read in full, and a list
    of subkeys on the way to TypedURLsTime that cannot be read in full, are
    reported to ``problems``; a TypedURLsTime that is not in the hive is not.
    """
    # Read URL values (whole: by default regipy cuts a text after 256
    # characters, #219)
    url_values: Dict[str, str] = {}
    # Value name -> the 4 bytes of its value record, for a URL read from
    # them (data of at most 4 bytes, #244)
    url_inline: Dict[str, bytes] = {}

    def url_entry(val, val_name) -> None:
        if val_name and val_name.lower() != "(default)":
            data, inline = _value_data(val)
            url_values[val_name] = str(data)
            if inline is not None:
                url_inline[val_name] = inline

    _read_each_value(key, _key_subject(key_path_str), problems, url_entry)

    # Try to read sibling TypedURLsTime key for timestamps
    timestamps: Dict[str, Optional[datetime]] = {}
    # Navigate to the parent and find TypedURLsTime
    time_key_path = key_path_str.rsplit("\\", 1)[0] + "\\TypedURLsTime"
    time_key = None
    try:
        from regipy.registry import RegistryHive  # type: ignore
        # The hive is already open; use _get_key_robust to find the sibling
        # We need to get the hive object — reconstruct from hive_path
        hive = RegistryHive(hive_path)
        time_key = _get_key_robust(hive, time_key_path, problems)
    except ValueError as e:
        # Not in the hive, or reported by _get_key_robust
        LOGGER.debug("TypedURLsTime not available: %s", e)
    except Exception as e:
        _report(
            problems, _key_subject(time_key_path),
            f"could not be read ({type(e).__name__}: {e}); the URLs are stored "
            f"without their times",
        )

    if time_key is not None:
        def time_entry(val, val_name) -> None:
            # The FILETIME arrives as 8 bytes, not as hex text (#219)
            if val_name and isinstance(val.value, bytes) and len(val.value) == 8:
                timestamps[val_name] = filetime_to_datetime(val.value)

        _read_each_value(time_key, _key_subject(time_key_path), problems, time_entry)

    # Create findings for each URL
    for val_name, url in url_values.items():
        timestamp = timestamps.get(val_name)
        extra_data = {
            "type": key_def.get("indicator", "browser:typed_url"),
            "url": url,
            "value_name": val_name,
            "key_last_modified": str(key.header.last_modified),
        }
        if timestamp:
            extra_data["timestamp_utc"] = timestamp.isoformat()
        extra_data.update(_inline_extra(url_inline.get(val_name)))

        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=key_def.get("indicator", "browser:typed_url"),
            value=url,
            confidence=str(key_def.get("confidence", 0.85)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=f"{key_path_str}\\{val_name}",
            extra_json=json.dumps(extra_data, default=str),
        ))


def _process_recent_docs_extension(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process RecentDocs per-extension key (e.g., .jpg, .png).

    Each numbered value (0, 1, 2, ...) contains binary data with a
    UTF-16LE null-terminated filename followed by shell item data.

    A list of values that cannot be read in full, a value that cannot be
    processed, and the values whose data gives no file name (not binary,
    shorter than 4 bytes, an empty name or one without its terminator;
    counted) are reported to ``problems``.
    """
    # Determine the extension from the key path
    name_of_key = key_name(key)
    extension = name_of_key if name_of_key.startswith(".") else ""
    subject = _key_subject(key_path_str)
    without_row: Counter = Counter()

    def recent_doc_entry(val, val_name) -> None:
        # Skip MRUListEx (the ordering value) and (Default)
        if val_name and val_name.lower() in ("(default)", "mrulistex"):
            return

        if _inline_data(val) is not None:
            reason = "data of at most 4 bytes, kept in the value record"
        elif not isinstance(val.value, bytes):
            reason = "data not binary"
        elif len(val.value) < 4:
            reason = "data shorter than 4 bytes"
        else:
            reason = None
        if reason:
            without_row[reason] += 1
            return

        # Extract filename: UTF-16LE null-terminated string at start of binary data
        name_bytes = _utf16le_name_bytes(val.value)
        if name_bytes is None:
            reason = "no file name before the terminator, or no terminator"
            without_row[reason] += 1
            return
        filename, valid = _decode_utf16le(name_bytes)

        extra_data = {
            "type": key_def.get("indicator", "recent_documents:image"),
            "filename": filename,
            "extension": extension,
            "MRU_position": val_name,
            "key_last_modified": str(key.header.last_modified),
        }
        if not valid:
            # Kept with U+FFFD in place of what cannot be decoded, and
            # the stored bytes (#219)
            extra_data["text_not_valid_utf16"] = True
            extra_data["filename_hex"] = name_bytes.hex()

        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=key_def.get("indicator", "recent_documents:image"),
            value=filename,
            confidence=str(key_def.get("confidence", 0.75)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=f"{key_path_str}\\{val_name}",
            extra_json=json.dumps(extra_data, default=str),
        ))

    # trim_values=False (in _read_each_value): the data arrives as bytes,
    # not as hex text cut after 128 bytes (#219)
    _read_each_value(key, subject, problems, recent_doc_entry)
    _report_values_without_row(problems, subject, "file names", without_row)


def _decode_utf16le(raw: bytes) -> Tuple[str, bool]:
    """
    ``raw`` decoded as UTF-16LE, and whether it is valid UTF-16. Windows
    does not check the UTF-16 of value data: what cannot be decoded (a lone
    surrogate, an odd last byte) becomes U+FFFD and the second item is
    False, so that the text is kept and marked rather than left out (#219).
    """
    try:
        return raw.decode("utf-16-le"), True
    except UnicodeDecodeError:
        return raw.decode("utf-16-le", errors="replace"), False


def _utf16le_name_bytes(data: bytes) -> Optional[bytes]:
    """
    The bytes of the UTF-16LE null-terminated name at the start of ``data``,
    without the terminator (0x00 0x00 on a 2-byte boundary); None when the
    name is empty or has no terminator.
    """
    for i in range(0, len(data) - 1, 2):
        if data[i] == 0 and data[i + 1] == 0:
            return data[:i] if i else None
    return None


def _extract_utf16le_filename(data: bytes) -> Optional[str]:
    """
    Extract a UTF-16LE null-terminated filename from binary data.

    The filename is at the start of the value data, terminated by a
    UTF-16LE null character (0x00 0x00 on a 2-byte boundary).

    Args:
        data: Raw binary value data

    Returns:
        Decoded filename string (U+FFFD for what is not valid UTF-16), or
        None if the name is empty or has no terminator
    """
    try:
        name_bytes = _utf16le_name_bytes(data)
        if name_bytes is None:
            return None
        return _decode_utf16le(name_bytes)[0]
    except (UnicodeDecodeError, IndexError):
        return None


# Types whose data of at most 4 bytes regipy 5.2.0 hands over as the number
# made of the 4-byte data field of the value record (``vk.data_offset``);
# for another type (REG_DWORD, REG_QWORD) a number is the value itself
_INLINE_FIELD_TYPES = frozenset({"REG_BINARY", "REG_NONE", "REG_SZ", "REG_EXPAND", "REG_EXPAND_SZ"})


def _inline_data(val) -> Optional[bytes]:
    """
    The 4 bytes of the value record of a value whose data the hive keeps in
    the record itself (at most 4 bytes): regipy hands such data of the types
    of ``_INLINE_FIELD_TYPES`` over as the number made of that 4-byte field
    (little-endian), not as bytes. None when the value is no such number.
    How many of the 4 bytes are data is not handed over.
    """
    data = getattr(val, "value", None)
    if (
        isinstance(data, int) and not isinstance(data, bool)
        and 0 <= data <= 0xFFFFFFFF
        and str(getattr(val, "value_type", "")) in _INLINE_FIELD_TYPES
    ):
        return data.to_bytes(4, "little")
    return None


# The text types of ``_INLINE_FIELD_TYPES`` (regipy decodes their data as text)
_INLINE_TEXT_TYPES = frozenset({"REG_SZ", "REG_EXPAND", "REG_EXPAND_SZ"})


def _inline_text(inline: bytes) -> Tuple[str, bool]:
    """
    The text of the 4 bytes of a value record: UTF-16LE up to the first
    terminator (0x00 0x00 on a 2-byte boundary), all 4 bytes when there is
    none; an empty string when the terminator comes first. The second item
    is False when the text is not valid UTF-16 (U+FFFD in its place, #219).
    """
    end = len(inline)
    for i in range(0, len(inline) - 1, 2):
        if inline[i] == 0 and inline[i + 1] == 0:
            end = i
            break
    return _decode_utf16le(inline[:end])


def _value_data(val) -> Tuple[Any, Optional[bytes]]:
    """
    ``(data, inline)`` of a value as regipy hands it over (``val.value``,
    ``val.value_type``). Data of at most 4 bytes that the hive keeps in the
    value record and regipy hands over as a number (``_inline_data``) is read
    from those 4 bytes (#244): a text (``REG_SZ``, ``REG_EXPAND_SZ``) as the
    text up to its terminator (``_inline_text``), binary data (``REG_BINARY``,
    ``REG_NONE``) as the hex of the 4 bytes; ``inline`` is then the 4 bytes.
    How many of them are data is not handed over. Any other value gives
    ``(val.value, None)``: a ``REG_DWORD`` or ``REG_QWORD`` stays its number.
    """
    inline = _inline_data(val)
    if inline is None:
        return getattr(val, "value", None), None
    if str(getattr(val, "value_type", "")) in _INLINE_TEXT_TYPES:
        return _inline_text(inline)[0], inline
    return inline.hex(), inline


def _inline_extra(inline: Optional[bytes]) -> Dict[str, Any]:
    """The keys of ``extra_json`` of a row whose value was read from the 4
    bytes of its value record (``data_inline``, ``data_inline_hex``, as
    #216 names them); none for any other row."""
    if inline is None:
        return {}
    return {"data_inline": True, "data_inline_hex": inline.hex()}


def _process_word_wheel_query(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process Windows Explorer WordWheelQuery (search box history).

    Each numbered value (0, 1, 2, ...) is a UTF-16LE encoded search term
    with a null terminator. Data of at most 4 bytes (a search for one
    letter: the letter and the terminator) is kept in the value record and
    handed over by regipy as a number: the term is read from those 4 bytes
    and the row has ``data_inline`` true (#216).

    A list of values that cannot be read in full, a value that cannot be
    processed, and the values whose data is neither binary, nor text, nor
    kept in the value record (counted) are reported to ``problems``. A value
    whose term is empty gives no row and is not reported.
    """
    subject = _key_subject(key_path_str)
    without_row: Counter = Counter()

    def search_entry(val, val_name) -> None:
        # Skip MRUListEx and (Default)
        if val_name and val_name.lower() in ("(default)", "mrulistex"):
            return

        search_term = None
        term_bytes: Optional[bytes] = None
        term_valid = True
        data = val.value
        inline = _inline_data(val)
        if inline is not None:
            data = inline
        if isinstance(data, bytes):
            # UTF-16LE encoded with null terminator: strip the trailing
            # null characters (2 bytes each) and decode. Data of an odd
            # length is not valid UTF-16: its last byte is left out and
            # the term is marked (#219)
            term_bytes = data
            odd = len(term_bytes) % 2 == 1
            end = len(term_bytes) - 1 if odd else len(term_bytes)
            while end >= 2 and term_bytes[end - 2:end] == b'\x00\x00':
                end -= 2
            search_term, term_valid = _decode_utf16le(term_bytes[:end])
            if odd:
                term_valid = False
        elif isinstance(data, str):
            search_term = data
        else:
            reason = "data neither binary nor text"
            without_row[reason] += 1
            return

        if not search_term:
            return

        extra_data = {
            "type": key_def.get("indicator", "user_activity:explorer_search"),
            "search_term": search_term,
            "MRU_position": val_name,
            "key_last_modified": str(key.header.last_modified),
        }
        if inline is not None:
            # Read from the 4 bytes of the value record, which are kept:
            # how many of them are data is not known (#216)
            extra_data.update(_inline_extra(inline))
        if not term_valid and term_bytes is not None:
            # Kept with U+FFFD in place of what cannot be decoded, and
            # the value's data as stored (#219)
            extra_data["text_not_valid_utf16"] = True
            extra_data["search_term_hex"] = term_bytes.hex()

        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=key_def.get("indicator", "user_activity:explorer_search"),
            value=search_term,
            confidence=str(key_def.get("confidence", 0.80)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=f"{key_path_str}\\{val_name}",
            extra_json=json.dumps(extra_data, default=str),
        ))

    # trim_values=False (in _read_each_value): the data arrives as bytes,
    # not as hex text cut after 128 bytes, which was stored as the search
    # term (#219)
    _read_each_value(key, subject, problems, search_entry)
    _report_values_without_row(problems, subject, "search terms", without_row)


# Forensically interesting patterns in UserAssist decoded paths
# Order matters: more specific patterns (tor, wiping) before generic (browser)
USERASSIST_FORENSIC_PATTERNS = [
    ("tor", ["tor browser", "torbrowser"]),
    ("wiping_tool", ["ccleaner", "bleachbit", "privazer", "evidence eliminator", "eraser"]),
    ("encryption", ["veracrypt", "truecrypt", "bitlocker", "gpg4win", "axcrypt"]),
    ("privacy", ["vpn", "protonvpn", "nordvpn", "windscribe", "mullvad"]),
    ("file_sharing", ["utorrent", "bittorrent", "qbittorrent", "deluge", "transmission"]),
    ("browser", ["chrome", "firefox", "iexplore", "msedge", "opera", "brave", "vivaldi", "safari"]),
]


def _process_user_assist(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process UserAssist registry key (application execution history).

    Value names are ROT13-encoded paths. Value data is a binary struct:
    - Version 5 (Win7+, 72 bytes): session/run_count/focus_count/focus_time/last_run
    - Version 3 (XP, 16 bytes): session/run_count/last_run

    A list of values that cannot be read in full, a value that cannot be
    processed, and the values whose data cannot be read as an entry (not
    binary, hex text that is not valid, shorter than 16 bytes; counted) are
    reported to ``problems``.
    """
    subject = _key_subject(key_path_str)
    without_row: Counter = Counter()

    def user_assist_entry(val, val_name) -> None:
        # Skip default and version markers
        # Note: value names are ROT13-encoded; UEME_ encodes as HRZR_
        if not val_name or val_name.lower() == "(default)" or val_name.startswith("HRZR_"):
            return

        # Decode ROT13 path (only A-Z and a-z are rotated)
        decoded_path = codecs.decode(val_name, "rot_13")

        # Parse binary data — bytes; a hex string from a key object that
        # hands binary data over so is still read
        data = val.value
        if _inline_data(val) is not None:
            without_row["data shorter than 16 bytes"] += 1
            return
        if isinstance(data, str):
            try:
                data = bytes.fromhex(data)
            except ValueError:
                LOGGER.debug("UserAssist value not valid hex: %s", val_name)
                without_row["hex text that is not valid"] += 1
                return
        if not isinstance(data, bytes):
            without_row["data not binary"] += 1
            return

        run_count = None
        focus_count = None
        focus_time_ms = None
        last_run_dt = None

        if len(data) >= 72:
            # Version 5 (Windows 7+)
            # Bytes 4-7: run count (uint32 LE)
            # Bytes 8-11: focus count (uint32 LE)
            # Bytes 12-15: focus time in ms (uint32 LE)
            # Bytes 60-67: last run time (FILETIME)
            run_count = struct.unpack_from('<I', data, 4)[0]
            focus_count = struct.unpack_from('<I', data, 8)[0]
            focus_time_ms = struct.unpack_from('<I', data, 12)[0]
            last_run_filetime = struct.unpack_from('<Q', data, 60)[0]
            last_run_dt = filetime_to_datetime(last_run_filetime)
        elif len(data) >= 16:
            # Version 3 (Windows XP)
            # Bytes 4-7: run count (uint32 LE) — subtract 5 for XP correction
            # Bytes 8-15: last run time (FILETIME)
            raw_count = struct.unpack_from('<I', data, 4)[0]
            run_count = max(0, raw_count - 5)
            last_run_filetime = struct.unpack_from('<Q', data, 8)[0]
            last_run_dt = filetime_to_datetime(last_run_filetime)
        else:
            LOGGER.debug("UserAssist value too short (%d bytes): %s", len(data), val_name)
            without_row["data shorter than 16 bytes"] += 1
            return

        # Detect forensic interest
        forensic_category = None
        decoded_lower = decoded_path.lower()
        for category, patterns in USERASSIST_FORENSIC_PATTERNS:
            for pattern in patterns:
                if pattern in decoded_lower:
                    forensic_category = category
                    break
            if forensic_category:
                break

        extra_data: Dict[str, Any] = {
            "type": key_def.get("indicator", "execution:user_assist"),
            "decoded_path": decoded_path,
            "rot13_name": val_name,
            "run_count": run_count,
            "key_last_modified": str(key.header.last_modified),
        }
        if focus_count is not None:
            extra_data["focus_count"] = focus_count
        if focus_time_ms is not None:
            extra_data["focus_time_ms"] = focus_time_ms
        if last_run_dt:
            extra_data["last_run_utc"] = last_run_dt.isoformat()
        if forensic_category:
            extra_data["forensic_interest"] = True
            extra_data["forensic_category"] = forensic_category

        display_value = decoded_path
        if last_run_dt:
            display_value = f"{decoded_path} (last: {format_datetime(last_run_dt)})"

        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=key_def.get("indicator", "execution:user_assist"),
            value=display_value,
            confidence=str(key_def.get("confidence", 0.90)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=f"{key_path_str}\\{val_name}",
            extra_json=json.dumps(extra_data, default=str),
        ))

    # trim_values=False (in _read_each_value): the data arrives as bytes (#219)
    _read_each_value(key, subject, problems, user_assist_entry)
    _report_values_without_row(problems, subject, "UserAssist entries", without_row)


# =============================================================================
# BAM / DAM (Background and Desktop Activity Moderator)
# =============================================================================

# A key below the root of a SYSTEM hive that is a control set. The hive file
# has no key CurrentControlSet (RegRipper's bam plugin, for one, finds the
# control set in use through Select\Current; here every control set is read).
_CONTROL_SET_NAME = re.compile(r"ControlSet[0-9]{3}", re.IGNORECASE)

# Values of a UserSettings\<SID> key that are not entries (compared without
# regard to case, as Windows compares value names). regipy gives the unnamed
# default value the name "(default)"; a value named so is left out with it.
_BAM_DAM_NOT_ENTRIES = frozenset({"version", "sequencenumber", "(default)"})

# The data of a value comes from the evidence and can be large: extra_json
# keeps at most this much of it (the 24 bytes the sources describe stay whole)
_BAM_DAM_RAW_BYTES_LIMIT = 64
_BAM_DAM_RAW_TEXT_LIMIT = 128

# regipy hands data of at most 4 bytes, which the hive keeps in the value
# record itself, over as a number made of that 4-byte field; for these types
# the number is not the data
_BAM_DAM_BYTES_TYPES = frozenset({"REG_BINARY", "REG_NONE"})

_FILETIME_EPOCH = datetime(1601, 1, 1, tzinfo=timezone.utc)


def _filetime_exact(filetime: int) -> Optional[datetime]:
    """
    FILETIME (100 ns since 1601-01-01 UTC) as a datetime in UTC, computed
    with integers and cut to the microsecond, never rounded; None when it is
    after 9999-12-31. ``filetime_to_datetime`` divides as a float and can
    round into the next second; it is shared and stays as it is.
    """
    try:
        return _FILETIME_EPOCH + timedelta(microseconds=filetime // 10)
    except OverflowError:
        return None


def _filetime_fields(prefix: str, filetime: Optional[int]) -> Dict[str, Any]:
    """``<prefix>_filetime`` (the stored number) and ``<prefix>_utc`` (the
    time computed exactly, None when the number is 0 or after 9999-12-31) of
    ``extra_json``."""
    moment = _filetime_exact(filetime) if filetime else None
    return {
        f"{prefix}_filetime": filetime,
        f"{prefix}_utc": moment.isoformat() if moment is not None else None,
    }


def _key_filetime(key) -> Optional[int]:
    """The last-write time of a key as regipy gives it (a FILETIME); None
    when the key object has none."""
    filetime = getattr(getattr(key, "header", None), "last_modified", None)
    if not isinstance(filetime, int) or isinstance(filetime, bool):
        return None
    return filetime


def _value_bytes(val) -> Optional[bytes]:
    """
    The data of a binary value as bytes: what regipy hands over as bytes, or
    the 4 bytes of the value record for data of at most 4 bytes, which regipy
    hands over as a number (how many of the 4 are data is not handed over,
    #244). None for any other data.
    """
    data = getattr(val, "value", None)
    if isinstance(data, (bytes, bytearray)):
        return bytes(data)
    return _inline_data(val)


def _bam_dam_raw_value(data: Any, value_type: Optional[str]) -> tuple:
    """
    ``(raw_value, raw_value_truncated, data_length, data_inline)`` of a
    BAM/DAM value.

    - Bytes: at most the first 64 as hex; ``data_length`` the full length.
    - A text: at most its first 128 characters.
    - A number of a ``REG_BINARY`` or ``REG_NONE`` value: data of at most 4
      bytes that regipy hands over as a number; no raw value, no length,
      ``data_inline`` true.
    - Another number (``REG_DWORD``, ``REG_QWORD``): the number.
    - Anything else (a list, a date): no raw value.

    ``data_length`` is None when the data is not bytes.
    """
    if isinstance(data, (bytes, bytearray)):
        return (
            bytes(data[:_BAM_DAM_RAW_BYTES_LIMIT]).hex(),
            len(data) > _BAM_DAM_RAW_BYTES_LIMIT,
            len(data),
            False,
        )
    if isinstance(data, str):
        return (
            data[:_BAM_DAM_RAW_TEXT_LIMIT],
            len(data) > _BAM_DAM_RAW_TEXT_LIMIT,
            None,
            False,
        )
    if isinstance(data, (int, float)) and not isinstance(data, bool):
        if value_type in _BAM_DAM_BYTES_TYPES:
            return None, False, None, True
        return data, False, None, False
    return None, False, None, False


def _process_bam_dam(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process one ``Services\\bam|dam\\[State\\]UserSettings\\<SID>`` key of a
    SYSTEM hive: one finding per value that is an entry.

    Format, as the sources below give it:

    - The keys are ``<control set>\\Services\\bam\\State\\UserSettings\\<SID>``
      and ``<control set>\\Services\\bam\\UserSettings\\<SID>``, and the same
      below ``dam`` (Eric Zimmerman's BamDam plugin names three of the four,
      the Kroll batch file of RECmd names ``dam\\State\\UserSettings``;
      regipy's and plaso's bam plugins name both bam paths).
    - The name of the subkey is a SID. The stored name of an entry is the
      name of its value (for example a ``\\Device\\HarddiskVolume…`` path),
      read as ``names.iter_named_values`` reads it (see below for U+FFFD).
    - The data of an entry is binary and starts with a FILETIME (8 bytes,
      offset 0). winreg-kb gives 24 bytes: the FILETIME, 8 bytes unknown,
      4 bytes of a flag and 4 bytes unknown.
    - The values ``Version`` and ``SequenceNumber`` of the key are not
      entries (Zimmerman, regipy, plaso skip them).

    Sources:
    - https://github.com/EricZimmerman/RegistryPlugins/blob/master/RegistryPlugin.Bam/BamDam.cs
    - https://github.com/EricZimmerman/RECmd/blob/master/BatchExamples/Kroll_Batch.reb
    - https://github.com/mkorman90/regipy/blob/master/regipy/plugins/system/bam.py
    - https://plaso.readthedocs.io/en/latest/_modules/plaso/parsers/winreg_plugins/bam.html
    - https://winreg-kb.readthedocs.io/en/latest/sources/system-keys/Background-activity-moderator.html

    The rule reaches the keys with ``*`` as its first part; only a key below
    a key named like a control set (``ControlSet001``, ``ControlSet002``, ...)
    is read, every control set on its own. The SID is stored as it is; it is
    not resolved to a user name.

    The values ``Version`` and ``SequenceNumber`` and the unnamed default
    value are left out (a value named ``(default)`` too, since regipy gives
    the unnamed value that name). Every other value that regipy can read is
    an entry (Zimmerman and plaso do not filter by type). When regipy hands
    over fewer values than the key has (it stops at a value record it cannot
    read and skips some values without a word), or reading a value fails,
    the entries that could be read are kept and a ``HiveProblem`` goes to
    ``problems``: it says how many of the key's values could be read when
    regipy stops early or hands over fewer values than the key has, and names
    the value when a value cannot be processed; the ingestion reports it as
    an error. A list of subkeys on the way to the SID keys that cannot be
    read in full is reported by the walk (``_expand_wildcard_parts``, #216).

    An entry whose time cannot be read is stored without a time, with
    ``time_readable`` false and the reason in ``time_unreadable_reason``: the
    value is not ``REG_BINARY`` (``value_not_binary``; its data is not read as
    a time), the data is shorter than 8 bytes (``data_too_short``), the
    FILETIME is 0 (``filetime_zero``) or after 9999-12-31
    (``filetime_out_of_range``), or the data cannot be read as bytes
    (``data_not_readable``). When 8 bytes could be read, ``filetime`` holds
    the stored number, and ``last_run_utc`` the time computed exactly and cut
    to the microsecond (the display value cuts it to the second).

    ``value_type`` holds the registry type of every entry.
    ``name_has_replacement_character`` is true when the value name or the key
    path holds U+FFFD. A name in the 1-byte form is read as Latin-1
    (``names``) and holds no U+FFFD of its own; U+FFFD comes from a name in the
    UTF-16 form that cannot be decoded (regipy puts it in place of what it
    cannot decode), from a value name that keeps regipy's name because its
    record could not be paired with it (regipy puts U+FFFD for every byte
    above 0x7F of a name in the 1-byte form), or from a name that holds
    U+FFFD as stored.
    ``raw_value`` holds at most the first 64 bytes of binary data as hex, at
    most the first 128 characters of a text, the number of a ``REG_DWORD`` or
    ``REG_QWORD``, and nothing for a list, a date or binary data that regipy
    hands over as a number (data of at most 4 bytes: ``data_inline`` true);
    ``raw_value_truncated`` is true when there was more. ``data_length`` is
    the full length of data handed over as bytes. ``key_last_modified_filetime``
    is the key's time as regipy gives it, ``key_last_modified_utc`` the same
    computed exactly.
    """
    parts = [p for p in key_path_str.split("\\") if p]
    if len(parts) < 2 or not _CONTROL_SET_NAME.fullmatch(parts[0]):
        return
    control_set = parts[0]
    sid = parts[-1]
    indicator = key_def.get("indicator", "execution:bam")
    subject = f"BAM/DAM key {key_path_str}"

    key_filetime = getattr(getattr(key, "header", None), "last_modified", None)
    if not isinstance(key_filetime, int) or isinstance(key_filetime, bool):
        key_filetime = None
    key_modified_dt = _filetime_exact(key_filetime) if key_filetime is not None else None
    key_name_replaced = "\ufffd" in key_path_str

    def entry(val, val_name) -> None:
        _bam_dam_entry(
            val, key_def, target, action, hive_path, findings, key_path_str,
            val_name=val_name,
            indicator=indicator,
            sid=sid,
            control_set=control_set,
            key_filetime=key_filetime,
            key_modified_dt=key_modified_dt,
            key_name_replaced=key_name_replaced,
        )

    # Each value read whole (trim_values=False: binary data as bytes, not as
    # a hex string cut at a length), with its name as the hive stores it
    # (#213); reported as every handler reports (#216)
    _read_each_value(key, subject, problems, entry)


def _bam_dam_entry(
    val,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    *,
    val_name: Optional[str],
    indicator: str,
    sid: str,
    control_set: str,
    key_filetime: Optional[int],
    key_modified_dt: Optional[datetime],
    key_name_replaced: bool,
) -> None:
    """
    One value of a BAM/DAM key, ``val_name`` its name: a finding, or nothing
    when it is no entry.
    """
    if not val_name or val_name.lower() in _BAM_DAM_NOT_ENTRIES:
        return

    value_type = getattr(val, "value_type", None)
    value_type = None if value_type is None else str(value_type)
    data = val.value
    filetime: Optional[int] = None
    last_run_dt: Optional[datetime] = None
    unreadable_reason: Optional[str] = None

    if value_type != "REG_BINARY":
        # An entry by its name, with data of another type: stored without a
        # time; the data is not read as a time (a text is not taken for hex)
        unreadable_reason = "value_not_binary"
    elif isinstance(data, str):
        # with trim_values=True regipy would hand over a hex string; kept for
        # a key object that does so
        try:
            data = bytes.fromhex(data)
        except ValueError:
            unreadable_reason = "data_not_readable"
    raw_value, raw_value_truncated, data_length, data_inline = _bam_dam_raw_value(
        data, value_type
    )

    if unreadable_reason is None:
        if isinstance(data, (bytes, bytearray)):
            if len(data) < 8:
                unreadable_reason = "data_too_short"
            else:
                filetime = struct.unpack_from("<Q", data, 0)[0]
                if filetime == 0:
                    unreadable_reason = "filetime_zero"
                else:
                    last_run_dt = _filetime_exact(filetime)
                    if last_run_dt is None:
                        unreadable_reason = "filetime_out_of_range"
        elif data_inline:
            unreadable_reason = "data_too_short"
        else:
            unreadable_reason = "data_not_readable"

    extra_data: Dict[str, Any] = {
        "type": indicator,
        "executable_path": val_name,
        "sid": sid,
        "control_set": control_set,
        "name_has_replacement_character": key_name_replaced or "\ufffd" in val_name,
        "value_type": value_type,
        "data_length": data_length,
        "data_inline": data_inline,
        "raw_value": raw_value,
        "raw_value_truncated": raw_value_truncated,
        "key_last_modified_filetime": key_filetime,
        "key_last_modified_utc": (
            key_modified_dt.isoformat() if key_modified_dt is not None else None
        ),
        "filetime": filetime,
        "time_readable": last_run_dt is not None,
    }
    if last_run_dt is not None:
        extra_data["last_run_utc"] = last_run_dt.isoformat()
    else:
        extra_data["time_unreadable_reason"] = unreadable_reason

    display_value = val_name
    if last_run_dt is not None:
        # format_datetime cuts to the second (strftime), it does not round
        display_value = f"{val_name} (last: {format_datetime(last_run_dt)})"

    findings.append(RegistryFinding(
        detector_id=target.get("name"),
        name=indicator,
        value=display_value,
        confidence=str(key_def.get("confidence", 0.90)),
        provenance=action.get("provenance", "registry"),
        hive=hive_path,
        path=f"{key_path_str}\\{val_name}",
        extra_json=json.dumps(extra_data, default=str),
    ))


# =============================================================================
# AppCompatCache (ShimCache) - SYSTEM hive (#18)
# =============================================================================

# The name of the value that holds the cache, in both keys
_SHIMCACHE_VALUE = "appcompatcache"

# Of one value at most this many reports are listed; one more says how many
# are left out (a crafted value can give a report per 12 bytes)
_SHIMCACHE_MAX_REPORTS = 20

# The rule gives at most this many rows per hive; then reading stops and says
# so. A cache holds at most 1024 entries per control set; a crafted hive can
# point a thousand control set keys at one value of some ten thousand entries
_SHIMCACHE_MAX_ROWS = 200_000


def _process_shimcache(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process one ``<control set>\\Control\\Session Manager\\AppCompatCache``
    key (Windows XP: ``...\\AppCompatibility``) of a SYSTEM hive: one finding
    per entry of its value ``AppCompatCache``. The layouts and their sources:
    ``shimcache.py``.

    What an entry shows: the program file was on the system when Windows put
    it into the cache. It does not show that the program was run. The time
    is the last modification time of the file, not a time of use.

    The rule reaches the keys with ``*`` as its first part; only a key below
    a key named like a control set is read, every control set on its own
    (as BAM/DAM).

    ``extra_json``: ``program_path`` (the path as stored), ``position`` (the
    place of the entry in the stored order, from 0), ``control_set``,
    ``layout``, ``entry_offset`` (where the entry starts in the value),
    ``file_modified_filetime`` and ``file_modified_utc`` (None when the
    stored number is 0, as for every packaged app on Windows 10 and 11, or
    after 9999-12-31; ``time_readable`` and ``time_unreadable_reason`` say
    which), ``executed_flag``, ``insert_flags`` and ``shim_flags`` (None
    where the layout has no flags), ``file_size``, ``last_update_filetime``,
    ``last_update_utc`` and ``slot`` (Windows XP; the file size also on
    Server 2003), ``package`` (Windows 8.0 and 8.1), ``checksum_ok``
    (Windows 8.0 and later), ``path_has_replacement_character`` (the bytes
    of the path or of the package name are no valid UTF-16;
    ``program_path_hex`` and ``package_hex`` then hold the bytes as stored)
    and the last-write time of the key.

    A value that is no binary data, a layout that is not known, an entry
    that cannot be read, a value that ends early and a second value of the
    name go to ``problems`` (at most ``_SHIMCACHE_MAX_REPORTS`` about the
    entries of one value, then their number); the entries that could be
    read are kept. ``findings`` holds the rows of this rule for the hive:
    at ``_SHIMCACHE_MAX_ROWS`` reading stops, and each value that is not
    read, or not read to its end, is reported.
    """
    parts = [p for p in key_path_str.split("\\") if p]
    if len(parts) < 2 or not _CONTROL_SET_NAME.fullmatch(parts[0]):
        return
    control_set = parts[0]
    indicator = key_def.get("indicator", "presence:shimcache")
    subject = f"AppCompatCache key {key_path_str}"
    key_filetime = _key_filetime(key)

    cache_values: List[Tuple[Any, str]] = []

    def collect(val, val_name) -> None:
        if val_name and val_name.lower() == _SHIMCACHE_VALUE:
            cache_values.append((val, val_name))

    _read_each_value(key, subject, problems, collect)
    if not cache_values:
        return
    # Windows keeps one value of a name per key; of a crafted key with two
    # the first is read, as get_value does
    val, val_name = cache_values[0]
    if len(cache_values) > 1:
        _report(
            problems, subject,
            f"has {len(cache_values):d} values named {val_name!r}; the first was read",
        )

    data = _value_bytes(val)
    if data is None:
        _report(
            problems, subject,
            f"value {val_name!r} is no binary data "
            f"(type {getattr(val, 'value_type', None)}); no entry was read",
        )
        return
    if len(findings) >= _SHIMCACHE_MAX_ROWS:
        _report(
            problems, subject,
            f"value {val_name!r} was not read: the hive gave {_SHIMCACHE_MAX_ROWS:d} "
            f"entries before it; its entries are missing",
        )
        return

    result = parse_appcompatcache(data)
    for problem in result.problems[:_SHIMCACHE_MAX_REPORTS]:
        _report(problems, subject, f"value {val_name!r}: {problem}")
    if len(result.problems) > _SHIMCACHE_MAX_REPORTS:
        _report(
            problems, subject,
            f"value {val_name!r}: {len(result.problems) - _SHIMCACHE_MAX_REPORTS:d} more "
            f"reports about its entries are not listed",
        )

    value_path = f"{key_path_str}\\{val_name}"
    for stored, entry in enumerate(result.entries):
        if len(findings) >= _SHIMCACHE_MAX_ROWS:
            _report(
                problems, subject,
                f"value {val_name!r}: reading stopped after {stored:d} of its "
                f"{len(result.entries):d} entries, the hive gave {_SHIMCACHE_MAX_ROWS:d} "
                f"entries; the other entries are missing",
            )
            break
        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=indicator,
            value=entry.path,
            confidence=str(key_def.get("confidence", 0.90)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=value_path,
            extra_json=json.dumps(
                _shimcache_extra(
                    entry, indicator, control_set, result.layout_text, key_filetime
                ),
                default=str,
            ),
        ))


def _shimcache_extra(
    entry: ShimCacheEntry,
    indicator: str,
    control_set: str,
    layout: Optional[str],
    key_filetime: Optional[int],
) -> Dict[str, Any]:
    """``extra_json`` of one AppCompatCache entry (``_process_shimcache``)."""
    modified = _filetime_exact(entry.filetime) if entry.filetime else None
    extra: Dict[str, Any] = {
        "type": indicator,
        "program_path": entry.path,
        "position": entry.position,
        "control_set": control_set,
        "layout": layout,
        "entry_offset": entry.offset,
        "file_modified_filetime": entry.filetime,
        "file_modified_utc": modified.isoformat() if modified is not None else None,
        "time_readable": modified is not None,
        "executed_flag": entry.executed_flag,
        "insert_flags": entry.insert_flags,
        "shim_flags": entry.shim_flags,
        "file_size": entry.file_size,
        "slot": entry.slot,
        "package": entry.package,
        "checksum_ok": entry.checksum_ok,
        "path_has_replacement_character": entry.path_replaced,
    }
    if entry.path_raw is not None:
        extra["program_path_hex"] = entry.path_raw.hex()
    if entry.package_raw is not None:
        extra["package_hex"] = entry.package_raw.hex()
    if modified is None:
        extra["time_unreadable_reason"] = (
            "filetime_zero" if not entry.filetime else "filetime_out_of_range"
        )
    if entry.update_filetime is not None:
        extra.update(_filetime_fields("last_update", entry.update_filetime))
    extra.update(_filetime_fields("key_last_modified", key_filetime))
    return extra


# =============================================================================
# Shellbags - NTUSER.DAT and UsrClass.dat (#17)
# =============================================================================

# A key of a hive lies at most 512 keys deep; below this depth the walk of a
# BagMRU tree stops and says so
_SHELLBAGS_MAX_DEPTH = 512

# extra_json keeps at most this much of the data of a value, as hex
_SHELLBAGS_RAW_BYTES_LIMIT = 64

# One BagMRU key gives at most this many rows; then the walk stops and says
# so. A profile in long use has some thousand entries
_SHELLBAGS_MAX_ROWS = 200_000

# A numbered name with more digits is no number of an MRUListEx (4 bytes)
_SHELLBAGS_MAX_NUMBER_DIGITS = 10


class _ShellbagRowLimit(Exception):
    """A BagMRU key gave ``_SHELLBAGS_MAX_ROWS`` rows."""


def _key_lists(key) -> Tuple[Optional[int], Optional[int]]:
    """
    Where the list of subkeys and the list of values of a key lie in the
    hive: (offset of the subkey list, offset of the value list), None for a
    list the key does not have or a key object that does not say. Two keys
    of a sound hive never share a list.
    """
    header = getattr(key, "header", None)

    def offset_of(name: str, count_name: str) -> Optional[int]:
        if not _count_of(key, count_name):
            return None
        offset = getattr(header, name, None)
        if not isinstance(offset, int) or isinstance(offset, bool):
            return None
        return offset

    return (
        offset_of("subkeys_list_offset", "subkey_count"),
        offset_of("values_list_offset", "values_count"),
    )

# The segment of the path of an entry whose value could not be decoded, of
# a value without a shell item, and of a numbered key without a value
_SHELLBAGS_UNREADABLE = "<UNREADABLE>"
_SHELLBAGS_NO_ITEM = "<NO ITEM>"
_SHELLBAGS_NO_VALUE = "<NO VALUE>"


@dataclass(slots=True)
class _BagEntry:
    """
    What the parent key holds of one child of a BagMRU key: the name of the
    numbered value (and of the subkey), the data of the value (None when the
    subkey has no value; ``data_inline`` when it is the 4 bytes of the value
    record, of which regipy does not say how many are data), the place of
    the name in the parent's ``MRUListEx``, the parent's path and last-write
    time, and the path of the parent's folder.
    """
    name: str
    data: Optional[bytes]
    data_inline: bool
    value_present: bool
    mru_position: Optional[int]
    parent_path: str
    parent_filetime: Optional[int]
    parent_folder: str
    data_note: Optional[str] = None


def _process_shellbags(
    key,
    key_def: Dict[str, Any],
    target: Dict[str, Any],
    action: Dict[str, Any],
    hive_path: str,
    findings: List[RegistryFinding],
    key_path_str: str,
    problems: Optional[List[HiveProblem]] = None,
) -> None:
    """
    Process one ``BagMRU`` key of an ``NTUSER.DAT`` or ``UsrClass.dat`` with
    every key below it: one finding per shell item.

    What the keys hold: the Windows shell keeps a key per folder (or other
    item of the shell) it showed, below the key of the folder that holds
    it; the ``BagMRU`` key itself stands for the desktop. The numbered values
    of a key (``0``, ``1``, ...) hold the shell item of each child, the
    subkey of the same name is the child, ``MRUListEx`` lists the numbers
    with the most recently used first, and ``NodeSlot`` names the key below
    ``Bags`` with the view settings of the folder (not read here). The item
    is decoded in ``shellbags.py``.

    What an entry shows: the folder was shown through the Windows shell in
    this user profile (in an Explorer window; after the literature also in
    the Open or Save dialog of a program), or lies on the path to such a
    folder; also when the folder is gone since. The times:

    - ``key_last_modified_utc``: when Windows last wrote the entry's own key
      (it is written when the key is made, when a child is added below it
      and when its ``MRUListEx`` or ``NodeSlot`` changes).
    - ``parent_key_last_modified_utc``: when Windows last wrote the key that
      holds the entry's value; for the entry at ``mru_position`` 0 this is
      about when that folder was last opened below its parent.
    - ``item_modified_utc``, ``item_created_utc``, ``item_accessed_utc``: the
      times of the folder as the shell item keeps them from the moment the
      entry was written (FAT times, 2 seconds apart).

    The walk uses no recursion and goes at most ``_SHELLBAGS_MAX_DEPTH`` keys
    deep. Kept and marked in ``extra_json``, not reported: a numbered value
    without a subkey (``key_present`` false) and a numbered subkey without a
    value (``value_present`` false, the segment ``<NO VALUE>``; its children
    are read), since nothing of them is unread. Reported to ``problems``,
    with the entries that could be read kept: a value libfwsi cannot read as
    shell items (a row with the segment ``<UNREADABLE>`` is made, so that the
    entries below it keep their place), an item of which a part (its name,
    a time) could not be read, an ``MRUListEx`` that is no binary data and a
    ``NodeSlot`` that is no number, a second value or subkey of one name
    (the first is read), a list of values or of subkeys that cannot be read
    in full, a tree deeper than the limit, and libfwsi, libfwps or regipy's
    plugin missing (no row is made then).

    A crafted hive can make several keys point at the same list of subkeys
    or of values, or a key at a key above it; each level of such a tree
    would multiply the rows. A key whose list was already walked keeps its
    row, is not walked again and is reported, and a BagMRU key gives at most
    ``_SHELLBAGS_MAX_ROWS`` rows (reported when reached).

    ``extra_json``: ``folder_path`` (the segments from the desktop down,
    joined with ``\\``), ``segment``, ``shell_type``, ``item_class`` and
    ``class_type`` (see ``shellbags.ShellItem``), ``item_named``,
    ``bag_root`` (the BagMRU key the rule named), ``bag_key_path`` (the
    entry's own key), ``value_name``, ``mru_position``, ``node_slot`` (of the
    entry's own key), ``key_present``, ``value_present``, the two key times
    (each also as FILETIME), the three item times, ``parsing_path`` and
    ``location_description`` where the item has them, ``item_index`` and
    ``items_in_value`` (Explorer writes one item per value), ``item_readable``
    with ``item_unreadable_reason``, ``item_notes`` (what of the item could
    not be read), ``item_modified_fat``, ``item_created_fat`` and
    ``item_accessed_fat`` (the stored numbers of the three times as libfwsi
    hands them over), ``data_length``, ``data_inline`` (data of at most 4 bytes
    kept in the value record: the length is then not known), ``raw_value``
    (at most the first 64 bytes of the value as hex) and
    ``raw_value_truncated``.
    """
    indicator = key_def.get("indicator", "shellbag:folder_access")
    try:
        shellbags.check_available()
    except shellbags.ShellItemsUnavailable as e:
        _report(
            problems, f"Shellbags key {key_path_str}",
            f"was not read: the shell items cannot be decoded ({e}); no row was made",
        )
        return

    rows_made = 0

    def make(folder_path: str, extra: Dict[str, Any], entry_path: str) -> None:
        nonlocal rows_made
        if rows_made >= _SHELLBAGS_MAX_ROWS:
            raise _ShellbagRowLimit()
        rows_made += 1
        extra["type"] = indicator
        extra["bag_root"] = key_path_str
        findings.append(RegistryFinding(
            detector_id=target.get("name"),
            name=indicator,
            value=folder_path,
            confidence=str(key_def.get("confidence", 0.85)),
            provenance=action.get("provenance", "registry"),
            hive=hive_path,
            path=entry_path,
            extra_json=json.dumps(extra, default=str),
        ))

    # (key, its path, what the parent holds of it, depth); the BagMRU key
    # itself has no entry
    stack: List[Tuple[Any, str, Optional[_BagEntry], int]] = [(key, key_path_str, None, 0)]
    try:
        _walk_shellbags(stack, make, problems)
    except _ShellbagRowLimit:
        _report(
            problems, f"Shellbags key {key_path_str}",
            f"gave {_SHELLBAGS_MAX_ROWS:d} entries; reading stopped there, and the "
            f"entries after them are missing",
        )


def _walk_shellbags(
    stack: List[Tuple[Any, str, Optional[_BagEntry], int]],
    make: Callable[[str, Dict[str, Any], str], None],
    problems: Optional[List[HiveProblem]],
) -> None:
    """The walk of ``_process_shellbags``: ``stack`` holds the BagMRU key."""
    # Offset of a list of subkeys / of values -> the key it was first met at
    subkey_lists: Dict[int, str] = {}
    value_lists: Dict[int, str] = {}
    while stack:
        current, current_path, entry, depth = stack.pop()
        subject = f"Shellbags key {current_path}"

        subkey_list, value_list = _key_lists(current)
        first_met = None
        if subkey_list is not None:
            first_met = subkey_lists.get(subkey_list)
        if first_met is None and value_list is not None:
            first_met = value_lists.get(value_list)
        if first_met is not None:
            # A crafted hive: the lists of this key are those of a key
            # already walked. The entry keeps its row; nothing below it is
            # listed a second time
            if entry is not None:
                _shellbag_rows(
                    entry, current_path, make, problems,
                    key_present=True, key_filetime=_key_filetime(current), node_slot=None,
                )
            _report(
                problems, subject,
                f"has the list of subkeys or of values of the key {first_met}, which was "
                f"read; it was not read again, and no entry below it is listed here",
            )
            continue
        if subkey_list is not None:
            subkey_lists[subkey_list] = current_path
        if value_list is not None:
            value_lists[value_list] = current_path

        numbered: List[Tuple[str, Any]] = []
        special: Dict[str, Any] = {}

        def collect(val, val_name) -> None:
            if not val_name:
                return
            if val_name.isascii() and val_name.isdigit():
                numbered.append((val_name, val))
            elif val_name.lower() in ("mrulistex", "nodeslot"):
                special.setdefault(val_name.lower(), val)

        _read_each_value(current, subject, problems, collect)

        node_slot = None
        if "nodeslot" in special:
            node_slot = getattr(special["nodeslot"], "value", None)
            if not isinstance(node_slot, int) or isinstance(node_slot, bool):
                node_slot = None
                _report(
                    problems, subject,
                    f"value 'NodeSlot' is no number (type "
                    f"{getattr(special['nodeslot'], 'value_type', None)}); its entry has "
                    f"no NodeSlot",
                )
        current_filetime = _key_filetime(current)

        folder_path = ""
        if entry is not None:
            folder_path = _shellbag_rows(
                entry, current_path, make, problems,
                key_present=True, key_filetime=current_filetime, node_slot=node_slot,
            )

        # Number of an entry (as text) -> its first place in MRUListEx
        mru_index: Dict[str, int] = {}
        if "mrulistex" in special:
            mru = shellbags.mru_positions(_value_bytes(special["mrulistex"]))
            if mru is None:
                _report(
                    problems, subject,
                    f"value 'MRUListEx' is no binary data (type "
                    f"{getattr(special['mrulistex'], 'value_type', None)}); its entries "
                    f"have no MRU position",
                )
            else:
                for place, number in enumerate(mru):
                    mru_index.setdefault(str(number), place)

        def child_entry(name: str, val) -> _BagEntry:
            data = _value_bytes(val) if val is not None else None
            note = None
            if val is not None and data is None:
                note = f"no binary data (type {getattr(val, 'value_type', None)})"
            position = None
            if len(name) <= _SHELLBAGS_MAX_NUMBER_DIGITS:
                # The name without leading zeros, as the number is written
                position = mru_index.get(str(int(name)))
            return _BagEntry(
                name=name, data=data,
                data_inline=data is not None and _inline_data(val) is not None,
                value_present=val is not None, mru_position=position,
                parent_path=current_path, parent_filetime=current_filetime,
                parent_folder=folder_path, data_note=note,
            )

        listing = _ListRead(_count_of(current, "subkey_count"))
        subkeys: Dict[str, Any] = {}
        # A crafted list can name one key thousands of times: one report
        # per key, with the number
        repeated_subkeys = 0
        for subkey in _iter_subkeys_counted(current, listing):
            try:
                subkey_name = key_name(subkey)
                if subkey_name in subkeys:
                    repeated_subkeys += 1
                else:
                    subkeys[subkey_name] = subkey
            except Exception as e:
                _report(
                    problems, subject,
                    f"the name of a subkey could not be read ({type(e).__name__}: {e}); "
                    f"the keys below it were not read",
                )
        detail = listing.subkeys_detail()
        if detail:
            _report(problems, subject, detail)
        if repeated_subkeys:
            _report(
                problems, subject,
                f"has {repeated_subkeys:d} more subkeys with a name already read; the "
                f"first of each name was read",
            )

        children: List[Tuple[Any, str, _BagEntry, int]] = []
        seen_names = set()
        # A crafted key with two values of one name: the first is read
        repeated_values = sum(1 for name, _val in numbered) - len({name for name, _val in numbered})
        if repeated_values:
            _report(
                problems, subject,
                f"has {repeated_values:d} more numbered values with a name already read; "
                f"the first of each name was read",
            )
        for name, val in numbered:
            if name in seen_names:
                continue
            seen_names.add(name)
            child = child_entry(name, val)
            subkey = subkeys.get(name)
            child_path = f"{current_path}\\{name}"
            if subkey is None:
                # A value without a subkey: the entry has no key of its own
                _shellbag_rows(
                    child, child_path, make, problems,
                    key_present=False, key_filetime=None, node_slot=None,
                )
            else:
                children.append((subkey, child_path, child, depth + 1))
        for name, subkey in subkeys.items():
            if name in seen_names or not (name.isascii() and name.isdigit()):
                continue
            # A numbered subkey without a value: no shell item, its children
            # are read
            children.append((subkey, f"{current_path}\\{name}", child_entry(name, None), depth + 1))

        if children and depth + 1 > _SHELLBAGS_MAX_DEPTH:
            _report(
                problems, subject,
                f"lies {depth:d} keys below the BagMRU key; the keys below it were "
                f"not read, and entries of them are missing",
            )
            continue
        # The first child is read next: the rows keep the order of the values
        stack.extend(reversed(children))


def _shellbag_rows(
    entry: _BagEntry,
    entry_path: str,
    make: Callable[[str, Dict[str, Any], str], None],
    problems: Optional[List[HiveProblem]],
    *,
    key_present: bool,
    key_filetime: Optional[int],
    node_slot: Optional[int],
) -> str:
    """
    The rows of one entry of a BagMRU key (one per shell item of its value;
    Explorer writes one). Returns the path of the entry's folder, below which
    its children lie.
    """
    base: Dict[str, Any] = {
        "bag_key_path": entry_path,
        "value_name": entry.name,
        "mru_position": entry.mru_position,
        "node_slot": node_slot,
        "key_present": key_present,
        "value_present": entry.value_present,
    }
    base.update(_filetime_fields("key_last_modified", key_filetime))
    base.update(_filetime_fields("parent_key_last_modified", entry.parent_filetime))
    data = entry.data
    # Of data kept in the value record only the 4 bytes of the record are
    # known, not how many of them are data (as BAM/DAM stores it)
    base["data_length"] = len(data) if data is not None and not entry.data_inline else None
    base["data_inline"] = entry.data_inline
    base["raw_value"] = data[:_SHELLBAGS_RAW_BYTES_LIMIT].hex() if data is not None else None
    base["raw_value_truncated"] = data is not None and len(data) > _SHELLBAGS_RAW_BYTES_LIMIT

    def placeholder(segment: str, readable: bool, reason: Optional[str]) -> str:
        folder_path = shellbags.join_path(entry.parent_folder, segment)
        extra = dict(base)
        extra.update({
            "folder_path": folder_path,
            "segment": segment,
            "shell_type": None,
            "item_class": None,
            "class_type": None,
            "item_named": False,
            "item_modified_utc": None,
            "item_created_utc": None,
            "item_accessed_utc": None,
            "item_modified_fat": None,
            "item_created_fat": None,
            "item_accessed_fat": None,
            "parsing_path": None,
            "location_description": None,
            "item_index": None,
            "items_in_value": 0,
            "item_readable": readable,
            "item_notes": [],
        })
        if reason is not None:
            extra["item_unreadable_reason"] = reason
        make(folder_path, extra, entry_path)
        return folder_path

    if not entry.value_present:
        return placeholder(_SHELLBAGS_NO_VALUE, True, None)

    items: List[shellbags.ShellItem] = []
    reason: Optional[str] = entry.data_note
    if data is not None:
        try:
            items = shellbags.decode_shell_items(data)
        except (shellbags.ShellItemError, shellbags.ShellItemsUnavailable) as e:
            reason = str(e)
    if reason is not None:
        _report(
            problems, f"Shellbags key {entry.parent_path}",
            f"value {entry.name!r} could not be read as shell items ({reason}); its "
            f"row has no name",
        )
        return placeholder(_SHELLBAGS_UNREADABLE, False, reason)
    if not items:
        return placeholder(_SHELLBAGS_NO_ITEM, True, None)

    folder_path = entry.parent_folder
    for index, item in enumerate(items):
        folder_path = shellbags.join_path(folder_path, item.segment)
        extra = dict(base)
        extra.update({
            "folder_path": folder_path,
            "segment": item.segment,
            "shell_type": item.shell_type,
            "item_class": item.item_class,
            "class_type": item.class_type,
            "item_named": item.named,
            "item_modified_utc": item.modified.isoformat() if item.modified else None,
            "item_created_utc": item.created.isoformat() if item.created else None,
            "item_accessed_utc": item.accessed.isoformat() if item.accessed else None,
            "item_modified_fat": item.modified_fat,
            "item_created_fat": item.created_fat,
            "item_accessed_fat": item.accessed_fat,
            "parsing_path": item.parsing_path,
            "location_description": item.location_description,
            "item_index": index,
            "items_in_value": len(items),
            "item_readable": True,
            "item_notes": list(item.notes),
        })
        make(folder_path, extra, entry_path)
        if item.notes:
            _report(
                problems, f"Shellbags key {entry.parent_path}",
                f"value {entry.name!r}, item {index:d}: {'; '.join(item.notes)}; its row "
                f"holds what could be read",
            )
    return folder_path


# =============================================================================
# Custom Handler Registry
# =============================================================================

CUSTOM_HANDLERS: Dict[str, Callable] = {
    "typed_urls": _process_typed_urls,
    "recent_docs_extension": _process_recent_docs_extension,
    "word_wheel_query": _process_word_wheel_query,
    "user_assist": _process_user_assist,
    "bam_dam": _process_bam_dam,
    "shimcache": _process_shimcache,
    "shellbags": _process_shellbags,
}

