"""
What of a JSON file could not be read (#233): the pieces of ``unread_parts``
for a file that is a tree of objects and lists.

- ``load_json_object`` and ``json_object`` / ``object_at`` / ``list_at``:
  something that is not there is no fault (a browser writes most entries only
  when they are used) and gives an empty object or list; something of another
  type raises ``PartNotRead``.
- ``read_entries`` makes a record of every entry of an object or a list. An
  entry that cannot be used is left out and counted.
- ``JsonEntry`` gives the values of one entry. A value of another type is one
  the record can do without: it is given as None and counted, and the record
  is kept.

As in ``unread_parts``, a caller without ``UnreadParts`` is strict: the first
entry or value that cannot be used raises ``PartNotRead``.
"""
from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, KeysView, List, Mapping, Optional, Tuple, TypeVar, Union

from core.database.helpers.sql_utils import SQLITE_INT_MAX, SQLITE_INT_MIN

from .timestamps import webkit_to_datetime
from .unread_parts import PartNotRead, TextLimit, UnreadParts, row_not_read

__all__ = [
    "JsonEntry",
    "UnusableLimit",
    "entries_within",
    "json_object",
    "json_type",
    "list_at",
    "load_json_object",
    "object_at",
    "part_at",
    "read_entries",
]

T = TypeVar("T")

# Levels of a value that is kept as it is (``JsonEntry.value``)
MAX_LEVELS = 100

# What is counted when a list is not read to its end: a file can be made to
# have thousands of such lists, and a reason for each would hide the others
_LIST_END = "end(s) of a list"


def json_type(value: object) -> str:
    """The type of a value as JSON names it, for the text of an error."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true or false"
    if isinstance(value, (int, float)):
        return "a number"
    if isinstance(value, str):
        return "a text"
    return "a list" if isinstance(value, list) else "an object"


def json_object(value: object, name: str) -> Dict[str, Any]:
    """``value`` when it is an object; else ``PartNotRead`` that calls it
    ``name``."""
    if not isinstance(value, dict):
        raise PartNotRead(f"{name} is {json_type(value)}, not an object")
    return value


def load_json_object(path: Path, *, errors: str = "replace") -> Dict[str, Any]:
    """
    The object a JSON file holds.

    ``errors`` says what becomes of bytes that are not UTF-8, as in
    ``bytes.decode``. An error of reading or of the JSON is raised as it is
    (``json.JSONDecodeError``); ``PartNotRead`` when the file holds something
    else than an object.
    """
    return json_object(json.loads(path.read_text(encoding="utf-8", errors=errors)), "the content of the file")


def object_at(data: Mapping[str, Any], *keys: str) -> Dict[str, Any]:
    """The object under ``keys``, one inside the other; empty when one of
    them is not there or null."""
    found: Any = data
    for depth, key in enumerate(keys, start=1):
        found = found.get(key)
        if found is None:
            return {}
        found = json_object(found, ".".join(keys[:depth]))
    return found


def list_at(data: Mapping[str, Any], *keys: str) -> List[Any]:
    """The same for a list."""
    found = object_at(data, *keys[:-1]).get(keys[-1])
    if found is None:
        return []
    if not isinstance(found, list):
        raise PartNotRead(f"{'.'.join(keys)} is {json_type(found)}, not a list")
    return found


def part_at(
    get: Callable[..., T], data: Mapping[str, Any], *keys: str, part: str, unread: Optional[UnreadParts]
) -> T:
    """What ``get`` (``object_at`` or ``list_at``) finds under ``keys``. When
    it is of another type, that is added to ``unread`` as ``part`` and the
    result is empty."""
    try:
        return get(data, *keys)
    except PartNotRead as error:
        if unread is None:
            raise
        unread.add(part, error)
        return get({}, *keys)


class JsonEntry:
    """
    The values of one entry.

    A value that is not there or null is None. So is one that cannot be used;
    the reason goes to ``errors``. ``data`` is the object itself.
    """

    def __init__(self, data: Dict[str, Any], *, name: str = "", errors: Optional[List[Exception]] = None) -> None:
        self.data = data
        self.errors: List[Exception] = [] if errors is None else errors
        self._prefix = f"{name}." if name else ""

    def __contains__(self, name: str) -> bool:
        return name in self.data

    def keys(self) -> KeysView[str]:
        return self.data.keys()

    def object(self, name: str) -> "JsonEntry":
        """The object ``name`` inside the entry, empty when it is not there.
        Something else there makes the whole entry one that cannot be used."""
        full_name = f"{self._prefix}{name}"
        value = self.data.get(name)
        return JsonEntry(
            {} if value is None else json_object(value, full_name), name=full_name, errors=self.errors
        )

    def value(self, name: str) -> Any:
        """The value as it is, whatever its type. One nested deeper than
        ``MAX_LEVELS`` cannot be used: ``json.loads`` reads it, but writing it
        into a manifest would end the whole run."""
        value = self.data.get(name)
        if _is_nested_deeper(value, MAX_LEVELS):
            return self._refused(name, f"it is nested deeper than {MAX_LEVELS} levels")
        return value

    def list(self, name: str) -> List[Any]:
        """A list with its values as they are; empty when it is not there."""
        value = self.value(name)
        if value is None or isinstance(value, list):
            return [] if value is None else value
        self._unusable(name, "a list")
        return []

    def text(self, name: str) -> Optional[str]:
        value = self.data.get(name)
        if value is None or isinstance(value, str):
            return value
        return self._unusable(name, "a text")

    def number(self, name: str) -> Union[int, float, None]:
        """A number SQLite can store."""
        value = self.data.get(name)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return self._unusable(name, "a number")
        if isinstance(value, float) and not math.isfinite(value):
            return self._refused(name, f"{value} is no number")
        if isinstance(value, int) and not SQLITE_INT_MIN <= value <= SQLITE_INT_MAX:
            return self._refused(name, "the number has more than 64 bits")
        return value

    def decimal(self, name: str) -> Optional[float]:
        """A number with decimals, also written as a text."""
        value = self.data.get(name)
        if isinstance(value, str):
            try:
                value = float(value)
            except ValueError:
                return self._unusable(name, "a number")
            if not math.isfinite(value):
                return self._refused(name, f"{value} is no number")
            return value
        number = self.number(name)
        return None if number is None else float(number)

    def flag(self, name: str) -> Optional[bool]:
        """True or false, also written as 1 or 0."""
        value = self.data.get(name)
        if value is None or isinstance(value, bool):
            return value
        if isinstance(value, (int, float)) and value in (0, 1):
            return bool(value)
        return self._unusable(name, "true or false")

    def integer(self, name: str) -> Optional[int]:
        """An integer SQLite can store, also written as a text of digits, as
        Chromium writes its times."""
        value = self.data.get(name)
        if value is None or value == "":
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            return self._unusable(name, "an integer")
        try:
            number = int(value)
        except (ValueError, OverflowError):
            return self._refused(name, "the value is no integer")
        if not SQLITE_INT_MIN <= number <= SQLITE_INT_MAX:
            return self._refused(name, "the number has more than 64 bits")
        return number

    def webkit_time(self, name: str) -> Optional[datetime]:
        """A time in microseconds since 1601. A number that is no time of a
        browser (0: not set) is None without a fault."""
        return webkit_to_datetime(self.integer(name))

    def webkit_iso(self, name: str) -> Optional[str]:
        """``webkit_time`` as ISO 8601 text."""
        time = self.webkit_time(name)
        return time.isoformat() if time else None

    def hand_over(self, unread: Optional[UnreadParts], part: str, unit: str = "record(s)") -> None:
        """Count the values that could not be used as values of ``part``;
        without ``unread`` the first one raises ``PartNotRead``."""
        for error in self.errors:
            if unread is None:
                raise PartNotRead(f"a value of {part} could not be read: {error}")
            unread.values(part, unit).add(error)

    def _unusable(self, name: str, wanted: str) -> None:
        self.errors.append(
            TypeError(f"{self._prefix}{name} is {json_type(self.data[name])}, not {wanted}")
        )

    def _refused(self, name: str, reason: str) -> None:
        self.errors.append(ValueError(f"{self._prefix}{name}: {reason}"))


def _is_nested_deeper(value: Any, levels: int) -> bool:
    level = [value]
    for _ in range(levels):
        level = [
            inner for outer in level if isinstance(outer, (dict, list))
            for inner in (outer.values() if isinstance(outer, dict) else outer)
        ]
        if not level:
            return False
    return True


class UnusableLimit:
    """
    How many entries that cannot be used the lists of one file may have.

    A small compressed file can be made to hold millions of them, and each
    takes time. A list ends after ``PER_LIST``; when the file had ``IN_ALL``,
    each further list ends after ``LATER``. So a list full of them does not
    cost the other lists of the file theirs.
    """

    PER_LIST = 100_000
    IN_ALL = 1_000_000
    LATER = 1_000

    def __init__(self) -> None:
        self._count = 0

    def ends(self, in_list: int) -> bool:
        """Count one more; whether the list, which had ``in_list`` with it,
        ends here."""
        self._count += 1
        return in_list >= (self.PER_LIST if self._count <= self.IN_ALL else self.LATER)


def entries_within(
    entries: List[Any], limit: TextLimit, size: int, *, part: str, unread: Optional[UnreadParts]
) -> Iterator[Tuple[int, Any]]:
    """
    ``enumerate(entries)`` for a list of a file that is decompressed: each
    entry counts ``size`` of ``limit``, also one that gives no record. Where
    the limit is used up, reading the list ends, and that is counted. A small
    file can be made to hold millions of entries. ``limit`` is one for the
    entries alone: the rows have theirs, or entries that give none would cost
    the readable ones.
    """
    for index, entry in enumerate(entries):
        if not limit.allows(size):
            row_not_read(PartNotRead(
                f"reading stopped after {index} of {len(entries)} entries: the entries of the file "
                f"are together more than {limit.limit} characters"
            ), part, unread, _LIST_END)
            return
        limit.take_size(size)
        yield index, entry


def read_entries(
    entries: Iterable[Tuple[Any, Any]],
    convert: Callable[[Any, JsonEntry], Optional[T]],
    *,
    part: str,
    unit: str = "record(s)",
    unread: Optional[UnreadParts] = None,
    limit: Optional[UnusableLimit] = None,
) -> List[T]:
    """
    The records of the entries of an object (``items()``) or of a list
    (``enumerate()``).

    Args:
        entries: Pairs of a key and the entry
        convert: Makes the record of one entry; what it raises is an entry
            that cannot be used. None: the entry does not belong to the part.
        part: The part of the file, for the reason
        unit: What is counted
        unread: Counts the entries and values that cannot be used. Without it
            one raises ``PartNotRead``.
        limit: Ends the list when too many entries cannot be used, and that
            is counted
    """
    records: List[T] = []
    unusable = 0
    for number, (key, value) in enumerate(entries, start=1):
        try:
            entry = JsonEntry(json_object(value, "the entry"))
            record = convert(key, entry)
            if unread is None and entry.errors:
                raise entry.errors[0]
        except Exception as error:
            if unread is None:
                raise PartNotRead(f"an entry of {part} could not be read: {type(error).__name__}: {error}") from error
            unread.rows(part, unit).add(error)
            unusable += 1
            if limit is not None and limit.ends(unusable):
                row_not_read(PartNotRead(
                    f"reading stopped after {number} entries, {unusable} of them could not be used"
                ), part, unread, _LIST_END)
                break
            continue
        entry.hand_over(unread, part, unit)
        if record is not None:
            records.append(record)
    return records
