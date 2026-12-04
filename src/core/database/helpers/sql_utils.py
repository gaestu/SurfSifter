"""
Small SQL building utilities shared by helpers and the UI data layer.
"""
from __future__ import annotations

import json
from typing import Any, Dict

# Escape character for LIKE patterns built with ``escape_like``; use it as
# ``... LIKE ? ESCAPE '\'``.
LIKE_ESCAPE_CHAR = "\\"


def escape_like(value: str) -> str:
    """Escape ``value`` so SQL LIKE matches it literally (with ``ESCAPE '\\'``).

    ``%``, ``_`` and the escape character itself are escaped; add any
    wildcards around the result yourself (e.g. ``f"%{escape_like(s)}%"``).
    """
    return (
        value.replace(LIKE_ESCAPE_CHAR, LIKE_ESCAPE_CHAR * 2)
        .replace("%", LIKE_ESCAPE_CHAR + "%")
        .replace("_", LIKE_ESCAPE_CHAR + "_")
    )


# Range of an SQLite INTEGER; a larger Python int cannot be bound
SQLITE_INT_MIN = -(2 ** 63)
SQLITE_INT_MAX = 2 ** 63 - 1


def _storable_text(text: str) -> str:
    """``text`` unchanged, or with every character UTF-8 cannot encode as an escape."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return text.encode("utf-8", "backslashreplace").decode("utf-8")
    return text


def bindable_value(value: Any) -> Any:
    """
    Make a value read from evidence safe to bind as an SQLite parameter.

    Values SQLite stores as they are stay unchanged: ``None``, ``bool``,
    ``float``, ``bytes``, an ``int`` in the 64-bit range and text UTF-8 can
    encode. Everything else becomes text:

    - text that SQLite cannot store keeps its readable characters, the
      others are written as escapes (``\\ud800``);
    - an ``int`` out of range becomes its decimal digits;
    - a ``dict`` or ``list`` becomes JSON, any other object ``str(value)``.

    A batch insert fails as a whole when one value cannot be bound, so one
    such value in an evidence file must not cost the rows of the others
    (#134).
    """
    if value is None or isinstance(value, (bool, float, bytes)):
        return value
    if isinstance(value, int):
        return value if SQLITE_INT_MIN <= value <= SQLITE_INT_MAX else str(value)
    if isinstance(value, str):
        return _storable_text(value)
    if isinstance(value, (dict, list, tuple)):
        try:
            return _storable_text(json.dumps(value, ensure_ascii=False, default=str))
        except (TypeError, ValueError):
            pass
    return _storable_text(str(value))


def bindable_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """A copy of ``record`` with every value made safe by ``bindable_value``."""
    return {key: bindable_value(value) for key, value in record.items()}
