"""Values of the Shellbags and AppCompatCache rows as the two tables show them.

Registry Reader keeps the details of a shellbag or AppCompatCache entry in
``os_indicators.extra_json``. A row of an older version, or one written by
hand, can hold NULL, a text that is not JSON or an object without a key; the
tables then show empty cells.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional


def extra_of(extra_json: Optional[str]) -> Dict[str, Any]:
    """The JSON object of ``extra_json``; empty if it is NULL, not JSON or no object."""
    if not extra_json:
        return {}
    try:
        extra = json.loads(extra_json)
    except (TypeError, ValueError):
        return {}
    return extra if isinstance(extra, dict) else {}


def utc_second(value: Any) -> str:
    """A stored ISO time as ``YYYY-MM-DD HH:MM:SS`` in UTC, cut to the second.

    Empty for None or an empty text. A text that is no ISO time is shown as
    it is stored, so that nothing of the row is hidden.
    """
    if value is None or value == "":
        return ""
    if not isinstance(value, str):
        return str(value)
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return value
    if moment.tzinfo is not None:
        moment = moment.astimezone(timezone.utc)
    # The microseconds are left out: the time is cut, not rounded. Not
    # strftime, which writes a year before 1000 without its zeros on Linux
    return (
        f"{moment.year:04d}-{moment.month:02d}-{moment.day:02d} "
        f"{moment.hour:02d}:{moment.minute:02d}:{moment.second:02d}"
    )


def shown_value(value: Any) -> str:
    """A stored value (a number, a name) as text; empty for None."""
    if value is None:
        return ""
    return str(value)


def numeric_or_none(value: Any) -> Optional[int]:
    """The value if it is a whole number (not a bool), else None: for an order."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def csv_value(value: Any) -> Any:
    """A stored value for a CSV cell: an object or list as JSON, None empty."""
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return value
