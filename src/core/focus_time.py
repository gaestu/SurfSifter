"""Focus time of a UserAssist entry as text.

The focus time is stored in milliseconds (``focus_time_ms`` in the
``extra_json`` of an ``os_indicators`` row). The report modules and the OS
Artifacts tab show it with this one function, so the two give the same text
for the same row (#235).
"""
from __future__ import annotations

from typing import Any

__all__ = ["format_focus_time"]


def format_focus_time(milliseconds: Any) -> str:
    """Return a focus time in milliseconds as "45s", "2m 5s" or "1h 3m".

    The text is cut to whole seconds (whole minutes from one hour on). 0 gives
    "0s": a program that ran and never had the focus. A missing value (None or
    ""), a negative number and a value that ``int()`` cannot convert (for
    example "1500.0", infinity, NaN) give "".
    """
    if milliseconds in (None, ""):
        return ""
    try:
        value = int(milliseconds)
    except (TypeError, ValueError, OverflowError):
        return ""
    if value < 0:
        return ""

    seconds = value // 1000
    if seconds < 60:
        return f"{seconds}s"

    minutes = seconds // 60
    remaining_seconds = seconds % 60
    if minutes < 60:
        return f"{minutes}m {remaining_seconds}s"

    hours = minutes // 60
    remaining_minutes = minutes % 60
    return f"{hours}h {remaining_minutes}m"
