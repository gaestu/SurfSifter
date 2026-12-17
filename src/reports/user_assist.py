"""Focus time and last run of a UserAssist entry for the report modules.

Registry Reader writes a UserAssist entry as an ``os_indicators`` row of type
``execution:user_assist``. Its ``extra_json`` holds the focus time in
milliseconds under ``focus_time_ms`` and the last run as an ISO 8601 time in
UTC under ``last_run_utc`` (``extractors.system.registry.parser``,
``_process_user_assist``). The Application Execution and the System Summary
report modules read both values with ``user_assist_times``, so the two show
the same text for the same row.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional, Tuple

from .dates import format_datetime


def _milliseconds_or_none(value: Any) -> Optional[int]:
    """Return ``value`` as an int; None if it is None, "" or cannot be
    converted by ``int()`` (for example "1500.0", infinity, NaN)."""
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def format_focus_time(milliseconds: Optional[int]) -> str:
    """Return a focus time in milliseconds as "45s", "2m 5s" or "1h 3m".

    The text is cut to whole seconds (whole minutes from one hour on). 0 gives
    "0s": a program that ran and never had the focus. None and a negative
    number give "".
    """
    if milliseconds is None or milliseconds < 0:
        return ""

    seconds = milliseconds // 1000
    if seconds < 60:
        return f"{seconds}s"

    minutes = seconds // 60
    remaining_seconds = seconds % 60
    if minutes < 60:
        return f"{minutes}m {remaining_seconds}s"

    hours = minutes // 60
    remaining_minutes = minutes % 60
    return f"{hours}h {remaining_minutes}m"


def user_assist_times(extra: Any, date_format: str = "eu") -> Tuple[str, str]:
    """Return the focus time and the last run of a UserAssist row as text.

    ``extra`` is the parsed ``extra_json`` of the row (a dict); anything that
    is not a mapping gives two empty texts. An empty text means the value is
    missing, could not be read, or (focus time) is negative; the report
    templates show "—" for it. A focus time of 0 is "0s".

    - Focus time: ``focus_time_ms`` as formatted by ``format_focus_time``. When
      that gives no text, the value of the older key ``focus_time`` is shown
      as its text (``str()``, surrounding spaces removed).
    - Last run: ``last_run_utc``, or the older key ``last_run`` when it is
      empty, formatted in ``date_format`` with the time to the minute and
      without a time zone conversion. A text that cannot be read as a time is
      shown as stored.

    ``focus_time`` and ``last_run`` are older key names that no released
    version of Registry Reader wrote; kept because the Application Execution
    module read them.
    """
    if not isinstance(extra, Mapping):
        return "", ""

    focus_time = format_focus_time(_milliseconds_or_none(extra.get("focus_time_ms")))
    if not focus_time:
        legacy_focus_time = extra.get("focus_time")
        if legacy_focus_time is not None:
            focus_time = str(legacy_focus_time).strip()

    last_run_raw = extra.get("last_run_utc") or extra.get("last_run")
    last_run = ""
    if last_run_raw:
        last_run = format_datetime(str(last_run_raw), date_format, include_seconds=False)

    return focus_time, last_run
