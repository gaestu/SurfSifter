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

from typing import Any, Mapping, Tuple

from core.focus_time import format_focus_time

from .dates import format_datetime


def user_assist_times(extra: Any, date_format: str = "eu") -> Tuple[str, str]:
    """Return the focus time and the last run of a UserAssist row as text.

    ``extra`` is the parsed ``extra_json`` of the row (a dict); anything that
    is not a mapping gives two empty texts. An empty text means the value is
    missing, could not be read, or (focus time) is negative; the report
    templates show "—" for it. A focus time of 0 is "0s".

    - Focus time: ``focus_time_ms`` as formatted by
      ``core.focus_time.format_focus_time``, which the OS Artifacts tab uses
      too. When that gives no text, the value of the older key ``focus_time``
      is shown as its text (``str()``, surrounding spaces removed).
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

    focus_time = format_focus_time(extra.get("focus_time_ms"))
    if not focus_time:
        legacy_focus_time = extra.get("focus_time")
        if legacy_focus_time is not None:
            focus_time = str(legacy_focus_time).strip()

    last_run_raw = extra.get("last_run_utc") or extra.get("last_run")
    last_run = ""
    if last_run_raw:
        last_run = format_datetime(str(last_run_raw), date_format, include_seconds=False)

    return focus_time, last_run
