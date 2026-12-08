"""Time intervals for the charts of the report modules.

A chart counts records per day, week (Monday to Sunday), month or year, in
UTC. The helpers here choose the interval, list the intervals of a span and
read stored times as UTC. They hold no state and use no clock, so the same
records give the same chart on every run.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any, List, Optional

from .dates import format_date

# The automatic interval keeps a chart at or below this number of bars, if
# a year per bar is enough for that.
MAX_AUTO_BARS = 120

# No chart has more bars than this, whatever the interval. A time far off
# (an evidence can hold a year like 2999) would otherwise make a chart of
# many thousands of bars. Above it the next coarser interval is used.
MAX_BARS = 1000

# From fine to coarse. "year" is used only when month gives too many bars.
INTERVAL_STEPS = ("day", "week", "month", "year")


def parse_record_time(value: Any) -> Optional[datetime]:
    """Read a stored time as UTC.

    The time is read as ISO 8601. A time with an offset is converted to
    UTC; a time without an offset is taken as UTC. Returns a naive datetime
    in UTC, or None if the value is empty or cannot be read.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        try:
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
        except (OverflowError, ValueError):
            # In UTC the time would be before the year 1 or after 9999
            return None
    return parsed


def interval_start(day: date, interval: str) -> date:
    """First day of the interval that holds ``day``."""
    if interval == "week":
        return day - timedelta(days=day.weekday())
    if interval == "month":
        return day.replace(day=1)
    if interval == "year":
        return date(day.year, 1, 1)
    return day


def next_interval(start: date, interval: str) -> date:
    """First day of the interval after the one that starts on ``start``."""
    if interval == "week":
        return start + timedelta(days=7)
    if interval == "month":
        if start.month == 12:
            return date(start.year + 1, 1, 1)
        return date(start.year, start.month + 1, 1)
    if interval == "year":
        return date(start.year + 1, 1, 1)
    return start + timedelta(days=1)


def count_intervals(first: date, last: date, interval: str) -> int:
    """Number of intervals from the one of ``first`` to the one of ``last``."""
    start = interval_start(first, interval)
    end = interval_start(last, interval)
    if interval == "week":
        return (end - start).days // 7 + 1
    if interval == "month":
        return (end.year - start.year) * 12 + (end.month - start.month) + 1
    if interval == "year":
        return end.year - start.year + 1
    return (end - start).days + 1


def choose_interval(first: date, last: date, max_bars: int = MAX_AUTO_BARS) -> str:
    """The smallest of day, week and month that keeps a chart at
    ``max_bars`` or fewer; year if none of them does."""
    for interval in ("day", "week", "month"):
        if count_intervals(first, last, interval) <= max_bars:
            return interval
    return "year"


def fit_interval(first: date, last: date, interval: str) -> Optional[str]:
    """``interval``, or the next coarser one that keeps the chart at
    MAX_BARS or fewer. None if not even a year per bar does."""
    for step in INTERVAL_STEPS[INTERVAL_STEPS.index(interval):]:
        if count_intervals(first, last, step) <= MAX_BARS:
            return step
    return None


def interval_starts(first: date, last: date, interval: str) -> List[date]:
    """First days of every interval from the one of ``first`` to the one of
    ``last``, also the empty ones in between."""
    current = interval_start(first, interval)
    end = interval_start(last, interval)
    starts = []
    while True:
        starts.append(current)
        if current >= end:
            # Stop before the step: there is no interval after the year 9999
            break
        current = next_interval(current, interval)
    return starts


def interval_label(start: date, interval: str, date_format: str) -> str:
    """Label of the interval that starts on ``start``: the date of its first
    day, ``MM.YYYY`` (``MM/YYYY``) for a month, the year for a year."""
    if interval == "year":
        return str(start.year)
    if interval == "month":
        return start.strftime("%m/%Y" if date_format == "us" else "%m.%Y")
    return format_date(start.isoformat(), date_format)
