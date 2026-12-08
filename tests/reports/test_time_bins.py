"""Tests for the shared chart intervals of the report modules (reports.time_bins)."""

from __future__ import annotations

from datetime import date

from reports.time_bins import (
    MAX_AUTO_BARS,
    choose_interval,
    interval_label,
    interval_starts,
)


def test_interval_starts_lists_the_empty_intervals_too():
    assert interval_starts(date(2024, 1, 31), date(2024, 4, 2), "month") == [
        date(2024, 1, 1), date(2024, 2, 1), date(2024, 3, 1), date(2024, 4, 1),
    ]
    assert interval_starts(date(2024, 1, 3), date(2024, 1, 15), "week") == [
        date(2024, 1, 1), date(2024, 1, 8), date(2024, 1, 15),
    ]
    assert interval_starts(date(2020, 5, 18), date(2022, 1, 1), "year") == [
        date(2020, 1, 1), date(2021, 1, 1), date(2022, 1, 1),
    ]


def test_interval_starts_at_the_end_of_the_calendar():
    assert interval_starts(date(9999, 12, 30), date(9999, 12, 31), "day") == [
        date(9999, 12, 30), date(9999, 12, 31),
    ]
    assert interval_starts(date(9998, 6, 1), date(9999, 12, 31), "year") == [
        date(9998, 1, 1), date(9999, 1, 1),
    ]


def test_choose_interval_with_its_own_maximum():
    first, last = date(2020, 5, 18), date(2025, 12, 6)  # 68 months
    assert choose_interval(first, last) == "month"
    assert choose_interval(first, last, max_bars=60) == "year"
    assert choose_interval(first, last, max_bars=80) == "month"
    assert MAX_AUTO_BARS == 120


def test_interval_label():
    assert interval_label(date(2024, 3, 1), "month", "eu") == "03.2024"
    assert interval_label(date(2024, 3, 1), "month", "us") == "03/2024"
    assert interval_label(date(2024, 1, 1), "year", "eu") == "2024"
    assert interval_label(date(2024, 3, 4), "day", "eu") == "04.03.2024"
    assert interval_label(date(2024, 3, 4), "week", "us") == "03/04/2024"
