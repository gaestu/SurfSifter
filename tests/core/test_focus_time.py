"""The focus time text that the reports and the OS Artifacts tab share (#235)."""
from __future__ import annotations

import pytest

from core.focus_time import format_focus_time


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (0, "0s"),
        (999, "0s"),
        (45_000, "45s"),
        (125_000, "2m 5s"),
        (3_780_000, "1h 3m"),
        ("1500", "1s"),
        (None, ""),
        ("", ""),
        (-5, ""),
        ("many", ""),
        ([1], ""),
        (float("inf"), ""),
        (float("nan"), ""),
    ],
)
def test_format_focus_time(value, text):
    assert format_focus_time(value) == text
