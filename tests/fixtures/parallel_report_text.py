"""Keep a parallel test run alive when a test report holds a lone surrogate.

A file name read from a disk can hold a lone surrogate (``"name\\udcff.jpg"``),
and tests log or compare such names. With ``pytest -n`` a worker sends each
test report to the main process as UTF-8, and a lone surrogate cannot be
encoded: the worker ends with an INTERNALERROR and the whole run stops early,
with a summary line that counts only the tests run until then. The text is in
the report of a passed test too (the "Captured log" section).

This plugin writes every lone surrogate of a report as its escape
(``\\udcff``) before the report is sent. A serial run does not send reports
and is not changed.
"""
from __future__ import annotations

from typing import Any

import pytest


def _sendable(value: Any) -> Any:
    """``value`` with every lone surrogate in its strings written as an escape."""
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            return value.encode("utf-8", "backslashreplace").decode("utf-8")
        return value
    if isinstance(value, dict):
        return {_sendable(key): _sendable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_sendable(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_sendable(item) for item in value)
    return value


@pytest.hookimpl(hookwrapper=True)
def pytest_report_to_serializable(report: Any):
    outcome = yield
    data = outcome.get_result()
    if data is not None:
        outcome.force_result(_sendable(data))
