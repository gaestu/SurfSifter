"""Tests for the plugin that keeps a parallel run alive (lone surrogate in a report).

The end-to-end cases run a small test file in an inner pytest session with
``-n 2``: without the plugin such a run ends with an INTERNALERROR.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from tests.fixtures import parallel_report_text
from tests.fixtures.parallel_report_text import _sendable

pytest_plugins = ["pytester"]


INNER_TESTS = r"""
import logging

def test_logs_a_name_that_is_not_valid_unicode():
    logging.getLogger("inner").warning("Failed to copy %s", "name\udcff.jpg")

def test_fails_with_a_name_that_is_not_valid_unicode():
    assert "name\udcff.jpg" == "name.jpg"

def test_plain():
    pass
"""


def test_text_without_a_lone_surrogate_is_returned_unchanged():
    data = {"sections": [("Captured log call", "a ä \U0001f600")], "count": 3, "none": None}

    assert _sendable(data) == data


def test_a_lone_surrogate_is_written_as_its_escape_at_every_depth():
    data = {
        "nodeid": "a::b",
        "sections": [("Captured log call", "Failed to copy name\udcff.jpg")],
        "longrepr": {"reprcrash": {"message": "x\ud800y"}, "chain": [("z\udfff",)]},
        "key\udc80": 1,
    }

    clean = _sendable(data)

    assert clean["sections"] == [("Captured log call", "Failed to copy name\\udcff.jpg")]
    assert clean["longrepr"] == {"reprcrash": {"message": "x\\ud800y"}, "chain": [("z\\udfff",)]}
    assert clean["key\\udc80"] == 1
    assert clean["nodeid"] == "a::b"


def test_a_parallel_run_with_such_reports_runs_to_its_end(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(test_inner=INNER_TESTS)
    # As a conftest.py, so that the worker processes load it too
    pytester.makeconftest(Path(parallel_report_text.__file__).read_text(encoding="utf-8"))

    result = pytester.runpytest("-n", "2", "-p", "no:cacheprovider", "-o", "log_level=WARNING")

    result.assert_outcomes(passed=2, failed=1)
    assert "INTERNALERROR" not in result.stdout.str() + result.stderr.str()
    result.stdout.fnmatch_lines(["*name\\udcff.jpg*"])


def test_without_the_plugin_such_a_run_stops_early(pytester: pytest.Pytester) -> None:
    """The fault the plugin is for; when this test fails, pytest-xdist handles it itself."""
    pytester.makepyfile(test_inner=INNER_TESTS)

    result = pytester.runpytest("-n", "2", "-p", "no:cacheprovider")

    assert "INTERNALERROR" in result.stdout.str() + result.stderr.str()
