"""Tests for the plugin that waits for running Qt threads at the end of a test process.

Each case runs a small test file in a pytest process of its own, because the
fault ends the process.
"""
from __future__ import annotations

import os
from pathlib import Path

import pytest

from tests.fixtures import qt_threads_at_exit

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

pytest_plugins = ["pytester"]

INNER_TEST = """
import time
from PySide6.QtCore import QCoreApplication, QThread

class SlowWorker(QThread):
    def run(self):
        time.sleep(1.5)

KEPT = []

def test_leaves_a_thread_running():
    app = QCoreApplication.instance() or QCoreApplication([])
    worker = SlowWorker()
    worker.start()
    KEPT.append(worker)  # like a thread the application keeps until it has ended
    assert worker.isRunning()
"""


def test_process_ends_cleanly_when_a_thread_still_runs(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(test_inner=INNER_TEST)
    # As a conftest.py: the inner process does not have this repository on its path
    pytester.makeconftest(Path(qt_threads_at_exit.__file__).read_text(encoding="utf-8"))

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    assert result.ret == 0
    result.assert_outcomes(passed=1)
    result.stdout.fnmatch_lines(["*Waited for threads still running*SlowWorker*"])
    assert "Destroyed while thread" not in result.stderr.str()


def test_without_the_plugin_the_process_is_ended_by_qt(pytester: pytest.Pytester) -> None:
    """The fault the plugin is for; when this test fails, the plugin is no longer needed."""
    pytester.makepyfile(test_inner=INNER_TEST)

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    assert result.ret != 0
    assert "Destroyed while thread" in result.stderr.str()


def test_nothing_is_done_without_qt(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(test_inner="def test_plain():\n    pass\n")
    pytester.makeconftest(Path(qt_threads_at_exit.__file__).read_text(encoding="utf-8"))

    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")

    assert result.ret == 0
    assert "Waited for threads" not in result.stdout.str()
