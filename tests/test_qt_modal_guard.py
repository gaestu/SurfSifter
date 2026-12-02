"""Tests for the guard against unexpected modal dialogs (issue #80).

Each case runs a small test file in an inner pytest session with the guard
plugin, because a dialog opened in this test would fail this test itself.
"""
from __future__ import annotations

import os

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

pytest_plugins = ["pytester"]

GUARD_PLUGIN = "tests.fixtures.qt_modal_guard"

INNER_HEADER = """
from PySide6.QtWidgets import QApplication, QFileDialog, QMessageBox

def _app():
    return QApplication.instance() or QApplication([])
"""


def _run(pytester: pytest.Pytester, body: str) -> pytest.RunResult:
    pytester.makepyfile(test_inner=INNER_HEADER + body)
    return pytester.runpytest("-p", GUARD_PLUGIN, "-p", "no:cacheprovider")


def test_static_message_box_fails_the_test(pytester: pytest.Pytester) -> None:
    result = _run(
        pytester,
        """
def test_box():
    QMessageBox.critical(None, "Preview Error", "Failed to open preview")
""",
    )

    result.assert_outcomes(failed=1, errors=1)
    result.stdout.fnmatch_lines(
        ["*Unexpected modal dialog: QMessageBox.critical('Preview Error', 'Failed to open preview')*"]
    )


def test_dialog_exec_fails_the_test(pytester: pytest.Pytester) -> None:
    result = _run(
        pytester,
        """
def test_exec():
    _app()
    box = QMessageBox()
    box.exec()
""",
    )

    result.assert_outcomes(failed=1, errors=1)
    result.stdout.fnmatch_lines(["*Unexpected modal dialog: QDialog.exec*"])


def test_file_dialog_fails_the_test(pytester: pytest.Pytester) -> None:
    result = _run(
        pytester,
        """
def test_file_dialog():
    QFileDialog.getSaveFileName(None, "Export")
""",
    )

    result.assert_outcomes(failed=1, errors=1)
    result.stdout.fnmatch_lines(["*Unexpected modal dialog: QFileDialog.getSaveFileName('Export')*"])


def test_swallowed_dialog_still_fails_at_teardown(pytester: pytest.Pytester) -> None:
    result = _run(
        pytester,
        """
def test_swallowed():
    try:
        QMessageBox.warning(None, "Title", "Text")
    except Exception:
        pass
""",
    )

    result.assert_outcomes(passed=1, errors=1)
    result.stdout.fnmatch_lines(
        ["*Unexpected modal dialog(s) opened during the test: QMessageBox.warning('Title', 'Text')*"]
    )


def test_dialog_patched_by_the_test_is_allowed(pytester: pytest.Pytester) -> None:
    result = _run(
        pytester,
        """
from unittest.mock import patch

def test_monkeypatched(monkeypatch):
    monkeypatch.setattr(QMessageBox, "question", staticmethod(lambda *a, **k: QMessageBox.No))
    assert QMessageBox.question(None, "Title", "Text") == QMessageBox.No

def test_patch_object():
    _app()
    with patch.object(QMessageBox, "exec", return_value=0) as exec_:
        QMessageBox().exec()
    exec_.assert_called_once()

def test_guard_is_back_after_patch():
    with patch.object(QMessageBox, "information"):
        pass
    try:
        QMessageBox.information(None, "Title", "Text")
    except AssertionError:
        return
    raise RuntimeError("guard was not restored")
""",
    )

    # The last test catches the guard's exception on purpose, so its call is
    # still reported at teardown.
    result.assert_outcomes(passed=3, errors=1)
