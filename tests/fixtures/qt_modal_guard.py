"""Fail a test that opens a blocking dialog it did not patch (issue #80).

On the offscreen Qt platform nobody can click a modal dialog, so an
unexpected ``QMessageBox.critical()`` or ``dialog.exec()`` blocks the test
run forever. This plugin replaces every blocking dialog entry point with a
function that records the call and raises ``UnexpectedModalDialog``. The test
also fails at teardown if a call was recorded, in case the code under test
caught the exception.

A test that expects a dialog patches that entry point itself, for example
``monkeypatch.setattr(QMessageBox, "question", staticmethod(...))`` or
``patch.object(QMessageBox, "exec", ...)``. Its patch is applied after this
guard and takes precedence for the duration of the test.

The guard is active only when ``PySide6.QtWidgets`` is already imported, so
tests that never load Qt do not import it because of this plugin.
"""
from __future__ import annotations

import sys
from typing import Any

import pytest

# (class name, attribute names, is a static function)
_BLOCKING_ENTRY_POINTS: tuple[tuple[str, tuple[str, ...], bool], ...] = (
    ("QMessageBox", ("about", "aboutQt", "critical", "information", "question", "warning"), True),
    (
        "QFileDialog",
        (
            "getExistingDirectory",
            "getExistingDirectoryUrl",
            "getOpenFileName",
            "getOpenFileNames",
            "getOpenFileUrl",
            "getOpenFileUrls",
            "getSaveFileName",
            "getSaveFileUrl",
        ),
        True,
    ),
    ("QInputDialog", ("getDouble", "getInt", "getItem", "getMultiLineText", "getText"), True),
    ("QColorDialog", ("getColor",), True),
    ("QFontDialog", ("getFont",), True),
    # Covers QMessageBox(...).exec() and every other QDialog subclass that
    # does not override exec() in Python.
    ("QDialog", ("exec", "exec_"), False),
)
# QMenu.exec() is not guarded: it is a static and instance overload, and
# Shiboken resolves ``menu.exec()`` past a patched class attribute.


class UnexpectedModalDialog(AssertionError):
    """Raised when a test opens a blocking dialog it did not patch."""


def _describe_call(name: str, args: tuple[Any, ...]) -> str:
    texts = [repr(arg)[:120] for arg in args if isinstance(arg, str)]
    return f"{name}({', '.join(texts)})" if texts else name


def _make_blocker(name: str, calls: list[str], static: bool) -> Any:
    def blocked(*args: Any, **kwargs: Any) -> Any:
        description = _describe_call(name, args)
        calls.append(description)
        raise UnexpectedModalDialog(
            f"Unexpected modal dialog: {description}. It would block the test run "
            "on the offscreen platform; patch it in the test if it is expected."
        )

    return staticmethod(blocked) if static else blocked


@pytest.fixture(autouse=True)
def _fail_on_unexpected_modal_dialog(monkeypatch: pytest.MonkeyPatch):
    qt_widgets = sys.modules.get("PySide6.QtWidgets")
    if qt_widgets is None:
        yield
        return

    calls: list[str] = []
    for class_name, attributes, static in _BLOCKING_ENTRY_POINTS:
        cls = getattr(qt_widgets, class_name, None)
        if cls is None:
            continue
        for attribute in attributes:
            if attribute in cls.__dict__:
                monkeypatch.setattr(
                    cls, attribute, _make_blocker(f"{class_name}.{attribute}", calls, static)
                )

    yield

    if calls:
        pytest.fail(
            "Unexpected modal dialog(s) opened during the test: " + "; ".join(calls),
            pytrace=False,
        )
