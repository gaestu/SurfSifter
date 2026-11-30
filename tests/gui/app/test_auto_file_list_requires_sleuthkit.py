"""Automatic file list generation without SleuthKit (issue #103).

``fls`` is the only source of the file list. When it is missing while
evidence is added, the user is told so in a warning; the generation is not
skipped silently, and no CSV import is offered.

``MainWindow._auto_generate_file_list`` is called on a stand-in for the
window, so no MainWindow is built and no dialog is shown.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from PySide6.QtWidgets import QMessageBox

import app.main as main_module
import extractors.system.file_list.sleuthkit_generator as generator_module
import extractors.system.file_list.sleuthkit_utils as sleuthkit_utils
from app.main import MainWindow
from extractors.system.file_list.sleuthkit_utils import (
    SLEUTHKIT_REQUIRED_DETAILS,
    SLEUTHKIT_REQUIRED_TITLE,
)

pytestmark = pytest.mark.gui_offscreen

EWF_SEGMENTS = [Path("/evidence/image.E01")]


@pytest.fixture
def warnings_shown(monkeypatch):
    """Replace every message box; record the warnings."""
    shown = []

    def fake_warning(parent, title, text, *args, **kwargs):  # noqa: ARG001
        shown.append((parent, title, text))
        return QMessageBox.Ok

    def unexpected_box(*args, **kwargs):  # noqa: ARG001
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    assert main_module.QMessageBox is QMessageBox
    monkeypatch.setattr(QMessageBox, "warning", staticmethod(fake_warning))
    for name in ("critical", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))
    return shown


@pytest.fixture
def no_generator(monkeypatch):
    """The generator must not be built when fls is missing."""

    def unexpected_generator(*args, **kwargs):  # noqa: ARG001
        raise AssertionError("SleuthKitFileListGenerator was constructed")

    monkeypatch.setattr(generator_module, "SleuthKitFileListGenerator", unexpected_generator)


def test_missing_fls_is_reported_to_the_user(monkeypatch, warnings_shown, no_generator):
    asked_for = []

    def fake_get_sleuthkit_bin(name, *args, **kwargs):  # noqa: ARG001
        asked_for.append(name)
        return None

    monkeypatch.setattr(sleuthkit_utils, "get_sleuthkit_bin", fake_get_sleuthkit_bin)
    window = SimpleNamespace(logger=Mock(), db_manager=Mock())

    returned = MainWindow._auto_generate_file_list(
        window, evidence_id=1, evidence_label="img<b>4711", ewf_segments=EWF_SEGMENTS
    )

    assert returned is False
    assert asked_for == ["fls"]

    assert len(warnings_shown) == 1
    parent, title, text = warnings_shown[0]
    assert parent is window
    assert title == SLEUTHKIT_REQUIRED_TITLE
    # The label comes from the image file name; it is not put into the dialog text
    assert "No file list was generated" in text
    assert "4711" not in text
    assert SLEUTHKIT_REQUIRED_DETAILS in text
    assert "csv" not in f"{title} {text}".lower()

    # Logged as a warning, and the evidence database is not opened
    window.logger.warning.assert_called_once()
    window.logger.info.assert_not_called()
    window.db_manager.get_evidence_conn.assert_not_called()
