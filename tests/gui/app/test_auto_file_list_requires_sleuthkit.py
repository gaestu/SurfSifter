"""Automatic file list generation when an image is added (issues #103, #104).

``fls`` is the only source of the file list. When it is missing while
evidence is added, the user is told so in a warning; the generation is not
skipped silently, and no CSV import is offered (#103).

With ``fls``, the generation is a run of the File List extractor through the
evidence's Extraction tab (#104), so the main window has no generation code of
its own. What it does with the outcome:

- success and Cancel show no dialog;
- a failed generation shows a warning with the error and says that File List
  can be run from the Extraction tab; so does an exception from the tab, which
  must not reach the caller (it would add the evidence a second time);
- the warning shows its text as plain text, because the error can hold tool
  output;
- a partial generation (#105) counts as generated and shows a warning
  ("File list incomplete") naming the partitions from ``manifest.json``.

``MainWindow._auto_generate_file_list`` is called on a stand-in for the
window, so no MainWindow is built and no dialog is shown.
"""
from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QMessageBox

import app.main as main_module
import extractors.system.file_list.sleuthkit_generator as generator_module
import extractors.system.file_list.sleuthkit_utils as sleuthkit_utils
from app.features.extraction.tab import UnattendedRunOutcome
from app.main import FILE_LIST_GENERATION_FAILED_TITLE, FILE_LIST_INCOMPLETE_TITLE, MainWindow
from extractors.system.file_list.sleuthkit_utils import (
    SLEUTHKIT_REQUIRED_DETAILS,
    SLEUTHKIT_REQUIRED_TITLE,
)

pytestmark = pytest.mark.gui_offscreen

FLS_PATH = "/opt/sleuthkit/bin/fls"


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
def plain_warnings(monkeypatch):
    """Replace the plain-text warning of the main window; record its use."""
    shown = []
    monkeypatch.setattr(
        main_module,
        "_show_plain_warning",
        lambda parent, title, text: shown.append((parent, title, text)),
    )
    return shown


@pytest.fixture
def no_generator(monkeypatch):
    """The main window never builds the generator itself."""

    def unexpected_generator(*args, **kwargs):  # noqa: ARG001
        raise AssertionError("SleuthKitFileListGenerator was constructed")

    monkeypatch.setattr(generator_module, "SleuthKitFileListGenerator", unexpected_generator)


@pytest.fixture
def fls_present(monkeypatch):
    monkeypatch.setattr(sleuthkit_utils, "get_sleuthkit_bin", lambda name, *a, **k: FLS_PATH)


@pytest.fixture
def window():
    return SimpleNamespace(logger=Mock(), db_manager=Mock())


def tab_with_outcome(outcome) -> Mock:
    """Stand-in for the Extraction tab; ``outcome`` is returned or raised."""
    tab = Mock(spec=["run_extractor_unattended", "log_unattended_run"])
    if isinstance(outcome, Exception):
        tab.run_extractor_unattended.side_effect = outcome
    else:
        tab.run_extractor_unattended.return_value = outcome
    return tab


# ---------------------------------------------------------------------------
# fls is required (#103)
# ---------------------------------------------------------------------------

def test_missing_fls_is_reported_to_the_user(
    monkeypatch, window, warnings_shown, plain_warnings, no_generator
):
    asked_for = []

    def fake_get_sleuthkit_bin(name, *args, **kwargs):  # noqa: ARG001
        asked_for.append(name)
        return None

    monkeypatch.setattr(sleuthkit_utils, "get_sleuthkit_bin", fake_get_sleuthkit_bin)
    tab = tab_with_outcome(UnattendedRunOutcome("success"))

    returned = MainWindow._auto_generate_file_list(window, tab)

    assert returned is False
    assert asked_for == ["fls"]

    assert len(warnings_shown) == 1
    parent, title, text = warnings_shown[0]
    assert parent is window
    assert title == SLEUTHKIT_REQUIRED_TITLE
    assert "No file list was generated" in text
    assert SLEUTHKIT_REQUIRED_DETAILS in text
    assert "csv" not in f"{title} {text}".lower()
    assert plain_warnings == []

    # Logged as a warning; the tab is not asked to run and no database is opened
    window.logger.warning.assert_called_once()
    window.logger.info.assert_not_called()
    tab.run_extractor_unattended.assert_not_called()
    window.db_manager.get_evidence_conn.assert_not_called()
    # The evidence log says why the evidence has no file list
    tab.log_unattended_run.assert_called_once_with(
        "file_list",
        "Automatic file list generation not started: SleuthKit (fls) was not found",
        "warning",
    )


# ---------------------------------------------------------------------------
# One path: the Extraction tab runs File List (#104)
# ---------------------------------------------------------------------------

def test_generation_is_a_run_of_file_list_in_the_extraction_tab(
    window, fls_present, warnings_shown, plain_warnings, no_generator
):
    tab = tab_with_outcome(UnattendedRunOutcome("success"))

    returned = MainWindow._auto_generate_file_list(window, tab)

    assert returned is True
    tab.run_extractor_unattended.assert_called_once()
    args, kwargs = tab.run_extractor_unattended.call_args
    assert args == ("file_list",)
    assert set(kwargs) == {"progress_title", "progress_text"}
    assert kwargs["progress_title"]
    assert "file list" in kwargs["progress_text"].lower()

    assert warnings_shown == []
    assert plain_warnings == []
    window.logger.info.assert_called_once()
    window.logger.warning.assert_not_called()
    # The window opens no evidence database for it
    window.db_manager.get_evidence_conn.assert_not_called()


def test_cancelled_generation_shows_no_dialog(window, fls_present, warnings_shown, plain_warnings):
    tab = tab_with_outcome(UnattendedRunOutcome("cancelled"))

    returned = MainWindow._auto_generate_file_list(window, tab)

    assert returned is False
    assert warnings_shown == []
    assert plain_warnings == []
    window.logger.info.assert_called_once()
    window.logger.warning.assert_not_called()


def test_failed_generation_is_shown_with_the_error(window, fls_present, warnings_shown, plain_warnings):
    error = (
        "Generation failed\n"
        "No partition of the image could be listed. "
        "Partition 1: fls failed (allocated pass: exit code 1: <b>Cannot determine file system type</b>)."
    )
    tab = tab_with_outcome(UnattendedRunOutcome("failed", error))

    returned = MainWindow._auto_generate_file_list(window, tab)

    assert returned is False
    assert warnings_shown == []  # not the rich-text capable static box
    assert len(plain_warnings) == 1
    parent, title, text = plain_warnings[0]
    assert parent is window
    assert title == FILE_LIST_GENERATION_FAILED_TITLE == "File list generation failed"
    assert error in text
    assert "missing or incomplete" in text
    assert "Run File List in the Extraction tab" in text
    assert "csv" not in text.lower()
    window.logger.warning.assert_called_once()
    assert error in window.logger.warning.call_args.args


def test_exception_from_the_tab_is_shown_and_does_not_reach_the_caller(
    window, fls_present, warnings_shown, plain_warnings
):
    tab = tab_with_outcome(RuntimeError("worker could not be started"))

    returned = MainWindow._auto_generate_file_list(window, tab)

    assert returned is False
    assert warnings_shown == []
    assert len(plain_warnings) == 1
    _parent, title, text = plain_warnings[0]
    assert title == FILE_LIST_GENERATION_FAILED_TITLE
    assert "RuntimeError: worker could not be started" in text
    assert "Run File List in the Extraction tab" in text
    window.logger.exception.assert_called_once()


@pytest.mark.parametrize(
    "extraction_tab",
    [None, SimpleNamespace()],
    ids=["no_tab", "tab_without_unattended_run"],
)
def test_without_an_extraction_tab_nothing_is_generated(
    window, fls_present, warnings_shown, plain_warnings, extraction_tab
):
    returned = MainWindow._auto_generate_file_list(window, extraction_tab)

    assert returned is False
    assert warnings_shown == []
    assert plain_warnings == []
    window.logger.warning.assert_called_once()


# ---------------------------------------------------------------------------
# The failure dialog shows plain text
# ---------------------------------------------------------------------------

def test_plain_warning_does_not_render_its_text_as_rich_text(qtbot, monkeypatch):
    executed = []

    def fake_exec(box):
        executed.append(
            (box.windowTitle(), box.text(), box.textFormat(), box.icon(), box.standardButtons())
        )
        return QMessageBox.Ok

    monkeypatch.setattr(QMessageBox, "exec", fake_exec)
    text = "Partition 1: <b>bold</b> <img src='x'>"

    main_module._show_plain_warning(None, "File list generation failed", text)

    assert executed == [
        ("File list generation failed", text, Qt.PlainText, QMessageBox.Warning, QMessageBox.Ok)
    ]


# ---------------------------------------------------------------------------
# A partial generation (#105)
# ---------------------------------------------------------------------------

def test_partial_generation_is_generated_and_names_the_partitions(
    tmp_path, window, fls_present, warnings_shown, plain_warnings
):
    (tmp_path / "manifest.json").write_text(json.dumps({
        "status": "partial",
        "incomplete_partitions": [3],
        "partitions": [
            {"index": 2, "description": "Microsoft reserved partition", "listed": False},
            {"index": 3, "description": "<b>Basic data partition</b>", "listed": True},
        ],
        "fls_errors": [
            {"partition": 2, "pass_type": "allocated", "exit_code": 1, "stderr": "Possible encryption"},
            {"partition": 3, "pass_type": "deleted", "exit_code": 1, "stderr": "Cannot read block 42"},
        ],
    }))
    tab = tab_with_outcome(UnattendedRunOutcome("partial", output_dir=tmp_path))

    returned = MainWindow._auto_generate_file_list(window, tab)

    assert returned is True
    assert warnings_shown == []  # not the rich-text capable static box
    assert len(plain_warnings) == 1
    parent, title, text = plain_warnings[0]
    assert parent is window
    assert title == FILE_LIST_INCOMPLETE_TITLE == "File list incomplete"
    assert (
        "fls failed on partition 3 (\\x3cb\\x3eBasic data partition\\x3c/b\\x3e): "
        "deleted pass, exit code 1: Cannot read block 42."
    ) in text
    assert "partition 2" not in text
    assert "log of the evidence" in text
    window.logger.warning.assert_called_once()
    window.logger.info.assert_not_called()


def test_partial_generation_without_a_readable_manifest_still_warns(
    tmp_path, window, fls_present, warnings_shown, plain_warnings
):
    tab = tab_with_outcome(UnattendedRunOutcome("partial", output_dir=tmp_path))

    returned = MainWindow._auto_generate_file_list(window, tab)

    assert returned is True
    assert len(plain_warnings) == 1
    _parent, title, text = plain_warnings[0]
    assert title == FILE_LIST_INCOMPLETE_TITLE
    assert "fls failed on a partition." in text
