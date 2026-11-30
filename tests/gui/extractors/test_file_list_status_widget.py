"""Status of the File List extractor without the CSV import (issue #103).

The status names SleuthKit (found, or required and missing) and the entries
in the database. It has no line for a CSV file, also not for the rows that
the removed CSV import wrote into an older case, and not for a
``file_list.csv`` left in the output folder.
"""
from __future__ import annotations

import pytest
from PySide6.QtWidgets import QLabel, QWidget

import extractors.system.file_list.ui as ui_module
from extractors.system.file_list import SystemFileListExtractor
from extractors.system.file_list.ui import FileListStatusWidget
from tests.fixtures.file_list_discovery import add_to_file_list

pytestmark = pytest.mark.gui_offscreen

FLS_PATH = "/opt/sleuthkit/bin/fls"


@pytest.fixture
def output_dir(tmp_path):
    """Output folder of an older case: the imported CSV is still there."""
    folder = tmp_path / "file_list"
    folder.mkdir()
    (folder / "file_list.csv").write_text("Filename\tFull Path\nboot.ini\tC:\\boot.ini\n")
    return folder


def status_text(widget: QWidget) -> str:
    labels = widget.findChildren(QLabel)
    assert len(labels) == 1
    return labels[0].text()


def test_imported_rows_are_shown_without_a_csv_line(
    qtbot, monkeypatch, case_context, evidence_db, output_dir
):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: None)
    add_to_file_list(evidence_db, case_context.evidence_id, "/boot.ini", None, import_source="ftk")
    add_to_file_list(evidence_db, case_context.evidence_id, "/ntldr", None, import_source="ftk")

    widget = FileListStatusWidget(None, output_dir, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    lines = status_text(widget).split("\n")
    assert "csv" not in status_text(widget).lower()
    assert lines[0].startswith("SleuthKit (fls) not found")
    assert "required" in lines[0]
    assert "Database: 2 entries" in lines
    assert "Source: ftk" in lines
    assert "Last written: 2026-01-01 00:00" in lines


def test_sleuthkit_path_is_shown_when_fls_is_found(
    qtbot, monkeypatch, case_context, evidence_db, output_dir
):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)

    widget = FileListStatusWidget(None, output_dir, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    lines = status_text(widget).split("\n")
    assert lines == [f"SleuthKit: {FLS_PATH}", "Database: No entries"]


def test_extractor_status_widget_follows_the_database(
    qtbot, monkeypatch, case_context, evidence_db, output_dir
):
    """The widget the Extraction tab gets from the extractor; refresh() reads again."""
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: None)
    parent = QWidget()
    qtbot.addWidget(parent)

    widget = SystemFileListExtractor().get_status_widget(
        parent, output_dir, evidence_db, case_context.evidence_id
    )

    assert isinstance(widget, FileListStatusWidget)
    assert "Database: No entries" in status_text(widget)

    add_to_file_list(evidence_db, case_context.evidence_id, "/boot.ini", 1, import_source="fls")
    widget.refresh()

    text = status_text(widget)
    assert "Database: 1 entries" in text
    assert "Source: fls" in text
    assert "csv" not in text.lower()


def test_imported_and_generated_rows_are_both_named(
    qtbot, monkeypatch, case_context, evidence_db, output_dir
):
    """An older case with imported rows and a later fls run: both sources, in a fixed order."""
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    add_to_file_list(evidence_db, case_context.evidence_id, "/boot.ini", None, import_source="ftk")
    add_to_file_list(evidence_db, case_context.evidence_id, "/boot.ini", 1, import_source="fls")
    add_to_file_list(evidence_db, case_context.evidence_id, "/ntldr", 1, import_source="fls")

    widget = FileListStatusWidget(None, output_dir, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    lines = status_text(widget).split("\n")
    assert "Database: 3 entries" in lines
    assert "Sources: fls (2), ftk (1)" in lines
