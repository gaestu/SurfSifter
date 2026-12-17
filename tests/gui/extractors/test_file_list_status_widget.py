"""Status of the File List extractor without the CSV import (issue #103).

The status names SleuthKit (found, or required and missing) and the entries
in the database. It has no line for a CSV file, also not for the rows that
the removed CSV import wrote into an older case, and not for a
``file_list.csv`` left in the output folder.

Issue #105: from ``manifest.json`` of the last run, the status names how
many partitions are in the file list (and the others), and the outcome of
the last run when it was not ok. The text is plain text. The entries are
counted in the background ("Database: loading..." until then), on a
connection of their own.

Issue #229: after a generation that ended on an exception, the status says
that the last generation failed, and has no partition or walk line, which
the manifest of such a run does not know.
"""
from __future__ import annotations

import json
import sqlite3
import time
from unittest.mock import Mock

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QApplication, QLabel, QWidget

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
    """The status, once the entries are counted (in the background)."""
    deadline = time.monotonic() + 10
    while widget.is_loading() and time.monotonic() < deadline:
        QApplication.processEvents()
        time.sleep(0.005)
    assert not widget.is_loading(), "the entries were not counted"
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


# ---------------------------------------------------------------------------
# Partitions and last run from manifest.json (issue #105)
# ---------------------------------------------------------------------------

def write_manifest(folder, **fields):
    manifest = {
        "status": "ok",
        "partitions": [
            {"index": 1, "description": "EFI system partition", "listed": True},
            {"index": 2, "description": "Microsoft reserved partition", "listed": False},
            {"index": 3, "description": "Basic data partition", "listed": True},
        ],
        "fls_errors": [],
        "incomplete_partitions": [],
    }
    manifest.update(fields)
    (folder / "manifest.json").write_text(json.dumps(manifest))


def test_partition_line_after_a_successful_run(qtbot, monkeypatch, case_context, evidence_db, tmp_path):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    write_manifest(tmp_path)

    widget = FileListStatusWidget(None, tmp_path, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    lines = status_text(widget).split("\n")
    assert lines[-1] == "Partitions: 2 of 3 partitions listed; not listed: 2 (Microsoft reserved partition)"
    assert not any(line.startswith("Last generation") for line in lines)


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        (
            {
                "status": "partial",
                "incomplete_partitions": [3],
                "fls_errors": [{"partition": 3, "pass_type": "deleted", "exit_code": 1, "stderr": "bad block"}],
            },
            "Last generation: partial - fls failed on partition 3 (Basic data partition): "
            "deleted pass, exit code 1: bad block",
        ),
        ({"status": "cancelled"}, "Last generation: cancelled - the file list has the entries written before the cancel"),
        ({"status": "error", "error": "No partition of the image could be listed."},
         "Last generation: failed - No partition of the image could be listed."),
    ],
    ids=["partial", "cancelled", "error"],
)
def test_last_run_line_when_the_run_was_not_ok(
    qtbot, monkeypatch, case_context, evidence_db, tmp_path, fields, expected
):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    write_manifest(tmp_path, **fields)

    widget = FileListStatusWidget(None, tmp_path, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    assert status_text(widget).split("\n")[-1] == expected


def test_status_text_is_plain_text(qtbot, monkeypatch, case_context, evidence_db, tmp_path):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    write_manifest(tmp_path, partitions=[{"index": 1, "description": "<b>x</b>", "listed": False}])

    widget = FileListStatusWidget(None, tmp_path, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    label = widget.findChildren(QLabel)[0]
    assert label.textFormat() == Qt.PlainText
    assert "<b>" not in status_text(widget)


def test_unreadable_manifest_adds_no_line(qtbot, monkeypatch, case_context, evidence_db, tmp_path):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    (tmp_path / "manifest.json").write_text("{broken")

    widget = FileListStatusWidget(None, tmp_path, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    assert status_text(widget).split("\n") == [f"SleuthKit: {FLS_PATH}", "Database: No entries"]


# ---------------------------------------------------------------------------
# A generation that ended on an exception (issue #229)
# ---------------------------------------------------------------------------

GENERATION_ERROR = "RuntimeError: the generation broke off"


@pytest.mark.parametrize("kind", ["image", "folder"])
def test_generation_that_raised_is_shown_as_failed(
    qtbot, monkeypatch, case_context, evidence_db, tmp_path, kind
):
    """The run of the extractor; the row shows no partition or walk line it does not know."""
    import extractors.system.file_list.extractor as extractor_module
    import extractors.system.file_list.folder_generator as folder_module
    import extractors.system.file_list.sleuthkit_generator as generator_module
    from core.evidence_fs import MountedFS, PyEwfTskFS

    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: FLS_PATH)

    class FlsGenerator:
        """Stands for the fls generator: writes a row, then raises."""

        def __init__(self, evidence_conn, evidence_id, ewf_paths, tool_calls=None, is_cancelled=None):  # noqa: ARG002
            self.evidence_conn, self.evidence_id = evidence_conn, evidence_id

        def generate(self, progress_callback=None, log_callback=None):  # noqa: ARG002
            add_to_file_list(self.evidence_conn, self.evidence_id, "/boot.ini", 1, import_source="fls")
            raise RuntimeError("the generation broke off")

    class FolderGenerator(folder_module.FolderFileListGenerator):
        """The folder walk, which raises after it has written its rows."""

        def generate(self, progress_callback=None, log_callback=None):
            super().generate(progress_callback=progress_callback, log_callback=log_callback)
            raise RuntimeError("the generation broke off")

    monkeypatch.setattr(generator_module, "SleuthKitFileListGenerator", FlsGenerator)
    monkeypatch.setattr(folder_module, "FolderFileListGenerator", FolderGenerator)
    if kind == "image":
        evidence_fs = object.__new__(PyEwfTskFS)
        evidence_fs.ewf_paths = ["/evidence/image.E01"]
    else:
        root = tmp_path / "folder evidence"
        root.mkdir()
        (root / "boot.ini").write_bytes(b"x")
        evidence_fs = MountedFS(root)
    output_dir = tmp_path / "file_list"
    callbacks = Mock()
    callbacks.is_cancelled.return_value = False
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }

    assert SystemFileListExtractor().run_extraction(evidence_fs, output_dir, config, callbacks) is False

    widget = SystemFileListExtractor().get_status_widget(None, output_dir, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)
    lines = status_text(widget).split("\n")
    assert lines[-1] == f"Last generation: failed - {GENERATION_ERROR}"
    assert "Database: 1 entries" in lines
    assert not [line for line in lines if line.startswith(("Partitions:", "Last walk:"))]
    if kind == "folder":
        assert lines[0].startswith("Generated by: folder walk")
        assert "File times: not stored" in lines


# ---------------------------------------------------------------------------
# The entries are counted off the GUI thread (issue #105)
# ---------------------------------------------------------------------------

def test_entries_are_counted_off_the_gui_thread(qtbot, monkeypatch, case_context, evidence_db, tmp_path):
    import threading

    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    add_to_file_list(evidence_db, case_context.evidence_id, "/boot.ini", 1, import_source="fls")
    threads = []
    count_rows = ui_module._count_rows

    def recording_count(db_file, evidence_id):
        threads.append(threading.current_thread() is threading.main_thread())
        return count_rows(db_file, evidence_id)

    monkeypatch.setattr(ui_module, "_count_rows", recording_count)
    write_manifest(tmp_path)

    widget = FileListStatusWidget(None, tmp_path, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)
    # The other lines are there at once
    first = widget.findChildren(QLabel)[0].text().split("\n")
    assert first[0] == f"SleuthKit: {FLS_PATH}"
    assert first[-1].startswith("Partitions: 2 of 3")

    lines = status_text(widget).split("\n")
    assert threads == [False]
    assert "Database: 1 entries" in lines
    assert lines[-1].startswith("Partitions: 2 of 3")


def test_only_the_newest_count_is_shown(qtbot, monkeypatch, case_context, evidence_db, tmp_path):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    widget = FileListStatusWidget(None, tmp_path, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)
    assert "Database: No entries" in status_text(widget)

    add_to_file_list(evidence_db, case_context.evidence_id, "/boot.ini", 1, import_source="fls")
    widget.refresh()
    # A result of the first count that arrives late is ignored
    widget._on_counted(widget._generation - 1, ["Database: No entries"])
    assert "Database: 1 entries" in status_text(widget)


def test_count_error_is_shown(qtbot, monkeypatch, case_context, evidence_db, tmp_path):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)

    def failing(db_file, evidence_id):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(ui_module, "_count_rows", failing)
    widget = FileListStatusWidget(None, tmp_path, evidence_db, case_context.evidence_id)
    qtbot.addWidget(widget)

    assert "Database: entries could not be counted (OperationalError)" in status_text(widget)


def test_in_memory_database_is_counted_on_its_connection(qtbot, monkeypatch, tmp_path):
    monkeypatch.setattr(ui_module, "get_sleuthkit_bin", lambda name: FLS_PATH)
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE file_list (evidence_id INTEGER, import_source TEXT, import_timestamp TEXT)"
    )
    conn.execute("INSERT INTO file_list VALUES (1, 'fls', '2026-01-01T00:00:00+00:00')")

    widget = FileListStatusWidget(None, tmp_path, conn, 1)
    qtbot.addWidget(widget)

    assert status_text(widget).split("\n")[1:] == [
        "Database: 1 entries", "Source: fls", "Last written: 2026-01-01 00:00",
    ]
    conn.close()
