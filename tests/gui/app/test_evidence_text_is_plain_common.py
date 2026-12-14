"""
Evidence text in the shared widgets and the main window is shown as it is.

The rule is in ``extractors/_shared/gui_text.py``. Each case puts a text that
looks like markup into a widget where it once was rendered as rich text, and
checks that the widget shows the text itself, tags included.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from PySide6.QtWidgets import QLabel, QMessageBox, QTabWidget, QTextEdit, QWidget

from tests.fixtures.markup_text import MARKUP_TEXT, label_shows, shown_text

pytestmark = pytest.mark.gui_offscreen

# The cache key is cut after 80 characters; a short hostile text fits
SHORT_MARKUP_TEXT = '<i>key</i><img src="file:///nowhere/k.png">'


def _image_preview(qtbot, monkeypatch):
    from app.common.dialogs.image_preview import ImagePreviewDialog

    discovery = {
        "discovered_by": "filesystem_images",
        "fs_path": f"/p/{MARKUP_TEXT}",
        "cache_url": f"http://x/{MARKUP_TEXT}",
        "cache_key": SHORT_MARKUP_TEXT,
    }
    match = {"list_name": "list", "note": f"note {MARKUP_TEXT}"}
    dialog = ImagePreviewDialog(
        {"filename": MARKUP_TEXT}, None, None, discoveries=[discovery], hash_matches=[match]
    )
    qtbot.addWidget(dialog)
    expected = [
        f"Filename: {MARKUP_TEXT}",
        f"/p/{MARKUP_TEXT}",
        f"http://x/{MARKUP_TEXT}",
        SHORT_MARKUP_TEXT,
        f"(note {MARKUP_TEXT})",
    ]
    return dialog.metadata_display.toPlainText(), expected


def _evidence_log(qtbot, monkeypatch):
    from app.main import MainWindow

    log = QTextEdit()
    qtbot.addWidget(log)
    MainWindow._on_extraction_log_message(SimpleNamespace(_evidence_log_widgets={1: log}), 1, MARKUP_TEXT)
    return log.toPlainText(), [MARKUP_TEXT]


def _main_log(qtbot, monkeypatch):
    from app.main import MainWindow

    window = MagicMock()
    window.log_widget = QTextEdit()
    qtbot.addWidget(window.log_widget)
    MainWindow._on_extraction_finished(window, QTabWidget(), extractor_name=MARKUP_TEXT)
    return window.log_widget.toPlainText(), [f"Extraction finished: {MARKUP_TEXT}"]


def _progress_log(qtbot, monkeypatch):
    from app.common.dialogs.progress import EnhancedProgressDialog

    dialog = EnhancedProgressDialog("Progress")
    qtbot.addWidget(dialog)
    dialog.append_log(MARKUP_TEXT)
    return dialog.log_output.toPlainText(), [MARKUP_TEXT]


def _shown_message_box(monkeypatch, show) -> str:
    boxes = []
    monkeypatch.setattr(QMessageBox, "exec", lambda box: boxes.append(box) or 0)
    show()
    assert len(boxes) == 1
    return label_shows(boxes[0].findChild(QLabel, "qt_msgbox_label"))


def _error_dialog(qtbot, monkeypatch):
    from app.common.dialogs.utils import show_error_dialog

    parent = QWidget()
    qtbot.addWidget(parent)
    return _shown_message_box(monkeypatch, lambda: show_error_dialog(parent, "Error", MARKUP_TEXT)), [MARKUP_TEXT]


def _plain_warning(qtbot, monkeypatch):
    from app.main import _show_plain_warning

    return _shown_message_box(monkeypatch, lambda: _show_plain_warning(None, "Warning", MARKUP_TEXT)), [MARKUP_TEXT]


def _disk_layout(qtbot, monkeypatch):
    from app.common.widgets.disk_layout import DiskLayoutWidget

    widget = DiskLayoutWidget()
    qtbot.addWidget(widget)
    partition = {"index": 1, "length": 1024, "offset": 0, "description": f"type {MARKUP_TEXT}"}
    widget.set_partitions(json.dumps([partition]), MARKUP_TEXT)
    return label_shows(widget.details_label), [f"Evidence: {MARKUP_TEXT}", f"type {MARKUP_TEXT}"]


def _remove_evidence(qtbot, monkeypatch):
    from app.common.dialogs.remove_evidence import RemoveEvidenceDialog

    dialog = RemoveEvidenceDialog([{"id": 1, "label": MARKUP_TEXT, "source_path": "/p"}], lambda _id: {"urls": 3})
    qtbot.addWidget(dialog)
    dialog.radio_buttons[1].click()
    return label_shows(dialog.summary_label), [f"Evidence: {MARKUP_TEXT}"]


def _export_header(qtbot, monkeypatch):
    from app.common.dialogs.import_export import ExportDialog

    monkeypatch.setattr(ExportDialog, "_recalculate_size_estimate", lambda self: None)  # reads the case in a thread
    dialog = ExportDialog(Path("/nonexistent"), MARKUP_TEXT)
    qtbot.addWidget(dialog)
    headers = [label_shows(label) for label in dialog.findChildren(QLabel) if "Export Case" in label.text()]
    return "\n".join(headers), [f"Export Case: {MARKUP_TEXT}"]


def _run_status_tooltip(qtbot, monkeypatch):
    from app.common.widgets.extractor_run_status import ExtractorRunStatusWidget

    widget = ExtractorRunStatusWidget(extraction_info={"finished_at": "2025-01-15T14:30:00", "run_id": MARKUP_TEXT})
    qtbot.addWidget(widget)
    tooltips = [shown_text(label.toolTip()) for label in widget.findChildren(QLabel) if "Extraction" in label.toolTip()]
    return "\n".join(tooltips), [f"Run ID: {MARKUP_TEXT}"]


CASES = {
    "image preview metadata": _image_preview,
    "per-evidence log": _evidence_log,
    "main log": _main_log,
    "progress dialog log": _progress_log,
    "show_error_dialog": _error_dialog,
    "_show_plain_warning": _plain_warning,
    "disk layout details": _disk_layout,
    "remove evidence summary": _remove_evidence,
    "export header": _export_header,
    "extractor run status tooltip": _run_status_tooltip,
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_the_widget_shows_evidence_text_as_it_is(qtbot, monkeypatch, case):
    shown, expected = CASES[case](qtbot, monkeypatch)

    for text in expected:
        assert text in shown, f"{text!r} not shown in {shown!r}"
