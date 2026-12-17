"""Export Case has no option for the image, and Import Case names the image files it left out (#196)."""
from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from PySide6.QtWidgets import QCheckBox, QLabel, QMessageBox

from tests.fixtures.markup_text import label_shows, shown_text

pytestmark = pytest.mark.gui_offscreen


@pytest.fixture
def started(monkeypatch):
    """Export workers that were started (their thread is not run)."""
    from app.common.dialogs.import_export import ExportWorker

    workers = []
    monkeypatch.setattr(ExportWorker, "start", lambda self: workers.append(self))
    return workers


def _export_dialog(qtbot, monkeypatch, case_dir: Path):
    from app.common.dialogs.import_export import ExportDialog

    monkeypatch.setattr(ExportDialog, "_recalculate_size_estimate", lambda self: None)  # reads the case in a thread
    dialog = ExportDialog(case_dir, "CASE-196")
    qtbot.addWidget(dialog)
    dialog.show()
    return dialog


def test_the_dialog_has_no_option_for_the_image_and_says_so(qtbot, monkeypatch, tmp_path):
    dialog = _export_dialog(qtbot, monkeypatch, tmp_path)

    options = [box.text() for box in dialog.findChildren(QCheckBox)]
    assert options == [
        "Include cached artifacts (carved files, cache, thumbnails)",
        "Include reports",
        "Include audit logs",
    ]
    assert not hasattr(dialog, "include_evidence_checkbox")
    texts = " ".join(label_shows(label) for label in dialog.findChildren(QLabel))
    assert "The image of an evidence is not part of the package" in texts
    assert "Relink Image" in texts


def test_export_starts_at_once(qtbot, monkeypatch, tmp_path, started):
    dialog = _export_dialog(qtbot, monkeypatch, tmp_path)
    dialog.dest_edit.setText(str(tmp_path / "out" / "package.zip"))
    dialog.export_button.setEnabled(True)  # as Browse... does
    dialog.include_artifacts_checkbox.setChecked(True)

    dialog.export_button.click()

    assert len(started) == 1
    worker = started[0]
    assert worker.dest_path == tmp_path / "out" / "package.zip"
    assert worker.options.include_cached_artifacts is True
    assert not hasattr(worker, "source_plan")


def _import_summary(qtbot, monkeypatch, tmp_path, **result_fields) -> str:
    from app.common.dialogs.import_export import ImportDialog
    from core.import_case import ImportResult

    shown = []
    monkeypatch.setattr(
        QMessageBox, "information", staticmethod(lambda parent, title, text: shown.append((title, shown_text(text))))
    )
    dialog = ImportDialog(tmp_path / "cases")
    qtbot.addWidget(dialog)
    result = ImportResult(
        success=True,
        imported_case_id="CASE-196",
        imported_path=tmp_path / "cases" / "CASE-196",
        imported_files=4,
        **result_fields,
    )

    dialog._on_import_finished(result, MagicMock())

    assert [title for title, _text in shown] == ["Import Complete"]
    return shown[0][1]


def test_the_import_summary_names_the_image_files_left_out(qtbot, monkeypatch, tmp_path):
    text = _import_summary(qtbot, monkeypatch, tmp_path, skipped_source_files=3)

    assert "Successfully imported 4 files" in text
    assert (
        "3 image file(s) of the package (evidence_sources/) were not imported: a case does not hold "
        "its image. The evidences keep the paths of their images; point an evidence at its image "
        "with Relink Image."
    ) in text


def test_the_import_summary_without_image_files_says_nothing_of_them(qtbot, monkeypatch, tmp_path):
    text = _import_summary(qtbot, monkeypatch, tmp_path)

    assert "image file" not in text


@pytest.mark.parametrize("images", [0, 2])
def test_the_import_preview_counts_the_image_files_apart(qtbot, tmp_path, images):
    from app.common.dialogs.import_export import ImportDialog
    from core.import_case import ValidationResult

    dialog = ImportDialog(tmp_path / "cases")
    qtbot.addWidget(dialog)
    file_list = [{"rel_path": "test_surfsifter.sqlite"}, {"rel_path": "evidences/disk/evidence_disk.sqlite"}]
    file_list += [{"rel_path": f"evidence_sources/1_DISK/disk.E0{n}"} for n in range(1, images + 1)]
    result = ValidationResult(
        valid=True, manifest={"case_id": "CASE-196", "case_title": "Title", "evidence_count": 1, "file_list": file_list}
    )

    dialog._on_validation_finished(result, MagicMock())

    lines = dialog.validation_details.toPlainText().splitlines()
    assert "Files: 2" in lines
    if images:
        assert "Image files not imported (evidence_sources/): 2" in lines
    else:
        assert not [line for line in lines if "Image files" in line]
