"""Import Case with Overwrite does not replace the case that is open (issue #179).

The folder of a replaced case is renamed beside itself. Under an open case
that would leave the application working on paths that then point to the
imported case, so the dialog refuses Overwrite of the open case (there is no
Close Case: another case is opened first, or the import is done before a
case is opened). Another case is replaced after the typed confirmation, and
the confirmation names the folder the old case is moved to.
"""
from __future__ import annotations

import html
from pathlib import Path
from types import SimpleNamespace
from typing import List

import pytest
from PySide6.QtWidgets import QInputDialog, QMessageBox

from app.common.dialogs.import_export import ImportDialog
from core.import_case import CollisionStrategy

pytestmark = pytest.mark.gui_offscreen

CASE_ID = "CASE-OPEN-1"


def _dialog(qtbot, cases_dir: Path, open_case_path, monkeypatch) -> ImportDialog:
    case_folder = cases_dir / CASE_ID
    case_folder.mkdir(parents=True, exist_ok=True)
    (case_folder / f"{CASE_ID}_surfsifter.sqlite").write_bytes(b"")

    dialog = ImportDialog(cases_dir, open_case_path=open_case_path)
    qtbot.addWidget(dialog)
    dialog.validation_result = SimpleNamespace(valid=True, manifest={"case_id": CASE_ID})
    dialog.selected_dest_dir = cases_dir
    dialog.file_edit.setText(str(cases_dir.parent / "package.zip"))
    monkeypatch.setattr(dialog, "_show_collision_dialog", lambda case_id: CollisionStrategy.OVERWRITE)
    return dialog


def _record_warnings(monkeypatch) -> List[tuple]:
    warnings: List[tuple] = []
    monkeypatch.setattr(
        QMessageBox, "warning",
        lambda parent, title, text, *args, **kwargs: warnings.append((title, text)),
    )
    return warnings


def test_overwrite_of_the_open_case_is_refused(qtbot, tmp_path: Path, monkeypatch):
    cases_dir = tmp_path / "cases"
    dialog = _dialog(qtbot, cases_dir, cases_dir / CASE_ID, monkeypatch)
    warnings = _record_warnings(monkeypatch)
    asked: List[str] = []
    monkeypatch.setattr(
        QInputDialog, "getText", lambda *args, **kwargs: asked.append("asked") or ("", False)
    )

    dialog._on_import_clicked()

    assert [title for title, _text in warnings] == ["Case Is Open"]
    assert "Open another case" in warnings[0][1]
    assert asked == []
    assert not hasattr(dialog, "import_worker")


def test_overwrite_of_the_open_case_is_refused_through_a_link(qtbot, tmp_path: Path, monkeypatch):
    cases_dir = tmp_path / "cases"
    link = tmp_path / "link"
    dialog = _dialog(qtbot, cases_dir, link, monkeypatch)
    link.symlink_to(cases_dir / CASE_ID, target_is_directory=True)
    warnings = _record_warnings(monkeypatch)

    dialog._on_import_clicked()

    assert [title for title, _text in warnings] == ["Case Is Open"]
    assert not hasattr(dialog, "import_worker")


def test_overwrite_of_another_case_asks_and_names_the_replaced_folder(qtbot, tmp_path: Path, monkeypatch):
    cases_dir = tmp_path / "cases"
    other = tmp_path / "other" / "CASE-OTHER"
    other.mkdir(parents=True)
    dialog = _dialog(qtbot, cases_dir, other, monkeypatch)
    warnings = _record_warnings(monkeypatch)
    prompts: List[str] = []
    monkeypatch.setattr(
        QInputDialog, "getText",
        lambda parent, title, label, *args, **kwargs: prompts.append(label) or ("", False),
    )

    dialog._on_import_clicked()

    assert len(prompts) == 1
    # The prompt is plain text, escaped for the label (app.common.gui_text)
    prompt = html.unescape(prompts[0])
    assert f"{CASE_ID}.replaced-<UTC date and time>" in prompt
    assert "not deleted" in prompt
    # The confirmation was not typed: nothing is imported
    assert [title for title, _text in warnings] == ["Overwrite Cancelled"]
    assert not hasattr(dialog, "import_worker")
