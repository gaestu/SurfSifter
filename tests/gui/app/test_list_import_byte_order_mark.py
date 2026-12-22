"""Add File List and Add URL List ignore a byte order mark (#235).

Preferences reads the chosen file itself and writes the list again, with a
header before the patterns. A mark kept from the file was then inside the
list, where no reader ignores it.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from PySide6.QtWidgets import QDialog, QFileDialog, QMessageBox

from app.config.settings import AppSettings
from app.features.settings import PreferencesDialog
from core.matching import ReferenceListManager

pytestmark = pytest.mark.gui_offscreen

KINDS = {
    "filelist": ("app.common.dialogs.add_filelist.AddFileListDialog", "_add_filelist"),
    "urllist": ("app.common.dialogs.add_urllist.AddUrlListDialog", "_add_urllist"),
}


@pytest.fixture
def preferences(qtbot, tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", staticmethod(lambda: tmp_path / "home"))
    monkeypatch.setattr(QMessageBox, "information", staticmethod(lambda *args, **kwargs: None))
    monkeypatch.setattr(
        QMessageBox, "critical", staticmethod(lambda *args, **kwargs: pytest.fail(f"error box: {args[1:]}"))
    )
    dialog = PreferencesDialog(AppSettings(), None, None)
    qtbot.addWidget(dialog)
    dialog.ref_manager = ReferenceListManager(tmp_path / "reference_lists")
    return dialog


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"], ids=["without-mark", "with-mark"])
@pytest.mark.parametrize("text", ["casino\npoker\n", "# my list\ncasino\npoker\n"], ids=["pattern", "comment"])
@pytest.mark.parametrize("list_type", list(KINDS))
def test_the_stored_list_has_the_patterns_of_the_file(
    preferences, tmp_path, monkeypatch, list_type, text, encoding
):
    source = tmp_path / "source.txt"
    source.write_text(text, encoding=encoding)
    monkeypatch.setattr(QFileDialog, "getOpenFileName", staticmethod(lambda *args, **kwargs: (str(source), "")))
    shown = []

    class Accepted:
        """The metadata dialog, answered."""

        name, category, description, is_regex = "imported", "Custom", "", False

        def __init__(self, patterns, suggested_name="", parent=None):  # noqa: ARG002
            shown.append(list(patterns))

        def exec(self):
            return QDialog.Accepted

    dialog_class, add = KINDS[list_type]
    monkeypatch.setattr(dialog_class, Accepted)

    getattr(preferences, add)()

    assert shown == [["casino", "poker"]]
    assert "\ufeff" not in preferences.ref_manager.read_list_text(list_type, "imported")
    load = getattr(preferences.ref_manager, f"load_{list_type}")
    assert load("imported") == (["casino", "poker"], False)
