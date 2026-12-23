"""Web Storage: a value that could not be read is not shown as an empty one, and a
token that was cut not as a whole one (#233)."""
from __future__ import annotations

import pytest
from PySide6.QtWidgets import QFormLayout

from app.common.gui_text import PlainLabel
from app.features.browser_inventory.web_storage.auth_tokens_dialog import StorageTokenDetailsDialog
from app.features.browser_inventory.web_storage.storage_keys_dialog import StorageKeyDetailsDialog
from app.features.browser_inventory.web_storage.storage_keys_model import StorageKeysTableModel
from app.features.browser_inventory.web_storage.stored_sites_dialog import StoredSiteDetailsDialog
from core.database import DatabaseManager, insert_local_storages

pytestmark = pytest.mark.gui_offscreen

NOT_READ = "value not read (120 bytes stored, Snappy)"


def test_the_note_stands_for_a_value_that_was_not_read(qtbot, tmp_path) -> None:
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
    try:
        common = {"browser": "firefox", "origin": "https://a.example", "run_id": "r", "source_path": "p"}
        insert_local_storages(manager.get_evidence_conn(1, "evidence"), 1, [
            {**common, "key": "a", "value": None, "notes": f"compression=1; {NOT_READ}"},
            {**common, "key": "b", "value": "", "notes": None},
            {**common, "key": "c", "value": "text", "notes": "compression=1"},
        ])
        model = StorageKeysTableModel(manager, 1, "evidence")
        model.load()
        column = StorageKeysTableModel.COL_VALUE
        assert [model.index(row, column).data() for row in range(model.rowCount())] == [NOT_READ, "", "text"]

        shown = []
        for row in range(model.rowCount()):
            dialog = StorageKeyDetailsDialog(model.get_row_data(row))
            qtbot.addWidget(dialog)
            [form] = dialog.findChildren(QFormLayout)
            shown.append({
                form.itemAt(line, QFormLayout.LabelRole).widget().text():
                    form.itemAt(line, QFormLayout.FieldRole).widget().text()
                for line in range(form.rowCount()) if form.itemAt(line, QFormLayout.LabelRole)
            })
        assert [(fields["Value Type:"], fields.get("Notes:")) for fields in shown] == [
            ("not read", f"compression=1; {NOT_READ}"), ("string", None), ("string", "compression=1")]
        assert model.index(0, StorageKeysTableModel.COL_VALUE_SIZE).data() == ""
        assert [fields["Value Size:"] for fields in shown] == ["not known", "0 bytes", "4 bytes"]

        site = StoredSiteDetailsDialog({"origin": "https://a.example"}, manager, 1, "evidence")
        qtbot.addWidget(site)
        table = site._local_table
        # Key, value, type and size
        assert [table.item(row, 1).text() for row in range(3)] == [NOT_READ, "", "text"]
        assert [table.item(row, 3).text() for row in range(3)] == ["", "0", "4"]
    finally:
        manager.close_all()


@pytest.mark.parametrize("notes", ["cut to 4096 of 5000 characters", None])
def test_a_token_that_was_cut_says_so(qtbot, notes) -> None:
    dialog = StorageTokenDetailsDialog({"token_value": "A" * 4_096, "token_hash": "ab", "notes": notes})
    qtbot.addWidget(dialog)
    shown = [label.text() for label in dialog.findChildren(PlainLabel) if label.text().startswith("Notes")]
    assert shown == ([f"Notes: {notes}"] if notes else [])
