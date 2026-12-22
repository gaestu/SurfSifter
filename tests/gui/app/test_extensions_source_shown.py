"""Extensions: the path and partition of a row are shown (#246).

The same extension in two profiles with one name gives two rows that differ
in nothing else.
"""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFormLayout

from app.features.browser_inventory.extensions.dialog import ExtensionDetailsDialog
from app.features.browser_inventory.extensions.model import ExtensionsTableModel

pytestmark = pytest.mark.gui_offscreen

PATH = "/Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/abc.default/extensions.json"


def _row(**values) -> dict:
    return {"id": 1, "name": "Extension", "extension_id": "abc", "browser": "firefox", **values}


def _shown(model: ExtensionsTableModel, header: str):
    column = next(
        column for column in range(model.columnCount())
        if model.headerData(column, Qt.Horizontal) == header
    )
    return model.data(model.index(0, column), Qt.DisplayRole)


# Partition 0 is the whole image where it has no partition table
@pytest.mark.parametrize(("partition", "shown"), [(2, 2), (0, 0), (None, "")])
def test_table_shows_path_and_partition(qtbot, partition, shown) -> None:
    model = ExtensionsTableModel(db_manager=None, evidence_id=1, evidence_label="e")
    model._rows = [_row(source_path=PATH, partition_index=partition)]

    assert _shown(model, "Source Path") == PATH
    assert _shown(model, "Partition") == shown


@pytest.mark.parametrize(("partition", "shown"), [(2, "2"), (0, "0"), (None, "N/A")])
def test_details_show_path_and_partition(qtbot, partition, shown) -> None:
    dialog = ExtensionDetailsDialog(_row(source_path=PATH, partition_index=partition))
    qtbot.addWidget(dialog)
    [form] = dialog.findChildren(QFormLayout)

    fields = {}
    for row in range(form.rowCount()):
        field = form.itemAt(row, QFormLayout.ItemRole.FieldRole).widget()
        label = form.labelForField(field)
        if label is not None:  # an empty row between two groups has none
            fields[label.text()] = field.text()

    assert fields["Source Path:"] == PATH
    assert fields["Partition:"] == shown
