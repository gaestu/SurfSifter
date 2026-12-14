"""Extensions: a state that is not known is shown as "Unknown" (issue #160)."""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFormLayout, QLabel

from app.features.browser_inventory.extensions.dialog import ExtensionDetailsDialog
from app.features.browser_inventory.extensions.model import ExtensionsTableModel

pytestmark = pytest.mark.gui_offscreen

STATE_SOURCE = "/Users/A/AppData/Local/Google/Chrome/User Data/Default/Secure Preferences"


def _row(**values) -> dict:
    return {"id": 1, "name": "Extension", "extension_id": "abc", "browser": "chrome", **values}


@pytest.mark.parametrize(("enabled", "shown"), [(None, "Unknown"), (1, "Yes"), (0, "No")])
def test_table_shows_the_state(qtbot, enabled, shown) -> None:
    model = ExtensionsTableModel(db_manager=None, evidence_id=1, evidence_label="e")
    model._rows = [_row(enabled=enabled)]

    index = model.index(0, ExtensionsTableModel.COL_ENABLED)

    assert model.data(index, Qt.DisplayRole) == shown


def _form_rows(dialog: ExtensionDetailsDialog) -> dict[str, str]:
    [form] = dialog.findChildren(QFormLayout)
    rows = {}
    for row in range(form.rowCount()):
        label = form.itemAt(row, QFormLayout.ItemRole.LabelRole)
        field = form.itemAt(row, QFormLayout.ItemRole.FieldRole)
        if label is None or field is None:
            continue
        label_widget, field_widget = label.widget(), field.widget()
        if isinstance(label_widget, QLabel) and isinstance(field_widget, QLabel) and label_widget.text():
            rows[label_widget.text()] = field_widget.text()
    return rows


def test_details_show_unknown_state_and_no_source(qtbot) -> None:
    dialog = ExtensionDetailsDialog(_row(enabled=None))
    qtbot.addWidget(dialog)

    rows = _form_rows(dialog)

    assert rows["Enabled:"] == "Unknown"
    assert rows["State Source:"] == "N/A"
    assert rows["Update Time:"] == "N/A"


def test_details_show_the_state_source_and_update_time(qtbot) -> None:
    dialog = ExtensionDetailsDialog(_row(
        enabled=0,
        state_source_path=STATE_SOURCE,
        update_time="2022-10-01T12:00:00+00:00",
    ))
    qtbot.addWidget(dialog)

    rows = _form_rows(dialog)

    assert rows["Enabled:"] == "No"
    assert rows["State Source:"] == STATE_SOURCE
    assert rows["Update Time:"] == "2022-10-01T12:00:00+00:00"
