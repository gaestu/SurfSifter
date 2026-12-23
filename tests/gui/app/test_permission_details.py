"""Browser Inventory → Permissions: the table and the details dialog show the
stored decision and times, and an end that cannot be used as such (#256)."""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFormLayout

from app.features.browser_inventory.permissions.dialog import PermissionDetailsDialog
from app.features.browser_inventory.permissions.model import PermissionsTableModel
from core.database import DatabaseManager, get_permissions, insert_permissions

pytestmark = pytest.mark.gui_offscreen

GIVEN, END = "2023-11-14T12:00:00+00:00", "2023-12-14T12:00:00+00:00"


def _stored_row(tmp_path, **values) -> dict:
    conn = DatabaseManager(tmp_path, case_db_path=tmp_path / "case_surfsifter.sqlite").get_evidence_conn(1, "evidence")
    insert_permissions(conn, 1, [{
        "browser": "firefox", "origin": "https://a.example", "permission_type": "geolocation",
        "permission_value": "allow", "granted_at_utc": GIVEN, "run_id": "r", "source_path": "x", **values,
    }])
    [row] = get_permissions(conn, 1)
    conn.close()
    return row


@pytest.mark.parametrize("values, shown, tip, details", [
    ({"expires_type": "expiring", "expires_at_utc": END}, "2023-12-14", END, END),
    ({"expires_type": "expiring", "notes": "end time not usable"}, "Unknown",
     "An end is stored, but its time cannot be used", "Unknown"),
    ({"expires_type": "permanent"}, "Never", "Never expires", "Never"),
    # Chromium's "expiration": "0" is stored so, and means no end
    ({"browser": "chrome", "expires_type": "expiring"}, "Never", "Never expires", "Never"),
], ids=["end", "not usable", "none", "chromium"])
def test_the_end_of_a_permission(qtbot, tmp_path, values, shown, tip, details) -> None:
    row = _stored_row(tmp_path, **values)
    model = PermissionsTableModel(None, 1, "evidence")
    model._rows = [row]
    index = model.index(0, model.COL_EXPIRES)
    assert (model.data(index, Qt.DisplayRole), model.data(index, Qt.ToolTipRole)) == (shown, tip)

    dialog = PermissionDetailsDialog(row)
    qtbot.addWidget(dialog)
    form = dialog.findChild(QFormLayout)
    fields = {}
    for number in range(form.rowCount()):
        label, field = (form.itemAt(number, role) for role in (QFormLayout.LabelRole, QFormLayout.FieldRole))
        if label:
            fields[label.widget().text()] = field.widget().text()
    assert (fields["Decision:"], fields["Granted:"], fields["Expires:"]) == ("Allow", GIVEN, details)
    # Nothing is stored for it
    assert "Is Default:" not in fields
