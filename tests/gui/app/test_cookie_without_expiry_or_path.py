"""Browser Inventory → Cookies: a Safari cookie whose expiry or path could not
be read is not shown as a session cookie or as valid for the whole site (#258)."""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFormLayout

from app.features.browser_inventory.cookies.dialog import CookieDetailsDialog
from app.features.browser_inventory.cookies.model import CookiesTableModel

pytestmark = pytest.mark.gui_offscreen


@pytest.mark.parametrize("row, cell, tooltip, path", [
    ({"browser": "safari", "expires_utc": None, "path": None}, "Unknown", "could not be read", "Unknown"),
    ({"browser": "safari", "expires_utc": "2024-01-02T03:04:05+00:00", "path": "/a"}, "2024-01-02", "2024-01-02T", "/a"),
    ({"browser": "chrome", "expires_utc": None, "path": ""}, "Session", "Session cookie", "/"),
])
def test_cookie_without_an_expiry_or_a_path(qtbot, row, cell, tooltip, path) -> None:
    model = CookiesTableModel(None, 1, "x")
    model._rows = [row]
    index = model.index(0, model.COL_EXPIRES)
    assert model.data(index, Qt.DisplayRole) == cell
    assert tooltip in model.data(index, Qt.ToolTipRole)

    dialog = CookieDetailsDialog({"domain": "a.example", "name": "n", **row})
    qtbot.addWidget(dialog)
    [form] = dialog.findChildren(QFormLayout)
    shown = {
        form.itemAt(line, QFormLayout.LabelRole).widget().text(): form.itemAt(line, QFormLayout.FieldRole).widget().text()
        for line in range(form.rowCount()) if form.itemAt(line, QFormLayout.LabelRole)
    }
    assert shown["Path:"] == path
    assert shown["Expires:"].startswith(cell)
