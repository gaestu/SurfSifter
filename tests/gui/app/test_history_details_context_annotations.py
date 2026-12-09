"""History details dialog: Foreground Duration and Page End Reason (issue #9)."""
from __future__ import annotations

import pytest
from PySide6.QtWidgets import QFormLayout, QLabel

from app.features.browser_inventory.history.dialog import HistoryDetailsDialog
from core.database import get_browser_history_by_id, insert_browser_history_row

pytestmark = pytest.mark.gui_offscreen


def _form_rows(dialog: HistoryDetailsDialog) -> dict[str, str]:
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


def _dialog_rows(qtbot, row_data: dict) -> dict[str, str]:
    dialog = HistoryDetailsDialog(row_data)
    qtbot.addWidget(dialog)
    return _form_rows(dialog)


def _row(**values) -> dict:
    return {"id": 1, "url": "https://a.example/", "browser": "chrome", **values}


def test_rows_from_the_evidence_database(qtbot, evidence_db, case_context) -> None:
    insert_browser_history_row(
        evidence_db,
        case_context.evidence_id,
        "chrome",
        "https://a.example/",
        source_path="History",
        discovered_by="chromium_history:1:run",
        run_id="run",
        visit_duration_ms=5000,
        foreground_duration_ms=65432,
        page_end_reason=4,
        page_end_reason_name="end_new_navigation",
    )
    [(row_id,)] = evidence_db.execute("SELECT id FROM browser_history").fetchall()

    rows = _dialog_rows(qtbot, get_browser_history_by_id(evidence_db, row_id))

    assert rows["Duration:"] == "5s"
    assert rows["Foreground Duration:"] == "1m 5s (65432 ms)"
    assert rows["Page End Reason:"] == "end_new_navigation (4)"


def test_no_values_show_na(qtbot) -> None:
    rows = _dialog_rows(qtbot, _row(foreground_duration_ms=None, page_end_reason=None, page_end_reason_name=None))
    assert rows["Foreground Duration:"] == "N/A"
    assert rows["Page End Reason:"] == "N/A"

    # A row of a database without the columns
    rows = _dialog_rows(qtbot, _row())
    assert rows["Foreground Duration:"] == "N/A"
    assert rows["Page End Reason:"] == "N/A"


@pytest.mark.parametrize(
    ("stored", "shown"),
    [
        (-1000, "Not recorded (stored as -1000 ms)"),
        (0, "0 ms"),
        (999, "999 ms"),
        (1000, "1s (1000 ms)"),
        (-5, "-5 ms"),
    ],
)
def test_foreground_duration(qtbot, stored, shown) -> None:
    rows = _dialog_rows(qtbot, _row(foreground_duration_ms=stored))
    assert rows["Foreground Duration:"] == shown


@pytest.mark.parametrize(
    ("code", "name", "shown"),
    [
        (0, "end_none", "end_none (0)"),
        (42, "unknown_42", "unknown_42 (42)"),
        (6, None, "6"),
    ],
)
def test_page_end_reason(qtbot, code, name, shown) -> None:
    rows = _dialog_rows(qtbot, _row(page_end_reason=code, page_end_reason_name=name))
    assert rows["Page End Reason:"] == shown
