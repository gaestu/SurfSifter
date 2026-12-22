"""OS Artifacts shows the partition a finding was read from (issue #93).

Registry Reader and macOS Plist Reader read their files from every partition
of an image, so two Windows installations give rows that differ only in the
partition. The four ``os_indicators`` tables, the Registry Findings CSV export
and the details dialogs show ``os_indicators.partition_index``. It is NULL on
rows written before the column existed: an empty cell, "N/A" in a dialog.

Rows are written through ``core.database.helpers`` into a small real case.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFileDialog, QFormLayout, QLabel, QMessageBox, QTextEdit

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.os_artifacts import OSArtifactsTab
from app.features.os_artifacts.dialogs import (
    AppExecutionDetailsDialog,
    SoftwareDetailsDialog,
    UserActivityDetailsDialog,
)
from app.features.os_artifacts.models import (
    AppExecutionModel,
    IndicatorsTableModel,
    InstalledSoftwareModel,
    UserActivityModel,
)
from core.database import insert_os_indicators
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

# (model class, indicator type of its rows, headers)
TAGGED_MODELS = [
    (
        InstalledSoftwareModel,
        "system:installed_software",
        [
            "Software Name", "Publisher", "Version", "Install Date", "Install Location",
            "Size (KB)", "Forensic", "OS", "Partition", "Tags",
        ],
    ),
    (
        AppExecutionModel,
        "execution:user_assist",
        [
            "Application Path", "Run Count", "Last Run", "Focus Time", "Focus Count",
            "Source", "OS", "Partition", "Tags",
        ],
    ),
    (
        UserActivityModel,
        "user_activity:recent_items",
        ["Activity Type", "Name", "Value", "Timestamp", "Source Path", "OS", "Partition", "Tags"],
    ),
]
TAGGED_IDS = [model.__name__ for model, _type, _headers in TAGGED_MODELS]


# ---------------------------------------------------------------------------
# Fixtures and helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def env(tmp_path: Path):
    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=1, domain_count=1)
    discard_case_stats_cache(case.case_db_path)
    data = CaseDataAccess(case.case_folder, case.case_db_path)
    evidence_id = case.evidence_ids[0]
    yield SimpleNamespace(data=data, evidence_id=evidence_id, label=case.labels[evidence_id])
    data.close()
    discard_case_stats_cache(case.case_db_path)


def add_indicator(env, indicator_type: str, name: str, partition_index, **extra) -> None:
    """One os_indicators row; ``partition_index`` None is a row of an older version."""
    conn = env.data._db_manager.get_evidence_conn(env.evidence_id, env.label)
    with conn:
        insert_os_indicators(conn, env.evidence_id, [
            {
                "type": indicator_type,
                "name": name,
                "value": name,
                "path": f"Microsoft\\Windows\\{name}",
                "hive": "Windows/System32/config/SOFTWARE",
                "confidence": "high",
                "detected_at_utc": "2024-01-01T00:00:00+00:00",
                "provenance": "registry",
                "extra_json": json.dumps(extra) if extra else None,
                "run_id": "run-93",
                "partition_index": partition_index,
            }
        ])


def build_model(env, model_class):
    return model_class(
        db_manager=env.data._db_manager,
        evidence_id=env.evidence_id,
        evidence_label=env.label,
        case_data=env.data,
    )


def column_texts(model, column: int) -> list:
    return [model.data(model.index(row, column), Qt.DisplayRole) for row in range(model.rowCount())]


def header_texts(model) -> list:
    return [model.headerData(section, Qt.Horizontal, Qt.DisplayRole) for section in range(model.columnCount())]


def row_label(row_data: dict) -> str:
    """The name ``add_indicator`` gave the row."""
    return row_data.get("decoded_path") or row_data.get("name")


def row_named(model, name: str) -> dict:
    """The row dict a details dialog gets for the finding called ``name``."""
    for row in range(model.rowCount()):
        data = model.get_row_data(row)
        if row_label(data) == name:
            return data
    raise AssertionError(f"no row named {name}")


def form_value(dialog, label_text: str) -> QLabel:
    """The value label of the form row called ``label_text``."""
    for form in dialog.findChildren(QFormLayout):
        for row in range(form.rowCount()):
            label_item = form.itemAt(row, QFormLayout.LabelRole)
            field_item = form.itemAt(row, QFormLayout.FieldRole)
            if label_item and field_item and label_item.widget().text() == label_text:
                return field_item.widget()
    raise AssertionError(f"no form row {label_text}")


def text_boxes(dialog) -> str:
    return "\n".join(box.toPlainText() for box in dialog.findChildren(QTextEdit))


# ---------------------------------------------------------------------------
# Registry Findings
# ---------------------------------------------------------------------------


def test_registry_findings_shows_partition_as_last_column(qtbot, env):
    add_indicator(env, "registry", "First", 2)
    add_indicator(env, "registry", "Second", 10)
    add_indicator(env, "registry", "Old", None)

    model = IndicatorsTableModel(env.data)
    model.set_evidence(env.evidence_id)

    assert header_texts(model) == [
        "Type", "Name", "Value", "Path", "Hive", "Confidence", "Detected", "Provenance", "Partition",
    ]
    assert IndicatorsTableModel.COL_PARTITION == model.columnCount() - 1
    by_name = dict(zip(column_texts(model, 1), column_texts(model, IndicatorsTableModel.COL_PARTITION)))
    # NULL is an empty cell, not "None" and not 0
    assert by_name == {"First": "2", "Second": "10", "Old": ""}
    # The other columns kept their place
    assert set(column_texts(model, 0)) == {"registry"}
    assert set(column_texts(model, 4)) == {"Windows/System32/config/SOFTWARE"}
    assert set(column_texts(model, 7)) == {"registry"}


def test_registry_findings_csv_has_partition_and_type(qtbot, env, tmp_path, monkeypatch):
    add_indicator(env, "registry", "First", 2)
    add_indicator(env, "registry", "Old", None)
    tab = OSArtifactsTab()
    qtbot.addWidget(tab)
    tab.set_case_data(env.data)
    tab.set_evidence(env.evidence_id)
    assert tab.model.rowCount() == 2

    target = tmp_path / "registry.csv"
    messages = []
    monkeypatch.setattr(QFileDialog, "getSaveFileName", staticmethod(lambda *a, **k: (str(target), "")))
    monkeypatch.setattr(QMessageBox, "information", staticmethod(lambda *a, **k: messages.append(a[1])))

    tab._export_registry_csv()

    assert messages == ["Export Complete"]
    with open(target, newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    assert rows[0] == [
        "Type", "Name", "Value", "Path", "Hive",
        "Confidence", "Detected (UTC)", "Provenance", "Partition",
    ]
    by_name = {row[1]: row for row in rows[1:]}
    assert set(by_name) == {"First", "Old"}
    # The Type column was empty before issue #93 (wrong row key)
    assert by_name["First"][0] == "registry"
    assert by_name["Old"][0] == "registry"
    assert by_name["First"][8] == "2"
    assert by_name["Old"][8] == ""
    assert all(len(row) == 9 for row in rows)


# ---------------------------------------------------------------------------
# Installed Applications, Application Execution, User Activity
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("model_class,indicator_type,headers", TAGGED_MODELS, ids=TAGGED_IDS)
def test_tagged_tables_show_partition_before_tags(qtbot, env, model_class, indicator_type, headers):
    add_indicator(env, indicator_type, "First", 2, decoded_path="First")
    add_indicator(env, indicator_type, "Second", 10, decoded_path="Second")
    add_indicator(env, indicator_type, "Old", None, decoded_path="Old")

    model = build_model(env, model_class)

    assert not model.load_failed
    assert header_texts(model) == headers
    assert model_class.HEADERS == headers
    assert len(model_class.COLUMNS) == len(headers)
    assert model_class.COLUMNS[model_class.COL_PARTITION] == "partition_index"
    # Partition is the last data column; Tags stays the last (stretched) column
    assert model_class.COL_PARTITION == model.columnCount() - 2
    assert model_class.COL_TAGS == model.columnCount() - 1
    assert model_class.COLUMNS[model_class.COL_TAGS] == "tags"

    rows = [model.get_row_data(row) for row in range(model.rowCount())]
    by_name = dict(zip(
        [row_label(row) for row in rows], column_texts(model, model_class.COL_PARTITION)
    ))
    # NULL is an empty cell, not "None" and not 0
    assert by_name == {"First": "2", "Second": "10", "Old": ""}
    # The details dialogs read the partition from the row
    assert {row_label(row): row["partition_index"] for row in rows} == {
        "First": 2, "Second": 10, "Old": None,
    }


@pytest.mark.parametrize("model_class,indicator_type,headers", TAGGED_MODELS, ids=TAGGED_IDS)
def test_tags_column_still_shows_tags(qtbot, env, model_class, indicator_type, headers):
    add_indicator(env, indicator_type, "First", 2, decoded_path="First")
    model = build_model(env, model_class)
    row_id = model.get_row_data(0)["id"]
    env.data.tag_artifact(env.evidence_id, "important", model_class.ARTIFACT_TYPE, row_id)

    model.reload()

    assert column_texts(model, model_class.COL_TAGS) == ["important"]
    assert column_texts(model, model_class.COL_PARTITION) == ["2"]
    assert headers[model_class.COL_TAGS] == "Tags"


def test_tab_tables_show_partition_column(qtbot, env):
    """The tab's views get the column; resizing to contents still works."""
    add_indicator(env, "registry", "First", 2)
    add_indicator(env, "system:installed_software", "App", 3)
    add_indicator(env, "execution:user_assist", "Exec", 4, decoded_path="Exec")
    add_indicator(env, "user_activity:recent_items", "Recent", 5)
    tab = OSArtifactsTab()
    qtbot.addWidget(tab)
    tab.set_case_data(env.data)
    tab.set_evidence(env.evidence_id)

    for table, expected in (
        (tab.sw_table, "3"),
        (tab.ae_table, "4"),
        (tab.ua_table, "5"),
    ):
        model = table.model()
        header = table.horizontalHeader()
        assert model.headerData(model.COL_PARTITION, Qt.Horizontal, Qt.DisplayRole) == "Partition"
        assert column_texts(model, model.COL_PARTITION) == [expected]
        assert not header.isSectionHidden(model.COL_PARTITION)
        # Tags is still the stretched last section
        assert header.stretchLastSection()
        assert header.logicalIndex(header.count() - 1) == model.COL_TAGS
    registry_partitions = dict(zip(
        column_texts(tab.model, 0), column_texts(tab.model, IndicatorsTableModel.COL_PARTITION)
    ))
    assert registry_partitions == {
        "registry": "2",
        "system:installed_software": "3",
        "execution:user_assist": "4",
        "user_activity:recent_items": "5",
    }


def test_shellbags_and_appcompatcache_show_partition_as_last_column(qtbot, env):
    """The two sub-tabs without tags (issues #17, #18) end with the partition."""
    add_indicator(env, "shellbag:folder_access", "Folder", 3)
    add_indicator(env, "shellbag:folder_access", "Old folder", None)
    add_indicator(env, "presence:shimcache", "Program", 4, position=0)
    add_indicator(env, "presence:shimcache", "Old program", None, position=1)
    tab = OSArtifactsTab()
    qtbot.addWidget(tab)
    tab.set_case_data(env.data)
    tab.set_evidence(env.evidence_id)

    for table, expected in (
        (tab.sb_table, {"Folder": "3", "Old folder": ""}),
        (tab.acc_table, {"Program": "4", "Old program": ""}),
    ):
        model = table.model()
        header = table.horizontalHeader()
        assert model.COL_PARTITION == model.columnCount() - 1
        assert model.headerData(model.COL_PARTITION, Qt.Horizontal, Qt.DisplayRole) == "Partition"
        names = [model.get_row_data(row)["value"] for row in range(model.rowCount())]
        assert dict(zip(names, column_texts(model, model.COL_PARTITION))) == expected
        assert not header.isSectionHidden(model.COL_PARTITION)
        assert header.stretchLastSection()


# ---------------------------------------------------------------------------
# Details dialogs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "model_class,indicator_type,dialog_class",
    [
        (InstalledSoftwareModel, "system:installed_software", SoftwareDetailsDialog),
        (AppExecutionModel, "execution:user_assist", AppExecutionDetailsDialog),
    ],
    ids=["SoftwareDetailsDialog", "AppExecutionDetailsDialog"],
)
def test_registry_information_box_shows_partition(qtbot, env, model_class, indicator_type, dialog_class):
    add_indicator(env, indicator_type, "First", 2, decoded_path="First")
    add_indicator(env, indicator_type, "Old", None, decoded_path="Old")
    model = build_model(env, model_class)

    dialog = dialog_class(row_named(model, "First"))
    qtbot.addWidget(dialog)
    lines = text_boxes(dialog).splitlines()
    assert "Hive: Windows/System32/config/SOFTWARE" in lines
    assert "Partition: 2" in lines
    assert lines.index("Partition: 2") == lines.index("Hive: Windows/System32/config/SOFTWARE") + 1

    old_dialog = dialog_class(row_named(model, "Old"))
    qtbot.addWidget(old_dialog)
    assert "Partition: N/A" in text_boxes(old_dialog).splitlines()


def test_user_activity_dialog_shows_partition(qtbot, env):
    add_indicator(env, "user_activity:recent_items", "First", 2)
    add_indicator(env, "user_activity:recent_items", "Old", None)
    model = build_model(env, UserActivityModel)

    dialog = UserActivityDetailsDialog(row_named(model, "First"))
    qtbot.addWidget(dialog)
    value = form_value(dialog, "Partition:")
    assert value.text() == "2"
    assert value.textFormat() == Qt.PlainText

    old_dialog = UserActivityDetailsDialog(row_named(model, "Old"))
    qtbot.addWidget(old_dialog)
    assert form_value(old_dialog, "Partition:").text() == "N/A"


@pytest.mark.parametrize(
    "dialog_class", [SoftwareDetailsDialog, AppExecutionDetailsDialog, UserActivityDetailsDialog]
)
def test_dialog_without_partition_key_shows_placeholder(qtbot, dialog_class):
    """A row dict without the key (not from these models) is shown like NULL."""
    dialog = dialog_class({"name": "App", "hive": "SOFTWARE", "path": "Key"})
    qtbot.addWidget(dialog)
    if dialog_class is UserActivityDetailsDialog:
        assert form_value(dialog, "Partition:").text() == "N/A"
    else:
        assert "Partition: N/A" in text_boxes(dialog).splitlines()


# ---------------------------------------------------------------------------
# Focus time of 0 (#235)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("extra", "shown"),
    [({"focus_time_ms": 0}, "0s"), ({"focus_time_ms": 125000}, "2m 5s"), ({"run_count": 3}, "")],
    ids=["zero", "two-minutes", "missing"],
)
def test_focus_time_is_shown_as_in_the_reports(env, qtbot, extra, shown):
    """0 is ``0s`` (the program ran and never had the focus); only a missing value shows nothing."""
    from reports.user_assist import user_assist_times

    add_indicator(env, "execution:user_assist", "program.exe", 1, **extra)
    model = build_model(env, AppExecutionModel)
    model.reload()
    index = model.index(0, AppExecutionModel.COL_FOCUS_TIME)

    assert model.data(index, Qt.DisplayRole) == shown == user_assist_times(extra)[0]
    tooltip = model.data(index, Qt.ToolTipRole)
    assert (f"Focus Time: {shown}" in tooltip) if shown else ("Focus Time" not in tooltip)

    dialog = AppExecutionDetailsDialog(model.get_row_data(0))
    qtbot.addWidget(dialog)
    if shown:
        assert form_value(dialog, "Focus Time:").text() == shown
    else:
        assert "Focus Time:" not in [label.text() for label in dialog.findChildren(QLabel)]
