"""OS Artifacts shows the shellbags of Registry Reader in a sub-tab (issue #17).

Rows ``shellbag:folder_access`` are written through ``core.database.helpers``
into a small real case; the tab is built as in the other OS Artifacts tests.
The table shows them in the stored order with the times cut to the second,
a fixed note says what an entry proves, and the CSV export holds the stored
values.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFileDialog, QMessageBox

from app.common.gui_text import STORED_TEXT_ROLE
from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.os_artifacts import OSArtifactsTab
from app.features.os_artifacts.models import ShellbagsModel
from core.database import insert_os_indicators
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

SHELLBAG = "shellbag:folder_access"
HIVE = "Users/Example/AppData/Local/Microsoft/Windows/UsrClass.dat"
KEY = "Local Settings\\Software\\Microsoft\\Windows\\Shell\\BagMRU\\0\\1"

NOTE = (
    "An entry shows that the folder (or other item of the shell) was shown through the "
    "Windows shell in this user profile: in an Explorer window or, after the literature, "
    "in the Open or Save dialog of a program; or that it lies on the path to such a "
    "folder. The entry stays when the folder no longer exists. It does not show which "
    "files in it were opened. Key Last Written is the time Windows last wrote the entry's "
    "own key, Parent Key Last Written that of the key that holds the entry: neither is by "
    "itself the time the folder was opened. The item times are those of the folder when "
    "the entry was written."
)

HEADERS = [
    "Folder Path", "Item Type", "Key Last Written (UTC)", "Parent Key Last Written (UTC)",
    "MRU Position", "Item Modified (UTC)", "Item Created (UTC)", "Item Accessed (UTC)",
    "Hive", "Partition",
]


def full_extra(folder: str, **changes) -> dict:
    extra = {
        "bag_key_path": KEY, "value_name": "1", "mru_position": 0, "node_slot": 7,
        "key_present": True, "value_present": True,
        "key_last_modified_filetime": 133000000000000000,
        "key_last_modified_utc": "2022-06-18T04:26:40+00:00",
        "parent_key_last_modified_filetime": 133666049661234567,
        "parent_key_last_modified_utc": "2024-07-28T01:49:26.987654+00:00",
        "data_length": 96, "raw_value": "5e0031", "raw_value_truncated": True,
        "folder_path": folder, "segment": folder.rsplit("\\", 1)[-1],
        "shell_type": "Directory", "item_class": "file_entry", "class_type": 49, "item_named": True,
        "item_modified_utc": "2017-10-28T13:21:04+00:00",
        "item_created_utc": "2017-10-28T13:18:54+00:00",
        "item_accessed_utc": "2017-10-28T13:21:04.999999+00:00",
        "parsing_path": None, "location_description": None, "item_index": 0, "items_in_value": 1,
        "item_readable": True, "item_notes": [], "type": SHELLBAG,
        "bag_root": "Local Settings\\Software\\Microsoft\\Windows\\Shell\\BagMRU",
    }
    extra.update(changes)
    return extra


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


def add_row(env, value, extra_json, *, indicator_type=SHELLBAG, partition_index=2, path=KEY) -> None:
    """One os_indicators row; ``extra_json`` is a dict (stored as JSON) or the stored text."""
    if isinstance(extra_json, dict):
        extra_json = json.dumps(extra_json)
    conn = env.data._db_manager.get_evidence_conn(env.evidence_id, env.label)
    with conn:
        insert_os_indicators(conn, env.evidence_id, [{
            "type": indicator_type,
            "name": indicator_type,
            "value": value,
            "path": path,
            "hive": HIVE,
            "confidence": "high",
            "detected_at_utc": None,
            "provenance": "registry",
            "extra_json": extra_json,
            "run_id": "run-17",
            "partition_index": partition_index,
        }])


def build_tab(qtbot, env) -> OSArtifactsTab:
    tab = OSArtifactsTab()
    qtbot.addWidget(tab)
    tab.set_case_data(env.data)
    tab.set_evidence(env.evidence_id)
    assert tab._data_loaded
    return tab


def row_texts(model, row: int) -> list:
    return [model.data(model.index(row, col), Qt.DisplayRole) for col in range(model.columnCount())]


def column_texts(model, column: int) -> list:
    return [model.data(model.index(row, column), Qt.DisplayRole) for row in range(model.rowCount())]


def export(tab, tmp_path, monkeypatch) -> list:
    target = tmp_path / "shellbags.csv"
    messages = []
    monkeypatch.setattr(QFileDialog, "getSaveFileName", staticmethod(lambda *a, **k: (str(target), "")))
    monkeypatch.setattr(QMessageBox, "information", staticmethod(lambda *a, **k: messages.append(a[1])))
    tab._export_shellbags_csv()
    assert messages == ["Export Complete"]
    with open(target, newline="", encoding="utf-8") as handle:
        return list(csv.reader(handle))


# ---------------------------------------------------------------------------
# Table
# ---------------------------------------------------------------------------


def test_subtab_shows_note_columns_and_cut_times(qtbot, env):
    add_row(env, "My Computer\\C:\\Users\\Example\\Pictures", full_extra("My Computer\\C:\\Users\\Example\\Pictures"))
    tab = build_tab(qtbot, env)

    titles = [tab.tabs.tabText(i) for i in range(tab.tabs.count())]
    assert "Shellbags" in titles
    assert tab.tabs.widget(titles.index("Shellbags")) is tab.sb_widget
    assert tab.sb_note_label.text() == NOTE
    assert tab.sb_note_label.wordWrap()
    assert tab.sb_note_label.textFormat() == Qt.PlainText

    model = tab.sb_table.model()
    assert isinstance(model, ShellbagsModel)
    assert tab.sb_model is model
    assert not model.load_failed
    assert [model.headerData(c, Qt.Horizontal, Qt.DisplayRole) for c in range(model.columnCount())] == HEADERS
    assert row_texts(model, 0) == [
        "My Computer\\C:\\Users\\Example\\Pictures",
        "Directory",
        "2022-06-18 04:26:40",
        # Cut to the second, not rounded (.987654)
        "2024-07-28 01:49:26",
        "0",
        "2017-10-28 13:21:04",
        "2017-10-28 13:18:54",
        "2017-10-28 13:21:04",
        HIVE,
        "2",
    ]
    assert tab.sb_summary_label.text() == "Shellbag Entries: 1"


def test_only_shellbag_rows_in_stored_order(qtbot, env):
    for name in ("Zeta", "Alpha", "Mid"):
        add_row(env, f"My Computer\\C:\\{name}", full_extra(name))
    add_row(env, "C:\\Windows\\notepad.exe", {"position": 0}, indicator_type="presence:shimcache")
    add_row(env, "Other", None, indicator_type="registry")
    tab = build_tab(qtbot, env)

    assert column_texts(tab.sb_model, ShellbagsModel.COL_FOLDER_PATH) == [
        "My Computer\\C:\\Zeta", "My Computer\\C:\\Alpha", "My Computer\\C:\\Mid",
    ]


@pytest.mark.parametrize(
    "extra_json",
    [None, "not json {", "[1, 2]", json.dumps({"type": SHELLBAG})],
    ids=["null", "not-json", "not-object", "keys-missing"],
)
def test_bad_or_missing_extra_gives_empty_cells(qtbot, env, extra_json):
    add_row(env, "My Computer\\D:\\", extra_json, partition_index=None)
    tab = build_tab(qtbot, env)

    model = tab.sb_model
    assert not model.load_failed
    assert row_texts(model, 0) == ["My Computer\\D:\\", "", "", "", "", "", "", "", HIVE, ""]


def test_null_values_in_extra_are_empty_cells(qtbot, env):
    add_row(env, "Shell item", full_extra(
        "Shell item", shell_type=None, mru_position=None, key_last_modified_utc=None,
        parent_key_last_modified_utc=None, item_modified_utc=None, item_created_utc=None,
        item_accessed_utc=None,
    ))
    tab = build_tab(qtbot, env)

    assert row_texts(tab.sb_model, 0) == ["Shell item", "", "", "", "", "", "", "", HIVE, "2"]


def test_folder_path_keeps_stored_text_and_shows_marks(qtbot, env):
    stored = "My Computer\\C:\\evil\u202egpj.exe"
    add_row(env, stored, full_extra(stored))
    tab = build_tab(qtbot, env)

    index = tab.sb_model.index(0, ShellbagsModel.COL_FOLDER_PATH)
    assert tab.sb_model.data(index, Qt.DisplayRole) == "My Computer\\C:\\evil⟦U+202E⟧gpj.exe"
    assert tab.sb_model.data(index, STORED_TEXT_ROLE) == stored


def test_filter_by_folder_path_ignores_case(qtbot, env):
    add_row(env, "My Computer\\C:\\Users\\Example\\Pictures", full_extra("Pictures"))
    add_row(env, "My Computer\\C:\\Users\\Example\\Documents", full_extra("Documents"))
    add_row(env, "My Computer\\D:\\pictures old", full_extra("pictures old"))
    tab = build_tab(qtbot, env)

    tab.sb_search_edit.setText("PICTURES")
    assert column_texts(tab.sb_model, ShellbagsModel.COL_FOLDER_PATH) == [
        "My Computer\\C:\\Users\\Example\\Pictures", "My Computer\\D:\\pictures old",
    ]
    assert tab.sb_summary_label.text() == "Shellbag Entries: 2 of 3"

    # Only the folder path is searched, not the item type
    tab.sb_search_edit.setText("directory")
    assert tab.sb_model.rowCount() == 0
    assert tab.sb_summary_label.text() == "Shellbag Entries: 0 of 3"

    tab.sb_search_edit.setText("")
    assert tab.sb_model.rowCount() == 3
    assert tab.sb_summary_label.text() == "Shellbag Entries: 3"


def test_no_rows_summary(qtbot, env):
    tab = build_tab(qtbot, env)
    assert tab.sb_model.rowCount() == 0
    assert tab.sb_summary_label.text() == "No shellbag entries found."


def test_refresh_shows_new_rows(qtbot, env):
    tab = build_tab(qtbot, env)
    add_row(env, "My Computer\\E:\\", full_extra("E:"))
    tab.refresh()
    assert tab.sb_model.rowCount() == 1
    assert tab.sb_summary_label.text() == "Shellbag Entries: 1"


def test_failed_load_is_reported(qtbot, env, monkeypatch):
    tab = build_tab(qtbot, env)

    def boom(*args, **kwargs):
        raise RuntimeError("db locked")

    monkeypatch.setattr("app.features.os_artifacts.models.shellbags_model.extra_of", boom)
    add_row(env, "My Computer\\E:\\", full_extra("E:"))
    tab.refresh()
    assert tab.sb_model.load_failed
    assert tab.sb_model.rowCount() == 0
    assert tab._data_stale


# ---------------------------------------------------------------------------
# CSV export
# ---------------------------------------------------------------------------


def test_csv_holds_stored_values(qtbot, env, tmp_path, monkeypatch):
    stored = "My Computer\\C:\\evil\u202egpj"
    add_row(env, stored, full_extra(stored, mru_position=3, node_slot=12, value_name="4"))
    add_row(env, "Old row", None, partition_index=None, path="")
    tab = build_tab(qtbot, env)

    rows = export(tab, tmp_path, monkeypatch)

    assert rows[0] == HEADERS + ["Key Path", "Value Name", "Node Slot"]
    assert rows[1] == [
        stored,  # no mark: the stored text
        "Directory",
        "2022-06-18T04:26:40+00:00",
        "2024-07-28T01:49:26.987654+00:00",
        "3",
        "2017-10-28T13:21:04+00:00",
        "2017-10-28T13:18:54+00:00",
        "2017-10-28T13:21:04.999999+00:00",
        HIVE,
        "2",
        KEY,
        "4",
        "12",
    ]
    assert rows[2] == ["Old row", "", "", "", "", "", "", "", HIVE, "", "", "", ""]
    assert len(rows) == 3


def test_csv_exports_the_filtered_rows(qtbot, env, tmp_path, monkeypatch):
    add_row(env, "My Computer\\C:\\Pictures", full_extra("Pictures"))
    add_row(env, "My Computer\\C:\\Documents", full_extra("Documents"))
    tab = build_tab(qtbot, env)
    tab.sb_search_edit.setText("docu")

    rows = export(tab, tmp_path, monkeypatch)

    assert [row[0] for row in rows[1:]] == ["My Computer\\C:\\Documents"]
