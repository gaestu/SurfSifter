"""OS Artifacts shows the AppCompatCache of Registry Reader in a sub-tab (issue #18).

Rows ``presence:shimcache`` are written through ``core.database.helpers``
into a small real case; the tab is built as in the other OS Artifacts tests.
The table orders them by hive, partition, control set and position (as a
number), cuts the times to the second, a fixed note says what an entry
proves, and the CSV export holds the stored values.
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
from app.features.os_artifacts.models import AppCompatCacheModel
from core.database import insert_os_indicators
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

SHIMCACHE = "presence:shimcache"
HIVE = "Windows/System32/config/SYSTEM"
KEY_1 = "ControlSet001\\Control\\Session Manager\\AppCompatCache\\AppCompatCache"
KEY_2 = "ControlSet002\\Control\\Session Manager\\AppCompatCache\\AppCompatCache"

NOTE = (
    "An entry shows that the program file was present on the system. It does not show "
    "that the program was run. File Last Modified is the modification time of the file, "
    "not a time of use; a packaged app has none. Position is the place in the stored "
    "list, 0 first; Windows writes the list when it shuts down. The Executed Flag exists "
    "only on Windows Vista to 8.1, and Microsoft does not describe it: a flag that is not "
    "set does not show that the program was not run."
)

HEADERS = [
    "Position", "Program Path", "File Last Modified (UTC)", "Executed Flag",
    "Control Set", "Layout", "Hive", "Partition",
]


def full_extra(program: str, position: int, control_set: str = "ControlSet001", **changes) -> dict:
    extra = {
        "type": SHIMCACHE, "program_path": program, "position": position, "control_set": control_set,
        "layout": "Windows 10 / 11", "entry_offset": 52,
        "file_modified_filetime": 133666049661234567,
        "file_modified_utc": "2024-07-28T01:49:26.987654+00:00",
        "time_readable": True, "executed_flag": None, "insert_flags": None, "shim_flags": None,
        "file_size": None, "slot": None, "package": None,
        "checksum_ok": True, "path_has_replacement_character": False,
        "key_last_modified_filetime": 133000000000000000,
        "key_last_modified_utc": "2022-06-18T04:26:40+00:00",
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


def add_row(
    env, value, extra_json, *, indicator_type=SHIMCACHE, partition_index=2, path=KEY_1, hive=HIVE,
) -> None:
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
            "hive": hive,
            "confidence": "high",
            "detected_at_utc": None,
            "provenance": "registry",
            "extra_json": extra_json,
            "run_id": "run-18",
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
    target = tmp_path / "appcompatcache.csv"
    messages = []
    monkeypatch.setattr(QFileDialog, "getSaveFileName", staticmethod(lambda *a, **k: (str(target), "")))
    monkeypatch.setattr(QMessageBox, "information", staticmethod(lambda *a, **k: messages.append(a[1])))
    tab._export_appcompatcache_csv()
    assert messages == ["Export Complete"]
    with open(target, newline="", encoding="utf-8") as handle:
        return list(csv.reader(handle))


# ---------------------------------------------------------------------------
# Table
# ---------------------------------------------------------------------------


def test_subtab_shows_note_columns_and_cut_times(qtbot, env):
    add_row(env, "C:\\Program Files\\Example\\example.exe", full_extra("example.exe", 0))
    tab = build_tab(qtbot, env)

    titles = [tab.tabs.tabText(i) for i in range(tab.tabs.count())]
    assert "AppCompatCache" in titles
    assert tab.tabs.widget(titles.index("AppCompatCache")) is tab.acc_widget
    assert tab.acc_note_label.text() == NOTE
    assert tab.acc_note_label.wordWrap()
    assert tab.acc_note_label.textFormat() == Qt.PlainText

    model = tab.acc_table.model()
    assert isinstance(model, AppCompatCacheModel)
    assert tab.acc_model is model
    assert not model.load_failed
    assert [model.headerData(c, Qt.Horizontal, Qt.DisplayRole) for c in range(model.columnCount())] == HEADERS
    assert row_texts(model, 0) == [
        "0",
        "C:\\Program Files\\Example\\example.exe",
        # Cut to the second, not rounded (.987654)
        "2024-07-28 01:49:26",
        "",
        "ControlSet001",
        "Windows 10 / 11",
        HIVE,
        "2",
    ]
    assert tab.acc_summary_label.text() == "AppCompatCache Entries: 1"


def test_executed_flag_and_missing_time(qtbot, env):
    layout = "Windows 7 / Server 2008 R2 (32 bit)"
    add_row(env, "C:\\a.exe", full_extra("a", 0, layout=layout, executed_flag=True))
    add_row(env, "C:\\b.exe", full_extra("b", 1, layout=layout, executed_flag=False))
    add_row(env, "Microsoft.App_1.0_x64__8wekyb3d8bbwe\tApp", full_extra(
        "pkg", 2, file_modified_utc=None, time_readable=False, time_unreadable_reason="filetime_zero",
    ))
    tab = build_tab(qtbot, env)

    model = tab.acc_model
    assert column_texts(model, AppCompatCacheModel.COL_EXECUTED_FLAG) == ["Set", "Not set", ""]
    assert column_texts(model, AppCompatCacheModel.COL_FILE_MODIFIED) == [
        "2024-07-28 01:49:26", "2024-07-28 01:49:26", "",
    ]
    # The tab of a packaged app's name is shown as a mark, kept for a copy
    index = model.index(2, AppCompatCacheModel.COL_PROGRAM_PATH)
    assert model.data(index, Qt.DisplayRole) == "Microsoft.App_1.0_x64__8wekyb3d8bbwe⟦U+0009⟧App"
    assert model.data(index, STORED_TEXT_ROLE) == "Microsoft.App_1.0_x64__8wekyb3d8bbwe\tApp"


def test_order_hive_partition_control_set_numeric_position(qtbot, env):
    # Written out of order on purpose
    add_row(env, "s2-p0", full_extra("x", 0, "ControlSet002"), path=KEY_2)
    add_row(env, "s1-p10", full_extra("x", 10))
    add_row(env, "s1-p2", full_extra("x", 2))
    add_row(env, "other-partition", full_extra("x", 0), partition_index=5)
    add_row(env, "s1-p1", full_extra("x", 1))
    add_row(env, "s1-no-position", {"control_set": "ControlSet001"})
    add_row(env, "a-hive", full_extra("x", 3), hive="A/SYSTEM")
    add_row(env, "s1-p0", full_extra("x", 0))
    tab = build_tab(qtbot, env)

    assert column_texts(tab.acc_model, AppCompatCacheModel.COL_PROGRAM_PATH) == [
        "a-hive",
        "s1-p0", "s1-p1", "s1-p2", "s1-p10", "s1-no-position",
        "s2-p0",
        "other-partition",
    ]


def test_only_shimcache_rows(qtbot, env):
    add_row(env, "C:\\a.exe", full_extra("a", 0))
    add_row(env, "My Computer\\C:\\", {"mru_position": 0}, indicator_type="shellbag:folder_access")
    add_row(env, "C:\\bam.exe", None, indicator_type="execution:bam")
    tab = build_tab(qtbot, env)

    assert column_texts(tab.acc_model, AppCompatCacheModel.COL_PROGRAM_PATH) == ["C:\\a.exe"]


@pytest.mark.parametrize(
    "extra_json",
    [None, "not json {", "\"text\"", json.dumps({"type": SHIMCACHE})],
    ids=["null", "not-json", "not-object", "keys-missing"],
)
def test_bad_or_missing_extra_gives_empty_cells(qtbot, env, extra_json):
    add_row(env, "", extra_json, partition_index=None)
    add_row(env, "C:\\b.exe", full_extra("b", 0))
    tab = build_tab(qtbot, env)

    model = tab.acc_model
    assert not model.load_failed
    rows = sorted(row_texts(model, row) for row in range(model.rowCount()))
    assert rows == sorted([
        ["", "", "", "", "", "", HIVE, ""],
        ["0", "C:\\b.exe", "2024-07-28 01:49:26", "", "ControlSet001", "Windows 10 / 11", HIVE, "2"],
    ])


def test_filter_by_program_path_ignores_case(qtbot, env):
    add_row(env, "C:\\Program Files\\Example\\EXAMPLE.exe", full_extra("a", 0))
    add_row(env, "C:\\Windows\\notepad.exe", full_extra("b", 1))
    add_row(env, "D:\\tools\\example-old.exe", full_extra("c", 2))
    tab = build_tab(qtbot, env)

    tab.acc_search_edit.setText("Example")
    assert column_texts(tab.acc_model, AppCompatCacheModel.COL_PROGRAM_PATH) == [
        "C:\\Program Files\\Example\\EXAMPLE.exe", "D:\\tools\\example-old.exe",
    ]
    assert tab.acc_summary_label.text() == "AppCompatCache Entries: 2 of 3"

    # Only the program path is searched, not the control set or layout
    tab.acc_search_edit.setText("controlset")
    assert tab.acc_model.rowCount() == 0
    assert tab.acc_summary_label.text() == "AppCompatCache Entries: 0 of 3"

    tab.acc_search_edit.setText("")
    assert tab.acc_summary_label.text() == "AppCompatCache Entries: 3"


def test_no_rows_summary(qtbot, env):
    tab = build_tab(qtbot, env)
    assert tab.acc_model.rowCount() == 0
    assert tab.acc_summary_label.text() == "No AppCompatCache entries found."


def test_failed_load_is_reported(qtbot, env, monkeypatch):
    tab = build_tab(qtbot, env)

    def boom(*args, **kwargs):
        raise RuntimeError("db locked")

    monkeypatch.setattr("app.features.os_artifacts.models.appcompatcache_model.extra_of", boom)
    add_row(env, "C:\\a.exe", full_extra("a", 0))
    tab.refresh()
    assert tab.acc_model.load_failed
    assert tab.acc_model.rowCount() == 0
    assert tab._data_stale


# ---------------------------------------------------------------------------
# CSV export
# ---------------------------------------------------------------------------


def test_csv_holds_stored_values(qtbot, env, tmp_path, monkeypatch):
    package = "Microsoft.App_1.0_x64__8wekyb3d8bbwe\tApp"
    add_row(env, "C:\\Windows\\a.exe", full_extra(
        "a", 0, layout="Windows 7 / Server 2008 R2 (32 bit)", executed_flag=True,
        insert_flags=2, shim_flags=0, file_size=4096,
    ))
    add_row(env, package, full_extra(
        "pkg", 1, file_modified_utc=None, package="Microsoft.App_1.0_x64__8wekyb3d8bbwe",
    ))
    add_row(env, "", None, partition_index=None, path="")
    tab = build_tab(qtbot, env)

    rows = export(tab, tmp_path, monkeypatch)

    assert rows[0] == HEADERS + ["Key Path", "Insert Flags", "Shim Flags", "File Size", "Package"]
    assert rows[1] == [
        "0", "C:\\Windows\\a.exe", "2024-07-28T01:49:26.987654+00:00", "Set",
        "ControlSet001", "Windows 7 / Server 2008 R2 (32 bit)", HIVE, "2",
        KEY_1, "2", "0", "4096", "",
    ]
    assert rows[2] == [
        "1", package,  # the tab as stored, not a mark
        "", "", "ControlSet001", "Windows 10 / 11", HIVE, "2",
        KEY_1, "", "", "", "Microsoft.App_1.0_x64__8wekyb3d8bbwe",
    ]
    assert rows[3] == ["", "", "", "", "", "", HIVE, "", "", "", "", "", ""]
    assert len(rows) == 4


def test_csv_exports_the_filtered_rows(qtbot, env, tmp_path, monkeypatch):
    add_row(env, "C:\\a.exe", full_extra("a", 0))
    add_row(env, "C:\\b.exe", full_extra("b", 1))
    tab = build_tab(qtbot, env)
    tab.acc_search_edit.setText("B.EXE")

    rows = export(tab, tmp_path, monkeypatch)

    assert [row[1] for row in rows[1:]] == ["C:\\b.exe"]
