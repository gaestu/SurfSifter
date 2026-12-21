"""Registry Findings leaves out the rows that have a subtab of their own
(Shellbags, AppCompatCache; issues #17 and #18) unless its check box asks for
them.

A system has hundreds of such rows, far more than of all other types
together. Rows are written through ``core.database.helpers`` into a small
real case; the tab is built as in the other OS Artifacts tests.
"""
from __future__ import annotations

import csv
from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFileDialog, QMessageBox

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.os_artifacts import OSArtifactsTab
from app.features.os_artifacts.tab import OWN_SUBTAB_TYPES
from core.database import insert_os_indicators
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

SHIMCACHE = "presence:shimcache"
SHELLBAG = "shellbag:folder_access"
OTHER = "system:computer_name"
LEFT_OUT = " Shellbags and AppCompatCache entries are not listed here (see the check box)."


@pytest.fixture
def env(tmp_path: Path):
    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=1, domain_count=1)
    discard_case_stats_cache(case.case_db_path)
    data = CaseDataAccess(case.case_folder, case.case_db_path)
    evidence_id = case.evidence_ids[0]
    yield SimpleNamespace(data=data, evidence_id=evidence_id, label=case.labels[evidence_id])
    data.close()
    discard_case_stats_cache(case.case_db_path)


def add_row(env, indicator_type: str, value: str) -> None:
    conn = env.data._db_manager.get_evidence_conn(env.evidence_id, env.label)
    with conn:
        insert_os_indicators(conn, env.evidence_id, [{
            "type": indicator_type, "name": indicator_type, "value": value,
            "path": "Key\\Value", "hive": "Windows/System32/config/SYSTEM",
            "confidence": "high", "detected_at_utc": None, "provenance": "registry",
            "extra_json": None, "run_id": "run-1", "partition_index": 2,
        }])


def three_types(env) -> None:
    add_row(env, OTHER, "PC-1")
    add_row(env, SHIMCACHE, "C:\\Windows\\a.exe")
    add_row(env, SHIMCACHE, "C:\\Windows\\b.exe")
    add_row(env, SHELLBAG, "My Computer\\C:\\")


def build_tab(qtbot, env) -> OSArtifactsTab:
    tab = OSArtifactsTab()
    qtbot.addWidget(tab)
    tab.set_case_data(env.data)
    tab.set_evidence(env.evidence_id)
    assert tab._data_loaded
    return tab


def shown_types(tab) -> list:
    model = tab.table.model()
    return sorted(model.data(model.index(row, 0), Qt.DisplayRole) for row in range(model.rowCount()))


def offered_types(tab) -> list:
    return [tab.type_combo.itemData(i) for i in range(tab.type_combo.count())]


def export(tab, tmp_path, monkeypatch, messages=None) -> list:
    target = tmp_path / "registry.csv"
    messages = [] if messages is None else messages
    monkeypatch.setattr(QFileDialog, "getSaveFileName", staticmethod(lambda *a, **k: (str(target), "")))
    monkeypatch.setattr(QMessageBox, "information", staticmethod(lambda *a, **k: messages.append(a[2])))
    tab._export_registry_csv()
    with open(target, newline="", encoding="utf-8") as handle:
        return list(csv.reader(handle))


def test_the_types_are_those_of_the_two_subtabs():
    assert OWN_SUBTAB_TYPES == (SHELLBAG, SHIMCACHE)


def test_rows_with_a_subtab_of_their_own_are_left_out_at_first(qtbot, env):
    three_types(env)

    tab = build_tab(qtbot, env)

    assert tab.own_subtab_checkbox.text() == "Show Shellbags and AppCompatCache entries"
    assert not tab.own_subtab_checkbox.isChecked()
    assert shown_types(tab) == [OTHER]
    assert offered_types(tab) == ["", OTHER]
    # The line below the table says that rows are left out
    assert tab.summary_label.text() == f"Indicators: 1.{LEFT_OUT}"
    # Their own subtabs show them
    assert (tab.sb_model.rowCount(), tab.acc_model.rowCount()) == (1, 2)


def test_check_box_lists_them_and_offers_their_types(qtbot, env):
    three_types(env)
    tab = build_tab(qtbot, env)

    tab.own_subtab_checkbox.setChecked(True)

    assert shown_types(tab) == [SHIMCACHE, SHIMCACHE, SHELLBAG, OTHER]
    assert offered_types(tab) == ["", SHIMCACHE, SHELLBAG, OTHER]
    assert tab.summary_label.text() == "Indicators: 4"

    tab.type_combo.setCurrentIndex(tab.type_combo.findData(SHIMCACHE))
    assert shown_types(tab) == [SHIMCACHE, SHIMCACHE]


def test_unchecking_takes_a_selected_type_of_them_back_to_all(qtbot, env):
    three_types(env)
    tab = build_tab(qtbot, env)
    tab.own_subtab_checkbox.setChecked(True)
    tab.type_combo.setCurrentIndex(tab.type_combo.findData(SHIMCACHE))

    tab.own_subtab_checkbox.setChecked(False)

    assert tab.type_combo.currentData() == ""
    assert shown_types(tab) == [OTHER]


def test_another_selected_type_stays_when_the_check_box_changes(qtbot, env):
    three_types(env)
    tab = build_tab(qtbot, env)
    tab.type_combo.setCurrentIndex(tab.type_combo.findData(OTHER))

    tab.own_subtab_checkbox.setChecked(True)

    assert tab.type_combo.currentData() == OTHER
    assert shown_types(tab) == [OTHER]


def test_evidence_without_such_rows_has_the_plain_summary(qtbot, env):
    add_row(env, OTHER, "PC-1")

    tab = build_tab(qtbot, env)

    assert tab.summary_label.text() == "Indicators: 1"


def test_only_such_rows_says_why_the_table_is_empty(qtbot, env):
    add_row(env, SHIMCACHE, "C:\\Windows\\a.exe")

    tab = build_tab(qtbot, env)

    assert shown_types(tab) == []
    assert tab.summary_label.text() == f"No indicators found for current filters.{LEFT_OUT}"


@pytest.mark.parametrize("checked, types", [
    (False, [OTHER]),
    (True, [SHIMCACHE, SHIMCACHE, SHELLBAG, OTHER]),
])
def test_export_holds_the_rows_of_the_table(qtbot, env, tmp_path, monkeypatch, checked, types):
    three_types(env)
    tab = build_tab(qtbot, env)
    tab.own_subtab_checkbox.setChecked(checked)

    rows = export(tab, tmp_path, monkeypatch)

    assert sorted(row[0] for row in rows[1:]) == sorted(types)


def test_export_message_says_when_rows_are_not_in_the_file(qtbot, env, tmp_path, monkeypatch):
    three_types(env)
    tab = build_tab(qtbot, env)
    messages = []

    export(tab, tmp_path, monkeypatch, messages)
    tab.own_subtab_checkbox.setChecked(True)
    export(tab, tmp_path, monkeypatch, messages)

    not_in_file = "Shellbags and AppCompatCache entries are not in the file (see the check box)."
    assert messages[0].startswith("Exported 1 registry indicators to:")
    assert messages[0].endswith(f"\n\n{not_in_file}")
    assert messages[1].startswith("Exported 4 registry indicators to:")
    assert not_in_file not in messages[1]


def test_reload_keeps_the_check_box_and_sees_new_rows(qtbot, env):
    add_row(env, OTHER, "PC-1")
    tab = build_tab(qtbot, env)
    assert tab.summary_label.text() == "Indicators: 1"

    add_row(env, SHELLBAG, "My Computer")
    tab._reload_data()

    assert shown_types(tab) == [OTHER]
    assert tab.summary_label.text() == f"Indicators: 1.{LEFT_OUT}"


def test_data_access_leaves_out_the_named_types(env):
    three_types(env)

    rows = env.data.iter_indicators(env.evidence_id, exclude_types=OWN_SUBTAB_TYPES)
    one_type = env.data.iter_indicators(
        env.evidence_id, indicator_type=SHIMCACHE, exclude_types=(SHELLBAG,),
    )

    assert [row["type"] for row in rows] == [OTHER]
    assert [row["type"] for row in one_type] == [SHIMCACHE, SHIMCACHE]
    assert env.data.list_indicator_types(env.evidence_id) == [SHIMCACHE, SHELLBAG, OTHER]
    assert env.data.list_indicator_types(env.evidence_id, OWN_SUBTAB_TYPES) == [OTHER]
