"""The DPAPI tables show the partition a row was read from (issue #93).

DPAPI Decrypt handles every partition of an image as its own unit, so the
Windows users, master keys and Chromium keys of two Windows installations
differ in ``partition_index``. It is NULL on rows written before the pipeline
filled it: an empty cell.

The tab tests write rows through ``core.database.helpers`` into a small real
case and load them with ``DPAPITab``.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtCore import QItemSelectionModel, Qt
from PySide6.QtWidgets import QHeaderView

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.dpapi import DPAPITab
from app.features.dpapi.models.app_keys_model import ChromiumAppKeysModel
from app.features.dpapi.models.master_keys_model import MasterKeysModel
from app.features.dpapi.models.users_model import WindowsUsersModel
from core.database import DatabaseManager
from core.database.helpers.dpapi import (
    insert_chromium_app_keys,
    insert_dpapi_master_keys,
    insert_windows_users,
)
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

SID = "S-1-5-21-1-1001"

# (model class, headers, a row without the partition)
MODELS = [
    (
        WindowsUsersModel,
        ["Username", "SID", "Profile Path", "Keys Found", "Keys Unlocked", "NTLM", "Partition"],
        {"username": "alice", "sid": SID, "profile_path": "Users/alice"},
    ),
    (
        MasterKeysModel,
        ["GUID", "SID", "Username", "Source Path", "Status", "Unlock Method", "Partition"],
        {"guid": "guid-1", "sid": SID, "username": "alice", "source_path": "Users/alice/Protect"},
    ),
    (
        ChromiumAppKeysModel,
        ["Browser", "SID", "Profile Root", "Local State Path", "Master Key GUID", "Status", "Partition"],
        {"browser": "chrome", "sid": SID, "profile_root": "Users/alice", "local_state_path": "Local State"},
    ),
]
MODEL_IDS = [model.__name__ for model, _headers, _row in MODELS]


def column_texts(model, column: int) -> list:
    return [
        model.data(model.index(row, column), Qt.ItemDataRole.DisplayRole)
        for row in range(model.rowCount())
    ]


def header_texts(model) -> list:
    return [
        model.headerData(section, Qt.Orientation.Horizontal, Qt.ItemDataRole.DisplayRole)
        for section in range(model.columnCount())
    ]


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("model_class,headers,row", MODELS, ids=MODEL_IDS)
def test_model_shows_partition_as_last_column(qtbot, model_class, headers, row):
    model = model_class()
    model.load([
        {**row, "partition_index": 2},
        {**row, "partition_index": 10},
        {**row, "partition_index": None},  # written before the partition was recorded
        dict(row),
    ])

    assert header_texts(model) == headers
    assert model_class.COL_PARTITION == model.columnCount() - 1
    # NULL is an empty cell, not "None" and not 0
    assert column_texts(model, model_class.COL_PARTITION) == ["2", "10", "", ""]
    # The other columns kept their place
    assert column_texts(model, 1) == [SID] * 4


@pytest.mark.parametrize("model_class,headers,row", MODELS, ids=MODEL_IDS)
def test_partition_zero_is_shown(qtbot, model_class, headers, row):
    model = model_class()
    model.load([{**row, "partition_index": 0}])
    assert column_texts(model, model_class.COL_PARTITION) == ["0"]


# ---------------------------------------------------------------------------
# Tab
# ---------------------------------------------------------------------------


@pytest.fixture
def env(tmp_path: Path):
    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=1, domain_count=1)
    discard_case_stats_cache(case.case_db_path)
    data = CaseDataAccess(case.case_folder, case.case_db_path)
    # Separate manager: rows are committed like an ingestion worker does
    writer = DatabaseManager(case.case_folder, case_db_path=case.case_db_path)
    evidence_id = case.evidence_ids[0]
    label = case.labels[evidence_id]
    yield SimpleNamespace(
        data=data,
        evidence_id=evidence_id,
        label=label,
        conn=writer.get_evidence_conn(evidence_id, label),
    )
    data.close()
    writer.close_all()
    discard_case_stats_cache(case.case_db_path)


def add_installation(env, partition_index, username: str, guid: str) -> None:
    """One Windows installation: a user, a master key and a Chromium key."""
    with env.conn:
        insert_windows_users(env.conn, env.evidence_id, [{
            "sid": SID, "rid": 1001, "username": username,
            "profile_path": f"Users/{username}", "run_id": "run-93",
            "master_keys_found": 1, "partition_index": partition_index,
        }])
        insert_dpapi_master_keys(env.conn, env.evidence_id, [{
            "sid": SID, "username": username, "guid": guid,
            "source_path": f"Users/{username}/AppData/Roaming/Microsoft/Protect/{SID}/{guid}",
            "status": "locked", "run_id": "run-93", "partition_index": partition_index,
        }])
        insert_chromium_app_keys(env.conn, env.evidence_id, [{
            "sid": SID, "browser": "chrome",
            "profile_root": f"Users/{username}/AppData/Local/Google/Chrome/User Data",
            "local_state_path": f"Users/{username}/AppData/Local/Google/Chrome/User Data/Local State",
            "master_key_guid": guid, "status": "pending", "run_id": "run-93",
            "partition_index": partition_index,
        }])


def build_tab(qtbot, env) -> DPAPITab:
    tab = DPAPITab()
    qtbot.addWidget(tab)
    tab.set_db_manager(env.data._db_manager)
    tab.set_case_data(env.data)
    tab.set_evidence(env.evidence_id, env.label)
    assert tab._data_loaded
    return tab


def test_tab_tables_show_partition(qtbot, env):
    add_installation(env, 2, "alice", "guid-p2")
    add_installation(env, 3, "bob", "guid-p3")
    add_installation(env, None, "old", "guid-old")

    tab = build_tab(qtbot, env)

    users = dict(zip(
        column_texts(tab._users_model, WindowsUsersModel.COL_USERNAME),
        column_texts(tab._users_model, WindowsUsersModel.COL_PARTITION),
    ))
    assert users == {"alice": "2", "bob": "3", "old": ""}
    keys = dict(zip(
        column_texts(tab._keys_model, MasterKeysModel.COL_GUID),
        column_texts(tab._keys_model, MasterKeysModel.COL_PARTITION),
    ))
    assert keys == {"guid-p2": "2", "guid-p3": "3", "guid-old": ""}
    app_keys = dict(zip(
        column_texts(tab._app_keys_model, ChromiumAppKeysModel.COL_MASTER_KEY_GUID),
        column_texts(tab._app_keys_model, ChromiumAppKeysModel.COL_PARTITION),
    ))
    assert app_keys == {"guid-p2": "2", "guid-p3": "3", "guid-old": ""}

    # Every column is visible; the tab sizes them to their contents
    for table in (tab._users_table, tab._keys_table, tab._app_keys_table):
        model = table.model()
        header = table.horizontalHeader()
        assert header.count() == model.columnCount()
        assert not header.isSectionHidden(model.COL_PARTITION)
    for table in (tab._users_table, tab._app_keys_table):
        header = table.horizontalHeader()
        modes = [header.sectionResizeMode(section) for section in range(header.count())]
        assert modes[:-1] == [QHeaderView.ResizeMode.ResizeToContents] * (header.count() - 1)
        assert modes[-1] == QHeaderView.ResizeMode.Stretch


def test_selected_user_shows_only_keys_of_its_partition(qtbot, env):
    """The same SID on two partitions (cloned installation) is two users."""
    add_installation(env, 2, "alice", "guid-p2")
    add_installation(env, 3, "alice", "guid-p3")
    add_installation(env, None, "alice", "guid-old")
    tab = build_tab(qtbot, env)
    assert tab._keys_model.rowCount() == 3

    selection = tab._users_table.selectionModel()
    flags = QItemSelectionModel.SelectionFlag.ClearAndSelect | QItemSelectionModel.SelectionFlag.Rows
    expected = {"2": "guid-p2", "3": "guid-p3", "": "guid-old"}
    seen = set()
    for row in range(tab._users_model.rowCount()):
        partition = tab._users_model.data(
            tab._users_model.index(row, WindowsUsersModel.COL_PARTITION), Qt.ItemDataRole.DisplayRole
        )
        selection.select(tab._users_model.index(row, 0), flags)
        assert column_texts(tab._keys_model, MasterKeysModel.COL_GUID) == [expected[partition]]
        assert column_texts(tab._keys_model, MasterKeysModel.COL_PARTITION) == [partition]
        assert tab._keys_summary.text() == "1 master key(s) for this user."
        seen.add(partition)
    assert seen == set(expected)

    selection.clearSelection()
    assert tab._keys_model.rowCount() == 3
