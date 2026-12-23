"""Browser → Profiles, and the Container of cookies, tabs and site data (#6, #4)."""
from __future__ import annotations

import json

import pytest
from PySide6.QtCore import Qt
from PySide6.QtWidgets import QFormLayout

from app.common.gui_text import PlainLabel
from app.features.browser_inventory._base import SubtabContext
from app.features.browser_inventory.cookies.dialog import CookieDetailsDialog
from app.features.browser_inventory.cookies.model import CookiesTableModel
from app.features.browser_inventory.profiles import ProfilesContainer
from app.features.browser_inventory.profiles.dialog import ContainerDetailsDialog
from app.features.browser_inventory.profiles.model import ContainersModel, default_text, sites_text
from app.features.browser_inventory.sessions.closed_tabs_dialog import ClosedTabDetailsDialog
from app.features.browser_inventory.sessions.closed_tabs_model import ClosedTabsTableModel
from app.features.browser_inventory.sessions.dialog import SessionDetailsDialog
from app.features.browser_inventory.sessions.model import SessionTabsTableModel
from app.features.browser_inventory.web_storage.indexeddb_model import IndexedDBTableModel
from app.features.browser_inventory.web_storage.storage_keys_dialog import StorageKeyDetailsDialog
from app.features.browser_inventory.web_storage.storage_keys_model import StorageKeysTableModel
from core.database import (
    DatabaseManager,
    insert_firefox_containers,
    insert_firefox_installs,
    insert_firefox_profiles,
)

pytestmark = pytest.mark.gui_offscreen

LABEL = "evidence"
FOLDER = "/Users/a/AppData/Roaming/Mozilla/Firefox"
PROFILE = f"{FOLDER}/Profiles/ab.default"
SOURCE = {"run_id": "r", "browser": "firefox", "partition_index": 1}


@pytest.fixture
def manager(tmp_path):
    manager = DatabaseManager(tmp_path, case_db_path=tmp_path / "case_surfsifter.sqlite")
    conn = manager.get_evidence_conn(1, LABEL)
    insert_firefox_profiles(conn, 1, [
        {**SOURCE, "source_path": f"{FOLDER}/profiles.ini", "profile": "ab.default", "profile_name": "default",
         "folder_state": "default", "in_profiles_ini": 1, "default_of_installs": "AAAA", "last_version": "133.0",
         "folder_path": PROFILE[1:], "folder_partition": 1},
        {**SOURCE, "source_path": f"{FOLDER}/profiles.ini", "profile": "ff", "folder_state": "custom",
         "in_profiles_ini": 1, "is_default": 1, "folder_path": "ff", "folder_partition": 2},
        {**SOURCE, "browser": "librewolf", "source_path": "/lw/compatibility.ini", "profile": "lw",
         "folder_state": "default"},
    ])
    insert_firefox_installs(conn, 1, [
        {**SOURCE, "source_path": f"{FOLDER}/installs.ini", "file_name": "installs.ini", "install_hash": "AAAA",
         "default_path": "Profiles/ab.default", "default_profile": "default", "is_locked": 1},
    ])
    insert_firefox_containers(conn, 1, [
        {**SOURCE, "source_path": f"{PROFILE}/containers.json", "profile": "ab.default", "user_context_id": 2,
         "l10n_id": "user-context-work", "is_public": 1, "file_version": 5,
         "site_associations": '[{"site": "a.example", "include_subdomains": false}]'},
        {**SOURCE, "source_path": f"{PROFILE}/containers.json", "profile": "ab.default", "user_context_id": 5,
         "name": "userContextIdInternal.thumbnail", "is_public": 0, "file_version": 5},
    ])
    conn.commit()
    yield manager
    conn.close()


def cells(model, header: str) -> list:
    [column] = [
        column for column in range(model.columnCount())
        if model.headerData(column, Qt.Horizontal, Qt.DisplayRole) == header
    ]
    return [model.data(model.index(row, column), Qt.DisplayRole) for row in range(model.rowCount())]


def fields(dialog) -> dict:
    found = {}
    for form in dialog.findChildren(QFormLayout):
        for row in range(form.rowCount()):
            field = form.itemAt(row, QFormLayout.ItemRole.FieldRole).widget()
            label = form.labelForField(field)
            if label is not None:
                found[label.text()] = field.text()
    return found


@pytest.fixture
def subtab(qtbot, tmp_path, manager):
    ctx = SubtabContext(tmp_path, 1, tmp_path / "case.sqlite", None, manager)
    ctx._evidence_label_cache = LABEL
    widget = ProfilesContainer(ctx)
    qtbot.addWidget(widget)
    return widget


def test_the_three_lists(subtab) -> None:
    assert not subtab.is_loaded
    subtab.load()
    profiles, installs, containers = subtab._subtabs
    assert (profiles.is_loaded, installs.is_loaded, containers.is_loaded) == (True, False, False)
    model = profiles._model
    assert cells(model, "Profile") == ["ab.default", "ff", "lw"]
    assert cells(model, "Folder State") == ["Default folder", "Custom folder", "Default folder"]
    assert cells(model, "Default") == ["Of an installation", "Default=1", ""]
    assert cells(model, "In profiles.ini") == ["Yes", "Yes", "Not known"]
    assert cells(model, "Partition") == ["1", "2", ""]
    assert profiles.status_label.text() == "3 profiles | Custom folder: 1"

    subtab.nested_tabs.setCurrentIndex(1)
    assert cells(installs._model, "Default Profile") == ["default"]
    assert installs.status_label.text() == "1 installation"

    subtab.nested_tabs.setCurrentIndex(2)
    assert cells(containers._model, "Name") == ["Work", "userContextIdInternal.thumbnail"]
    assert cells(containers._model, "Internal") == ["No", "Yes"]
    assert cells(containers._model, "Sites") == ["a.example", ""]
    assert containers.status_label.text() == "2 containers | Internal: 1"


def test_browser_filter_stays_over_a_reload_and_falls_back_to_all(subtab, manager) -> None:
    subtab.load()
    profiles = subtab._subtabs[0]
    combo = profiles.browser_filter
    assert [combo.itemData(index) for index in range(combo.count())] == ["", "firefox", "librewolf"]
    combo.setCurrentIndex(2)
    profiles._apply_filters()
    assert cells(profiles._model, "Profile") == ["lw"]

    subtab.mark_needs_reload()
    subtab.load()
    assert cells(profiles._model, "Profile") == ["lw"]

    conn = manager.get_evidence_conn(1, LABEL)
    conn.execute("DELETE FROM firefox_profiles WHERE browser = 'librewolf'")
    conn.commit()
    subtab.mark_needs_reload()
    subtab.load()
    assert combo.currentData() == ""
    assert cells(profiles._model, "Profile") == ["ab.default", "ff"]


def test_details(qtbot, subtab) -> None:
    subtab.load()
    subtab.nested_tabs.setCurrentIndex(1)
    subtab.nested_tabs.setCurrentIndex(2)
    shown = []
    for part in subtab._subtabs:
        dialog = part.DIALOG(part._model.rows()[0])
        qtbot.addWidget(dialog)
        shown.append(fields(dialog))
    profile, install, container = shown
    assert profile["Last Version:"] == "133.0" and profile["Encrypted Databases:"] == "N/A"
    assert install["Reserved for this Installation:"] == "Yes"
    assert container["Name:"] == "Work" and container["Name in the File:"] == "N/A"


def test_menu_of_a_row_has_no_tag_entry(subtab) -> None:
    """The rows are no kind of artifact that can be tagged."""
    from PySide6.QtWidgets import QMenu

    subtab.load()
    profiles = subtab._subtabs[0]
    menu = QMenu()
    index = profiles._model.index(1, 0)
    profiles._build_context_menu(menu, index, profiles._model.get_row_data(index))
    assert [action.text() for action in menu.actions() if action.text()] == [
        "View Details", "Copy Folder", "Copy Source Path"]


def test_texts_of_odd_values() -> None:
    assert sites_text({"site_associations": '[{"site": "a", "include_subdomains": true}, {"site": "b"}]'}) == (
        "a (with subdomains), b")
    # The file had a value that could not be read (#233)
    assert sites_text({"site_associations": '[{"site": "a", "include_subdomains": null}]'}) == "a (subdomains: unknown)"
    assert sites_text({"site_associations": "{broken"}) == "{broken"
    assert sites_text({"site_associations": "[1]"}) == "[1]"
    assert default_text({"is_default": 0}) == ""
    assert default_text({"is_default": 1, "default_of_installs": "A"}) == "Of an installation, Default=1"
    many = sites_text({"site_associations": json.dumps([{"site": str(number)} for number in range(250)])})
    assert many.endswith("199 and 50 more")


@pytest.mark.parametrize("pinned, shown", [(1, "Yes"), (0, "No"), (None, "Unknown")])
def test_a_tab_whose_pinned_state_was_not_read(qtbot, pinned, shown) -> None:
    row = {"url": "https://a.example/", "pinned": pinned}
    model = SessionTabsTableModel(None, 1, "x")
    model._rows = [row]
    assert model.data(model.index(0, model.COL_PINNED), Qt.DisplayRole) == shown
    dialog = SessionDetailsDialog(row)
    qtbot.addWidget(dialog)
    assert fields(dialog)["Pinned:"] == shown


def test_a_very_long_text_is_cut_in_the_tooltip_and_the_dialog(qtbot) -> None:
    """A name of a million characters held the window up for ten seconds."""
    long = {"name": "n" * 1_000_000, "user_context_id": 1}
    model = ContainersModel(None, 1, "x")
    model._rows = [long]
    tip = model.data(model.index(0, 3), Qt.ToolTipRole)
    assert len(tip) < 11_000 and "1000000 characters" in tip
    assert model.get_row_data(model.index(0, 3)) is long
    dialog = ContainerDetailsDialog(long)
    qtbot.addWidget(dialog)
    assert max(len(label.text()) for label in dialog.findChildren(PlainLabel)) < 11_000
    assert dialog.row_data is long


# ---------------------------------------------------------------------------
# The Container column
# ---------------------------------------------------------------------------

def _insert(conn, table: str, **values) -> int:
    values = {"evidence_id": 1, "run_id": "r", "browser": "firefox", "profile": "ab.default",
              "partition_index": 1, "discovered_by": "t", **values}
    columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    values = {key: value for key, value in values.items() if key in columns}
    return conn.execute(
        f"INSERT INTO {table} ({', '.join(values)}) VALUES ({', '.join('?' * len(values))})", list(values.values()),
    ).lastrowid


# Container 2 has a name, container 9 is not in containers.json, 0 is none and
# NULL is a row of another browser or of an older ingestion
NUMBERS = (2, 9, 0, None)
TEXTS = ["Work (2)", "Container 9", "", ""]


@pytest.mark.parametrize("model_class, table, file_name, values", [
    (CookiesTableModel, "cookies", "cookies.sqlite", {"domain": "a.example", "name": "{n}"}),
    (SessionTabsTableModel, "session_tabs", "sessionstore-backups/recovery.jsonlz4",
     {"url": "https://a.example/{n}", "window_id": 1, "tab_index": 1}),
    (ClosedTabsTableModel, "closed_tabs", "sessionstore.jsonlz4", {"url": "https://a.example/{n}"}),
    (StorageKeysTableModel, "local_storage", "storage/default/https+++a.example/ls/data.sqlite",
     {"origin": "https://a.example", "key": "{n}", "value": "v"}),
    (IndexedDBTableModel, "indexeddb_databases", "storage/default/https+++a.example/idb/1.sqlite",
     {"origin": "https://a.example", "database_name": "{n}"}),
])
def test_container_column(qtbot, manager, model_class, table, file_name, values) -> None:
    conn = manager.get_evidence_conn(1, LABEL)
    for position, number in enumerate(NUMBERS):
        row_id = _insert(
            conn, table, source_path=f"{PROFILE}/{file_name}", user_context_id=number,
            **{key: value.format(n=position) if isinstance(value, str) else value for key, value in values.items()},
        )
        if table == "indexeddb_databases":
            _insert(conn, "indexeddb_entries", database_id=row_id, object_store="s", key=str(position), value="v")
    conn.commit()

    model = model_class(manager, 1, LABEL)
    model.load()
    assert model.rowCount() == 4
    assert len(model.HEADERS) == len(model.COLUMNS)
    assert sorted(cells(model, "Container")) == sorted(TEXTS)
    # The details dialogs take the number from the row
    assert sorted(str(row.get("user_context_id")) for row in model._rows) == ["0", "2", "9", "None"]
    assert model.HEADERS[model.COL_CONTAINER] == "Container"
    # Every column constant still names its column
    if hasattr(model, "COL_TAGS"):
        assert model.HEADERS[model.COL_TAGS] == "Tags"


@pytest.mark.parametrize("dialog_class", [
    CookieDetailsDialog, SessionDetailsDialog, ClosedTabDetailsDialog, StorageKeyDetailsDialog,
])
@pytest.mark.parametrize("row, shown", [
    ({"user_context_id": 2, "container": "Work (2)"}, "Work (2)"),
    ({"user_context_id": 0, "container": ""}, "None"),
    ({"user_context_id": None, "container": ""}, None),
])
def test_container_in_the_details(qtbot, dialog_class, row, shown) -> None:
    dialog = dialog_class({"browser": "firefox", "url": "https://a.example/", **row})
    qtbot.addWidget(dialog)
    assert fields(dialog).get("Container:") == shown


def test_profiles_is_a_subtab_of_browser(qtbot, tmp_path) -> None:
    """The tab position and the list of sub-tabs that are loaded agree."""
    from app.features.browser_inventory.tab import BrowserInventoryTab

    tab = BrowserInventoryTab(str(tmp_path), 1, tmp_path / "case.sqlite", defer_load=True)
    qtbot.addWidget(tab)
    assert [tab.subtabs.widget(index) for index in range(tab.subtabs.count())] == tab._all_subtabs
    names = [tab.subtabs.tabText(index) for index in range(tab.subtabs.count())]
    assert names[-3:] == ["Profiles", "Web Storage", "Cache"]
