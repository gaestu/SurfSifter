"""Web Storage → IndexedDB: the index rows of Firefox do not push the records
out of the view, and are told from them by their Source (#258)."""
from __future__ import annotations

import pytest
from PySide6.QtCore import Qt

from app.features.browser_inventory.web_storage.indexeddb_model import IndexedDBTableModel
from core.database import DatabaseManager, insert_indexeddb_database, insert_indexeddb_entries

pytestmark = pytest.mark.gui_offscreen

LABEL = "evidence"


def _entries(database_id: int, store: str, count: int, notes=None) -> list:
    return [
        {"run_id": "r", "database_id": database_id, "object_store": store, "key": f"k{number}", "value": "v",
         "notes": notes}
        for number in range(count)
    ]


@pytest.fixture
def model(tmp_path):
    manager = DatabaseManager(tmp_path, case_db_path=tmp_path / "case_surfsifter.sqlite")
    conn = manager.get_evidence_conn(1, LABEL)
    database_id = insert_indexeddb_database(
        conn, 1, "firefox", "https://a.example", "shop", run_id="r", source_path="idb/1.sqlite",
    )
    insert_indexeddb_entries(conn, 1, _entries(database_id, "users", 3))
    # By name before "users"; more rows than the view loads for a database
    insert_indexeddb_entries(conn, 1, _entries(database_id, "a (index b)", 5000, "source=index_data"))
    insert_indexeddb_entries(conn, 1, _entries(database_id, "u", 1, "source=unique_index_data; key cut to 4 of 9"))
    yield IndexedDBTableModel(manager, 1, LABEL)
    conn.close()


def _sources(model) -> dict:
    return {
        (row["object_store"], model.data(model.index(number, model.COL_SOURCE), Qt.DisplayRole))
        for number, row in enumerate(model._rows)
    }


def test_the_records_are_loaded_first(qtbot, model) -> None:
    model.load()
    assert model.rowCount() == 5000
    assert _sources(model) == {("users", ""), ("a (index b)", "Index Data")}
    assert sum(row["object_store"] == "users" for row in model._rows) == 3


def test_the_rows_of_one_index(qtbot, model) -> None:
    model.load(object_store_filter="u")
    assert _sources(model) == {("u", "Unique Index Data")}


def test_an_index_row_says_that_it_is_encoded(qtbot, model) -> None:
    """Its text can look like a plain one: "2023" is stored as "3134"."""
    model.load()
    tips = {
        (row["object_store"], model.data(model.index(number, column), Qt.ToolTipRole))
        for number, row in enumerate(model._rows) for column in (model.COL_KEY, model.COL_VALUE)
    }
    assert {store: "not decoded" in (tip or "") for store, tip in tips} == {"users": False, "a (index b)": True}
