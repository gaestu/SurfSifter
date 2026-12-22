"""The Firefox container of tabs and of stored site data (#4)."""
from __future__ import annotations

import sqlite3

import pytest

from core.database.helpers.firefox_profiles import user_context_id_or_none
from extractors.browser.firefox.sessions._parsers import parse_session_data
from extractors.browser.firefox.storage._parsers import (
    container_of_attributes,
    container_of_storage_path,
    parse_indexeddb_sqlite,
    parse_modern_localstorage,
    parse_webappsstore,
)
from tests.extractors.reingest_fixtures.firefox import browser_storage

PROFILE = "Users/a/AppData/Roaming/Mozilla/Firefox/Profiles/x.default"


@pytest.mark.parametrize("value, number", [
    (0, 0), (2, 2), (2**32 - 1, 2**32 - 1), ("7", 7),
    (None, None), (True, None), (-1, None), (2**32, None), (2.0, None), ("", None), ("x", None), ("-1", None),
    ("\u0663", None), ("9" * 5000, None), ([2], None),
])
def test_number_of_a_container(value, number):
    assert user_context_id_or_none(value) == number


@pytest.mark.parametrize("attributes, number", [
    ("", 0), (None, 0), ("^userContextId=2", 2), ("^firstPartyDomain=a.example&userContextId=12", 12),
    ("^privateBrowsingId=1", 0), ("^userContextId=x", 0), ("^partitionKey=%28https%2Ca.example%29", 0),
])
def test_origin_attributes(attributes, number):
    assert container_of_attributes(attributes) == number


@pytest.mark.parametrize("path, number", [
    (f"/{PROFILE}/storage/default/https+++a.example/ls/data.sqlite", 0),
    (f"/{PROFILE}/storage/default/https+++a.example^userContextId=3/ls/data.sqlite", 3),
    (f"/{PROFILE}/storage/default/https+++a.example^firstPartyDomain=b&userContextId=4/idb/1.sqlite", 4),
    (f"/{PROFILE}/webappsstore.sqlite", None),
])
def test_origin_folder(path, number):
    assert container_of_storage_path(path) == number


def test_tabs_have_the_number_of_their_container():
    def tab(number):
        entry = {"index": 1, "entries": [{"url": f"https://{number}.example/"}]}
        return entry if number is None else {**entry, "userContextId": number}

    rows = parse_session_data(
        {
            "windows": [{"tabs": [tab(None), tab(0), tab(2)], "_closedTabs": [{"state": tab(3), "closedAt": 1}]}],
            "_closedWindows": [{"tabs": [tab(4)], "closedAt": 2}],
        },
        {"logical_path": f"/{PROFILE}/sessionstore.jsonlz4"}, "run", 1, "firefox", "x.default", "test",
    )
    assert {row["url"]: row["user_context_id"] for row in rows["tabs"] + rows["closed_tabs"]} == {
        "https://None.example/": None, "https://0.example/": 0, "https://2.example/": 2,
        "https://3.example/": 3, "https://4.example/": 4,
    }


def _location(folder: str) -> dict:
    return {"logical_path": f"/{PROFILE}/{folder}", "browser": "firefox", "profile": "x.default",
            "origin": "https://a.example"}


def test_site_data_has_the_number_of_its_container(tmp_path, monkeypatch):
    browser_storage(tmp_path, monkeypatch)
    with sqlite3.connect(tmp_path / "webappsstore.sqlite") as conn:
        conn.execute("UPDATE webappsstore2 SET originAttributes = '^userContextId=5' WHERE key = 'k2'")
    conn.close()
    old = parse_webappsstore(tmp_path / "webappsstore.sqlite", _location("webappsstore.sqlite"), "run", 1, 100)
    assert {row["key"]: row["user_context_id"] for row in old} == {"k1": 0, "k2": 5}

    folder = "storage/default/https+++a.example^userContextId=2"
    new = parse_modern_localstorage(tmp_path / "data.sqlite", _location(f"{folder}/ls/data.sqlite"), "run", 1, 100)
    assert {row["user_context_id"] for row in new} == {2}
    databases = parse_indexeddb_sqlite(tmp_path / "idb.sqlite", _location(f"{folder}/idb/1.sqlite"), "run", 1, 100)
    assert [database["user_context_id"] for database, _entries in databases] == [2]


def test_old_webappsstore_without_origin_attributes(tmp_path):
    with sqlite3.connect(tmp_path / "old.sqlite") as conn:
        conn.execute("CREATE TABLE webappsstore2 (scope TEXT, key TEXT, value TEXT, secure INTEGER, owner TEXT)")
        conn.execute("INSERT INTO webappsstore2 VALUES ('moc.elpmaxe.:https:443', 'k', 'v', 0, '')")
    conn.close()
    [row] = parse_webappsstore(tmp_path / "old.sqlite", _location("webappsstore.sqlite"), "run", 1, 100)
    assert row["user_context_id"] is None
