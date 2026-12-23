"""Browser → Cache → Entries: the browser of a row and the Browser filter (#3, #247).

The filter was filled before the first load, so it had only "All"; and it was
applied to the rows of the page, not to all rows.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.browser_inventory._base import SubtabContext
from app.features.browser_inventory.cache.model import cache_browser, get_cache_entries, get_cache_entry_count
from app.features.browser_inventory.cache.widget import CacheSubtab
from core.database import DatabaseManager
from core.database.helpers.urls import insert_urls
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

LIBREWOLF = "Users/a/AppData/Local/LibreWolf/Profiles/x.default/cache2/entries/"
BRAVE = "AppData/Local/BraveSoftware/Brave-Browser/User Data/Default/Cache/"
VIVALDI = "AppData/Local/Vivaldi/User Data/Default/Cache/"
EMBEDDED = "AppData/Local/TeamViewer/EdgeBrowserControl/Persistent/EBWebView/Default/Code Cache/js/"
FIREFOX = "Users/edgar/AppData/Local/Mozilla/Firefox/Profiles/x.default/cache2/entries/"


@pytest.fixture
def env(tmp_path: Path):
    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=1, evidence_count=1, domain_count=1)
    discard_case_stats_cache(case.case_db_path)
    data = CaseDataAccess(case.case_folder, case.case_db_path)
    db = DatabaseManager(case.case_folder, case_db_path=case.case_db_path)
    evidence_id = case.evidence_ids[0]
    ctx = SubtabContext(case.case_folder, evidence_id, case.case_db_path, data, db)
    yield SimpleNamespace(ctx=ctx, db=db, evidence_id=evidence_id, label=case.labels[evidence_id])
    data.close()
    db.close_all()
    discard_case_stats_cache(case.case_db_path)


def add(env, folder: str, count: int, day: int, discovered_by: str = "cache_firefox:1:run") -> None:
    conn = env.db.get_evidence_conn(env.evidence_id, env.label)
    with conn:
        insert_urls(conn, env.evidence_id, [
            {
                "url": f"https://{day}.example/{i}", "domain": f"{day}.example", "scheme": "https",
                "discovered_by": discovered_by, "source_path": f"{folder}{i:040X}",
                "last_seen_utc": f"2024-01-{day:02d}T00:00:00+00:00", "run_id": "run",
            }
            for i in range(count)
        ])


@pytest.mark.parametrize("path,discovered_by,browser", [
    (LIBREWOLF + "AB", "cache_firefox:1:r", "librewolf"),
    # The user name "edgar" gave Edge
    (FIREFOX + "AB", "cache_firefox:1:r", "firefox"),
    ("home/a/tor-browser/Browser/TorBrowser/Data/Browser/profile.default/cache2/entries/AB", "cache_firefox:1:r", "tor"),
    ("Users/a/AppData/Local/Thunderbird/Profiles/x/cache2/entries/AB", "cache_firefox", "firefox"),
    (None, "cache_firefox:1:r", "firefox"),
    # The Chromium caches: the folder of the browser (#247). The user names
    # "operator" and "hedgehog" gave Opera and Edge, and Vivaldi was "chromium"
    ("Users/a/AppData/Local/Google/Chrome/User Data/Default/Cache/f_1", "cache_simple:1:r", "chrome"),
    ("/Users/operator/" + BRAVE + "f_1", "cache_simple:1:r", "brave"),
    ("E01://a.E01/ntfs/Users/hedgehog/" + BRAVE + "f_1", "cache_blockfile:1:r", "brave"),
    ("Users/a/" + VIVALDI + "f_1", "cache_blockfile:1:r", "vivaldi"),
    ("Google/Chrome/User Data/Default/Cache/f_1", "cache_simple", "chrome"),
    ("Users/a/Library/Caches/Microsoft Edge/Default/Cache/Cache_Data/f_1", "cache_simple:1:r", "edge"),
    ("home/a/.cache/opera/Default/Cache/Cache_Data/f_1", "cache_simple:1:r", "opera"),
    # A release channel is a browser of its own
    ("Users/a/AppData/Local/Google/Chrome Beta/User Data/Default/Cache/f_1", "cache_simple:1:r", "chrome_beta"),
    ("home/a/.cache/microsoft-edge-dev/Default/Cache/Cache_Data/f_1", "cache_simple:1:r", "edge_dev"),
    # An embedded browser, also with the name of a browser in its folders
    ("Users/operator/" + EMBEDDED + "f_1", "cache_simple:1:r", "chromium"),
    (None, "cache_blockfile:1:r", "chromium"),
    # Safari: the extractor says it
    ("Users/a/Library/Caches/x/Cache.db", "safari_cache", "safari"),
    ("Users/hedgehog/Library/Caches/com.apple.Safari/Cache.db", "safari_cache:1:r", "safari"),
    ("", None, "unknown"),
])
def test_browser_of_a_cache_row(path, discovered_by, browser) -> None:
    assert cache_browser(path, discovered_by) == browser


def test_filter_lists_the_browsers_and_covers_all_pages(qtbot, env) -> None:
    """The LibreWolf rows are the oldest, so the first page has none of them."""
    add(env, FIREFOX, 600, day=20)
    add(env, LIBREWOLF, 3, day=1)
    tab = CacheSubtab(env.ctx)
    qtbot.addWidget(tab)
    tab.load()
    combo = tab.browser_filter
    assert [combo.itemData(i) for i in range(combo.count())] == ["", "firefox", "librewolf"]
    assert tab._model.total_count() == 603

    combo.setCurrentIndex(2)
    tab._apply_filters()
    assert tab._model.total_count() == 3
    assert [tab._model.get_row_data(i)["browser"] for i in range(tab._model.rowCount())] == ["librewolf"] * 3
    assert "3 total" in tab.status_label.text()

    # New rows of another browser: a reload keeps the selection and applies it
    add(env, "home/a/.cache/zen/x.default/cache2/entries/", 2, day=2)
    tab.mark_needs_reload()
    tab.load()
    assert [combo.itemData(i) for i in range(combo.count())] == ["", "firefox", "librewolf", "zen"]
    assert combo.currentData() == "librewolf"
    assert tab._model.total_count() == 3


def test_filter_of_the_chromium_caches_covers_all_pages(qtbot, env) -> None:
    """The rows of the embedded browser fill the first page (#247)."""
    add(env, "Users/operator/" + EMBEDDED, 600, day=20, discovered_by="cache_simple:1:run")
    add(env, "Users/operator/" + BRAVE, 3, day=3, discovered_by="cache_simple:1:run")
    add(env, "Users/hedgehog/" + BRAVE, 2, day=2, discovered_by="cache_blockfile:1:run")
    add(env, "Users/hedgehog/" + VIVALDI, 4, day=1, discovered_by="cache_blockfile:1:run")
    tab = CacheSubtab(env.ctx)
    qtbot.addWidget(tab)
    tab.load()
    combo = tab.browser_filter
    assert [combo.itemData(i) for i in range(combo.count())] == ["", "brave", "chromium", "vivaldi"]
    for browser, count in (("brave", 5), ("vivaldi", 4), ("chromium", 600)):
        combo.setCurrentIndex(combo.findData(browser))
        tab._apply_filters()
        assert tab._model.total_count() == count
        assert {tab._model.get_row_data(i)["browser"] for i in range(tab._model.rowCount())} == {browser}


def test_filter_with_the_other_filters_and_pages(env) -> None:
    add(env, LIBREWOLF, 5, day=1)
    add(env, FIREFOX, 5, day=2)
    with sqlite3.connect(env.ctx.evidence_db_path()) as conn:
        conn.row_factory = sqlite3.Row
        page = get_cache_entries(conn, env.evidence_id, browser="LibreWolf", domain="1.example", limit=2, offset=4)
        assert [row["browser"] for row in page] == ["librewolf"]
        assert get_cache_entry_count(conn, env.evidence_id, browser="librewolf") == 5
        assert get_cache_entry_count(conn, env.evidence_id, browser="librewolf", domain="2.example") == 0


DETAILS = {"stream0_size": 41, "stream1_size": 77, "content_encoding": "gzip", "last_used_time": "2024-01-02T00:00:00"}


def _set_tags(env, tags) -> None:
    conn = env.db.get_evidence_conn(env.evidence_id, env.label)
    with conn:
        conn.execute("UPDATE urls SET tags = ? WHERE discovered_by LIKE 'cache_%'", (tags,))


def test_deduplicate_keeps_the_details_of_the_cache_entry(env) -> None:
    """The details are in the column ``tags`` of ``urls``; Deduplicate emptied it (#234)."""
    for _copy in range(2):
        add(env, "Users/a/" + BRAVE, 1, day=1, discovered_by="cache_simple:1:run")
    _set_tags(env, json.dumps(DETAILS))

    result = env.ctx.case_data.deduplicate_urls(env.evidence_id, ["cache_simple:1:run"])

    assert result["duplicates_removed"] == 1
    entries = get_cache_entries(env.db.get_evidence_conn(env.evidence_id, env.label), env.evidence_id)
    assert [{key: entry[key] for key in DETAILS} for entry in entries] == [DETAILS]


@pytest.mark.parametrize("tags", ['["fetch_count:3,frecency:10"]', "3", '"text"', "null"])
def test_an_entry_whose_details_are_no_object_is_shown_without_them(qtbot, env, tags) -> None:
    """Deduplicate of earlier versions wrote the text of a Firefox Cache row as a list; the page was empty (#234)."""
    add(env, FIREFOX, 2, day=1)
    _set_tags(env, tags)
    tab = CacheSubtab(env.ctx)
    qtbot.addWidget(tab)

    tab.load()

    assert tab._model.total_count() == tab._model.rowCount() == 2
    assert tab._model.get_row_data(0).get("stream0_size") is None


def test_pages_of_entries_without_a_time(env) -> None:
    """Many entries have no time (#256): the pages hold every row once."""
    conn = env.db.get_evidence_conn(env.evidence_id, env.label)
    with conn:
        insert_urls(conn, env.evidence_id, [
            {"url": f"https://none.example/{i}", "discovered_by": "cache_simple:1:run", "source_path": f"x{i}",
             "last_seen_utc": None if i % 3 else "2024-01-01T00:00:00+00:00", "run_id": "run"}
            for i in range(700)
        ])
    with sqlite3.connect(env.ctx.evidence_db_path()) as conn:
        conn.row_factory = sqlite3.Row
        rows = [row for offset in range(0, 700, 70)
                for row in get_cache_entries(conn, env.evidence_id, limit=70, offset=offset)]
    ids = [row["id"] for row in rows]
    with_time = [row["id"] for row in rows if row["last_seen_utc"]]
    assert ids == sorted(with_time) + sorted(set(ids) - set(with_time))
    assert len(set(ids)) == 700
