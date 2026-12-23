"""Firefox Sessions: what of a session file cannot be read is reported (#233)."""
from __future__ import annotations

import json
import random
import struct

import pytest

from extractors.browser.firefox.sessions import FirefoxSessionsExtractor
from extractors.browser.firefox.sessions import _parsers as sessions_parsers
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    assert_tags_stay,
    mozlz4,
    not_read_run,
)

PATH = "/Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/a.default/sessionstore.jsonlz4"
WHAT = "Firefox Sessions"
ONE = "1 record(s) not read, the first: "
VALUE = "1 value(s) of kept record(s) not read, the first: "


def page(name: str, **more) -> dict:
    return {"url": f"https://{name}.example/", "title": name, **more}


def tab(*pages, **more) -> dict:
    return {"index": len(pages), "entries": list(pages), **more}


def closed(*pages, **more) -> dict:
    return {"closedAt": 1700000005000, "state": tab(*pages), **more}


def session(*tabs, closed_tabs=(), closed_windows=(), **more) -> dict:
    return {
        "windows": [{"selected": 1, "tabs": list(tabs), "_closedTabs": list(closed_tabs)}],
        "_closedWindows": list(closed_windows), **more,
    }


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxSessionsExtractor())
    run.copy = run.output_dir / "sessionstore.jsonlz4"
    run.manifest({
        "extracted_path": run.copy.name, "logical_path": PATH, "browser": "firefox",
        "file_type": "sessionstore_jsonlz4",
    })
    return run


def _write(run, data) -> None:
    run.copy.write_bytes(mozlz4(data))


def _tabs(run) -> list:
    return run.values("SELECT url FROM session_tabs")


def _closed(run) -> list:
    return run.values("SELECT url FROM closed_tabs")


@pytest.mark.parametrize("data, tabs, closed_tabs", [
    (session(tab(page("a")), closed_tabs=[closed(page("b"))]), ["https://a.example/"], ["https://b.example/"]),
    # Firefox writes these: no window is open, a new tab, a tab of a closed window without a page
    ({"windows": []}, [], []),
    ({"windows": [], "_closedWindows": [{"closedAt": 1, "tabs": [tab(page("c"))]}]}, [], ["https://c.example/"]),
    (session(tab()), [""], []),
    (session(closed_windows=[{"tabs": [tab(), tab(page("c"))]}]), [], ["https://c.example/"]),
    (session(tab(page("a", new=1), new=[1]), new={}), ["https://a.example/"], []),
], ids=["usual", "no_window", "closed_window", "new_tab", "closed_without_page", "unknown_keys"])
def test_a_file_without_a_fault(run, data, tabs, closed_tabs):
    _write(run, data)
    run.ingest().assert_success(PATH)
    assert (_tabs(run), _closed(run)) == (tabs, closed_tabs)


@pytest.mark.parametrize("content", [
    json.dumps(session(tab(page("a")))).encode(),
    mozlz4(session(tab(page("a")))),
], ids=["json", "mozlz4"])
def test_both_forms_of_the_file_are_read(run, content):
    run.copy.write_bytes(content)
    run.ingest().assert_success(PATH)
    assert _tabs(run) == ["https://a.example/"]


GOOD = tab(page("a"))


@pytest.mark.parametrize("data, reason, tabs, closed_tabs", [
    (session(GOOD, 5), "tabs: " + ONE + "the entry is a number, not an object", 1, 0),
    (session(GOOD, {"entries": 5}), "pages of tabs: 1 list(s) not read, the first: entries is a number, not a list",
     2, 0),
    (session(GOOD, tab(page("b"), {"url": 5})), "pages of tabs: " + ONE + "TypeError: url is a number, not a text",
     2, 0),
    (session(GOOD, tab(page("b"), lastAccessed="x")), "tabs: " + VALUE
     + "TypeError: lastAccessed is a text, not a number", 2, 0),
    (session(GOOD, tab(page("b"), pinned="x")), "tabs: " + VALUE + "TypeError: pinned is a text, not true or false",
     2, 0),
    (session(GOOD, tab(page("b"), userContextId="x")), "tabs: " + VALUE
     + "ValueError: userContextId is not the number of a container", 2, 0),
    (session(GOOD, closed_tabs=[{"closedAt": 1}, closed(page("b"))]), "closed tabs: " + ONE
     + "the tab has no list of pages (entries)", 1, 1),
    (session(GOOD, closed_tabs=[{"state": 5}, closed(page("b"))]), "closed tabs: " + ONE
     + "state is a number, not an object", 1, 1),
    (session(GOOD, closed_windows=[5, {"tabs": [tab(page("b"))]}]), "closed windows: " + ONE
     + "the entry is a number, not an object", 1, 1),
    ({**session(GOOD), "_closedWindows": 5}, "closed windows not read: _closedWindows is a number, not a list", 1, 0),
    ({"_closedWindows": [{"tabs": [GOOD]}]}, "windows not read: the file has no list of windows (windows)", 0, 1),
    ({"windows": {}, "_closedWindows": [{"tabs": [GOOD]}]}, "windows not read: windows is an object, not a list", 0, 1),
    (session(tab(page("a", formdata={"id": 5, "xpath": {"//input": "v"}}))),
     "form data: 1 object(s) not read, the first: formdata.id is a number, not an object", 1, 0),
    (session(GOOD, {"index": 1}), "pages of tabs: 1 list(s) not read, the first: there is no entries", 2, 0),
    ({**session(GOOD), "windows": [{"tabs": [GOOD]}, {}]}, "tabs: 1 list(s) not read, the first: there is no tabs",
     1, 0),
    (session(GOOD, closed_windows=[{"closedAt": 1}, {"tabs": [tab(page("b"))]}]),
     "closed tabs: 1 list(s) not read, the first: there is no tabs", 1, 1),
    (session(GOOD, {**tab(page("b")), "index": 9}), "tabs: " + VALUE
     + "ValueError: index is 9, and the tab has 1 page(s)", 2, 0),
    (session(GOOD, {**tab(page("b")), "index": ""}), "tabs: " + VALUE + "ValueError: index is an empty text", 2, 0),
    (session(GOOD, closed_tabs=[{"state": {**tab(page("b")), "index": ""}}]), "closed tabs: " + VALUE
     + "ValueError: index is an empty text", 1, 1),
], ids=[
    "tab", "entries", "page", "time", "pinned", "container", "closed_without_entries", "closed_state",
    "closed_window", "closed_windows", "no_windows", "windows_type", "form",
    "no_entries", "no_tabs", "closed_window_no_tabs", "index", "index_text", "closed_index",
])
def test_a_part_that_cannot_be_read(run, data, reason, tabs, closed_tabs):
    _write(run, data)
    run.ingest()
    if reason.startswith("form data"):
        assert run.values("SELECT field_value FROM session_form_data") == ["v"]
        reason = reason.replace("formdata.id", "id")
    run.assert_partial(WHAT, PATH, run.copy, reason)
    assert (len(_tabs(run)), len(_closed(run))) == (tabs, closed_tabs)


@pytest.mark.parametrize("content, note", [
    (mozlz4({}), "the file holds an empty object"),
    (mozlz4({"version": ["sessionrestore", 1]}), "the file has no list of windows (windows)"),
    (mozlz4([1]), "the content of the file is a list, not an object"),
    (mozlz4({"windows": [5]}), "windows: 1 record(s) not read"),
    (mozlz4(b"{"), ""),
    (mozlz4(b"[" * 200_000), ""),
    (mozlz4(b'{"windows": ' + b"9" * 5000 + b"}"), ""),
    (b"mozLz40\x00" + struct.pack("<I", 100) + b"\xff\xff\xff", ""),
    # The length in the header is not trusted
    (b"mozLz40\x00" + struct.pack("<I", 0xFFFFFFFF) + b"\x00" * 50, ""),
    (b"no session", "the file is neither compressed nor JSON"),
    (b"", ""),
], ids=["empty_object", "no_windows", "list", "windows", "broken", "deep", "digits", "damaged", "size", "text", "empty"])
def test_a_file_of_which_nothing_is_read(run, content, note):
    run.copy.write_bytes(content)
    run.ingest().assert_file_failed(PATH, run.copy, note)
    assert (_tabs(run), _closed(run)) == ([], [])


def test_one_file_does_not_cost_the_other(run):
    other = PATH.replace("a.default", "b.default")
    (run.output_dir / "bad").write_bytes(b"mozLz40\x00damaged")
    _write(run, session(GOOD))
    entry = {"browser": "firefox", "file_type": "sessionstore_jsonlz4"}
    run.manifest(
        {**entry, "extracted_path": "bad", "logical_path": other, "profile": "b.default"},
        {**entry, "extracted_path": run.copy.name, "logical_path": PATH},
    )
    run.ingest()
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert run.inventory[other][0] == "error" and run.inventory[PATH] == ("ok", None)
    assert _tabs(run) == ["https://a.example/"]


def test_texts_sqlite_cannot_store(run):
    _write(run, session(tab({"url": "https://a.example/\ud800", "title": "\udfff", "formdata": {"id": {"k\ud800": "v"}}})))
    run.ingest().assert_success(PATH)
    assert _tabs(run) == ["https://a.example/\\ud800"]
    assert run.values("SELECT field_name FROM session_form_data") == ["k\\ud800"]


def test_a_small_file_does_not_take_gigabytes(run):
    """Every tab shows its one page, whose title is a long text."""
    _write(run, session(*[tab(page("a", formdata={"id": {str(n): "v" for n in range(20)}})) for _ in range(20_000)]))
    run.ingest()
    status, note = run.inventory[PATH]
    assert status == "partial" and "the first: ValueError: " in note


@pytest.mark.parametrize("junk", [
    {"tabs": [1] * 1_500_000}, {"tabs": [{"entries": [5] * 1_500_000}]}, {"_closedTabs": [{}] * 1_500_000},
], ids=["tabs", "pages", "closed_tabs"])
def test_a_list_of_junk_costs_only_itself(run, junk):
    good = session(GOOD, closed_windows=[{"tabs": [tab(page("c"))]}])
    _write(run, {**good, "windows": [{"tabs": [], **junk}, *good["windows"]]})
    run.ingest()
    assert "https://a.example/" in _tabs(run) and _closed(run) == ["https://c.example/"]
    status, note = run.inventory[PATH]
    assert status == "partial" and "reading stopped after 100000 entries, 100000 of them could not be used" in note


@pytest.mark.parametrize("windows", [
    [{"tabs": [{}] * 1_500_000}],
    [{"tabs": [{"entries": [5] * 1_500_000}]}],
    [{}] * 1_500_000,
], ids=["tabs", "pages", "windows"])
def test_the_rest_of_a_long_list_is_one_part_that_was_not_read(run, windows):
    """A small file can be made to hold millions of entries that give no record."""
    _write(run, {"windows": windows})
    run.ingest()
    status, note = run.inventory[PATH]
    assert status == "partial" and "reading stopped after " in note
    [(rows,)] = run.rows("SELECT (SELECT COUNT(*) FROM session_tabs) + (SELECT COUNT(*) FROM session_windows)")
    assert rows < 100_000


def test_a_file_that_gives_too_much_decompressed(run, monkeypatch):
    monkeypatch.setattr(sessions_parsers, "_MOST_DECOMPRESSED", 100)
    _write(run, session(GOOD, more="x" * 100_000))
    limit = 8 * run.copy.stat().st_size
    run.ingest().assert_file_failed(PATH, run.copy, f"would exceed the {limit} byte safety limit")


def test_a_file_that_is_large_itself_is_read(run, monkeypatch):
    monkeypatch.setattr(sessions_parsers, "_MOST_DECOMPRESSED", 100)
    _write(run, session(GOOD, more=random.Random(0).randbytes(50_000).hex()))
    run.ingest()
    assert _tabs(run) == ["https://a.example/"] and run.inventory[PATH] == ("ok", None)


def test_tags_stay_when_a_title_that_is_no_text_is_no_longer_stored(run):
    data = page("b", title=5)
    _write(run, session(tab(data, pinned="x"), closed_tabs=[closed(data)]))
    run.ingest()
    assert run.values("SELECT title IS NULL AND pinned IS NULL FROM session_tabs") == [1]
    assert_tags_stay(run, "session_tab", "session_tabs", "title = '5', pinned = 1")


@pytest.mark.parametrize("change, kind, table, earlier", [
    ({"groupId": True}, "session_tab", "session_tabs", "group_id = 1"),
    ({"lastAccessed": True, "createdAt": True}, "session_tab", "session_tabs",
     "last_accessed_utc = '1970-01-01T00:00:00.001000+00:00', created_at_utc = last_accessed_utc"),
    ({"index": "x"}, "closed_tab", "closed_tabs", "original_tab_index = 'x'"),
], ids=["group", "times", "index"])
def test_tags_stay_when_another_value_is_no_longer_stored(run, change, kind, table, earlier):
    data = {**tab(page("b")), **change}
    _write(run, session(data) if kind == "session_tab" else session(closed_tabs=[{"closedAt": 1, "state": data}]))
    run.ingest()
    assert_tags_stay(run, kind, table, earlier)


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    field = f"x\n{FORGED}\x1b[31m"
    _write(run, session(GOOD, tab(page("b", formdata={"id": {field: json.loads("[" * 200 + "]" * 200)}}))))
    assert_one_line_in_every_log(run, "form data")
