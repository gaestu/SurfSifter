"""Firefox Bookmarks: bookmarks of places.sqlite and of a backup that cannot
be read are reported (#233)."""
from __future__ import annotations

import json
import random
import sqlite3
import sys
from pathlib import Path

import lz4.block
import pytest

from extractors._shared import unread_parts
from extractors._shared.log_text import EVIDENCE_TEXT_LIMIT
from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox import _parsers as firefox_parsers
from extractors.browser.firefox._parsers import (
    MAX_FOLDER_LEVELS,
    MAX_MOZLZ4_JSON_BYTES,
    parse_bookmark_backup,
    parse_bookmarks,
)
from extractors.browser.firefox.bookmarks import FirefoxBookmarksExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

PROFILE = "home/a/.mozilla/firefox/p.default/"
PLACES = PROFILE + "places.sqlite"
BACKUP = PROFILE + "bookmarkbackups/bookmarks-2026-01-02_3_abc=.jsonlz4"
MALFORMED = "database disk image is malformed"
WHAT = "Firefox Bookmarks"
US = 1_700_000_000_000_000
TIME = "2023-11-14T22:13:20+00:00"
PLACE, FOLDER = "text/x-moz-place", "text/x-moz-place-container"


def _places(path: Path, *, bookmarks: int = 3) -> Path:
    """toolkit/components/places/nsPlacesTables.h: root 1, menu 2, a folder 3
    with the bookmarks 11, 12, 13."""
    conn = sqlite3.connect(path)
    conn.executescript(f"""
        CREATE TABLE moz_places (id INTEGER PRIMARY KEY, url LONGVARCHAR, title LONGVARCHAR);
        CREATE TABLE moz_bookmarks (id INTEGER PRIMARY KEY, type INTEGER, fk INTEGER DEFAULT NULL, parent INTEGER,
            position INTEGER, title LONGVARCHAR, keyword_id INTEGER, folder_type TEXT, dateAdded INTEGER,
            lastModified INTEGER, guid TEXT);
        INSERT INTO moz_bookmarks (id, type, parent, position, title) VALUES
            (1, 2, 0, 0, ''), (2, 2, 1, 0, 'menu'), (3, 2, 2, 0, 'folder'), (4, 3, 3, 9, NULL);
    """)
    for n in range(1, bookmarks + 1):
        conn.execute("INSERT INTO moz_places VALUES (?, ?, NULL)", (n, f"https://site{n}.example/"))
        conn.execute(
            "INSERT INTO moz_bookmarks (id, type, fk, parent, position, title, dateAdded, lastModified, guid)"
            " VALUES (?, 1, ?, 3, ?, ?, ?, ?, ?)", (10 + n, n, n, f"title{n}", US, US, f"guid{n}"),
        )
    conn.commit()
    conn.close()
    return path


def _node(n: int, **values) -> dict:
    return {"guid": f"guid{n}", "title": f"title{n}", "index": n, "dateAdded": US, "lastModified": US, "id": 10 + n,
            "typeCode": 1, "type": PLACE, "uri": f"https://site{n}.example/", **values}


def _folder(title: str, *children, **values) -> dict:
    return {"guid": "g", "title": title, "index": 0, "dateAdded": US, "lastModified": US, "id": 1, "typeCode": 2,
            "type": FOLDER, "children": list(children), **values}


def _backup(path: Path, *nodes) -> Path:
    """toolkit/components/places/BookmarkJSONUtils.sys.mjs."""
    root = _folder("", _folder("menu", _folder("folder", *(nodes or (_node(1), _node(2), _node(3))))))
    path.write_bytes(_mozlz4(json.dumps(root).encode()))
    return path


def _mozlz4(content: bytes) -> bytes:
    return b"mozLz40\x00" + lz4.block.compress(content)


def _entry(copy: Path, source: str) -> dict:
    kind = {"artifact_type": "bookmark_backup", "source_type": "backup", "backup_date": "2026-01-02"} \
        if "bookmarkbackups" in source else {"artifact_type": "bookmarks", "source_type": "live"}
    return {"browser": "firefox", "profile": "p.default", "extracted_path": copy.name, "logical_path": source, **kind}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxBookmarksExtractor())
    run.copy = run.output_dir / "places.sqlite"
    run.manifest(_entry(run.copy, PLACES))
    return run


@pytest.fixture
def backup_run(run):
    run.copy = run.output_dir / "backup.jsonlz4"
    run.manifest(_entry(run.copy, BACKUP))
    return run


def _found(run) -> list:
    return run.rows("SELECT url, folder_path FROM bookmarks ORDER BY url")


MENU = "Bookmarks Menu/folder"
URLS = [f"https://site{n}.example/" for n in (1, 2, 3)]


def _in(folder: str, *numbers: int) -> list:
    return [(URLS[n - 1], folder) for n in numbers or (1, 2, 3)]


# ------------------------------------------------------------ places.sqlite

@pytest.mark.parametrize("bookmarks", [3, 0])
def test_a_database_that_is_read_in_full(run, bookmarks: int) -> None:
    _places(run.copy, bookmarks=bookmarks)
    run.ingest().assert_success(PLACES)
    assert _found(run) == _in(MENU)[:bookmarks]
    assert run.values("SELECT url FROM urls") == URLS[:bookmarks]


@pytest.mark.parametrize("damage", [
    lambda path: set_text_bytes(path, "moz_places", "url", b"caf\xe9", 2),
    lambda path: execute(path, "DELETE FROM moz_places WHERE id = 2"),
    lambda path: set_value(path, "moz_bookmarks", "type", "abc", 12),
    lambda path: set_value(path, "moz_bookmarks", "type", 257, 12),
    lambda path: set_value(path, "moz_bookmarks", "type", None, 12),
], ids=["not_utf8", "no_page", "type_text", "type_unknown", "type_null"])
def test_a_bookmark_that_cannot_be_used_is_left_out(run, damage) -> None:
    damage(_places(run.copy))
    run.ingest()
    [warning] = run.run_log_warnings
    assert "bookmarks: 1 row(s) not read, the first: " in warning
    run.assert_partial(WHAT, PLACES, run.copy, warning.split(f"(copy {run.copy}): ")[1])
    assert _found(run) == _in(MENU, 1, 3)


@pytest.mark.parametrize(("column", "value", "error"), [
    ("title", b"\x00", "title is bytes, not a text"), ("guid", b"\x00", "guid is bytes, not a text"),
    ("dateAdded", "abc", "dateadded is str, not a number"),
    ("lastModified", "abc", "lastmodified is str, not a number"),
])
def test_a_value_that_cannot_be_used_keeps_the_bookmark(run, column: str, value, error: str) -> None:
    set_value(_places(run.copy), "moz_bookmarks", column, value, 12)
    run.ingest().assert_partial(
        WHAT, PLACES, run.copy, f"bookmarks: 1 value(s) of kept row(s) not read, the first: TypeError: {error}",
    )
    assert _found(run) == _in(MENU)


def test_the_title_of_a_folder_that_cannot_be_used(run) -> None:
    set_text_bytes(_places(run.copy), "moz_bookmarks", "title", b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, PLACES, run.copy,
        "folders of the bookmarks: 1 value(s) of kept row(s) not read, the first: "
        "ValueError: the text of title is not valid UTF-8",
    )
    assert _found(run) == _in("folder")


def test_a_folder_that_is_not_there(run) -> None:
    execute(_places(run.copy), "DELETE FROM moz_bookmarks WHERE id = 2")
    run.ingest().assert_partial(
        WHAT, PLACES, run.copy,
        "bookmarks: 3 value(s) of kept row(s) not read, the first: "
        "ValueError: a folder above the bookmark is not in moz_bookmarks",
    )
    assert _found(run) == _in("folder")


def test_folders_in_a_circle_end(run) -> None:
    execute(_places(run.copy), "UPDATE moz_bookmarks SET parent = 3 WHERE id = 2")
    run.ingest().assert_partial(
        WHAT, PLACES, run.copy,
        "bookmarks: 3 value(s) of kept row(s) not read, the first: "
        f"ValueError: the bookmark is below more than {MAX_FOLDER_LEVELS} folders",
    )
    [(_, path)] = _found(run)[:1]
    assert path.count("/") == MAX_FOLDER_LEVELS - 1


@pytest.mark.parametrize(("damage", "note"), [
    (lambda path: damage_table(path, "moz_bookmarks"), f"the query on moz_bookmarks failed: {MALFORMED}"),
    (lambda path: damage_table(path, "moz_places"), "bookmarks not read: "),
    (lambda path: execute(path, "DROP TABLE moz_bookmarks"),
     "bookmarks not read: the file has no table moz_bookmarks"),
    (lambda path: path.write_bytes(b"no database " * 100), "file is not a database"),
], ids=["bookmarks", "pages", "no_table", "not_a_database"])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_places(run.copy))
    backup = _backup(run.output_dir / "backup.jsonlz4")
    run.manifest(_entry(run.copy, PLACES), _entry(backup, BACKUP))

    run.ingest().assert_file_failed(PLACES, run.copy, note)

    assert run.inventory[BACKUP] == ("ok", None)
    assert _found(run) == _in(MENU)


# ------------------------------------------------------------ backups

def test_a_backup_that_is_read_in_full(backup_run) -> None:
    _backup(backup_run.copy)
    backup_run.ingest().assert_success(BACKUP)
    assert _found(backup_run) == _in(MENU)
    assert backup_run.rows("SELECT DISTINCT date_added_utc, date_modified_utc FROM bookmarks") == [(TIME, TIME)]


@pytest.mark.parametrize("root", [_folder(""), {k: v for k, v in _folder("").items() if k != "children"}])
def test_a_backup_without_a_bookmark(backup_run, root: dict) -> None:
    """Firefox writes no ``children`` for an empty folder."""
    backup_run.copy.write_bytes(_mozlz4(json.dumps(root).encode()))
    backup_run.ingest().assert_success(BACKUP)


@pytest.mark.parametrize(("node", "error"), [
    ("text", "the entry is a text, not an object"),
    (_node(2, uri=None), "ValueError: the bookmark has no uri"),
    (_node(2, uri=5), "ValueError: the bookmark has no uri"),
])
def test_a_node_that_cannot_be_used_is_left_out(backup_run, node, error: str) -> None:
    _backup(backup_run.copy, _node(1), node, _node(3))
    backup_run.ingest().assert_partial(
        WHAT, BACKUP, backup_run.copy, f"bookmarks: 1 record(s) not read, the first: {error}",
    )
    assert _found(backup_run) == _in(MENU, 1, 3)


@pytest.mark.parametrize(("name", "value", "error"), [
    ("title", 5, "TypeError: title is a number, not a text"),
    ("dateAdded", "abc", "TypeError: dateAdded is a text, not a number"),
    ("lastModified", 10**30, "ValueError: lastModified: the number has more than 64 bits"),
    ("guid", [], "TypeError: guid is a list, not a text"),
])
def test_a_value_of_a_node_that_cannot_be_used(backup_run, name: str, value, error: str) -> None:
    _backup(backup_run.copy, _node(1), _node(2, **{name: value}), _node(3))
    backup_run.ingest().assert_partial(
        WHAT, BACKUP, backup_run.copy, f"bookmarks: 1 value(s) of kept record(s) not read, the first: {error}",
    )
    assert _found(backup_run) == _in(MENU)


def test_a_folder_whose_content_is_no_list(backup_run) -> None:
    _backup(backup_run.copy, _node(1), _folder("bad", children={"a": 1}), _node(3))
    backup_run.ingest().assert_partial(
        WHAT, BACKUP, backup_run.copy,
        "bookmarks: 1 content(s) of a folder not read, the first: TypeError: children is an object, not a list",
    )
    assert _found(backup_run) == _in(MENU, 1, 3)


def test_many_folders_inside_each_other(backup_run) -> None:
    node = _node(1)
    for _ in range(MAX_FOLDER_LEVELS):
        node = _folder("d", node)
    _backup(backup_run.copy, node)
    backup_run.ingest().assert_partial(
        WHAT, BACKUP, backup_run.copy,
        "bookmarks: 1 value(s) of kept record(s) not read, the first: "
        f"ValueError: the bookmark is below more than {MAX_FOLDER_LEVELS} folders",
    )
    assert _found(backup_run) == [(URLS[0], "/".join("d" * MAX_FOLDER_LEVELS))]


def test_texts_and_keys_sqlite_cannot_store(backup_run) -> None:
    _backup(backup_run.copy, _node(1, title="t\ud800", **{"k\ud800": "v"}))
    backup_run.ingest().assert_success(BACKUP)
    assert backup_run.values("SELECT title FROM bookmarks") == ["t\\ud800"]
    assert any(name.endswith("k\\ud800") for name in backup_run.values("SELECT item_name FROM extraction_warnings"))


_JSON = json.dumps(_folder("", _node(1))).encode()


@pytest.mark.parametrize(("content", "note"), [
    (b"", "Data too short"),
    (b"no backup at all", "Invalid mozLz4 magic"),
    (_mozlz4(_JSON)[:-9], "cannot be decompressed"),
    (b"mozLz40\x00" + (MAX_MOZLZ4_JSON_BYTES + 1).to_bytes(4, "little") + b"\x00" * 20, "safety limit"),
    (_mozlz4(_JSON[:-5]), "Failed to parse bookmark backup JSON"),
    (_mozlz4(b"[" * 200_000), "nested too deep"),
    (_mozlz4(_JSON.replace(b"title1", b"caf\xe9")), "utf-8"),
    (_mozlz4(b"[1]"), "the content of the file is a list, not an object"),
    (_mozlz4(b'{"a": 1}'), "the file holds no bookmark folder"),
], ids=["empty", "magic", "cut_off", "size", "json", "nested", "not_utf8", "list", "no_folder"])
def test_a_backup_of_which_nothing_can_be_read_among_good_files(backup_run, content: bytes, note: str) -> None:
    backup_run.copy.write_bytes(content)
    places = _places(backup_run.output_dir / "places.sqlite")
    backup_run.manifest(_entry(backup_run.copy, BACKUP), _entry(places, PLACES))

    backup_run.ingest().assert_file_failed(BACKUP, backup_run.copy, note)

    assert backup_run.inventory[PLACES] == ("ok", None)
    assert _found(backup_run) == _in(MENU)
    assert backup_run.rows("SELECT warning_type, source_file FROM extraction_warnings") == [
        ("json_parse_error", BACKUP)
    ]


def test_a_backup_that_is_large_itself_is_read(backup_run) -> None:
    text = random.Random(0).randbytes(MAX_MOZLZ4_JSON_BYTES // 2).hex()
    backup_run.copy.write_bytes(_mozlz4(json.dumps({**_folder("", _node(1)), "x": text}).encode()))
    backup_run.ingest()
    assert backup_run.inventory[BACKUP] == ("ok", None)
    assert backup_run.values("SELECT COUNT(*) FROM bookmarks") == [1]


# ------------------------------------------------------------ both ways to call, and the logs

@pytest.mark.parametrize(("make", "parse", "damage"), [
    (_places, parse_bookmarks, lambda path: damage_table(path, "moz_places")),
    (_places, parse_bookmarks, lambda path: execute(path, "DELETE FROM moz_bookmarks WHERE id = 2")),
    (_places, parse_bookmarks, lambda path: set_value(path, "moz_bookmarks", "title", b"\x00", 12)),
    (_backup, parse_bookmark_backup, lambda path: _backup(path, "text")),
    (_backup, parse_bookmark_backup, lambda path: _backup(path, _node(1, title=5))),
    (_backup, parse_bookmark_backup, lambda path: _backup(path, _folder("bad", children=5))),
], ids=["pages", "no_folder", "value", "node", "node_value", "children"])
def test_without_unread_parts_the_parsers_are_strict(tmp_path: Path, make, parse, damage) -> None:
    path = make(tmp_path / "copy")
    damage(path)
    with pytest.raises(PartNotRead):
        list(parse(path))


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _places(run.output_dir / f"places\n{FORGED}\x1b[2J")
    set_value(run.copy, "moz_bookmarks", "title", b"\x00", 11)
    run.manifest(_entry(run.copy, f"{PLACES}\n{FORGED}\x1b[31m"))
    assert_one_line_in_every_log(run, "bookmarks: 1 value(s) of kept row(s) not read")


def test_a_bookmark_without_a_folder(run) -> None:
    set_value(_places(run.copy), "moz_bookmarks", "parent", None, 12)
    run.ingest().assert_partial(
        WHAT, PLACES, run.copy,
        "bookmarks: 1 value(s) of kept row(s) not read, the first: ValueError: the bookmark has no folder",
    )
    assert _found(run) == [(URLS[0], MENU), (URLS[1], ""), (URLS[2], MENU)]


# ------------------------------------------------------------ small files made to be large

LONG = "x" * 1_000_000
TOO_MUCH = "ValueError: the long texts of the file are together more than 67108864 characters"


def test_folder_paths_of_a_backup_have_a_limit(backup_run) -> None:
    """A file of a few KB: one title of 1 MB above 100 bookmarks."""
    _backup(backup_run.copy, _folder(LONG, *(_node(n) for n in range(100))))
    assert backup_run.copy.stat().st_size < 20_000
    backup_run.ingest().assert_partial(
        WHAT, BACKUP, backup_run.copy, f"bookmarks: 33 value(s) of kept record(s) not read, the first: {TOO_MUCH}",
    )
    assert backup_run.rows("SELECT COUNT(*), SUM(folder_path = '') FROM bookmarks") == [(100, 33)]


def test_folder_paths_of_places_have_a_limit(run) -> None:
    """The title counts once more, when the folders are read."""
    _places(run.copy)
    execute(run.copy, f"""
        UPDATE moz_bookmarks SET title = '{LONG}' WHERE id = 3;
        WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 196)
            INSERT INTO moz_bookmarks (id, type, fk, parent) SELECT i, 1, 1, 3 FROM n;
    """)
    run.ingest().assert_partial(
        WHAT, PLACES, run.copy, f"bookmarks: 34 value(s) of kept row(s) not read, the first: {TOO_MUCH}",
    )
    assert run.rows("SELECT COUNT(*) FROM bookmarks") == [(100,)]


def test_folders_in_a_circle_with_a_long_title(run) -> None:
    """The path would have the title a hundred times; it is not made."""
    execute(_places(run.copy), f"UPDATE moz_bookmarks SET parent = 3, title = '{LONG}' WHERE id = 3")
    run.ingest()
    assert _found(run) == _in("")
    assert run.statuses == ("partial", "partial")
    # Each bookmark counts for the circle and for the path
    assert "bookmarks: 6 value(s) of kept row(s) not read" in run.inventory[PLACES][1]


def test_a_long_address_is_read_after_the_sort(run) -> None:
    long_url = "https://site2.example/" + "é" * 3_000
    set_value(_places(run.copy), "moz_places", "url", long_url, 2)
    run.ingest().assert_success(PLACES)
    assert _found(run) == [(URLS[0], MENU), (long_url, MENU), (URLS[2], MENU)]


def test_a_long_address_with_a_nul_is_not_sorted(run, monkeypatch) -> None:
    """length() of SQLite ends at the NUL: the address looked short."""
    execute(_places(run.copy), f"UPDATE moz_places SET url = 'u' || char(0) || '{'x' * 3_000}' WHERE id = 2")
    queries = []

    def read_rows(conn, query, *args, **kwargs):
        queries.append(query)
        return unread_parts.read_rows(conn, query, *args, **kwargs)

    monkeypatch.setattr(firefox_parsers, "read_rows", read_rows)
    [address] = [found.url for found in parse_bookmarks(run.copy) if found.url.startswith("u")]
    assert address == "u\0" + "x" * 3_000
    assert sum(query.startswith("SELECT url FROM moz_places") for query in queries) == 1


def test_one_long_address_of_many_bookmarks_has_a_limit(run) -> None:
    execute(_places(run.copy), f"""
        UPDATE moz_places SET url = '{LONG}' WHERE id = 1;
        WITH RECURSIVE n(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM n WHERE i < 198)
            INSERT INTO moz_bookmarks (id, type, fk, parent) SELECT i, 1, 1, 3 FROM n;
    """)
    run.ingest()
    assert run.rows("SELECT COUNT(*) FROM bookmarks") == [(67 + 2,)]
    assert "bookmarks: 33 row(s) not read" in run.inventory[PLACES][1]


def test_one_node_with_many_unknown_keys(backup_run) -> None:
    _backup(backup_run.copy, _node(1, **{f"k{n}": n for n in range(1000)}))
    backup_run.ingest().assert_success(BACKUP)
    assert backup_run.rows("SELECT COUNT(*) FROM extraction_warnings") == [
        (FirefoxBookmarksExtractor.MAX_UNKNOWN_BACKUP_KEYS,)
    ]


def test_unknown_keys_of_a_backup_have_a_limit(backup_run) -> None:
    _backup(backup_run.copy, _node(1, **{LONG: {f"k{n}": n for n in range(1000)}}))
    backup_run.ingest().assert_success(BACKUP)
    names = backup_run.values("SELECT item_name FROM extraction_warnings")
    assert 0 < len(names) <= FirefoxBookmarksExtractor.MAX_UNKNOWN_BACKUP_KEYS
    assert max(map(len, names)) <= EVIDENCE_TEXT_LIMIT


def test_pages_that_share_their_id_do_not_multiply_the_bookmarks(run) -> None:
    execute(_places(run.copy), """
        CREATE TABLE pages AS SELECT * FROM moz_places;
        DROP TABLE moz_places;
        CREATE TABLE moz_places (id INTEGER, url LONGVARCHAR, title LONGVARCHAR);
        INSERT INTO moz_places SELECT * FROM pages;
        INSERT INTO moz_places SELECT 2, 'https://again.example/', NULL FROM pages;
    """)
    run.ingest().assert_success(PLACES)
    assert _found(run) == _in(MENU)


def test_a_backup_without_the_module_that_decompresses_it(backup_run, monkeypatch) -> None:
    _backup(backup_run.copy)
    monkeypatch.setitem(sys.modules, "lz4.block", None)
    backup_run.ingest().assert_file_failed(BACKUP, backup_run.copy, "lz4 module required")
