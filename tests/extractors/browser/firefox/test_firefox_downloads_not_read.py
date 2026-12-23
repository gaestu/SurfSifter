"""Firefox Downloads: downloads that cannot be read are reported (#233)."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox.downloads import FirefoxDownloadsExtractor, _parsers
from extractors.browser.firefox.downloads._parsers import parse_downloads
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    assert_tags_stay,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

SOURCE = "home/a/.mozilla/firefox/{}/places.sqlite"
DEFAULT = SOURCE.format("p.default")
MALFORMED = "database disk image is malformed"
WHAT = "Firefox Downloads"
US = 1_700_000_000_000_000
MS = 1_700_000_000_000
TIME = "2023-11-14T22:13:20+00:00"

# Rowids in moz_annos: 1, 3, 5 the paths, 2, 4, 6 the details
PATH_2, DETAILS_2 = 3, 4


def _downloads(path: Path, *, downloads: int = 3, encoding: str = "UTF-8") -> Path:
    """toolkit/components/places/nsPlacesTables.h and
    toolkit/components/downloads/DownloadHistory.sys.mjs. Page 100 is the one
    the downloads were started from."""
    conn = sqlite3.connect(path)
    conn.execute(f"PRAGMA encoding = '{encoding}'")
    conn.executescript("""
        CREATE TABLE moz_places (id INTEGER PRIMARY KEY, url LONGVARCHAR, title LONGVARCHAR, last_visit_date INTEGER);
        CREATE TABLE moz_historyvisits (id INTEGER PRIMARY KEY, from_visit INTEGER, place_id INTEGER,
            visit_date INTEGER, visit_type INTEGER);
        CREATE TABLE moz_anno_attributes (id INTEGER PRIMARY KEY, name VARCHAR(32) UNIQUE NOT NULL);
        CREATE TABLE moz_annos (id INTEGER PRIMARY KEY, place_id INTEGER NOT NULL, anno_attribute_id INTEGER,
            content LONGVARCHAR, flags INTEGER DEFAULT 0, expiration INTEGER DEFAULT 0, type INTEGER DEFAULT 0,
            dateAdded INTEGER DEFAULT 0, lastModified INTEGER DEFAULT 0);
        INSERT INTO moz_places VALUES (100, 'https://from.example/', NULL, 0);
        INSERT INTO moz_historyvisits VALUES (100, 0, 100, 0, 1);
    """)
    if downloads:
        conn.execute("INSERT INTO moz_anno_attributes VALUES (1, 'downloads/destinationFileURI'),"
                     " (2, 'downloads/metaData')")
    for n in range(1, downloads + 1):
        conn.execute("INSERT INTO moz_places VALUES (?, ?, NULL, ?)", (n, f"https://site{n}.example/f.zip", US))
        conn.execute("INSERT INTO moz_historyvisits VALUES (?, 100, ?, ?, 7)", (n, n, US))
        conn.executemany("INSERT INTO moz_annos (place_id, anno_attribute_id, content) VALUES (?, ?, ?)", [
            (n, 1, f"file:///home/a/f%20{n}.zip"),
            (n, 2, json.dumps({"state": 1, "endTime": MS, "fileSize": 10 + n})),
        ])
    conn.commit()
    conn.close()
    return path


def _old_downloads(path: Path) -> Path:
    """toolkit/components/downloads/nsDownloadManager.cpp."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE moz_downloads (id INTEGER PRIMARY KEY, name TEXT, source TEXT, target TEXT, tempPath TEXT,"
        " startTime INTEGER, endTime INTEGER, state INTEGER, referrer TEXT, entityID TEXT, currBytes INTEGER NOT NULL"
        " DEFAULT 0, maxBytes INTEGER NOT NULL DEFAULT -1, mimeType TEXT, preferredApplication TEXT,"
        " preferredAction INTEGER NOT NULL DEFAULT 0, autoResume INTEGER NOT NULL DEFAULT 0, guid TEXT)"
    )
    conn.executemany(
        "INSERT INTO moz_downloads (id, name, source, target, startTime, endTime, state, currBytes, maxBytes)"
        " VALUES (?, 'f.zip', ?, 'file:///C:/f.zip', ?, ?, ?, 5, 5)",
        [(n, f"https://site{n}.example/f.zip", US, US, state) for n, state in ((1, 5), (2, 9), (3, 1))],
    )
    conn.commit()
    conn.close()
    return path


def _entry(copy: Path, source: str = DEFAULT) -> dict:
    return {"browser": "firefox", "profile": "p.default", "extracted_path": copy.name, "logical_path": source}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxDownloadsExtractor())
    run.copy = run.output_dir / "places.sqlite"
    run.manifest(_entry(run.copy))
    return run


def _found(run) -> list:
    return run.values("SELECT url FROM browser_downloads")


ALL = [f"https://site{n}.example/f.zip" for n in (1, 2, 3)]


# ------------------------------------------------------------ nothing to report

@pytest.mark.parametrize("downloads", [3, 0])
def test_a_database_that_is_read_in_full(run, downloads: int) -> None:
    """The names of the annotations come with the first download."""
    _downloads(run.copy, downloads=downloads)
    run.ingest().assert_success(DEFAULT)
    assert _found(run) == ALL[:downloads]
    if downloads:
        assert run.rows("SELECT target_path, start_time_utc, end_time_utc, total_bytes, state, referrer"
                        " FROM browser_downloads ORDER BY url")[0] == (
            "/home/a/f 1.zip", TIME, TIME, 11, "complete", "https://from.example/")


@pytest.mark.parametrize(("annotation", "stored"), [
    (PATH_2, ("", "complete", 12)), (DETAILS_2, ("/home/a/f 2.zip", "unknown", None)),
])
def test_a_download_with_one_of_the_two_annotations(run, annotation: int, stored: tuple) -> None:
    """Firefox writes the details at the end of the download only, and keeps
    them when it could not add the path."""
    execute(_downloads(run.copy), f"DELETE FROM moz_annos WHERE id = {annotation}")
    run.ingest().assert_success(DEFAULT)
    assert _found(run) == ALL
    assert run.rows("SELECT target_path, state, total_bytes FROM browser_downloads WHERE url LIKE '%site2%'") == [stored]


def test_the_table_of_firefox_before_26(run) -> None:
    """The states are those of nsIDownloadManager.idl."""
    _old_downloads(run.copy)
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT url, target_path, state FROM browser_downloads ORDER BY url") == [
        (url, "/C:/f.zip", state) for url, state in zip(ALL, ("queued", "blocked_policy", "complete"))
    ]


def test_tags_stay_on_downloads_whose_state_had_another_name(run) -> None:
    _old_downloads(run.copy)
    run.ingest()
    assert_tags_stay(run, "browser_download", "browser_downloads", "state = 'unknown_5'")


# ------------------------------------------------------------ read in part

@pytest.mark.parametrize("damage", [
    lambda path: set_text_bytes(path, "moz_places", "url", b"caf\xe9", 2),
    lambda path: execute(path, "DELETE FROM moz_places WHERE id = 2"),
], ids=["not_utf8", "no_page"])
def test_a_download_without_a_usable_url_is_left_out(run, damage) -> None:
    damage(_downloads(run.copy))
    run.ingest()
    [warning] = run.run_log_warnings
    assert "downloads: 1 row(s) not read, the first: ValueError: the " in warning
    run.assert_partial(WHAT, DEFAULT, run.copy, warning.split(f"(copy {run.copy}): ")[1])
    assert _found(run) == [ALL[0], ALL[2]]


@pytest.mark.parametrize(("details", "error"), [
    ("{", None),
    ("[" * 100_000, None),
    ("[1]", "downloads/metaData is a list, not an object"),
    ('{"state": "x"}', "TypeError: downloads/metaData.state is a text, not a number"),
    ('{"state": 1, "endTime": 1e999}', "ValueError: downloads/metaData.endTime: inf is no number"),
    ('{"state": 1, "fileSize": 100000000000000000000}',
     "ValueError: downloads/metaData.fileSize: the number has more than 64 bits"),
    ('{"state": 1, "reputationCheckVerdict": []}',
     "TypeError: downloads/metaData.reputationCheckVerdict is a list, not a text"),
], ids=["cut_off", "nested", "list", "state", "time", "size", "verdict"])
def test_details_that_cannot_be_used_keep_the_download(run, details: str, error) -> None:
    set_value(_downloads(run.copy), "moz_annos", "content", details, DETAILS_2)
    run.ingest()
    reason = "downloads: 1 value(s) of kept row(s) not read, the first: "
    [warning] = run.run_log_warnings
    # Python's own error texts differ between versions
    assert reason in warning and (error is None or warning.endswith(reason + error))
    run.assert_partial(WHAT, DEFAULT, run.copy, warning.split(f"(copy {run.copy}): ")[1])
    assert _found(run) == ALL
    assert run.rows("SELECT target_path FROM browser_downloads WHERE url LIKE '%site2%'") == [("/home/a/f 2.zip",)]


def test_details_without_a_text_are_no_json(run) -> None:
    set_value(_downloads(run.copy), "moz_annos", "content", "", DETAILS_2)
    run.ingest()
    assert run.statuses == ("partial", "partial")
    assert "downloads: 1 value(s) of kept row(s) not read" in run.inventory[DEFAULT][1]
    assert _found(run) == ALL


def test_a_name_that_is_no_text_costs_no_download(run) -> None:
    """The check of the names is for the schema warnings only."""
    execute(_downloads(run.copy), "INSERT INTO moz_anno_attributes VALUES (8, X'00FF'), (9, 'downloads/new')")
    run.ingest().assert_success(DEFAULT)
    assert _found(run) == ALL
    assert run.values("SELECT item_name FROM extraction_warnings") == ["moz_anno_attributes.downloads/new"]


@pytest.mark.parametrize("encoding", ["UTF-16le", "UTF-16be"])
def test_a_database_that_is_not_utf_8(run, encoding: str) -> None:
    """The names are read as bytes, which are those of the encoding."""
    _downloads(run.copy, encoding=encoding)
    run.ingest().assert_success(DEFAULT)
    assert _found(run) == ALL


def test_long_names_of_annotations_have_a_limit(run) -> None:
    """A column that SQLite computes makes gigabytes of a small file."""
    execute(_downloads(run.copy), """
        DROP TABLE moz_anno_attributes;
        CREATE TABLE moz_anno_attributes (id INTEGER PRIMARY KEY, name AS (hex(zeroblob(5000000))));
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
            INSERT INTO moz_anno_attributes SELECT i FROM n;
    """)
    run.ingest()
    status, note = run.inventory[DEFAULT]
    assert status == "error" and "the long texts of the file are together more than" in note


def test_annotations_whose_names_are_gone(run) -> None:
    """Without the names nothing says which annotations are downloads."""
    execute(_downloads(run.copy), "DELETE FROM moz_anno_attributes")
    run.ingest().assert_file_failed(
        DEFAULT, run.copy, "ValueError: 6 annotation(s) have no readable name in moz_anno_attributes",
    )


@pytest.mark.parametrize("name", ["X'00FF'", "CAST(X'FFFE' AS TEXT)"])
def test_a_name_that_cannot_be_read(run, name: str) -> None:
    """One name is left: its annotations are read, those of the other counted."""
    execute(_downloads(run.copy), f"UPDATE moz_anno_attributes SET name = {name} WHERE id = 1")
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "downloads: 1 value(s) of kept file(s) not read, the first: "
        "ValueError: 3 annotation(s) have no readable name in moz_anno_attributes",
    )
    assert run.rows("SELECT DISTINCT target_path, state FROM browser_downloads") == [("", "complete")]
    assert _found(run) == ALL


def test_a_count_that_fails_costs_no_download(run) -> None:
    """With one name there, the readable annotations are read."""
    _downloads(run.copy, downloads=90)
    execute(run.copy, "DELETE FROM moz_anno_attributes WHERE id = 2")
    data = run.copy.read_bytes()
    page = data.rindex(b"/f%2090.zip") // 4096
    with open(run.copy, "r+b") as handle:
        handle.seek(page * 4096)
        handle.write(b"\xff" * 4096)
    run.ingest()
    assert 0 < len(_found(run)) < 90
    assert run.statuses == ("partial", "partial")
    assert "annotations without a name not read" in run.inventory[DEFAULT][1]


def test_a_file_without_visits_has_no_referrers(run) -> None:
    execute(_downloads(run.copy), "DROP TABLE moz_historyvisits")
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, "referrers of the downloads not read: the file has no table moz_historyvisits",
    )
    assert _found(run) == ALL


def test_pages_and_visits_that_share_their_ids_do_not_multiply(run) -> None:
    execute(_downloads(run.copy), """
        CREATE TABLE pages AS SELECT * FROM moz_places; CREATE TABLE visits AS SELECT * FROM moz_historyvisits;
        DROP TABLE moz_places; DROP TABLE moz_historyvisits;
        CREATE TABLE moz_places (id INTEGER, url TEXT, title TEXT, last_visit_date INTEGER);
        CREATE TABLE moz_historyvisits (id INTEGER, from_visit INTEGER, place_id INTEGER, visit_date INTEGER,
            visit_type INTEGER);
        INSERT INTO moz_places SELECT * FROM pages ORDER BY id;
        INSERT INTO moz_places SELECT 1, 'https://again.example/', NULL, 0 FROM pages;
        INSERT INTO moz_historyvisits SELECT * FROM visits ORDER BY id;
    """)
    run.ingest().assert_success(DEFAULT)
    assert _found(run) == ALL


def test_one_long_address_of_many_downloads_has_a_limit(run) -> None:
    execute(_downloads(run.copy), f"""
        UPDATE moz_places SET url = '{"x" * 1_000_000}' WHERE id = 1;
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 99)
            INSERT INTO moz_annos (place_id, anno_attribute_id, content) SELECT 1, 1, 'file:///x' FROM n;
    """)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "downloads: 33 row(s) not read, the first: ValueError: the long texts of the file are together more than "
        "67108864 characters",
    )


@pytest.mark.parametrize(("change", "lost"), [
    ("UPDATE moz_places SET url = '{long}' WHERE id = 100", "referrer IS NULL"),
    ("UPDATE moz_annos SET content = '{{\"reputationCheckVerdict\": \"{long}\"}}' WHERE id = 2", "danger_type IS NULL"),
], ids=["referrer", "details"])
def test_one_long_text_of_many_downloads_of_a_page(run, change: str, lost: str) -> None:
    execute(_downloads(run.copy, downloads=1), change.format(long="x" * 999_000) + """;
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 99)
            INSERT INTO moz_annos (place_id, anno_attribute_id, content) SELECT 1, 1, 'file:///x' FROM n;
    """)
    run.ingest()
    [(rows, empty)] = run.rows(f"SELECT COUNT(*), SUM({lost}) FROM browser_downloads")
    assert rows == 100 and 33 <= empty <= 35
    assert f"downloads: {empty} value(s) of kept row(s) not read" in run.inventory[DEFAULT][1]


@pytest.mark.parametrize("make", [_downloads, _old_downloads])
def test_the_parser_opens_the_copy_with_the_run_log(run, make, monkeypatch) -> None:
    """It says there when a transaction was rolled back."""
    make(run.copy)
    seen = []
    open_copy = _parsers.open_copy
    monkeypatch.setattr(
        _parsers, "open_copy", lambda path, callbacks=None: seen.append(callbacks) or open_copy(path, callbacks)
    )
    run.ingest().assert_success(DEFAULT)
    assert len(seen) == 1 and hasattr(seen[0], "on_log")


def test_a_text_and_a_key_sqlite_cannot_store(run) -> None:
    details = '{"state": 1, "reputationCheckVerdict": "V\\ud800", "k\\ud800": 1}'
    set_value(_downloads(run.copy), "moz_annos", "content", details, DETAILS_2)
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT danger_type FROM browser_downloads WHERE danger_type IS NOT NULL") == [("V\\ud800",)]
    assert run.values("SELECT item_name FROM extraction_warnings") == ["metaData.k\\ud800", "reputationCheckVerdict"]


def test_the_referrers_are_read_independently(run) -> None:
    damage_table(_downloads(run.copy), "moz_historyvisits")
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"referrers of the downloads not read: the query on moz_historyvisits and moz_places failed: {MALFORMED}",
    )
    assert _found(run) == ALL
    assert run.rows("SELECT DISTINCT referrer, state FROM browser_downloads") == [(None, "complete")]


@pytest.mark.parametrize(("column", "value", "error"), [
    ("startTime", "abc", "TypeError: starttime is str, not a number"),
    ("target", b"\x00", "TypeError: target is bytes, not a text"),
    ("state", "abc", "TypeError: state is str, not a number"),
])
def test_a_value_of_the_old_table_that_cannot_be_used(run, column: str, value, error: str) -> None:
    set_value(_old_downloads(run.copy), "moz_downloads", column, value, 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"downloads: 1 value(s) of kept row(s) not read, the first: {error}",
    )
    assert _found(run) == ALL


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("make", "damage", "note"), [
    (_downloads, lambda path: damage_table(path, "moz_annos"), "downloads not read: "),
    (_downloads, lambda path: damage_table(path, "moz_places"), "downloads not read: "),
    (_downloads, lambda path: execute(path, "DROP TABLE moz_anno_attributes"),
     "downloads not read: the file has no table moz_anno_attributes"),
    (_downloads, lambda path: execute(path, "DROP TABLE moz_annos"),
     "downloads not read: the file has no table moz_annos"),
    (_old_downloads, lambda path: damage_table(path, "moz_downloads"),
     f"downloads not read: the query on moz_downloads failed: {MALFORMED}"),
    (_downloads, lambda path: path.write_bytes(b"no database " * 100), "file is not a database"),
], ids=["annotations", "pages", "names", "no_table", "old_table", "not_a_database"])
def test_one_file_of_which_nothing_can_be_read_among_two(run, make, damage, note: str) -> None:
    damage(make(run.copy))
    good = _downloads(run.output_dir / "other.sqlite")
    run.manifest(_entry(run.copy), _entry(good, SOURCE.format("p.other")))

    run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    assert run.inventory[SOURCE.format("p.other")] == ("ok", None)
    assert _found(run) == ALL


@pytest.mark.parametrize("damage", [
    lambda path: damage_table(path, "moz_annos"),
    lambda path: damage_table(path, "moz_historyvisits"),
    lambda path: set_value(path, "moz_annos", "content", "{", DETAILS_2),
    lambda path: execute(path, "DELETE FROM moz_places WHERE id = 2"),
], ids=["annotations", "referrers", "details", "no_page"])
def test_without_unread_parts_the_parser_is_strict(tmp_path: Path, damage) -> None:
    path = _downloads(tmp_path / "places.sqlite")
    damage(path)
    with pytest.raises(PartNotRead):
        list(parse_downloads(path))


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _downloads(run.output_dir / f"places\n{FORGED}\x1b[2J")
    set_value(run.copy, "moz_annos", "content", "[1]", DETAILS_2)
    run.manifest(_entry(run.copy, f"{DEFAULT}\n{FORGED}\x1b[31m"))
    assert_one_line_in_every_log(run, "downloads: 1 value(s) of kept row(s) not read")
