"""Firefox Cookies: cookies that cannot be read are reported (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox._parsers import parse_cookies
from extractors.browser.firefox.cookies import FirefoxCookiesExtractor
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

SOURCE = "home/a/.mozilla/firefox/{}/cookies.sqlite"
DEFAULT = SOURCE.format("p.default")
MALFORMED = "database disk image is malformed"
WHAT = "Firefox Cookies"
SECONDS = 1_900_000_000
MICROSECONDS = 1_700_000_000_000_000

# netwerk/cookie/CookiePersistentStorage.cpp, CreateTable of version 17
COOKIES_SQL = """
    CREATE TABLE moz_cookies (id INTEGER PRIMARY KEY, originAttributes TEXT NOT NULL DEFAULT '', name TEXT,
        value TEXT, host TEXT, path TEXT, expiry INTEGER, lastAccessed INTEGER, creationTime INTEGER,
        isSecure INTEGER, isHttpOnly INTEGER, inBrowserElement INTEGER DEFAULT 0, sameSite INTEGER DEFAULT 0,
        schemeMap INTEGER DEFAULT 0, isPartitionedAttributeSet INTEGER DEFAULT 0, updateTime INTEGER,
        CONSTRAINT moz_uniqueid UNIQUE (name, host, path, originAttributes))
"""


def _cookies(path: Path, *, cookies: int = 3, version: int = 17) -> Path:
    conn = sqlite3.connect(path)
    conn.execute(COOKIES_SQL)
    conn.execute(f"PRAGMA user_version = {version}")
    expiry = SECONDS * 1000 if version >= 16 else SECONDS
    conn.executemany(
        "INSERT INTO moz_cookies (name, value, host, path, expiry, lastAccessed, creationTime, isSecure, isHttpOnly)"
        " VALUES (?, ?, ?, '/', ?, ?, ?, 1, 1)",
        [(f"cookie{n}", f"value{n}", f"site{n}.example", expiry, MICROSECONDS + n, MICROSECONDS + n)
         for n in range(1, cookies + 1)],
    )
    conn.commit()
    conn.close()
    return path


def _entry(copy: Path, source: str = DEFAULT) -> dict:
    return {"browser": "firefox", "profile": "p.default", "extracted_path": copy.name, "logical_path": source}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxCookiesExtractor())
    run.copy = run.output_dir / "firefox_p_default_cookies.sqlite"
    run.manifest(_entry(run.copy))
    return run


def _names(run) -> list:
    return run.values("SELECT name FROM cookies")


ALL = ["cookie1", "cookie2", "cookie3"]


# ------------------------------------------------------------ nothing to report

@pytest.mark.parametrize("cookies", [3, 0])
def test_a_database_that_is_read_in_full(run, cookies: int) -> None:
    _cookies(run.copy, cookies=cookies)
    run.ingest().assert_success(DEFAULT)
    assert _names(run) == ALL[:cookies]


@pytest.mark.parametrize("column", ["lastAccessed", "creationTime", "sameSite", "originAttributes"])
def test_a_column_that_older_versions_do_not_have_costs_nothing(run, column: str) -> None:
    _cookies(run.copy, version=8)
    execute(run.copy, f"""
        CREATE TABLE old AS SELECT * FROM moz_cookies; DROP TABLE moz_cookies;
        ALTER TABLE old DROP COLUMN {column}; ALTER TABLE old RENAME TO moz_cookies;
    """)
    run.ingest().assert_success(DEFAULT)
    assert _names(run) == ALL


@pytest.mark.parametrize("version", [15, 16, 17])
def test_the_end_of_a_cookie_is_in_seconds_or_in_milliseconds(run, version: int) -> None:
    """In milliseconds since version 16 (``MOZ_COOKIES_SCHEMA_VERSION``)."""
    _cookies(run.copy, cookies=1, version=version)
    run.ingest()
    assert run.rows("SELECT expires_utc FROM cookies") == [("2030-03-17T17:46:40+00:00",)]


def test_a_cookie_without_a_same_site_attribute(run) -> None:
    """``SAMESITE_UNSET = 1 << 8`` (nsICookie.idl)."""
    _cookies(run.copy, cookies=1)
    set_value(run.copy, "moz_cookies", "sameSite", 256, 1)
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT samesite, samesite_raw FROM cookies") == [("unset", 256)]
    assert run.rows("SELECT * FROM extraction_warnings") == []


def test_tags_stay_on_cookies_whose_end_was_wrong(run) -> None:
    _cookies(run.copy, cookies=2)
    run.ingest()
    assert_tags_stay(run, "cookie", "cookies", "expires_utc = NULL, samesite = 'unknown_256'")
    assert run.rows("SELECT DISTINCT expires_utc, samesite FROM cookies") == [("2030-03-17T17:46:40+00:00", "None")]


# ------------------------------------------------------------ read in part

@pytest.mark.parametrize("column", ["host", "name"])
def test_a_cookie_without_a_usable_host_or_name_is_left_out(run, column: str) -> None:
    _cookies(run.copy)
    set_text_bytes(run.copy, "moz_cookies", column, b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"cookies: 1 row(s) not read, the first: ValueError: the text of {column} is not valid UTF-8",
    )
    assert _names(run) == ["cookie1", "cookie3"]


@pytest.mark.parametrize(("column", "stored"), [
    ("expiry", "expires_utc"), ("creationTime", "creation_utc"), ("lastAccessed", "last_access_utc"),
    ("isSecure", "is_secure"), ("isHttpOnly", "is_httponly"), ("sameSite", "samesite"),
])
def test_a_number_that_cannot_be_used_is_stored_empty(run, column: str, stored: str) -> None:
    _cookies(run.copy)
    set_value(run.copy, "moz_cookies", column, "abc", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"cookies: 1 value(s) of kept row(s) not read, the first: TypeError: {column.lower()} is str, not a number",
    )
    assert _names(run) == ALL
    assert run.rows(f"SELECT name FROM cookies WHERE {stored} IS NULL") == [("cookie2",)]


@pytest.mark.parametrize("column", ["value", "path", "originAttributes"])
def test_a_text_that_cannot_be_used_keeps_the_cookie(run, column: str) -> None:
    _cookies(run.copy)
    set_text_bytes(run.copy, "moz_cookies", column, b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "cookies: 1 value(s) of kept row(s) not read, the first: "
        f"ValueError: the text of {column.lower()} is not valid UTF-8",
    )
    assert _names(run) == ALL


def test_a_container_number_sqlite_cannot_store(run) -> None:
    """The attribute text is stored in full."""
    _cookies(run.copy, cookies=1)
    text = f"^userContextId={'9' * 30}&privateBrowsingId=1"
    set_value(run.copy, "moz_cookies", "originAttributes", text, 1)
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT origin_attributes, user_context_id, private_browsing_id FROM cookies") == [(text, None, 1)]


def test_reading_that_stops_keeps_the_cookies_before(run) -> None:
    _cookies(run.copy, cookies=400)
    page = run.copy.read_bytes().index(b"value300") // 4096
    with open(run.copy, "r+b") as handle:
        handle.seek(page * 4096)
        handle.write(b"\xff" * 4096)

    run.ingest()

    stored = len(_names(run))
    assert 0 < stored < 400
    run.assert_partial(
        WHAT, DEFAULT, run.copy,
        f"cookies not read in full: reading moz_cookies stopped after {stored} row(s): {MALFORMED}",
    )


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "moz_cookies"),
                 f"cookies not read: the query on moz_cookies failed: {MALFORMED}", id="page_overwritten"),
    pytest.param(lambda path: execute(path, "DROP TABLE moz_cookies"),
                 "cookies not read: the file has no table moz_cookies and no table cookies", id="no_table"),
    pytest.param(lambda path: execute(path, "ALTER TABLE moz_cookies RENAME COLUMN host TO other"),
                 "cookies not read: the table moz_cookies has no column host", id="no_host"),
    pytest.param(lambda path: execute(path, "ALTER TABLE moz_cookies DROP COLUMN value"),
                 "cookies not read: the query on moz_cookies failed: no such column: value", id="no_column"),
    pytest.param(lambda path: path.write_bytes(b""),
                 "cookies not read: the file has no table moz_cookies", id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100),
                 "file is not a database", id="not_a_database"),
])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_cookies(run.copy))
    good = _cookies(run.output_dir / "firefox_other_cookies.sqlite")
    run.manifest(_entry(run.copy), _entry(good, SOURCE.format("p.other")))

    run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    assert run.inventory[SOURCE.format("p.other")] == ("ok", None)
    assert _names(run) == ALL


@pytest.mark.parametrize("damage", [
    lambda path: damage_table(path, "moz_cookies"),
    lambda path: execute(path, "DROP TABLE moz_cookies"),
    lambda path: set_value(path, "moz_cookies", "name", b"\x00", 2),
    lambda path: set_value(path, "moz_cookies", "isSecure", "abc", 2),
], ids=["damaged", "no_table", "row", "value"])
def test_without_unread_parts_the_parser_is_strict(tmp_path: Path, damage) -> None:
    path = _cookies(tmp_path / "cookies.sqlite")
    damage(path)
    with pytest.raises(PartNotRead):
        list(parse_cookies(path))


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _cookies(run.output_dir / f"cookies\n{FORGED}\x1b[2J")
    set_value(run.copy, "moz_cookies", "path", b"\x00", 1)
    run.manifest(_entry(run.copy, f"{DEFAULT}\n{FORGED}\x1b[31m"))
    assert_one_line_in_every_log(run, "cookies: 1 value(s) of kept row(s) not read")
