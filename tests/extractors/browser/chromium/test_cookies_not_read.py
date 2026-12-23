"""Chromium Cookies: cookies that cannot be read are reported (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.cookies import ChromiumCookiesExtractor
from extractors.browser.chromium.cookies._parsers import parse_cookies
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

WEBKIT = 13_300_000_000_000_000
SOURCE = "Users/A/AppData/Local/Google/Chrome/User Data/{}/Network/Cookies"
DEFAULT = SOURCE.format("Default")
MALFORMED = "database disk image is malformed"
WHAT = "Chromium Cookies"

# net/extras/sqlite/sqlite_persistent_cookie_store.cc, the columns read here
COOKIES_SQL = """
    CREATE TABLE cookies (creation_utc INTEGER NOT NULL, host_key TEXT NOT NULL, name TEXT NOT NULL,
        value TEXT NOT NULL, encrypted_value BLOB NOT NULL DEFAULT X'', path TEXT NOT NULL,
        expires_utc INTEGER NOT NULL, is_secure INTEGER NOT NULL, is_httponly INTEGER NOT NULL,
        last_access_utc INTEGER NOT NULL, has_expires INTEGER NOT NULL DEFAULT 1,
        is_persistent INTEGER NOT NULL DEFAULT 1, priority INTEGER NOT NULL DEFAULT 1,
        samesite INTEGER NOT NULL DEFAULT 0)
"""


def _cookies(path: Path, *, cookies: int = 3) -> Path:
    conn = sqlite3.connect(path)
    conn.execute(COOKIES_SQL)
    conn.executemany(
        "INSERT INTO cookies (creation_utc, host_key, name, value, path, expires_utc, is_secure, is_httponly,"
        " last_access_utc) VALUES (?, ?, ?, ?, '/', ?, 1, 1, ?)",
        [(WEBKIT + n, f"site{n}.example", f"cookie{n}", f"value{n}", WEBKIT + n, WEBKIT + n)
         for n in range(1, cookies + 1)],
    )
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumCookiesExtractor())
    run.copy = run.output_dir / "chrome_Default_Cookies"
    run.manifest({"local_filename": run.copy.name, "source_path": DEFAULT})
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


def test_the_inventory_row_holds_the_file(run) -> None:
    _cookies(run.copy)
    run.ingest()
    assert run.rows(
        "SELECT artifact_type, browser, profile, partition_index, records_parsed, file_md5 FROM browser_cache_inventory"
    ) == [("cookies", "chrome", "Default", 1, 3, "0" * 32)]
    # A second ingestion replaces the row
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT COUNT(*) FROM browser_cache_inventory") == [(1,)]


@pytest.mark.parametrize("column", ["has_expires", "is_persistent", "priority", "samesite", "encrypted_value"])
def test_a_column_that_older_versions_do_not_have_costs_nothing(run, column: str) -> None:
    _cookies(run.copy)
    execute(run.copy, f"ALTER TABLE cookies DROP COLUMN {column}")

    run.ingest().assert_success(DEFAULT)

    rows = run.rows("SELECT name, samesite, samesite_raw, encrypted, expires_utc IS NULL FROM cookies ORDER BY name")
    samesite = ("unspecified", -1) if column == "samesite" else ("no_restriction", 0)
    assert rows == [(name, *samesite, 0, 0) for name in ALL]


# ------------------------------------------------------------ read in part

@pytest.mark.parametrize("column", ["host_key", "name"])
def test_a_cookie_without_a_usable_host_or_name_is_left_out(run, column: str) -> None:
    _cookies(run.copy)
    set_text_bytes(run.copy, "cookies", column, b"caf\xe9", 2)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"cookies: 1 row(s) not read, the first: ValueError: the text of {column} is not valid UTF-8",
    )
    assert _names(run) == ["cookie1", "cookie3"]


@pytest.mark.parametrize(("column", "stored"), [
    ("creation_utc", "creation_utc"), ("expires_utc", "expires_utc"), ("last_access_utc", "last_access_utc"),
    ("is_secure", "is_secure"), ("is_httponly", "is_httponly"), ("samesite", "samesite"),
])
def test_a_number_that_cannot_be_used_is_stored_empty(run, column: str, stored: str) -> None:
    _cookies(run.copy)
    set_value(run.copy, "cookies", column, "abc", 2)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"cookies: 1 value(s) of kept row(s) not read, the first: TypeError: {column} is str, not a number",
    )
    assert _names(run) == ALL
    assert run.rows(f"SELECT name FROM cookies WHERE {stored} IS NULL") == [("cookie2",)]


@pytest.mark.parametrize("column", ["value", "path"])
def test_a_text_that_cannot_be_used_keeps_the_cookie(run, column: str) -> None:
    _cookies(run.copy)
    set_text_bytes(run.copy, "cookies", column, b"caf\xe9", 2)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"cookies: 1 value(s) of kept row(s) not read, the first: ValueError: the text of {column} is not valid UTF-8",
    )
    assert _names(run) == ALL


def test_reading_that_stops_keeps_the_cookies_before(run) -> None:
    _cookies(run.copy, cookies=400)
    page = run.copy.read_bytes().index(b"site300.example") // 4096
    with open(run.copy, "r+b") as handle:
        handle.seek(page * 4096)
        handle.write(b"\xff" * 4096)

    run.ingest()

    stored = len(_names(run))
    assert 0 < stored < 400
    run.assert_partial(
        WHAT, DEFAULT, run.copy,
        f"cookies not read in full: reading cookies stopped after {stored} row(s): {MALFORMED}",
    )


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "cookies"),
                 f"cookies not read: the query on cookies failed: {MALFORMED}", id="page_overwritten"),
    pytest.param(lambda path: execute(path, "DROP TABLE cookies"),
                 "cookies not read: the file has no table cookies", id="no_table"),
    pytest.param(lambda path: execute(path, "ALTER TABLE cookies DROP COLUMN is_secure"),
                 "cookies not read: the table cookies has no column is_secure", id="no_flag"),
    pytest.param(lambda path: execute(path, "ALTER TABLE cookies DROP COLUMN path"),
                 "cookies not read: the query on cookies failed: no such column: path", id="no_column"),
    pytest.param(lambda path: path.write_bytes(b""),
                 "cookies not read: the file has no table cookies", id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100),
                 "file is not a database", id="not_a_database"),
])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_cookies(run.copy))
    good = _cookies(run.output_dir / "chrome_Profile_1_Cookies")
    run.manifest(
        {"local_filename": run.copy.name, "source_path": DEFAULT},
        {"local_filename": good.name, "source_path": SOURCE.format("Profile 1")},
    )

    run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    assert run.inventory[SOURCE.format("Profile 1")] == ("ok", None)
    assert _names(run) == ALL


@pytest.mark.parametrize("damage", [
    lambda path: damage_table(path, "cookies"),
    lambda path: execute(path, "DROP TABLE cookies"),
    lambda path: set_value(path, "cookies", "name", b"\x00", 2),
    lambda path: set_value(path, "cookies", "is_secure", "abc", 2),
], ids=["damaged", "no_table", "row", "value"])
def test_without_unread_parts_the_parser_is_strict(tmp_path: Path, damage) -> None:
    path = _cookies(tmp_path / "Cookies")
    damage(path)
    conn = sqlite3.connect(path)
    try:
        with pytest.raises(PartNotRead):
            list(parse_cookies(conn))
    finally:
        conn.close()


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _cookies(run.output_dir / f"Cookies\n{FORGED}\x1b[2J")
    set_value(run.copy, "cookies", "path", b"\x00", 1)
    run.manifest({"local_filename": run.copy.name, "source_path": f"{DEFAULT}\n{FORGED}\x1b[31m"})

    assert_one_line_in_every_log(run, "cookies: 1 value(s) of kept row(s) not read")
