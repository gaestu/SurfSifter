"""Chromium Downloads: downloads that cannot be read are reported (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium._parsers import parse_downloads
from extractors.browser.chromium.downloads import ChromiumDownloadsExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_value,
)

WEBKIT = 13_300_000_000_000_000
SOURCE = "Users/A/AppData/Local/Google/Chrome/User Data/{}/History"
DEFAULT = SOURCE.format("Default")
MALFORMED = "database disk image is malformed"

# components/history/core/browser/download_database.cc, the columns read here
DOWNLOADS_SQL = """
    CREATE TABLE downloads (id INTEGER PRIMARY KEY, guid VARCHAR NOT NULL DEFAULT '',
        current_path LONGVARCHAR NOT NULL DEFAULT '', target_path LONGVARCHAR NOT NULL,
        start_time INTEGER NOT NULL, received_bytes INTEGER NOT NULL, total_bytes INTEGER NOT NULL,
        state INTEGER NOT NULL, danger_type INTEGER NOT NULL, interrupt_reason INTEGER NOT NULL DEFAULT 0,
        end_time INTEGER NOT NULL, opened INTEGER NOT NULL, last_access_time INTEGER NOT NULL DEFAULT 0,
        referrer VARCHAR NOT NULL DEFAULT '', tab_url VARCHAR NOT NULL DEFAULT '',
        tab_referrer_url VARCHAR NOT NULL DEFAULT '', mime_type VARCHAR(255) NOT NULL DEFAULT '',
        original_mime_type VARCHAR(255) NOT NULL DEFAULT '')
"""
CHAINS_SQL = """
    CREATE TABLE downloads_url_chains (id INTEGER NOT NULL, chain_index INTEGER NOT NULL,
        url LONGVARCHAR NOT NULL, PRIMARY KEY (id, chain_index))
"""


def _history(path: Path, *, downloads: int = 3, chains: bool = True) -> Path:
    """A History with ``downloads`` downloads, each with a chain of two URLs."""
    conn = sqlite3.connect(path)
    conn.execute(DOWNLOADS_SQL)
    if chains:
        conn.execute(CHAINS_SQL)
    for number in range(1, downloads + 1):
        conn.execute(
            "INSERT INTO downloads (id, target_path, start_time, received_bytes, total_bytes, state,"
            " danger_type, end_time, opened) VALUES (?, ?, ?, 10, 10, 1, 0, ?, 0)",
            (number, f"C:/dl/file{number}.zip", WEBKIT + number, WEBKIT + number),
        )
        if chains:
            conn.executemany("INSERT INTO downloads_url_chains VALUES (?, ?, ?)", [
                (number, 0, f"https://short.example/{number}"),
                (number, 1, f"https://files.example/{number}"),
            ])
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumDownloadsExtractor())
    run.copy = run.output_dir / "chrome_Default_History"
    run.manifest({"local_filename": run.copy.name, "source_path": DEFAULT})
    return run


def _downloads(run) -> dict:
    return dict(run.rows("SELECT filename, url FROM browser_downloads"))


ALL_DOWNLOADS = {f"file{n}.zip": f"https://files.example/{n}" for n in (1, 2, 3)}


# ------------------------------------------------------------ nothing to report

def test_a_history_that_is_read_in_full(run) -> None:
    _history(run.copy)
    run.ingest().assert_success(DEFAULT)
    assert _downloads(run) == ALL_DOWNLOADS


def test_a_history_without_a_download_is_a_success(run) -> None:
    _history(run.copy, downloads=0)
    run.ingest().assert_success(DEFAULT)
    assert _downloads(run) == {}


@pytest.mark.parametrize("column", [
    "last_access_time", "referrer", "tab_url", "tab_referrer_url", "mime_type", "original_mime_type",
])
def test_a_column_that_older_versions_do_not_have_costs_nothing(run, column: str) -> None:
    _history(run.copy)
    execute(run.copy, f"ALTER TABLE downloads DROP COLUMN {column}")
    run.ingest().assert_success(DEFAULT)
    assert _downloads(run) == ALL_DOWNLOADS


def test_columns_declared_in_another_case_are_read(run) -> None:
    _history(run.copy)
    execute(run.copy, "ALTER TABLE downloads RENAME COLUMN target_path TO Target_Path")
    execute(run.copy, "ALTER TABLE downloads_url_chains RENAME COLUMN url TO URL")
    run.ingest().assert_success(DEFAULT)
    assert _downloads(run) == ALL_DOWNLOADS


def test_the_optional_columns_of_a_utf16_database_are_read(run) -> None:
    execute(run.copy, "PRAGMA encoding = 'UTF-16le'; CREATE TABLE first (id INTEGER)")
    _history(run.copy)
    execute(run.copy, "UPDATE downloads SET referrer = 'https://ref.example/'")
    run.ingest().assert_success(DEFAULT)
    assert run.values("SELECT referrer FROM browser_downloads") == ["https://ref.example/"] * 3


# ------------------------------------------------------------ read in part

def test_a_row_that_cannot_be_used_costs_only_itself(run) -> None:
    _history(run.copy)
    set_value(run.copy, "downloads", "start_time", "yesterday", 1)

    run.ingest()

    [reason] = run.run_log_warnings
    reason = reason.split("): ", 1)[1]
    assert reason.startswith("downloads: 1 row(s) not read, the first: TypeError: ")
    run.assert_partial("Chromium Downloads", DEFAULT, run.copy, reason)
    assert sorted(_downloads(run)) == ["file2.zip", "file3.zip"]


@pytest.mark.parametrize("column", ["target_path", "referrer", "tab_url", "mime_type"])
@pytest.mark.parametrize(("value", "reason"), [
    ("X'0001'", "TypeError: {} is bytes, not a text"),
    ("CAST(X'636166E9' AS TEXT)", "ValueError: the text of {} is not valid UTF-8"),
])
def test_a_text_that_cannot_be_used_keeps_the_download(run, column: str, value: str, reason: str) -> None:
    _history(run.copy)
    execute(run.copy, f"UPDATE downloads SET {column} = {value} WHERE id = 2")

    run.ingest().assert_partial(
        "Chromium Downloads", DEFAULT, run.copy,
        f"downloads: 1 value(s) of kept row(s) not read, the first: {reason.format(column)}",
    )
    assert run.values("SELECT url FROM browser_downloads") == sorted(ALL_DOWNLOADS.values())


def test_a_malformed_url_is_stored(run) -> None:
    _history(run.copy)
    execute(run.copy, "UPDATE downloads_url_chains SET url = 'http://[x' WHERE id = 2 AND chain_index = 1")
    run.ingest().assert_success(DEFAULT)
    assert _downloads(run)["file2.zip"] == "http://[x"


def test_url_chains_that_cannot_be_read_leave_the_url_empty_and_say_so(run) -> None:
    _history(run.copy)
    damage_table(run.copy, "downloads_url_chains")

    run.ingest().assert_partial(
        "Chromium Downloads", DEFAULT, run.copy,
        f"URL chains: 3 chain(s) not read, the first: the query on downloads_url_chains failed: {MALFORMED}",
    )
    assert _downloads(run) == dict.fromkeys(ALL_DOWNLOADS, "")
    assert run.values("SELECT notes FROM browser_downloads") == ["URL chain not read in full"] * 3


def test_no_table_of_url_chains_is_said_once(run) -> None:
    _history(run.copy, chains=False)

    run.ingest().assert_partial(
        "Chromium Downloads", DEFAULT, run.copy,
        "URL chains not read: the file has no table downloads_url_chains",
    )
    assert _downloads(run) == dict.fromkeys(ALL_DOWNLOADS, "")


def test_no_table_of_url_chains_costs_a_file_without_a_download_nothing(run) -> None:
    _history(run.copy, downloads=0, chains=False)
    run.ingest().assert_success(DEFAULT)


def test_an_unread_last_url_is_not_replaced_by_the_one_before(run) -> None:
    """The first URL of the chain is a redirect, not the address of the file:
    it is kept as a URL and not stored as the one of the download."""
    _history(run.copy)
    execute(run.copy, "UPDATE downloads_url_chains SET url = X'00FF' WHERE id = 2 AND chain_index = 1")

    run.ingest().assert_partial(
        "Chromium Downloads", DEFAULT, run.copy,
        "URL chains: 1 URL(s) not read, the first: TypeError: url is bytes, not a text",
    )
    assert _downloads(run) == {**ALL_DOWNLOADS, "file2.zip": ""}
    assert "https://short.example/2" in run.values("SELECT url FROM urls")


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "downloads"),
                 f"downloads not read: the query on downloads failed: {MALFORMED}", id="page_overwritten"),
    pytest.param(lambda path: execute(path, "DROP TABLE downloads"),
                 "downloads not read: the file has no table downloads", id="no_table"),
    pytest.param(lambda path: execute(path, "ALTER TABLE downloads DROP COLUMN danger_type"),
                 "downloads not read: the query on downloads failed: no such column: danger_type",
                 id="no_column"),
    pytest.param(lambda path: path.write_bytes(b""),
                 "downloads not read: the file has no table downloads", id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100),
                 "file is not a database", id="not_a_database"),
])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_history(run.copy))
    good = _history(run.output_dir / "chrome_Profile_1_History")
    run.manifest(
        {"local_filename": run.copy.name, "source_path": DEFAULT},
        {"local_filename": good.name, "source_path": SOURCE.format("Profile 1")},
    )

    run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    assert run.inventory[SOURCE.format("Profile 1")] == ("ok", None)
    assert _downloads(run) == ALL_DOWNLOADS


def test_every_row_unusable_is_an_error(run) -> None:
    _history(run.copy)
    execute(run.copy, "UPDATE downloads SET start_time = 'yesterday'")
    run.ingest().assert_file_failed(DEFAULT, run.copy, "downloads: 3 row(s) not read, the first: TypeError")


def test_reading_that_stops_keeps_the_downloads_before(run) -> None:
    """The order by time has no index: SQLite reads the whole table first and
    fails; the rows are then read in the order of the file."""
    _history(run.copy, downloads=400)
    data = run.copy.read_bytes()
    page = data.index(b"C:/dl/file300.zip") // 4096
    with open(run.copy, "r+b") as handle:
        handle.seek(page * 4096)
        handle.write(b"\xff" * 4096)

    run.ingest()

    stored = len(_downloads(run))
    assert 0 < stored < 400
    run.assert_partial(
        "Chromium Downloads", DEFAULT, run.copy,
        f"downloads not read in full: reading downloads stopped after {stored} row(s): {MALFORMED}",
    )


# ------------------------------------------------------------ the parser alone

@pytest.mark.parametrize("damage", [
    lambda path: damage_table(path, "downloads"),
    lambda path: damage_table(path, "downloads_url_chains"),
    lambda path: set_value(path, "downloads", "target_path", b"\x00", 2),
    lambda path: set_value(path, "downloads", "start_time", "yesterday", 2),
    lambda path: execute(path, "DROP TABLE downloads_url_chains"),
], ids=["downloads", "chains", "value", "row", "no_chains"])
def test_without_unread_parts_the_parser_is_strict(tmp_path: Path, damage) -> None:
    path = _history(tmp_path / "History")
    damage(path)
    conn = sqlite3.connect(path)
    try:
        with pytest.raises(PartNotRead):
            list(parse_downloads(conn))
    finally:
        conn.close()


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _history(run.output_dir / f"History\n{FORGED}\x1b[2J")
    set_value(run.copy, "downloads", "target_path", b"\x00", 1)
    run.manifest({"local_filename": run.copy.name, "source_path": f"{DEFAULT}\n{FORGED}\x1b[31m"})

    assert_one_line_in_every_log(run, "downloads: 1 value(s) of kept row(s) not read")
