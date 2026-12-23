"""Safari History: visits that cannot be read are reported (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.safari._parsers import parse_history_visits
from extractors.browser.safari.history import SafariHistoryExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

SOURCE = "Users/{}/Library/Safari/History.db"
ALICE, BOB = SOURCE.format("alice"), SOURCE.format("bob")
MALFORMED = "database disk image is malformed"
WHAT = "Safari History"
URLS = [f"https://site{n}.example/" for n in (1, 2, 3)]


def _history(path: Path, urls=URLS) -> Path:
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE history_items (id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT NOT NULL UNIQUE,
            domain_expansion TEXT NULL, visit_count INTEGER NOT NULL DEFAULT 1);
        CREATE TABLE history_visits (id INTEGER PRIMARY KEY AUTOINCREMENT, history_item INTEGER NOT NULL,
            visit_time REAL NOT NULL, title TEXT NULL, redirect_source INTEGER NULL,
            redirect_destination INTEGER NULL);
    """)
    for number, url in enumerate(urls, start=1):
        conn.execute("INSERT INTO history_items (id, url) VALUES (?, ?)", (number, url))
        conn.execute("INSERT INTO history_visits (id, history_item, visit_time, title) VALUES (?, ?, ?, 'Page')",
                     (number, number, 700_000_000.0 + number))
    conn.commit()
    conn.close()
    return path


def _entry(copy: Path, source: str) -> dict:
    return {"local_path": str(copy), "source_path": source, "artifact_type": "history_db", "browser": "safari"}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(SafariHistoryExtractor())
    run.copy = run.output_dir / "alice_History.db"
    run.manifest(_entry(run.copy, ALICE))
    return run


def _visits(run) -> list:
    return run.values("SELECT url FROM browser_history")


def test_a_file_that_is_read_in_full(run) -> None:
    _history(run.copy)
    run.ingest().assert_success(ALICE)
    assert _visits(run) == URLS


def test_a_file_without_a_visit_is_a_success(run) -> None:
    """Also in the statistics of the run, which said "partial" before."""
    _history(run.copy, urls=[])
    run.ingest().assert_success(ALICE)
    assert _visits(run) == []


@pytest.mark.parametrize("column", ["title", "redirect_source", "redirect_destination"])
def test_a_column_that_not_every_version_has_costs_nothing(run, column: str) -> None:
    _history(run.copy)
    execute(run.copy, f"ALTER TABLE history_visits DROP COLUMN {column}")
    run.ingest().assert_success(ALICE)
    assert _visits(run) == URLS


def test_a_visit_that_cannot_be_used_costs_only_itself(run) -> None:
    _history(run.copy)
    set_text_bytes(run.copy, "history_items", "url", b"https://caf\xe9/", 2)

    run.ingest().assert_partial(
        WHAT, ALICE, run.copy,
        "visits: 1 row(s) not read, the first: ValueError: the text of url is not valid UTF-8",
    )
    assert _visits(run) == [URLS[0], URLS[2]]


def test_a_title_that_cannot_be_used_keeps_the_visit(run) -> None:
    _history(run.copy)
    set_value(run.copy, "history_visits", "title", b"\x00", 2)

    run.ingest().assert_partial(
        WHAT, ALICE, run.copy,
        "visits: 1 value(s) of kept row(s) not read, the first: TypeError: title is bytes, not a text",
    )
    assert _visits(run) == URLS


def test_a_malformed_url_is_stored(run) -> None:
    _history(run.copy, urls=["http://[x"])
    run.ingest().assert_success(ALICE)
    assert _visits(run) == ["http://[x"]


def test_reading_that_stops_keeps_the_visits_before(run) -> None:
    urls = [f"https://site{n:04}.example/" for n in range(1, 601)]
    _history(run.copy, urls=urls)
    execute(run.copy, "UPDATE history_visits SET title = 'visit ' || id || ' of many'")
    data = run.copy.read_bytes()
    with open(run.copy, "r+b") as handle:
        handle.seek(data.rindex(b"visit 600 ") // 4096 * 4096)
        handle.write(b"\xff" * 4096)

    run.ingest()

    stored = len(_visits(run))
    assert 0 < stored < 600
    run.assert_partial(
        WHAT, ALICE, run.copy,
        f"visits not read in full: reading history_visits and history_items stopped after {stored} row(s): {MALFORMED}",
    )


@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "history_visits"),
                 f"visits not read: the query on history_visits and history_items failed: {MALFORMED}",
                 id="page_overwritten"),
    pytest.param(lambda path: execute(path, "DROP TABLE history_visits"),
                 "visits not read: the file has no table history_visits", id="no_table"),
    pytest.param(lambda path: path.write_bytes(b""),
                 "visits not read: the file has no table history_items and no table history_visits",
                 id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100), "file is not a database",
                 id="not_a_database"),
])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_history(run.copy))
    good = _history(run.output_dir / "bob_History.db")
    run.manifest(_entry(run.copy, ALICE), _entry(good, BOB))

    run.ingest().assert_file_failed(ALICE, run.copy, note)

    assert run.inventory[BOB] == ("ok", None)
    assert _visits(run) == URLS


def test_without_unread_parts_the_parser_is_strict(tmp_path: Path) -> None:
    path = _history(tmp_path / "History.db")
    set_value(path, "history_visits", "title", b"\x00", 2)

    with pytest.raises(PartNotRead, match="title is bytes, not a text"):
        list(parse_history_visits(path))


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _history(run.output_dir / f"History\n{FORGED}\x1b[2J")
    set_value(run.copy, "history_visits", "title", b"\x00", 1)
    run.manifest(_entry(run.copy, f"{ALICE}\n{FORGED}\x1b[31m"))

    assert_one_line_in_every_log(run, "visits: 1 value(s) of kept row(s) not read")
