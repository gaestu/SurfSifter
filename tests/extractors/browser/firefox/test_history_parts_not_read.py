"""Firefox History: visits, typed input and search queries that cannot be
read are reported, each for itself (#233)."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox.history import FirefoxHistoryExtractor
from extractors.browser.firefox.history._parsers import parse_history_visits, parse_search_queries
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

PRTIME = 1_700_000_000_000_000
SOURCE = "Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/{}/places.sqlite"
DEFAULT = SOURCE.format("abc.default")
MALFORMED = "database disk image is malformed"
WHAT = "Firefox History"
URLS = [f"https://site{n}.example/" for n in (1, 2, 3)]

# toolkit/components/places/nsPlacesTables.h, the columns read here
PLACES_SQL = """
    CREATE TABLE moz_places (id INTEGER PRIMARY KEY, url LONGVARCHAR, title LONGVARCHAR,
        rev_host LONGVARCHAR, visit_count INTEGER DEFAULT 0, hidden INTEGER DEFAULT 0 NOT NULL,
        typed INTEGER DEFAULT 0 NOT NULL, frecency INTEGER DEFAULT -1 NOT NULL, last_visit_date INTEGER);
    CREATE TABLE moz_historyvisits (id INTEGER PRIMARY KEY, from_visit INTEGER, place_id INTEGER,
        visit_date INTEGER, visit_type INTEGER, session INTEGER);
"""
INPUT_SQL = """
    CREATE TABLE moz_inputhistory (place_id INTEGER NOT NULL, input LONGVARCHAR NOT NULL,
        use_count INTEGER, PRIMARY KEY (place_id, input));
    INSERT INTO moz_inputhistory VALUES (1, 'sit', 1);
"""
QUERIES_SQL = """
    CREATE TABLE moz_places_metadata_search_queries (id INTEGER PRIMARY KEY, terms TEXT NOT NULL UNIQUE);
    CREATE TABLE moz_places_metadata (id INTEGER PRIMARY KEY, place_id INTEGER NOT NULL,
        referrer_place_id INTEGER, created_at INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL DEFAULT 0,
        total_view_time INTEGER NOT NULL DEFAULT 0, typing_time INTEGER NOT NULL DEFAULT 0,
        key_presses INTEGER NOT NULL DEFAULT 0, search_query_id INTEGER);
    INSERT INTO moz_places_metadata_search_queries VALUES (1, 'cats'), (2, 'dogs');
    INSERT INTO moz_places_metadata (id, place_id, search_query_id) VALUES (1, 1, 1), (2, 2, 2);
"""


def _places(path: Path, *, urls=URLS, extra: str = INPUT_SQL + QUERIES_SQL) -> Path:
    conn = sqlite3.connect(path)
    conn.executescript(PLACES_SQL + extra)
    for number, url in enumerate(urls, start=1):
        conn.execute("INSERT INTO moz_places (id, url, title, visit_count) VALUES (?, ?, 'Page', 1)", (number, url))
        conn.execute("INSERT INTO moz_historyvisits VALUES (?, 0, ?, ?, 1, 0)", (number, number, PRTIME + number))
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxHistoryExtractor())
    run.copy = run.output_dir / "places.sqlite"
    run.manifest({"extracted_path": run.copy.name, "logical_path": DEFAULT, "browser": "firefox"})
    return run


def _visits(run) -> list:
    return run.values("SELECT url FROM browser_history")


def _terms(run) -> list:
    return run.values("SELECT term FROM browser_search_terms")


def _typed(run) -> list:
    notes = [json.loads(value) for value in run.values("SELECT notes FROM browser_history")]
    return [note["typed_input"] for note in notes if "typed_input" in note]


# ------------------------------------------------------------ nothing to report

def test_a_file_that_is_read_in_full(run) -> None:
    _places(run.copy)
    run.ingest().assert_success(DEFAULT)
    assert (_visits(run), _typed(run), _terms(run)) == (URLS, ["sit"], ["cats", "dogs"])


def test_a_file_without_a_visit_is_a_success(run) -> None:
    _places(run.copy, urls=[], extra="")
    run.ingest().assert_success(DEFAULT)
    assert (_visits(run), _terms(run)) == ([], [])


def test_the_tables_that_older_versions_do_not_have_are_not_missed(run) -> None:
    _places(run.copy, extra="")
    run.ingest().assert_success(DEFAULT)
    assert (_visits(run), _terms(run)) == (URLS, [])


# ------------------------------------------------------------ read in part

def test_unread_visits_leave_the_search_queries(run) -> None:
    _places(run.copy)
    damage_table(run.copy, "moz_historyvisits")

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"visits not read: the query on moz_historyvisits and moz_places failed: {MALFORMED}",
    )
    assert (_visits(run), _terms(run)) == ([], ["cats", "dogs"])


@pytest.mark.parametrize(("damage", "reason"), [
    (lambda path: set_value(path, "moz_places", "url", None, 2), "TypeError: url is NULL"),
    (lambda path: set_value(path, "moz_places", "frecency", b"\x00", 2), "TypeError: frecency is a blob"),
    (lambda path: set_value(path, "moz_historyvisits", "visit_date", None, 2), "TypeError: visit_date is NULL"),
    (lambda path: set_value(path, "moz_historyvisits", "visit_type", "link", 2),
     "TypeError: visit_type is str, not an integer"),
    (lambda path: set_text_bytes(path, "moz_places", "url", b"https://caf\xe9/", 2),
     "ValueError: the text of url is not valid UTF-8"),
], ids=["url_null", "blob", "no_date", "visit_type_text", "url_not_utf8"])
def test_a_visit_that_cannot_be_used_costs_only_itself(run, damage, reason: str) -> None:
    _places(run.copy, extra="")
    damage(run.copy)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"visits: 1 row(s) not read, the first: {reason}"
    )
    assert _visits(run) == [URLS[0], URLS[2]]


def test_a_title_that_cannot_be_used_keeps_the_visit_and_the_search_query(run) -> None:
    _places(run.copy)
    set_text_bytes(run.copy, "moz_places", "title", b"caf\xe9", 1)

    reason = "1 value(s) of kept row(s) not read, the first: ValueError: the text of title is not valid UTF-8"
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"visits: {reason}", f"search queries: {reason}",
    )
    assert (_visits(run), _terms(run)) == (URLS, ["cats", "dogs"])


def test_the_typed_input_read_before_an_error_is_kept(run) -> None:
    urls = [f"https://site{n:04}.example/" for n in range(1, 601)]
    _places(run.copy, urls=urls, extra=INPUT_SQL)
    conn = sqlite3.connect(run.copy)
    conn.executemany("INSERT OR IGNORE INTO moz_inputhistory VALUES (?, ?, 1)",
                     [(n, f"typed {n} " + "x" * 80) for n in range(2, 601)])
    conn.commit()
    conn.close()
    data = run.copy.read_bytes()
    with open(run.copy, "r+b") as handle:
        handle.seek(data.rindex(b"typed 600 ") // 4096 * 4096)
        handle.write(b"\xff" * 4096)

    run.ingest()

    [note] = [note for _status, note in run.inventory.values()]
    assert note.startswith("typed input not read in full: reading moz_inputhistory stopped after ")
    assert 0 < len(_typed(run)) < 600
    assert _visits(run) == urls


def test_a_damaged_index_on_the_dates_costs_no_visit(run) -> None:
    """Firefox has an index on visit_date, which gives the order; the tables
    are intact."""
    urls = [f"https://site{n:04}.example/" for n in range(1, 1001)]
    _places(run.copy, urls=urls, extra="")
    execute(run.copy, "CREATE INDEX moz_historyvisits_dateindex ON moz_historyvisits (visit_date)")
    # The index was made last: its leaf pages are the last pages of the file
    size = run.copy.stat().st_size
    with open(run.copy, "r+b") as handle:
        handle.seek(size - 4096)
        handle.write(b"\xff" * 4096)

    run.ingest().assert_success(DEFAULT)

    assert _visits(run) == urls


def test_a_table_name_that_is_not_utf8_costs_nothing(run) -> None:
    _places(run.copy, extra="CREATE TABLE moz_zzzz (id INTEGER);")
    run.copy.write_bytes(run.copy.read_bytes().replace(b"moz_zzzz", b"moz_z\xff\xffz"))

    run.ingest()

    assert run.statuses == ("success", "success")
    assert _visits(run) == URLS


def test_unread_typed_input_leaves_the_visits(run) -> None:
    _places(run.copy)
    damage_table(run.copy, "moz_inputhistory")

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"typed input not read: the query on moz_inputhistory failed: {MALFORMED}",
    )
    assert (_visits(run), _typed(run), _terms(run)) == (URLS, [], ["cats", "dogs"])


def test_unread_search_queries_leave_the_visits(run) -> None:
    _places(run.copy)
    damage_table(run.copy, "moz_places_metadata_search_queries")

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"search queries not read: the query on moz_places_metadata_search_queries failed: {MALFORMED}",
    )
    assert (_visits(run), _terms(run)) == (URLS, [])


@pytest.mark.parametrize(("damage", "reason"), [
    (lambda path: damage_table(path, "moz_places_metadata"),
     "the query on moz_places_metadata_search_queries, moz_places_metadata and moz_places failed: " + MALFORMED),
    (lambda path: execute(path, "DROP TABLE moz_places_metadata"), "the file has no table moz_places_metadata"),
], ids=["damaged", "no_table"])
def test_search_queries_without_their_details_keep_the_terms(run, damage, reason: str) -> None:
    _places(run.copy)
    damage(run.copy)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"page and time of the search queries not read: {reason}"
    )
    assert _visits(run) == URLS
    assert run.rows("SELECT term, url, search_time_utc FROM browser_search_terms ORDER BY term") == [
        ("cats", None, None), ("dogs", None, None),
    ]


def test_a_search_query_that_cannot_be_used_costs_only_itself(run) -> None:
    _places(run.copy)
    set_text_bytes(run.copy, "moz_places_metadata_search_queries", "terms", b"caf\xe9", 1)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "search queries: 1 row(s) not read, the first: ValueError: the text of term is not valid UTF-8",
    )
    assert _terms(run) == ["dogs"]


def test_the_time_of_a_search_query_is_in_milliseconds(run) -> None:
    """Interactions.sys.mjs writes created_at with Date.now() (#256)."""
    _places(run.copy)
    set_value(run.copy, "moz_places_metadata", "created_at", 1_699_963_200_123, 1)

    run.ingest().assert_success(DEFAULT)
    # 0 is the default of the column, no time
    assert run.rows("SELECT term, search_time_utc FROM browser_search_terms ORDER BY term") == [
        ("cats", "2023-11-14T12:00:00.123000+00:00"), ("dogs", None),
    ]


@pytest.mark.parametrize("created_at", [2**63 - 1, -(2**63), -1, float("inf")])
def test_a_time_out_of_range_leaves_the_search_queries(run, created_at) -> None:
    _places(run.copy)
    set_value(run.copy, "moz_places_metadata", "created_at", 1_699_963_200_000, 2)
    set_value(run.copy, "moz_places_metadata", "created_at", created_at, 1)

    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT term, search_time_utc FROM browser_search_terms ORDER BY term") == [
        ("cats", None), ("dogs", "2023-11-14T12:00:00+00:00"),
    ]


def test_a_time_that_is_no_number_costs_only_the_time(run) -> None:
    _places(run.copy)
    set_value(run.copy, "moz_places_metadata", "created_at", "yesterday", 1)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "search queries: 1 value(s) of kept row(s) not read, the first: "
        "TypeError: created_at is str, not a number",
    )
    assert run.rows("SELECT term, url, search_time_utc FROM browser_search_terms ORDER BY term") == [
        ("cats", URLS[0], None), ("dogs", URLS[1], None),
    ]


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: path.write_bytes(b""),
                 "visits not read: the file has no table moz_places and no table moz_historyvisits",
                 id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100), "file is not a database",
                 id="not_a_database"),
    pytest.param(lambda path: execute(path, "DROP TABLE moz_historyvisits"),
                 "visits not read: the file has no table moz_historyvisits", id="no_table"),
    pytest.param(lambda path: damage_table(path, "moz_historyvisits"),
                 f"visits not read: the query on moz_historyvisits and moz_places failed: {MALFORMED}",
                 id="page_overwritten"),
])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_places(run.copy, extra=""))
    good = _places(run.output_dir / "other.sqlite")
    other = SOURCE.format("xyz.other")
    run.manifest(
        {"extracted_path": run.copy.name, "logical_path": DEFAULT, "browser": "firefox"},
        {"extracted_path": good.name, "logical_path": other, "browser": "firefox"},
    )

    run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    assert run.inventory[other] == ("ok", None)
    assert _visits(run) == URLS


def test_a_file_that_cannot_be_opened(run, monkeypatch) -> None:
    from extractors._shared import unread_parts

    def refuse(path, **_options):
        raise sqlite3.OperationalError("unable to open database file")

    _places(run.copy)
    monkeypatch.setattr(unread_parts, "open_copy_readonly", refuse)
    run.ingest().assert_file_failed(
        DEFAULT, run.copy, "visits not read: the database could not be opened: unable to open database file"
    )


# ------------------------------------------------------------ the parsers alone

@pytest.mark.parametrize(("table", "parse"), [
    ("moz_historyvisits", parse_history_visits),
    ("moz_inputhistory", parse_history_visits),
    ("moz_places_metadata_search_queries", parse_search_queries),
    ("moz_places_metadata", parse_search_queries),
])
def test_without_unread_parts_the_parsers_are_strict(tmp_path: Path, table: str, parse) -> None:
    path = _places(tmp_path / "places.sqlite")
    damage_table(path, table)

    with pytest.raises(PartNotRead):
        list(parse(path))


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _places(run.output_dir / f"places\n{FORGED}\x1b[2J")
    set_value(run.copy, "moz_places", "url", None, 1)
    run.manifest({
        "extracted_path": run.copy.name, "logical_path": f"{DEFAULT}\n{FORGED}\x1b[31m", "browser": "firefox",
    })

    assert_one_line_in_every_log(run, "visits: 1 row(s) not read")
