"""Chromium History: a History file that cannot be read does not look like an
empty one (issue #208).

The History databases are built here with the statements of the Chromium
source (components/history/core/browser: url_database.cc, visit_database.cc,
visit_annotations_database.cc), as in test_history_context_annotations.py,
and damaged in the ways a file of an evidence can be: a table without a
column the query needs, a page of a table overwritten, a file cut off, a
file that is no database, a file of 0 bytes, a file without the tables, a
value that cannot be read.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Iterable

import pytest

from extractors.browser.chromium.history import ChromiumHistoryExtractor
from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.history._parser import (
    parse_history_urls,
    parse_history_visits,
    parse_keyword_search_terms,
)
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

WEBKIT = 13_300_000_000_000_000  # WebKit microseconds

URLS_SQL = (
    "CREATE TABLE urls(id INTEGER PRIMARY KEY AUTOINCREMENT,url LONGVARCHAR,title LONGVARCHAR,"
    "visit_count INTEGER DEFAULT 0 NOT NULL,typed_count INTEGER DEFAULT 0 NOT NULL,"
    "last_visit_time INTEGER NOT NULL,hidden INTEGER DEFAULT 0 NOT NULL)"
)
VISITS_SQL = (
    "CREATE TABLE visits(id INTEGER PRIMARY KEY AUTOINCREMENT,url INTEGER NOT NULL,"
    "visit_time INTEGER NOT NULL,from_visit INTEGER,external_referrer_url TEXT,"
    "transition INTEGER DEFAULT 0 NOT NULL,segment_id INTEGER,"
    "visit_duration INTEGER DEFAULT 0 NOT NULL,"
    "incremented_omnibox_typed_score BOOLEAN DEFAULT FALSE NOT NULL,opener_visit INTEGER)"
)
# visits as an older or a foreign writer might leave it: no visit_duration
VISITS_WITHOUT_DURATION_SQL = (
    "CREATE TABLE visits(id INTEGER PRIMARY KEY AUTOINCREMENT,url INTEGER NOT NULL,"
    "visit_time INTEGER NOT NULL,from_visit INTEGER,transition INTEGER DEFAULT 0 NOT NULL,"
    "segment_id INTEGER)"
)
KEYWORD_SEARCH_TERMS_SQL = (
    "CREATE TABLE keyword_search_terms (keyword_id INTEGER NOT NULL,url_id INTEGER NOT NULL,"
    "term LONGVARCHAR NOT NULL,normalized_term LONGVARCHAR NOT NULL)"
)
CONTEXT_ANNOTATIONS_SQL = (
    "CREATE TABLE context_annotations(visit_id INTEGER PRIMARY KEY,"
    "context_annotation_flags INTEGER NOT NULL,duration_since_last_visit INTEGER,"
    "page_end_reason INTEGER,total_foreground_duration INTEGER)"
)

URLS = ["https://a.example/", "https://b.example/", "https://c.example/"]
TERM = "cats"

WHAT = "Chromium History"
LOGICAL = "Users/A/AppData/Local/Google/Chrome/User Data/{profile}/History"


def _history(
    path: Path,
    *,
    tables: Iterable[str] = ("urls", "visits", "keyword_search_terms"),
    visits_sql: str = VISITS_SQL,
    urls: Iterable[str] = URLS,
    with_terms: bool = True,
    annotations: bool = False,
) -> Path:
    """A History database with the tables named; one visit per URL and one
    search term on the first URL."""
    tables = set(tables)
    conn = sqlite3.connect(path)
    if "urls" in tables:
        conn.execute(URLS_SQL)
        for url_id, url in enumerate(urls, start=1):
            conn.execute(
                "INSERT INTO urls (id, url, title, visit_count, last_visit_time) VALUES (?, ?, ?, 1, ?)",
                (url_id, url, f"Page {url_id}", WEBKIT + url_id),
            )
    if "visits" in tables:
        conn.execute(visits_sql)
        for url_id, _url in enumerate(urls, start=1):
            conn.execute(
                "INSERT INTO visits (id, url, visit_time, transition) VALUES (?, ?, ?, 805306368)",
                (url_id, url_id, WEBKIT + url_id),
            )
    if "keyword_search_terms" in tables:
        conn.execute(KEYWORD_SEARCH_TERMS_SQL)
        if with_terms:
            conn.execute("INSERT INTO keyword_search_terms VALUES (2, 1, ?, ?)", (TERM, TERM))
    if annotations:
        conn.execute(CONTEXT_ANNOTATIONS_SQL)
        conn.execute(
            "INSERT INTO context_annotations VALUES (1, 0, -1000000, 4, 65432000)"
        )
    conn.commit()
    conn.close()
    return path


def _empty_history(path: Path) -> Path:
    """A History database with its tables and no row."""
    return _history(path, urls=[], with_terms=False)


def _cut_off(path: Path) -> None:
    """Cut the last pages off the file: the header names more pages than the
    file has, and SQLite reads not even the schema."""
    size = path.stat().st_size
    with open(path, "r+b") as handle:
        handle.truncate(size // 2)


def _read(path: Path, parse):
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return list(parse(conn))
    finally:
        conn.close()


# --------------------------------------------------------------- the parser
#
# Every way in which the parser ended with "no rows" without having read the
# table now raises PartNotRead with what the check found.

def _visits_missing_column(path: Path) -> None:
    _history(path, visits_sql=VISITS_WITHOUT_DURATION_SQL)


def _visits_page_overwritten(path: Path) -> None:
    _history(path)
    damage_table(path, "visits")


def _visits_and_annotations_damaged(path: Path) -> None:
    _history(path, annotations=True)
    damage_table(path, "context_annotations")
    damage_table(path, "visits")


def _no_visits_table(path: Path) -> None:
    _history(path, tables=("urls", "keyword_search_terms"))


def _no_urls_table(path: Path) -> None:
    _history(path, tables=("visits", "keyword_search_terms"))


def _no_tables(path: Path) -> None:
    """A database with another table only (a file of another program named History)."""
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE meta(key LONGVARCHAR NOT NULL UNIQUE PRIMARY KEY, value LONGVARCHAR)")
    conn.commit()
    conn.close()


def _zero_bytes(path: Path) -> None:
    path.write_bytes(b"")


def _cut_off_file(path: Path) -> None:
    _history(path)
    _cut_off(path)


def _not_a_database(path: Path) -> None:
    path.write_bytes(b"This is no SQLite database, only a file named History." * 100)


def _visit_duration_text(path: Path) -> None:
    _history(path)
    set_value(path, "visits", "visit_duration", "five seconds", 2)


def _url_not_utf8(path: Path) -> None:
    _history(path)
    set_text_bytes(path, "urls", "url", b"https://x.example/\xff", 3)


def _transition(value):
    """visits.transition of the second visit set to a value that is no integer."""
    def build(path: Path) -> None:
        _history(path)
        set_value(path, "visits", "transition", value, 2)
    return build


def _title_blob(path: Path) -> None:
    _history(path)
    set_value(path, "urls", "title", b"\x00\x01title", 2)


def _url_null(path: Path) -> None:
    """Chromium's urls.url may hold NULL; browser_history.url and urls.url of
    the evidence database refuse it."""
    _history(path)
    set_value(path, "urls", "url", None, 2)


# A value the extractor computes with after the parser (the transition with
# "&", the title in json.dumps, the url in the insert) that it cannot use
ROW_NOT_USABLE = [
    pytest.param(_url_null, "url is NULL", id="url_null"),
    pytest.param(_transition("typed"), "transition is str, not an integer", id="transition_text"),
    pytest.param(_transition(1.5), "transition is float, not an integer", id="transition_real"),
    pytest.param(_transition(b"\x01"), "transition is bytes, not an integer", id="transition_blob"),
    pytest.param(_title_blob, "title is a blob, not a text", id="title_blob"),
]


@pytest.mark.parametrize(("build", "reason"), ROW_NOT_USABLE)
def test_a_row_with_a_value_that_cannot_be_used_ends_the_visits(tmp_path: Path, build, reason: str) -> None:
    history = tmp_path / "History"
    build(history)

    with pytest.raises(PartNotRead) as raised:
        _read(history, parse_history_visits)

    assert str(raised.value) == f"a row of visits and urls could not be read: TypeError: {reason}"


VISITS_NOT_READ = [
    pytest.param(_visits_missing_column, "the query on visits and urls failed: no such column: v.visit_duration",
                 id="visits_missing_a_column"),
    pytest.param(_visits_page_overwritten, "the query on visits and urls failed: database disk image is malformed",
                 id="visits_page_overwritten"),
    pytest.param(_visits_and_annotations_damaged,
                 "the query on visits and urls failed, also without context_annotations: "
                 "database disk image is malformed",
                 id="visits_and_context_annotations_damaged"),
    pytest.param(_no_visits_table, "the file has no table visits", id="no_table_visits"),
    pytest.param(_no_urls_table, "the file has no table urls", id="no_table_urls"),
    pytest.param(_no_tables, "the file has no table visits and no table urls", id="no_tables"),
    pytest.param(_zero_bytes, "the file has no table visits and no table urls", id="zero_bytes"),
    pytest.param(_cut_off_file, "the check for table visits failed: database disk image is malformed",
                 id="file_cut_off"),
    pytest.param(_not_a_database, "the check for table visits failed: file is not a database",
                 id="not_a_database"),
    pytest.param(_visit_duration_text,
                 "a row of visits and urls could not be read: TypeError: unsupported operand type(s) for //",
                 id="row_with_a_text_duration"),
    pytest.param(_url_not_utf8, "the query on visits and urls failed: Could not decode to UTF-8 column 'url'",
                 id="url_not_utf8"),
]


@pytest.mark.parametrize(("build", "reason"), VISITS_NOT_READ)
def test_visits_that_cannot_be_read_raise_and_do_not_look_empty(tmp_path: Path, build, reason: str) -> None:
    history = tmp_path / "History"
    build(history)

    with pytest.raises(PartNotRead) as raised:
        _read(history, parse_history_visits)

    assert str(raised.value).startswith(reason)


def test_visits_of_an_empty_history_are_none_and_raise_nothing(tmp_path: Path) -> None:
    history = _empty_history(tmp_path / "History")

    assert _read(history, parse_history_visits) == []
    assert _read(history, parse_keyword_search_terms) == []
    assert _read(history, parse_history_urls) == []


def test_visits_read_after_a_damaged_context_annotations_raise_nothing(tmp_path: Path) -> None:
    """#9: a damaged context_annotations costs only its two values."""
    history = _history(tmp_path / "History", annotations=True)
    damage_table(history, "context_annotations")

    assert sorted(visit.url for visit in _read(history, parse_history_visits)) == URLS


def _terms_page_overwritten(path: Path) -> None:
    _history(path)
    damage_table(path, "keyword_search_terms")


def _no_terms_table(path: Path) -> None:
    _history(path, tables=("urls", "visits"))


def _term_time_text(path: Path) -> None:
    _history(path)
    set_value(path, "urls", "last_visit_time", "yesterday", 1)


@pytest.mark.parametrize(
    ("build", "reason"),
    [
        pytest.param(_terms_page_overwritten,
                     "the query on keyword_search_terms and urls failed: database disk image is malformed",
                     id="keyword_search_terms_page_overwritten"),
        pytest.param(_no_terms_table, "the file has no table keyword_search_terms", id="no_table"),
        pytest.param(_not_a_database, "the check for table keyword_search_terms failed: file is not a database",
                     id="not_a_database"),
        pytest.param(_term_time_text, "a row of keyword_search_terms and urls could not be read: TypeError",
                     id="row_with_a_text_time"),
    ],
)
def test_search_terms_that_cannot_be_read_raise(tmp_path: Path, build, reason: str) -> None:
    history = tmp_path / "History"
    build(history)

    with pytest.raises(PartNotRead) as raised:
        _read(history, parse_keyword_search_terms)

    assert str(raised.value).startswith(reason)


def test_search_terms_without_urls_are_read_without_their_time(tmp_path: Path) -> None:
    history = _history(tmp_path / "History", tables=("visits", "keyword_search_terms"))

    [term] = _read(history, parse_keyword_search_terms)

    assert (term.term, term.url, term.search_time_iso) == (TERM, None, None)


def _urls_page_overwritten(path: Path) -> None:
    _history(path)
    damage_table(path, "urls")


@pytest.mark.parametrize(
    ("build", "reason"),
    [
        pytest.param(_urls_page_overwritten, "the query on urls failed: database disk image is malformed",
                     id="urls_page_overwritten"),
        pytest.param(_no_urls_table, "the file has no table urls", id="no_table"),
        pytest.param(_not_a_database, "the check for table urls failed: file is not a database",
                     id="not_a_database"),
        pytest.param(_term_time_text, "a row of urls could not be read: TypeError", id="row_with_a_text_time"),
    ],
)
def test_urls_that_cannot_be_read_raise(tmp_path: Path, build, reason: str) -> None:
    history = tmp_path / "History"
    build(history)

    with pytest.raises(PartNotRead) as raised:
        _read(history, parse_history_urls)

    assert str(raised.value).startswith(reason)


# ---------------------------------------------------------------- the run

DEFAULT = LOGICAL.format(profile="Default")
OTHER = LOGICAL.format(profile="Profile 1")
VISITS_MALFORMED = "visits not read: the query on visits and urls failed: database disk image is malformed"


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumHistoryExtractor())
    run.copy = run.output_dir / "chrome_Default_History"
    run.manifest(_entry(run.copy, DEFAULT))
    return run


def _entry(copy: Path, logical: str) -> dict:
    return {"extracted_path": copy.name, "logical_path": logical}


def _visits(run) -> list:
    return run.values("SELECT url FROM browser_history")


def _terms(run) -> list:
    return run.values("SELECT term FROM browser_search_terms")


def test_a_history_whose_visits_cannot_be_read_is_reported_and_keeps_its_search_terms(run) -> None:
    _visits_page_overwritten(run.copy)

    run.ingest().assert_partial(WHAT, DEFAULT, run.copy, VISITS_MALFORMED)

    # What could be read is stored
    assert (_visits(run), _terms(run)) == ([], [TERM])
    # The closing text of the run says the file was not ingested in full
    assert run.log.lines[-1] == (
        "warning", "Ingestion partial; missing: 1 file(s) could not be ingested in full; the log names them",
    )


@pytest.mark.parametrize(("build", "reason"), ROW_NOT_USABLE)
def test_a_row_that_cannot_be_used_costs_the_visits_and_not_the_search_terms(run, build, reason: str) -> None:
    build(run.copy)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"visits not read: a row of visits and urls could not be read: TypeError: {reason}",
    )
    assert (_visits(run), _terms(run)) == ([], [TERM])


def _visits_not_read_no_terms(path: Path) -> None:
    """visits cannot be read and keyword_search_terms has no row."""
    _history(path, with_terms=False)
    damage_table(path, "visits")


def test_a_run_whose_only_file_gives_nothing_ends_partial_on_a_first_ingestion(run) -> None:
    """Nothing but the Browser Inventory row is written and there are no
    earlier rows: the frame keeps the run, partial."""
    _visits_not_read_no_terms(run.copy)

    run.ingest().assert_partial(WHAT, DEFAULT, run.copy, VISITS_MALFORMED)

    assert (_visits(run), _terms(run)) == ([], [])


def test_a_run_whose_only_file_gives_nothing_ends_error_over_earlier_rows(run) -> None:
    """Over the rows of an earlier ingestion the same run ends error, and the
    earlier rows are kept (the frame rolls back)."""
    def stored() -> dict:
        return {
            table: run.rows(f"SELECT * FROM {table} ORDER BY id")
            for table in ("browser_history", "browser_search_terms", "urls", "browser_cache_inventory")
        }

    _history(run.copy)
    run.ingest().assert_success(DEFAULT)
    before = stored()

    run.copy.unlink()
    _visits_not_read_no_terms(run.copy)
    run.ingest()

    assert run.statuses == ("error", "error")
    assert stored() == before
    assert _visits(run) == URLS


def test_an_empty_history_gives_no_warning_and_ends_as_a_success(run) -> None:
    _empty_history(run.copy)

    run.ingest().assert_success(DEFAULT)

    assert run.result.counts["failed_files"] == 0


def test_one_damaged_history_does_not_cost_the_visits_of_the_others(run) -> None:
    _history(run.copy)
    damaged = _history(run.output_dir / "chrome_Damaged_History")
    damage_table(damaged, "visits")
    other = _history(run.output_dir / "chrome_Profile_1_History", urls=["https://d.example/"])
    damaged_path = LOGICAL.format(profile="Damaged")
    run.manifest(_entry(run.copy, DEFAULT), _entry(damaged, damaged_path), _entry(other, OTHER))

    run.ingest().assert_partial(WHAT, damaged_path, damaged, VISITS_MALFORMED)

    assert _visits(run) == [*URLS, "https://d.example/"]
    # The search terms of all three, the damaged one too
    assert _terms(run) == [TERM] * 3
    assert run.inventory[DEFAULT] == run.inventory[OTHER] == ("ok", None)


def test_a_history_without_keyword_search_terms_keeps_its_visits_and_says_so(run) -> None:
    _no_terms_table(run.copy)

    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, "search terms not read: the file has no table keyword_search_terms"
    )
    assert _visits(run) == URLS


NEITHER_PART = (
    "visits not read: the file has no table visits and no table urls; "
    "search terms not read: the file has no table keyword_search_terms"
)


@pytest.mark.parametrize(
    ("build", "note_start", "note_end"),
    [
        pytest.param(_zero_bytes, NEITHER_PART, NEITHER_PART, id="zero_bytes"),
        pytest.param(_no_tables, NEITHER_PART, NEITHER_PART, id="no_tables"),
        # The list of tables cannot be read: the SQLite error is the reason
        pytest.param(_not_a_database, "Failed to read history database chrome_Default_History: ",
                     ": file is not a database", id="not_a_database"),
        pytest.param(_cut_off_file, "Failed to read history database chrome_Default_History: ",
                     ": database disk image is malformed", id="file_cut_off"),
    ],
)
def test_a_history_of_which_nothing_can_be_read_is_an_error(run, build, note_start: str, note_end: str) -> None:
    build(run.copy)
    good = _history(run.output_dir / "chrome_Profile_1_History")
    run.manifest(_entry(run.copy, DEFAULT), _entry(good, OTHER))

    run.ingest().assert_file_failed(DEFAULT, run.copy, note_end)

    _status, note = run.inventory[DEFAULT]
    assert note.startswith(note_start) and note.endswith(note_end)
    assert run.log.errors == [f"Failed to ingest {DEFAULT} (copy {run.copy.name}): {note}"]
    assert run.inventory[OTHER] == ("ok", None)
    assert _visits(run) == URLS


def _annotations_damaged(path: Path) -> None:
    _history(path, annotations=True)
    damage_table(path, "context_annotations")


def _annotations_columns_not_readable(path: Path) -> None:
    """The name of a column is not UTF-8: PRAGMA table_info fails."""
    _history(path)
    raw = b"CREATE TABLE context_annotations(visit_id INTEGER PRIMARY KEY, total_foreground_duration INTEGER, xxxx)"
    execute(path, raw.decode())
    content = path.read_bytes()
    assert content.count(raw) == 1
    path.write_bytes(content.replace(raw, raw.replace(b"xxxx", b"caf\xe9")))


@pytest.mark.parametrize(("build", "error"), [
    pytest.param(_annotations_damaged, "database disk image is malformed", id="page_overwritten"),
    pytest.param(_annotations_columns_not_readable, "Could not decode to UTF-8", id="columns_not_readable"),
])
def test_context_annotations_that_cannot_be_read_do_not_count_the_file_as_failed(run, build, error: str) -> None:
    """The warning of #9 stays as it is; the visits were read."""
    build(run.copy)

    run.ingest()

    assert run.statuses == ("success", "success")
    assert run.result.counts["failed_files"] == 0
    assert run.inventory == {DEFAULT: ("ok", None)}
    assert run.run_log_warnings == []
    [warning] = run.processing_log
    assert "context_annotations could not be read" in warning and error in warning
    assert _visits(run) == URLS


def test_the_warning_is_one_line_in_processing_log_and_in_the_log_of_the_run(run) -> None:
    """A file name and an error text with a line break and a control
    character: the writers of the logs keep one record on one line."""
    # The copy, the path in the evidence and a URL (in the error text) hold
    # a line break and an escape character
    run.copy = _history(run.output_dir / f"History\n{FORGED}\x1b[2J")
    set_text_bytes(run.copy, "urls", "url", f"https://x.example/\n{FORGED}\x1b[31m".encode() + b"\xff", 3)
    run.manifest(_entry(run.copy, f"{DEFAULT}\n{FORGED}\x1b[31m"))

    assert_one_line_in_every_log(run, "visits not read")

    assert run.statuses[0] == "partial"
    # The search terms were read
    assert _terms(run) == [TERM]
