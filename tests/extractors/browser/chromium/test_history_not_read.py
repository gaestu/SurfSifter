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

import json
import logging
import sqlite3
from pathlib import Path
from typing import Iterable, List, Optional

import pytest

from core.database import get_extractor_statistics_by_name
from core.logging import OneLineFormatter
from core.statistics_collector import StatisticsCollector
from extractors.browser.chromium.history import ChromiumHistoryExtractor
from extractors.browser.chromium.history._parser import (
    HistoryTableNotRead,
    parse_history_urls,
    parse_history_visits,
    parse_keyword_search_terms,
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

PARSER_LOGGER = "surfsifter.extractors.browser.chromium.history.parser"
EXTRACTOR_LOGGER = "surfsifter.extractors.browser.chromium.history"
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


def _damage_table(path: Path, table: str) -> None:
    """Overwrite the root page of ``table`` with bytes that are no b-tree
    page; the schema and the other tables stay readable."""
    conn = sqlite3.connect(path)
    [(root_page,)] = conn.execute(
        "SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchall()
    [(page_size,)] = conn.execute("PRAGMA page_size").fetchall()
    conn.close()
    with open(path, "r+b") as handle:
        handle.seek((root_page - 1) * page_size)
        handle.write(b"\xff" * page_size)


def _cut_off(path: Path) -> None:
    """Cut the last pages off the file: the header names more pages than the
    file has, and SQLite reads not even the schema."""
    size = path.stat().st_size
    with open(path, "r+b") as handle:
        handle.truncate(size // 2)


def _set_value(path: Path, table: str, column: str, value, row_id: int = 1) -> None:
    conn = sqlite3.connect(path)
    conn.execute(f"UPDATE {table} SET {column} = ? WHERE rowid = ?", (value, row_id))
    conn.commit()
    conn.close()


def _set_text_bytes(path: Path, table: str, column: str, raw: bytes, row_id: int = 1) -> None:
    """A TEXT value that is not UTF-8: Python's sqlite3 cannot read the row."""
    conn = sqlite3.connect(path)
    conn.execute(f"UPDATE {table} SET {column} = CAST(? AS TEXT) WHERE rowid = ?", (raw, row_id))
    conn.commit()
    conn.close()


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
# table now raises HistoryTableNotRead with what the check found.

def _visits_missing_column(path: Path) -> None:
    _history(path, visits_sql=VISITS_WITHOUT_DURATION_SQL)


def _visits_page_overwritten(path: Path) -> None:
    _history(path)
    _damage_table(path, "visits")


def _visits_and_annotations_damaged(path: Path) -> None:
    _history(path, annotations=True)
    _damage_table(path, "context_annotations")
    _damage_table(path, "visits")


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
    _set_value(path, "visits", "visit_duration", "five seconds", row_id=2)


def _url_not_utf8(path: Path) -> None:
    _history(path)
    _set_text_bytes(path, "urls", "url", b"https://x.example/\xff", row_id=3)


def _transition(value):
    """visits.transition of the second visit set to a value that is no integer."""
    def build(path: Path) -> None:
        _history(path)
        _set_value(path, "visits", "transition", value, row_id=2)
    return build


def _title_blob(path: Path) -> None:
    _history(path)
    _set_value(path, "urls", "title", b"\x00\x01title", row_id=2)


def _url_null(path: Path) -> None:
    """Chromium's urls.url may hold NULL; browser_history.url and urls.url of
    the evidence database refuse it."""
    _history(path)
    _set_value(path, "urls", "url", None, row_id=2)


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

    with pytest.raises(HistoryTableNotRead) as raised:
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

    with pytest.raises(HistoryTableNotRead) as raised:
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
    _damage_table(history, "context_annotations")

    assert sorted(visit.url for visit in _read(history, parse_history_visits)) == URLS


def _terms_page_overwritten(path: Path) -> None:
    _history(path)
    _damage_table(path, "keyword_search_terms")


def _no_terms_table(path: Path) -> None:
    _history(path, tables=("urls", "visits"))


def _term_time_text(path: Path) -> None:
    _history(path)
    _set_value(path, "urls", "last_visit_time", "yesterday", row_id=1)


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

    with pytest.raises(HistoryTableNotRead) as raised:
        _read(history, parse_keyword_search_terms)

    assert str(raised.value).startswith(reason)


def test_search_terms_without_urls_are_read_without_their_time(tmp_path: Path) -> None:
    history = _history(tmp_path / "History", tables=("visits", "keyword_search_terms"))

    [term] = _read(history, parse_keyword_search_terms)

    assert (term.term, term.url, term.search_time_iso) == (TERM, None, None)


def _urls_page_overwritten(path: Path) -> None:
    _history(path)
    _damage_table(path, "urls")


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

    with pytest.raises(HistoryTableNotRead) as raised:
        _read(history, parse_history_urls)

    assert str(raised.value).startswith(reason)


# ---------------------------------------------------------------- the run

class RunLog:
    """Callbacks that keep the log of the run."""

    def __init__(self) -> None:
        self.lines: List[tuple[str, str]] = []
        self.errors: List[str] = []

    def on_step(self, *args, **kwargs) -> None:
        pass

    def on_progress(self, *args, **kwargs) -> None:
        pass

    def on_log(self, message: str, level: str = "info") -> None:
        self.lines.append((level, message))

    def on_error(self, error: str = "", details: str = "") -> None:
        self.errors.append(f"{error}: {details}" if details else error)

    def is_cancelled(self) -> bool:
        return False

    def warnings(self) -> List[str]:
        return [message for level, message in self.lines if level == "warning"]


@pytest.fixture
def statistics(case_context):
    """The statistics collector of the application, on the case's database."""
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=case_context.manager)
    yield collector
    StatisticsCollector.reset()


def _manifest(output_dir: Path, files: List[tuple[str, str]]) -> None:
    """``manifest.json`` for copies in ``output_dir``: (copy name, path in the evidence)."""
    entries = [
        {
            "extracted_path": name,
            "logical_path": logical,
            "browser": "chrome",
            "profile": "Default",
            "partition_index": 1,
            "md5": "0" * 32,
            "sha256": "0" * 64,
            "file_size_bytes": (output_dir / name).stat().st_size,
        }
        for name, logical in files
    ]
    (output_dir / "manifest.json").write_text(json.dumps({
        "run_id": "run-208",
        "extraction_timestamp_utc": "2026-12-15T00:00:00+00:00",
        "files": entries,
    }))


def _ingest(output_dir: Path, evidence_db, case_context, statistics, callbacks=None):
    statistics.start_run(case_context.evidence_id, case_context.evidence_label, "chromium_history", "run-208")
    callbacks = callbacks or RunLog()
    result = ChromiumHistoryExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, callbacks,
    )
    return result, callbacks


def _statistics_status(case_context) -> str:
    return get_extractor_statistics_by_name(
        case_context.manager, case_context.evidence_id, case_context.evidence_label, "chromium_history",
    )["status"]


def _rows(evidence_db, sql: str) -> list:
    return [tuple(row) for row in evidence_db.execute(sql).fetchall()]


def _inventory(evidence_db) -> dict:
    return {
        row[0]: (row[1], row[2])
        for row in _rows(evidence_db, "SELECT logical_path, ingestion_status, ingestion_notes FROM browser_cache_inventory")
    }


def _warnings(caplog) -> List[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.levelno >= logging.WARNING and record.name in (PARSER_LOGGER, EXTRACTOR_LOGGER)
    ]


def test_a_history_whose_visits_cannot_be_read_is_reported_and_keeps_its_search_terms(
    tmp_path: Path, evidence_db, case_context, statistics, caplog
) -> None:
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = _history(output_dir / "chrome_Default_History")
    _damage_table(history, "visits")
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical)])

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        result, run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    # Not a plain success: the frame and the statistics say partial
    assert result.status == "partial"
    assert result.counts["failed_files"] == 1
    assert _statistics_status(case_context) == "partial"
    # One warning in processing.log and one in the log of the run, each with
    # the file in the evidence, its copy and the error
    expected = (
        f"Chromium History {logical} (copy {history}): visits not read: "
        "the query on visits and urls failed: database disk image is malformed"
    )
    assert _warnings(caplog) == [expected]
    assert run_log.warnings()[0] == expected
    assert [w for w in run_log.warnings() if "visits not read" in w] == [expected]
    # What could be read is stored; the inventory row says what was not read
    assert _rows(evidence_db, "SELECT term FROM browser_search_terms") == [(TERM,)]
    assert _rows(evidence_db, "SELECT COUNT(*) FROM browser_history") == [(0,)]
    assert _inventory(evidence_db) == {
        logical: (
            "partial",
            "visits not read: the query on visits and urls failed: database disk image is malformed",
        ),
    }
    # The closing text of the run says the file was not ingested in full
    assert run_log.lines[-1] == (
        "warning", "Ingestion partial; missing: 1 file(s) could not be ingested in full; the log names them",
    )


@pytest.mark.parametrize(("build", "reason"), ROW_NOT_USABLE)
def test_a_row_that_cannot_be_used_costs_the_visits_and_not_the_search_terms(
    tmp_path: Path, evidence_db, case_context, statistics, caplog, build, reason: str
) -> None:
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = output_dir / "chrome_Default_History"
    build(history)
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical)])

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        result, run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    note = f"visits not read: a row of visits and urls could not be read: TypeError: {reason}"
    assert result.status == "partial"
    assert run_log.errors == []
    assert _warnings(caplog) == [f"Chromium History {logical} (copy {history}): {note}"]
    assert _rows(evidence_db, "SELECT term FROM browser_search_terms") == [(TERM,)]
    assert _rows(evidence_db, "SELECT COUNT(*) FROM browser_history") == [(0,)]
    assert _inventory(evidence_db) == {logical: ("partial", note)}


def _visits_not_read_no_terms(path: Path) -> None:
    """visits cannot be read and keyword_search_terms has no row."""
    _history(path, with_terms=False)
    _damage_table(path, "visits")


def test_a_run_whose_only_file_gives_nothing_ends_partial_on_a_first_ingestion(
    tmp_path: Path, evidence_db, case_context, statistics
) -> None:
    """Nothing but the Browser Inventory row is written and there are no
    earlier rows: the frame keeps the run, partial."""
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = output_dir / "chrome_Default_History"
    _visits_not_read_no_terms(history)
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical)])

    result, _run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    assert result.status == "partial"
    assert _statistics_status(case_context) == "partial"
    assert _rows(evidence_db, "SELECT COUNT(*) FROM browser_history") == [(0,)]
    assert _rows(evidence_db, "SELECT COUNT(*) FROM browser_search_terms") == [(0,)]
    assert _inventory(evidence_db) == {
        logical: ("partial", "visits not read: the query on visits and urls failed: database disk image is malformed"),
    }


def test_a_run_whose_only_file_gives_nothing_ends_error_over_earlier_rows(
    tmp_path: Path, evidence_db, case_context, statistics
) -> None:
    """Over the rows of an earlier ingestion the same run ends error, and the
    earlier rows are kept (the frame rolls back)."""
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = _history(output_dir / "chrome_Default_History")
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical)])
    first, _ = _ingest(output_dir, evidence_db, case_context, statistics)
    assert first.status == "success"
    before = {
        table: _rows(evidence_db, f"SELECT * FROM {table} ORDER BY id")
        for table in ("browser_history", "browser_search_terms", "urls", "browser_cache_inventory")
    }

    history.unlink()
    _visits_not_read_no_terms(history)
    _manifest(output_dir, [(history.name, logical)])
    result, _run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    assert result.status == "error"
    assert _statistics_status(case_context) == "error"
    after = {
        table: _rows(evidence_db, f"SELECT * FROM {table} ORDER BY id")
        for table in ("browser_history", "browser_search_terms", "urls", "browser_cache_inventory")
    }
    assert after == before
    assert len(after["browser_history"]) == len(URLS)


def test_an_empty_history_gives_no_warning_and_ends_as_a_success(
    tmp_path: Path, evidence_db, case_context, statistics, caplog
) -> None:
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = _empty_history(output_dir / "chrome_Default_History")
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical)])

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        result, run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    assert result.status == "success"
    assert result.counts["failed_files"] == 0
    assert _statistics_status(case_context) == "success"
    assert _warnings(caplog) == []
    assert run_log.warnings() == []
    assert run_log.errors == []
    assert _inventory(evidence_db) == {logical: ("ok", None)}


def test_one_damaged_history_does_not_cost_the_visits_of_the_others(
    tmp_path: Path, evidence_db, case_context, statistics, caplog
) -> None:
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    damaged = _history(output_dir / "chrome_Damaged_History")
    _damage_table(damaged, "visits")
    good = _history(output_dir / "chrome_Default_History")
    other = _history(output_dir / "chrome_Profile_1_History", urls=["https://d.example/"])
    _manifest(output_dir, [
        (good.name, LOGICAL.format(profile="Default")),
        (damaged.name, LOGICAL.format(profile="Damaged")),
        (other.name, LOGICAL.format(profile="Profile 1")),
    ])

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        result, _run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    assert result.status == "partial"
    assert result.counts["failed_files"] == 1
    assert sorted(_rows(evidence_db, "SELECT url FROM browser_history")) == sorted(
        [(url,) for url in URLS] + [("https://d.example/",)]
    )
    # The search terms of all three, the damaged one too
    assert _rows(evidence_db, "SELECT COUNT(*) FROM browser_search_terms") == [(3,)]
    statuses = {path: status for path, (status, _notes) in _inventory(evidence_db).items()}
    assert statuses == {
        LOGICAL.format(profile="Default"): "ok",
        LOGICAL.format(profile="Damaged"): "partial",
        LOGICAL.format(profile="Profile 1"): "ok",
    }
    [warning] = _warnings(caplog)
    assert LOGICAL.format(profile="Damaged") in warning and str(damaged) in warning


def test_a_history_without_keyword_search_terms_keeps_its_visits_and_says_so(
    tmp_path: Path, evidence_db, case_context, statistics, caplog
) -> None:
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = _history(output_dir / "chrome_Default_History", tables=("urls", "visits"))
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical)])

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        result, _run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    assert result.status == "partial"
    assert sorted(_rows(evidence_db, "SELECT url FROM browser_history")) == [(url,) for url in URLS]
    assert _warnings(caplog) == [
        f"Chromium History {logical} (copy {history}): search terms not read: "
        "the file has no table keyword_search_terms"
    ]
    assert _inventory(evidence_db) == {
        logical: ("partial", "search terms not read: the file has no table keyword_search_terms"),
    }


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
def test_a_history_of_which_nothing_can_be_read_is_an_error(
    tmp_path: Path, evidence_db, case_context, statistics, build, note_start: str, note_end: str
) -> None:
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = output_dir / "chrome_Default_History"
    build(history)
    good = _history(output_dir / "chrome_Profile_1_History")
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical), (good.name, LOGICAL.format(profile="Profile 1"))])

    result, run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    assert result.status == "partial"
    assert _statistics_status(case_context) == "partial"
    inventory = _inventory(evidence_db)
    status, note = inventory[logical]
    assert status == "error"
    assert note.startswith(note_start) and note.endswith(note_end)
    assert run_log.errors == [f"Failed to ingest {logical} (copy {history.name}): {note}"]
    assert inventory[LOGICAL.format(profile="Profile 1")] == ("ok", None)
    assert sorted(_rows(evidence_db, "SELECT url FROM browser_history")) == [(url,) for url in URLS]


def test_a_damaged_context_annotations_does_not_count_the_file_as_failed(
    tmp_path: Path, evidence_db, case_context, statistics, caplog
) -> None:
    """The warning of #9 stays as it is; the visits were read."""
    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    history = _history(output_dir / "chrome_Default_History", annotations=True)
    _damage_table(history, "context_annotations")
    logical = LOGICAL.format(profile="Default")
    _manifest(output_dir, [(history.name, logical)])

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        result, run_log = _ingest(output_dir, evidence_db, case_context, statistics)

    assert result.status == "success"
    assert result.counts["failed_files"] == 0
    assert _inventory(evidence_db) == {logical: ("ok", None)}
    assert run_log.warnings() == []
    [warning] = _warnings(caplog)
    assert "context_annotations could not be read" in warning
    assert sorted(_rows(evidence_db, "SELECT url FROM browser_history")) == [(url,) for url in URLS]


# ------------------------------------------------------ one record, one line

FORGED = "2026-12-15T00:00:00Z ERROR forged record"


def test_the_warning_is_one_line_in_processing_log_and_in_the_log_of_the_run(
    tmp_path: Path, evidence_db, case_context, statistics, caplog
) -> None:
    """A file name and an error text with a line break and a control
    character: the writers of the logs keep one record on one line."""
    from core.audit_logging import EvidenceLogger
    from extractors.workers import WorkerCallbacks

    output_dir = tmp_path / "chromium_history"
    output_dir.mkdir()
    # The copy, the path in the evidence and a URL (in the error text) hold
    # a line break and an escape character
    history = _history(output_dir / f"History\n{FORGED}\x1b[2J")
    _set_text_bytes(history, "urls", "url", f"https://x.example/\n{FORGED}\x1b[31m".encode() + b"\xff", row_id=3)
    logical = f"Users/A/AppData/Local/Google/Chrome/User Data/Default/History\n{FORGED}\x1b[31m"
    _manifest(output_dir, [(history.name, logical)])

    evidence_logger = EvidenceLogger(
        case_context.case_dir,
        case_context.evidence_id,
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
    )
    try:
        callbacks = WorkerCallbacks(evidence_logger=evidence_logger, extractor_name="chromium_history")
        shown: List[str] = []
        callbacks.log_message.connect(lambda message, level: shown.append(message))

        with caplog.at_level(logging.WARNING, logger="surfsifter"):
            result, _ = _ingest(output_dir, evidence_db, case_context, statistics, callbacks)

        evidence_logger._logger.logger.handlers[0].flush()
        evidence_log = evidence_logger.log_path.read_text(encoding="utf-8")
    finally:
        evidence_logger.close()

    assert result.status == "partial"
    # processing.log: the record as its formatter writes it
    [record] = [
        r for r in caplog.records if r.name == EXTRACTOR_LOGGER and "visits not read" in r.getMessage()
    ]
    assert "Could not decode to UTF-8 column 'url'" in record.getMessage()
    written = OneLineFormatter("%(levelname)s %(message)s").format(record)
    assert "\n" not in written and "\x1b" not in written
    assert written.startswith("WARNING Chromium History ")
    # The log of the run: the line shown and the line of the evidence log
    [line] = [message for message in shown if "visits not read" in message]
    assert "\n" not in line and "\x1b" not in line
    logged = [text for text in evidence_log.split("\n") if "visits not read" in text]
    assert len(logged) == 1
    assert "\x1b" not in evidence_log
    assert not [text for text in evidence_log.split("\n") if text.startswith(FORGED)]
    # The search terms were read
    assert _rows(evidence_db, "SELECT term FROM browser_search_terms") == [(TERM,)]
