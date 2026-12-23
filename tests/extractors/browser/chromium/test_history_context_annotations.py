"""Chromium History: foreground time and page end reason of a visit from
context_annotations (issue #9).

The History databases are built here with the statements of the Chromium
source (components/history/core/browser: url_database.cc, visit_database.cc,
visit_annotations_database.cc). No History database of a real Chromium is in
the repository.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from core.database import get_browser_history_by_id, insert_browser_history_rows
from core.database.helpers.ingestion_rows import ExtractorRows
from extractors.browser.chromium.history import ChromiumHistoryExtractor
from extractors._shared.unread_parts import PartNotRead, UnreadParts
from extractors.browser.chromium.history._parser import (
    _microseconds_to_ms,
    parse_history_visits,
)
from extractors.browser.chromium.history._schemas import decode_page_end_reason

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
    "incremented_omnibox_typed_score BOOLEAN DEFAULT FALSE NOT NULL,opener_visit INTEGER,"
    "originator_cache_guid TEXT,originator_visit_id INTEGER,originator_from_visit INTEGER,"
    "originator_opener_visit INTEGER,is_known_to_sync BOOLEAN DEFAULT FALSE NOT NULL,"
    "consider_for_ntp_most_visited BOOLEAN DEFAULT FALSE NOT NULL,"
    "visited_link_id INTEGER DEFAULT 0 NOT NULL,app_id TEXT)"
)
CONTEXT_ANNOTATIONS_SQL = (
    "CREATE TABLE context_annotations(visit_id INTEGER PRIMARY KEY,"
    "context_annotation_flags INTEGER NOT NULL,duration_since_last_visit INTEGER,"
    "page_end_reason INTEGER,total_foreground_duration INTEGER,"
    "browser_type INTEGER DEFAULT 0 NOT NULL,window_id INTEGER DEFAULT -1 NOT NULL,"
    "tab_id INTEGER DEFAULT -1 NOT NULL,task_id INTEGER DEFAULT -1 NOT NULL,"
    "root_task_id INTEGER DEFAULT -1 NOT NULL,parent_task_id INTEGER DEFAULT -1 NOT NULL,"
    "response_code INTEGER DEFAULT 0 NOT NULL)"
)
# The table before Chromium added total_foreground_duration
OLD_CONTEXT_ANNOTATIONS_SQL = (
    "CREATE TABLE context_annotations(visit_id INTEGER PRIMARY KEY,"
    "context_annotation_flags INTEGER NOT NULL,duration_since_last_visit INTEGER,"
    "page_end_reason INTEGER)"
)

# visit id, URL, visit_duration (μs), context_annotations row or None:
# (page_end_reason, total_foreground_duration in μs)
VISITS = [
    (1, "https://a.example/", 5_000_000, (4, 65_432_000)),      # end_new_navigation
    (2, "https://b.example/", 0, None),                          # no annotation row
    (3, "https://c.example/", 0, (0, -1_000_000)),               # Chromium: not recorded
    (4, "https://d.example/", 0, (42, 1_500)),                   # a code Chromium may add later
    (5, "https://e.example/", 0, (None, None)),                  # a row with NULL values
]


def _history_db(path: Path, annotations_sql: str | None = CONTEXT_ANNOTATIONS_SQL) -> Path:
    conn = sqlite3.connect(path)
    conn.execute(URLS_SQL)
    conn.execute(VISITS_SQL)
    if annotations_sql:
        conn.execute(annotations_sql)
    columns = (
        {row[1] for row in conn.execute("PRAGMA table_info(context_annotations)")}
        if annotations_sql else set()
    )
    for visit_id, url, duration, annotation in VISITS:
        visit_time = WEBKIT + visit_id * 1_000_000
        conn.execute(
            "INSERT INTO urls (id, url, title, visit_count, last_visit_time) VALUES (?, ?, ?, 1, ?)",
            (visit_id, url, f"Page {visit_id}", visit_time),
        )
        conn.execute(
            "INSERT INTO visits (id, url, visit_time, from_visit, transition, visit_duration) "
            "VALUES (?, ?, ?, 0, 805306368, ?)",
            (visit_id, visit_id, visit_time, duration),
        )
        if annotation is not None and annotations_sql:
            reason, foreground = annotation
            if "total_foreground_duration" in columns:
                conn.execute(
                    "INSERT INTO context_annotations (visit_id, context_annotation_flags, "
                    "duration_since_last_visit, page_end_reason, total_foreground_duration) "
                    "VALUES (?, 0, -1000000, ?, ?)",
                    (visit_id, reason, foreground),
                )
            else:
                conn.execute(
                    "INSERT INTO context_annotations (visit_id, context_annotation_flags, "
                    "duration_since_last_visit, page_end_reason) VALUES (?, 0, -1000000, ?)",
                    (visit_id, reason),
                )
    conn.commit()
    conn.close()
    return path


def _parse(path: Path) -> dict[int, tuple]:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return {
            visit.visit_id: (visit.url, visit.visit_duration_ms, visit.foreground_duration_ms, visit.page_end_reason)
            for visit in parse_history_visits(conn)
        }
    finally:
        conn.close()


def test_parser_reads_the_annotation_row_of_each_visit(tmp_path: Path) -> None:
    visits = _parse(_history_db(tmp_path / "History"))

    assert visits == {
        1: ("https://a.example/", 5000, 65432, 4),
        2: ("https://b.example/", 0, None, None),
        3: ("https://c.example/", 0, -1000, 0),
        4: ("https://d.example/", 0, 1, 42),
        5: ("https://e.example/", 0, None, None),
    }


def test_parser_without_context_annotations_gives_none(tmp_path: Path) -> None:
    visits = _parse(_history_db(tmp_path / "History", annotations_sql=None))

    assert len(visits) == len(VISITS)
    assert {(fg, reason) for _url, _duration, fg, reason in visits.values()} == {(None, None)}
    assert visits[1][:2] == ("https://a.example/", 5000)


def test_parser_with_the_table_before_total_foreground_duration(tmp_path: Path) -> None:
    visits = _parse(_history_db(tmp_path / "History", annotations_sql=OLD_CONTEXT_ANNOTATIONS_SQL))

    assert visits[1] == ("https://a.example/", 5000, None, 4)
    assert visits[2] == ("https://b.example/", 0, None, None)
    assert visits[3] == ("https://c.example/", 0, None, 0)
    assert len(visits) == len(VISITS)


def _damage_table(path: Path, table: str) -> None:
    """Overwrite the root page of ``table`` with bytes that are no b-tree
    page; the other tables stay readable."""
    conn = sqlite3.connect(path)
    [(root_page,)] = conn.execute(
        "SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchall()
    [(page_size,)] = conn.execute("PRAGMA page_size").fetchall()
    conn.close()
    with open(path, "r+b") as handle:
        handle.seek((root_page - 1) * page_size)
        handle.write(b"\xff" * page_size)


def test_parser_reads_the_visits_when_context_annotations_is_damaged(tmp_path: Path, caplog) -> None:
    history = _history_db(tmp_path / "History")
    _damage_table(history, "context_annotations")
    conn = sqlite3.connect(history)
    try:
        with pytest.raises(sqlite3.DatabaseError):
            conn.execute("SELECT * FROM context_annotations").fetchall()
        assert len(conn.execute("SELECT * FROM visits JOIN urls ON visits.url = urls.id").fetchall()) == len(VISITS)
    finally:
        conn.close()

    with caplog.at_level("WARNING", logger="surfsifter.extractors.browser.chromium.history.parser"):
        visits = _parse(history)

    assert visits == {
        1: ("https://a.example/", 5000, None, None),
        2: ("https://b.example/", 0, None, None),
        3: ("https://c.example/", 0, None, None),
        4: ("https://d.example/", 0, None, None),
        5: ("https://e.example/", 0, None, None),
    }
    [record] = [r for r in caplog.records if "context_annotations could not be read" in r.getMessage()]
    assert record.levelname == "WARNING"
    assert str(history) in record.getMessage()
    assert "malformed" in record.getMessage()


def test_parser_gives_no_warning_when_the_visits_cannot_be_read(tmp_path: Path, caplog) -> None:
    """When visits is damaged too, the query without the join fails as well:
    the visits are not read (#208), and no line blames context_annotations."""
    history = _history_db(tmp_path / "History")
    _damage_table(history, "context_annotations")
    _damage_table(history, "visits")

    with caplog.at_level("WARNING", logger="surfsifter.extractors.browser.chromium.history.parser"):
        with pytest.raises(PartNotRead, match="also without context_annotations"):
            _parse(history)

    assert [r for r in caplog.records if "context_annotations" in r.getMessage()] == []


_ANNOTATION_COLUMNS = (
    "context_annotation_flags INTEGER NOT NULL, duration_since_last_visit INTEGER, "
    "page_end_reason INTEGER, total_foreground_duration INTEGER"
)
WARNING_NOT_KEYED = "visit_id is not its only key column or not an integer column"


@pytest.mark.parametrize(
    ("annotations_sql", "more_rows_of_visit_1"),
    [
        # no key: two rows for one visit
        (f"CREATE TABLE context_annotations(visit_id INTEGER, {_ANNOTATION_COLUMNS})", [1]),
        # visit_id is only a part of the key
        (
            f"CREATE TABLE context_annotations(visit_id INTEGER, {_ANNOTATION_COLUMNS}, "
            "PRIMARY KEY (visit_id, context_annotation_flags))",
            [1],
        ),
        # a TEXT key: '1' (from 1), '01' and ' 1' all equal the visit id 1 in the join
        (f"CREATE TABLE context_annotations(visit_id TEXT PRIMARY KEY, {_ANNOTATION_COLUMNS})", ["01", " 1"]),
        # a key without a type: 1 and '1' are two values that both equal the visit id 1
        (f"CREATE TABLE context_annotations(visit_id PRIMARY KEY, {_ANNOTATION_COLUMNS})", ["1"]),
    ],
    ids=["no_key", "visit_id_part_of_the_key", "text_key", "untyped_key"],
)
def test_parser_does_not_join_a_table_without_visit_id_as_its_integer_key(
    tmp_path: Path, caplog, annotations_sql: str, more_rows_of_visit_1: list
) -> None:
    history = _history_db(tmp_path / "History", annotations_sql=annotations_sql)
    conn = sqlite3.connect(history)
    for flags, visit_id in enumerate(more_rows_of_visit_1, start=1):
        conn.execute(
            "INSERT INTO context_annotations (visit_id, context_annotation_flags, page_end_reason, "
            "total_foreground_duration) VALUES (?, ?, 6, 2000000)",
            (visit_id, flags),
        )
    conn.commit()
    # The join of #9 would give visit 1 more than once
    [(joined,)] = conn.execute(
        "SELECT COUNT(*) FROM visits v JOIN context_annotations ca ON ca.visit_id = v.id WHERE v.id = 1"
    ).fetchall()
    assert joined == 1 + len(more_rows_of_visit_1)
    conn.close()

    with caplog.at_level("WARNING", logger="surfsifter.extractors.browser.chromium.history.parser"):
        conn = sqlite3.connect(history)
        conn.row_factory = sqlite3.Row
        try:
            visit_ids = [visit.visit_id for visit in parse_history_visits(conn)]
        finally:
            conn.close()
        visits = _parse(history)

    assert sorted(visit_ids) == [visit_id for visit_id, *_rest in VISITS]  # each visit once
    assert {(fg, reason) for _url, _duration, fg, reason in visits.values()} == {(None, None)}
    warnings = [r.getMessage() for r in caplog.records if WARNING_NOT_KEYED in r.getMessage()]
    assert warnings and str(history) in warnings[0]


@pytest.mark.parametrize(
    "annotations_sql",
    [
        f"CREATE TABLE context_annotations(visit_id INTEGER PRIMARY KEY, {_ANNOTATION_COLUMNS}) WITHOUT ROWID",
        f"CREATE TABLE context_annotations(visit_id INTEGER PRIMARY KEY DESC, {_ANNOTATION_COLUMNS})",
        f"CREATE TABLE context_annotations(visit_id bigint primary key, {_ANNOTATION_COLUMNS})",
    ],
    ids=["without_rowid", "desc", "bigint_lower_case"],
)
def test_parser_joins_a_table_with_visit_id_as_its_integer_key(
    tmp_path: Path, caplog, annotations_sql: str
) -> None:
    with caplog.at_level("WARNING", logger="surfsifter.extractors.browser.chromium.history.parser"):
        visits = _parse(_history_db(tmp_path / "History", annotations_sql=annotations_sql))

    assert visits == {
        1: ("https://a.example/", 5000, 65432, 4),
        2: ("https://b.example/", 0, None, None),
        3: ("https://c.example/", 0, -1000, 0),
        4: ("https://d.example/", 0, 1, 42),
        5: ("https://e.example/", 0, None, None),
    }
    assert [r for r in caplog.records if "context_annotations" in r.getMessage()] == []


@pytest.mark.parametrize(
    ("microseconds", "milliseconds"),
    [
        (None, None),
        (0, 0),
        (1_500, 1),
        (65_432_999, 65_432),
        (-1_000_000, -1000),
        (-1_500, -1),  # rounded toward zero; -1_500 // 1000 is -2
        (2_500.0, 2),
        ("text", None),
        (1e30, None),  # outside a 64-bit integer: SQLite cannot store it
        (-1e30, None),
        (2 ** 63 * 1000 + 999, None),
        ((2 ** 63 - 1) * 1000, 2 ** 63 - 1),
        (-(2 ** 63) * 1000, -(2 ** 63)),
        (b"\x00", None),
    ],
)
def test_microseconds_to_ms(microseconds, milliseconds) -> None:
    assert _microseconds_to_ms(microseconds) == milliseconds


@pytest.mark.parametrize(
    ("code", "name"),
    [
        (None, None),
        (0, "end_none"),
        (4, "end_new_navigation"),
        (6, "end_close"),
        (11, "end_app_enter_background"),
        (12, "unknown_12"),
        (42, "unknown_42"),
        (-1, "unknown_-1"),
    ],
)
def test_decode_page_end_reason(code, name) -> None:
    assert decode_page_end_reason(code) == name


COLUMNS = ("visit_duration_ms", "foreground_duration_ms", "page_end_reason", "page_end_reason_name")


def _ingest(evidence_db, evidence_id: int, history: Path) -> dict[str, dict]:
    """Ingest one History file; the browser_history rows by URL."""
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    count, _terms = ChromiumHistoryExtractor()._parse_and_insert(
        history,
        {
            "browser": "chrome",
            "profile": "Default",
            "logical_path": "C:/Users/A/AppData/Local/Google/Chrome/User Data/Default/History",
            "partition_index": 1,
        },
        "run-9",
        evidence_id,
        evidence_db,
        callbacks,
        unread=UnreadParts("Chromium History", "History", history),
    )
    assert count == len(VISITS)
    rows = evidence_db.execute(
        f"SELECT id, url, {', '.join(COLUMNS)} FROM browser_history WHERE evidence_id = ?",
        (evidence_id,),
    ).fetchall()
    return {row["url"]: dict(row) for row in rows}


def _values(row: dict) -> tuple:
    return tuple(row[column] for column in COLUMNS)


def test_extractor_writes_the_columns_into_browser_history(tmp_path: Path, evidence_db, case_context) -> None:
    rows = _ingest(evidence_db, case_context.evidence_id, _history_db(tmp_path / "History"))

    assert {url: _values(row) for url, row in rows.items()} == {
        "https://a.example/": (5000, 65432, 4, "end_new_navigation"),
        "https://b.example/": (0, None, None, None),
        "https://c.example/": (0, -1000, 0, "end_none"),
        "https://d.example/": (0, 1, 42, "unknown_42"),
        "https://e.example/": (0, None, None, None),
    }

    # The details dialog gets its row from get_browser_history_by_id
    record = get_browser_history_by_id(evidence_db, rows["https://a.example/"]["id"])
    assert _values(record) == (5000, 65432, 4, "end_new_navigation")


def test_extractor_without_context_annotations_writes_null(tmp_path: Path, evidence_db, case_context) -> None:
    rows = _ingest(evidence_db, case_context.evidence_id, _history_db(tmp_path / "History", annotations_sql=None))

    assert {_values(row)[1:] for row in rows.values()} == {(None, None, None)}
    assert _values(rows["https://a.example/"])[0] == 5000


def test_rows_of_other_writers_keep_the_columns_null(evidence_db, case_context) -> None:
    # Firefox, Safari, IE and the carvers write records without these keys
    insert_browser_history_rows(
        evidence_db,
        case_context.evidence_id,
        [{
            "browser": "firefox",
            "url": "https://f.example/",
            "visit_time_utc": "2026-01-01T00:00:00+00:00",
            "source_path": "places.sqlite",
            "discovered_by": "firefox_history:1:run",
            "run_id": "run",
        }],
    )
    row = evidence_db.execute(
        "SELECT foreground_duration_ms, page_end_reason, page_end_reason_name FROM browser_history "
        "WHERE url = 'https://f.example/'"
    ).fetchone()
    assert tuple(row) == (None, None, None)


def test_tags_of_visits_ingested_before_are_kept(tmp_path: Path, evidence_db, case_context) -> None:
    """A visit ingested before #9 has the three columns empty. Ingested
    again, its row gets the values; the tag on the visit stays on it."""
    evidence_id = case_context.evidence_id
    before = _ingest(evidence_db, evidence_id, _history_db(tmp_path / "History_before", annotations_sql=None))
    tag_id = evidence_db.execute(
        "INSERT INTO tags (evidence_id, name, name_normalized) VALUES (?, 'Relevant', 'relevant')", (evidence_id,)
    ).lastrowid
    for row in before.values():
        evidence_db.execute(
            "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id) "
            "VALUES (?, ?, 'browser_history', ?)",
            (tag_id, evidence_id, row["id"]),
        )
    evidence_db.commit()

    # The calls of the ingestion frame around the extractor's writes
    rows = ExtractorRows(evidence_db, evidence_id, "chromium_history", ["browser_history"])
    rows.mark()
    rows.note_tagged_rows()
    rows.delete_earlier()
    after = _ingest(evidence_db, evidence_id, _history_db(tmp_path / "History"))
    rows.set_discovered_by()
    carried = rows.carry_tags()

    assert carried.lost == []
    assert carried.carried == len(VISITS)
    assert _values(after["https://a.example/"]) == (5000, 65432, 4, "end_new_navigation")
    tagged = {
        row[0] for row in evidence_db.execute(
            "SELECT artifact_id FROM tag_associations WHERE evidence_id = ? AND artifact_type = 'browser_history'",
            (evidence_id,),
        )
    }
    assert tagged == {row["id"] for row in after.values()}
