"""get_url_matches_batch() with more ids than the parameter limit of SQLite (issue #65).

The ids are asked for in chunks below the limit of the evidence connection;
the mapping is the one the single query of before gives.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager

import pytest

from core.database import insert_urls
from tests.fixtures.helpers import prepare_case_with_data

needs_setlimit = pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "setlimit"), reason="Connection.setlimit needs Python 3.11"
)

LABEL = "EVID"  # label of the evidence made by prepare_case_with_data
MATCH_QUERY_MARK = "GROUP_CONCAT(DISTINCT list_name)"


def _matches_in_one_query(conn, evidence_id, ids):
    """The query as it was before issue #65: one placeholder per id."""
    placeholders = ",".join("?" for _ in ids)
    rows = conn.execute(
        f"""
        SELECT url_id, GROUP_CONCAT(DISTINCT list_name) AS matched_lists
        FROM url_matches
        WHERE evidence_id = ? AND url_id IN ({placeholders})
        GROUP BY url_id
        """,
        [evidence_id, *ids],
    ).fetchall()
    return {row["url_id"]: row["matched_lists"] or "" for row in rows}


@pytest.fixture
def match_case(tmp_path):
    """30 URLs (one of prepare_case_with_data); most match several lists, one list twice, in an order of their own."""
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    conn = case_data.db_manager.get_evidence_conn(evidence_id, LABEL)
    with case_data._use_evidence_conn(evidence_id):
        assert case_data._connect() is conn  # the connection the query runs on
    lists = ["ListD", "ListA", "ListC", "ListB"]
    with conn:
        insert_urls(
            conn,
            evidence_id,
            [
                {"url": f"https://u{n}.example/", "domain": f"u{n}.example", "discovered_by": "regex"}
                for n in range(29)
            ],
        )
        ids = [row[0] for row in conn.execute("SELECT id FROM urls ORDER BY id")]
        for position, url_id in enumerate(ids):
            if position % 4 == 0:
                continue  # no match
            chosen = [lists[(position + step) % 4] for step in range(position % 3 + 1)]
            for name in chosen + chosen[:1]:
                conn.execute(
                    "INSERT INTO url_matches (evidence_id, url_id, list_name, match_type) "
                    "VALUES (?, ?, ?, 'exact')",
                    (evidence_id, url_id, name),
                )
    return case_data, evidence_id, conn, ids


@contextmanager
def _limit(conn, limit):
    original = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)
    try:
        yield
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)


def _traced(conn, call):
    statements = []
    conn.set_trace_callback(statements.append)
    try:
        result = call()
    finally:
        conn.set_trace_callback(None)
    return result, [s for s in statements if MATCH_QUERY_MARK in s]


@needs_setlimit
def test_more_ids_than_the_limit_give_the_mapping_of_one_query(match_case):
    case_data, evidence_id, conn, ids = match_case
    asked = list(reversed(ids)) + [10_000]  # not in id order, one unknown id
    expected = _matches_in_one_query(conn, evidence_id, asked)
    assert any("," in lists for lists in expected.values())

    with _limit(conn, 10):
        result, queries = _traced(conn, lambda: case_data.get_url_matches_batch(evidence_id, asked))

    assert result == expected
    assert len(queries) == 4  # 31 ids, 9 per query


@needs_setlimit
@pytest.mark.parametrize("limit, queries", [(7, 1), (6, 2), (8, 1)])
def test_limit_at_below_and_above_the_number_of_parameters(match_case, limit, queries):
    """Six ids and the other parameter make seven."""
    case_data, evidence_id, conn, ids = match_case
    asked = ids[1:7]
    expected = _matches_in_one_query(conn, evidence_id, asked)

    with _limit(conn, limit):
        result, run = _traced(conn, lambda: case_data.get_url_matches_batch(evidence_id, asked))

    assert result == expected
    assert len(run) == queries


@needs_setlimit
def test_no_ids_ask_nothing(match_case):
    case_data, evidence_id, conn, _ids = match_case
    result, run = _traced(conn, lambda: case_data.get_url_matches_batch(evidence_id, []))
    assert result == {}
    assert run == []


@needs_setlimit
def test_ids_twice_and_input_that_is_no_list(match_case):
    case_data, evidence_id, conn, ids = match_case
    expected = _matches_in_one_query(conn, evidence_id, ids)

    with _limit(conn, 5):
        assert case_data.get_url_matches_batch(evidence_id, ids + ids) == expected
        assert case_data.get_url_matches_batch(evidence_id, iter(ids)) == expected
        assert case_data.get_url_matches_batch(evidence_id, tuple(ids)) == expected


class _ConnWithoutGetlimit:
    """A connection as Python 3.10 has it (no ``getlimit``); records the queries."""

    def __init__(self, conn, fail_at: int = 0):
        self._conn = conn
        self._fail_at = fail_at
        self.parameter_counts = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self._conn.__exit__(*exc)

    def execute(self, sql, params=()):
        self.parameter_counts.append(len(params))
        if len(self.parameter_counts) == self._fail_at:
            raise sqlite3.OperationalError("disk I/O error")
        return self._conn.execute(sql, params)


def test_without_getlimit_the_chunks_stay_below_the_fallback(match_case, monkeypatch):
    case_data, evidence_id, conn, ids = match_case
    asked = ids + list(range(10_000, 12_500))
    expected = _matches_in_one_query(conn, evidence_id, asked)

    stand_in = _ConnWithoutGetlimit(conn)
    monkeypatch.setattr(case_data, "_connect", lambda: stand_in)
    assert case_data.get_url_matches_batch(evidence_id, asked) == expected
    assert stand_in.parameter_counts == [999, 999, 535]  # 2,530 ids, 998 per query


def test_a_chunk_that_fails_raises_and_returns_no_part(match_case, monkeypatch):
    case_data, evidence_id, conn, ids = match_case
    stand_in = _ConnWithoutGetlimit(conn, fail_at=2)
    monkeypatch.setattr(case_data, "_connect", lambda: stand_in)

    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        case_data.get_url_matches_batch(evidence_id, ids + list(range(10_000, 12_000)))
    assert len(stand_in.parameter_counts) == 2
