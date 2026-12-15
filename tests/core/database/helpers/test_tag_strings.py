"""
Tests for the Tags-column helpers get_artifact_tags_str() and
get_tag_strings_for_artifacts(): only tags of the evidence count, the
definition of the "Untagged" filters (issues #72, #73); more ids than the
parameter limit of SQLite (issue #65).
"""
from __future__ import annotations

import sqlite3

import pytest

from core.database import DatabaseManager
from core.database.helpers.tags import get_artifact_tags_str, get_tag_strings_for_artifacts

EVIDENCE_ID = 1
OTHER_EVIDENCE_ID = 2


@pytest.fixture
def evidence_db(tmp_path):
    case_path = tmp_path / "test_case"
    case_path.mkdir()
    case_db_path = case_path / "CASE-2025-001_surfsifter.sqlite"
    case_conn = sqlite3.connect(case_db_path)
    case_conn.execute(
        "CREATE TABLE IF NOT EXISTS evidences (id INTEGER PRIMARY KEY, label TEXT NOT NULL, "
        "source_path TEXT NOT NULL, evidence_slug TEXT NOT NULL)"
    )
    case_conn.execute(
        "INSERT INTO evidences (id, label, source_path, evidence_slug) VALUES (1, 'EV-001', '/test.E01', 'ev-001')"
    )
    case_conn.commit()
    case_conn.close()

    db_manager = DatabaseManager(case_path, case_db_path=case_db_path)
    conn = db_manager.get_evidence_conn(1, label="EV-001")
    conn.row_factory = sqlite3.Row
    yield conn
    db_manager.close_all()


def _tag(conn, name: str, evidence_id: int = EVIDENCE_ID) -> int:
    return conn.execute(
        "INSERT INTO tags (evidence_id, name, name_normalized) VALUES (?, ?, ?)",
        (evidence_id, name, name.lower()),
    ).lastrowid


def _associate(conn, tag_id: int, artifact_id: int, evidence_id: int = EVIDENCE_ID) -> None:
    conn.execute(
        "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id) VALUES (?, ?, 'file_list', ?)",
        (tag_id, evidence_id, artifact_id),
    )


def test_tags_of_another_evidence_do_not_count(evidence_db):
    conn = evidence_db
    own = _tag(conn, "Relevant")
    foreign = _tag(conn, "Foreign", OTHER_EVIDENCE_ID)
    _associate(conn, own, 1)
    _associate(conn, foreign, 1)  # this evidence's association, other evidence's tag
    _associate(conn, foreign, 2)
    _associate(conn, own, 3, OTHER_EVIDENCE_ID)  # association of the other evidence
    conn.commit()

    assert get_artifact_tags_str(conn, EVIDENCE_ID, "file_list", 1) == "Relevant"
    assert get_artifact_tags_str(conn, EVIDENCE_ID, "file_list", 2) == ""
    assert get_artifact_tags_str(conn, EVIDENCE_ID, "file_list", 3) == ""
    assert get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", [1, 2, 3]) == {1: "Relevant"}


def test_several_tags_are_joined(evidence_db):
    conn = evidence_db
    for name in ("A", "B"):
        _associate(conn, _tag(conn, name), 5)
    conn.commit()

    assert sorted(get_artifact_tags_str(conn, EVIDENCE_ID, "file_list", 5).split(", ")) == ["A", "B"]
    assert sorted(get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", [5])[5].split(", ")) == ["A", "B"]


# --- More ids than the parameter limit of SQLite (issue #65) ---

needs_setlimit = pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "setlimit"), reason="Connection.setlimit needs Python 3.11"
)

TAG_QUERY_MARK = "GROUP_CONCAT(t.name"


def _tags_in_one_query(conn, ids):
    """The query as it was before issue #65: one placeholder per id."""
    placeholders = ",".join("?" for _ in ids)
    rows = conn.execute(
        f"""
        SELECT ta.artifact_id, GROUP_CONCAT(t.name, ', ') AS tags
        FROM tag_associations ta
        JOIN tags t ON ta.tag_id = t.id
        WHERE ta.evidence_id = ?
          AND ta.artifact_type = ?
          AND ta.artifact_id IN ({placeholders})
          AND t.evidence_id = ta.evidence_id
        GROUP BY ta.artifact_id
        """,
        [EVIDENCE_ID, "file_list", *ids],
    ).fetchall()
    return {row["artifact_id"]: row["tags"] or "" for row in rows}


def _tag_artifacts(conn, count: int) -> None:
    """``count`` artifacts; every third has several tags, in an order of its own."""
    names = ["Zeta", "Alpha", "Mid", "Beta"]
    tag_ids = [_tag(conn, name) for name in names]
    for artifact_id in range(1, count + 1):
        if artifact_id % 3 == 0:
            continue
        chosen = [tag_ids[(artifact_id + step) % 4] for step in range(artifact_id % 4 + 1)]
        for tag_id in reversed(chosen):
            _associate(conn, tag_id, artifact_id)
    conn.commit()


def _traced(conn, call):
    statements = []
    conn.set_trace_callback(statements.append)
    try:
        result = call()
    finally:
        conn.set_trace_callback(None)
    return result, [s for s in statements if TAG_QUERY_MARK in s]


@needs_setlimit
def test_more_ids_than_the_limit_give_the_mapping_of_one_query(evidence_db):
    conn = evidence_db
    _tag_artifacts(conn, 30)
    ids = list(range(30, 0, -1)) + [99]  # not in id order, one without tags
    expected = _tags_in_one_query(conn, ids)
    assert any(", " in tags for tags in expected.values())

    original = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 10)
    try:
        result, queries = _traced(
            conn, lambda: get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", ids)
        )
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)

    assert result == expected
    assert len(queries) == 4  # 31 ids, 8 per query


@needs_setlimit
@pytest.mark.parametrize("limit, queries", [(8, 1), (7, 2), (9, 1)])
def test_limit_at_below_and_above_the_number_of_parameters(evidence_db, limit, queries):
    """Six ids and the two other parameters make eight."""
    conn = evidence_db
    _tag_artifacts(conn, 6)
    ids = [1, 2, 3, 4, 5, 6]
    expected = _tags_in_one_query(conn, ids)

    original = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)
    try:
        result, run = _traced(
            conn, lambda: get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", ids)
        )
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)

    assert result == expected
    assert len(run) == queries


@needs_setlimit
def test_no_ids_ask_nothing(evidence_db):
    conn = evidence_db
    result, run = _traced(conn, lambda: get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", []))
    assert result == {}
    assert run == []


@needs_setlimit
def test_ids_twice_and_input_that_is_no_list(evidence_db):
    conn = evidence_db
    _tag_artifacts(conn, 12)
    ids = list(range(1, 13))
    expected = _tags_in_one_query(conn, ids)

    original = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 5)
    try:
        # The same id in two chunks
        assert get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", ids + ids) == expected
        assert get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", tuple(ids)) == expected
        assert get_tag_strings_for_artifacts(conn, EVIDENCE_ID, "file_list", range(1, 13)) == expected
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)


class _ConnWithoutGetlimit:
    """A connection as Python 3.10 has it (no ``getlimit``); records the queries."""

    def __init__(self, conn, fail_at: int = 0):
        self._conn = conn
        self._fail_at = fail_at
        self.parameter_counts = []

    def execute(self, sql, params=()):
        self.parameter_counts.append(len(params))
        if len(self.parameter_counts) == self._fail_at:
            raise sqlite3.OperationalError("disk I/O error")
        return self._conn.execute(sql, params)


def test_without_getlimit_the_chunks_stay_below_the_fallback(evidence_db):
    conn = evidence_db
    _tag_artifacts(conn, 30)
    ids = list(range(1, 2501))
    expected = _tags_in_one_query(conn, ids)

    stand_in = _ConnWithoutGetlimit(conn)
    assert get_tag_strings_for_artifacts(stand_in, EVIDENCE_ID, "file_list", ids) == expected
    assert stand_in.parameter_counts == [999, 999, 508]  # 2,500 ids, 997 per query


def test_a_chunk_that_fails_raises_and_returns_no_part(evidence_db):
    conn = evidence_db
    _tag_artifacts(conn, 30)
    stand_in = _ConnWithoutGetlimit(conn, fail_at=2)

    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        get_tag_strings_for_artifacts(stand_in, EVIDENCE_ID, "file_list", list(range(1, 2001)))
    assert len(stand_in.parameter_counts) == 2
