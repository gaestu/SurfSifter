"""The URL export above the parameter limit of SQLite (issue #65).

The export asks for the tags and the matched lists of all exported URLs.
Each was one query with one placeholder per id, so an export of more URLs
than the parameter limit of SQLite less two failed with "too many SQL variables".
The limit is lowered on the evidence connection the export uses, instead
of writing more rows than the limit.
"""
from __future__ import annotations

import re
import sqlite3
from pathlib import Path
from typing import Dict, Iterable, List, Sequence

import pytest

from app.features.urls.models import UrlsTableModel
from core.database import insert_urls
from tests.fixtures.helpers import prepare_case_with_data

pytestmark = pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "setlimit"), reason="Connection.setlimit needs Python 3.11"
)

LABEL = "EVID"  # label of the evidence made by prepare_case_with_data
LOW_LIMIT = 10  # tags: 8 ids per query, matches: 9 ids per query


def _evidence_conn(case_data, evidence_id: int) -> sqlite3.Connection:
    """The evidence connection the export uses (cached per thread and file)."""
    conn = case_data.db_manager.get_evidence_conn(evidence_id, LABEL)
    with case_data._use_evidence_conn(evidence_id):
        assert case_data._connect() is conn
    return conn


# The two queries as they were before issue #65: one placeholder per id.
def _tags_in_one_query(conn, evidence_id: int, artifact_type: str, ids: Sequence[int]) -> Dict[int, str]:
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
        [evidence_id, artifact_type, *ids],
    ).fetchall()
    return {row["artifact_id"]: row["tags"] or "" for row in rows}


def _matches_in_one_query(conn, evidence_id: int, ids: Iterable[int]) -> Dict[int, str]:
    ids = list(ids)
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


def _export_as_before(case_data, evidence_id: int, path: Path, monkeypatch) -> bytes:
    """The export with the two queries of before issue #65 (the reference)."""
    conn = _evidence_conn(case_data, evidence_id)
    with monkeypatch.context() as patch:
        patch.setattr(
            case_data,
            "get_tag_strings_for_artifacts",
            lambda ev, kind, ids: _tags_in_one_query(conn, ev, kind, ids),
        )
        patch.setattr(
            case_data,
            "get_url_matches_batch",
            lambda ev, ids: _matches_in_one_query(conn, ev, ids),
        )
        _export(case_data, evidence_id, path)
    return path.read_bytes()


def _model(case_data, evidence_id: int) -> UrlsTableModel:
    """A model with its first page loaded.

    The page is smaller than the export, so the export prepares statements
    of its own: SQLite checks the limit when a statement is prepared, and
    the connection keeps prepared statements in its cache.
    """
    model = UrlsTableModel(case_data, page_size=5)
    model.set_evidence(evidence_id)
    return model


def _export(case_data, evidence_id: int, path: Path) -> bytes:
    _model(case_data, evidence_id).export_to_csv(path)
    return path.read_bytes()


def _url(number: int, first_seen, last_seen, url: str = "") -> dict:
    return {
        "url": url or f"https://site{number:02d}.example/page",
        "domain": f"site{number:02d}.example",
        "scheme": "https",
        "discovered_by": "regex",
        "first_seen_utc": first_seen,
        "last_seen_utc": last_seen,
        "source_path": "History",
    }


@pytest.fixture
def url_case(tmp_path):
    """An evidence with 41 URLs (one of prepare_case_with_data), tags and matched lists."""
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    conn = _evidence_conn(case_data, evidence_id)
    records: List[dict] = []
    for number in range(1, 37):
        # Timestamps out of id order: the sorted order mixes the ids
        day = (number * 7) % 28 + 1
        records.append(_url(number, f"2024-02-{day:02d}T10:00:00", f"2024-03-{day:02d}T10:00:00"))
    records += [
        _url(37, None, "2024-02-05T00:00:00"),  # NULL first seen: last seen counts
        _url(38, "", None),  # empty and NULL: sorted last
        _url(39, None, None),
        # Equal sort key as site01, and a URL that needs CSV quoting
        _url(40, "2024-02-08T10:00:00", None, url='https://q.example/a,"b"\nc'),
    ]
    with conn:
        insert_urls(conn, evidence_id, records)
        ids = [row[0] for row in conn.execute("SELECT id FROM urls ORDER BY id")]
        names = ["Zeta", "Alpha", "Mid", "Beta"]
        tag_ids = {}
        for name in names:
            tag_ids[name] = conn.execute(
                "INSERT INTO tags (evidence_id, name, name_normalized) VALUES (?, ?, ?)",
                (evidence_id, name, name.lower()),
            ).lastrowid
        # Several tags on one URL, in an order that is not the order of the
        # names or of the tag ids; tagged URLs in more than two chunks of the export
        tagged = {
            ids[1]: ["Mid", "Zeta", "Alpha"],
            ids[9]: ["Beta", "Alpha"],
            ids[20]: ["Alpha"],
            ids[30]: ["Zeta", "Beta", "Mid", "Alpha"],
            ids[38]: ["Beta", "Zeta"],
            ids[39]: ["Mid", "Alpha"],
        }
        for url_id, tag_names in tagged.items():
            for name in tag_names:
                conn.execute(
                    "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id) "
                    "VALUES (?, ?, 'url', ?)",
                    (tag_ids[name], evidence_id, url_id),
                )
        # Several lists matched by one URL, one list twice
        matched = {
            ids[3]: ["ListC", "ListA", "ListC"],
            ids[14]: ["ListB"],
            ids[25]: ["ListB", "ListA", "ListD"],
            ids[36]: ["ListA", "ListC"],
            ids[39]: ["ListD", "ListB"],
        }
        for url_id, lists in matched.items():
            for name in lists:
                conn.execute(
                    "INSERT INTO url_matches (evidence_id, url_id, list_name, match_type) VALUES (?, ?, ?, 'exact')",
                    (evidence_id, url_id, name),
                )
    return case_data, evidence_id


def _ids_per_query(statements: List[str], marker: str) -> List[List[int]]:
    """The ids of each traced query that contains ``marker``, in the order run."""
    found = []
    for statement in statements:
        if marker in statement:
            in_list = re.search(r"IN \(([\d,\s]+)\)", statement).group(1)
            found.append([int(value) for value in in_list.split(",")])
    return found


def test_export_above_the_limit_is_the_file_of_the_single_query(url_case, tmp_path, monkeypatch):
    case_data, evidence_id = url_case
    conn = _evidence_conn(case_data, evidence_id)
    ids = [row[0] for row in conn.execute("SELECT id FROM urls")]
    assert len(ids) == 41
    original = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)

    # The lowered limit holds on the connection the export uses: the single
    # query fails there. Checked before the reference export, which leaves
    # its statements prepared in the statement cache of the connection (the
    # limit is checked when a statement is prepared).
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, LOW_LIMIT)
    try:
        with pytest.raises(sqlite3.OperationalError, match="too many SQL variables"):
            _tags_in_one_query(conn, evidence_id, "url", ids)
        with pytest.raises(sqlite3.OperationalError, match="too many SQL variables"):
            _matches_in_one_query(conn, evidence_id, ids)
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)

    expected = _export_as_before(case_data, evidence_id, tmp_path / "before.csv", monkeypatch)

    # The data can show a difference: joined cells, quoting, empty cells
    text = expected.decode("utf-8")
    assert '"Mid, Zeta, Alpha"' in text
    assert '"Zeta, Beta, Mid, Alpha"' in text
    assert '"ListC,ListA"' in text
    assert '"ListB,ListA,ListD"' in text
    assert '"https://q.example/a,""b""\nc"' in text
    assert text.count("\r\n") == 42  # header and 41 URLs (one of prepare_case_with_data)

    model = _model(case_data, evidence_id)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, LOW_LIMIT)
    try:
        statements: List[str] = []
        conn.set_trace_callback(statements.append)
        try:
            model.export_to_csv(tmp_path / "chunked.csv")
        finally:
            conn.set_trace_callback(None)
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)

    assert (tmp_path / "chunked.csv").read_bytes() == expected

    tag_chunks = _ids_per_query(statements, "GROUP_CONCAT(t.name")
    match_chunks = _ids_per_query(statements, "GROUP_CONCAT(DISTINCT list_name)")
    # 41 ids: chunks of 8 (two other parameters) and of 9 (one other parameter)
    assert [len(chunk) for chunk in tag_chunks] == [8, 8, 8, 8, 8, 1]
    assert [len(chunk) for chunk in match_chunks] == [9, 9, 9, 9, 5]
    assert sorted(sum(tag_chunks, [])) == sorted(ids)
    assert sorted(sum(match_chunks, [])) == sorted(ids)
    # Tagged and matched URLs are asked for in more than two chunks
    tagged = {row[0] for row in conn.execute("SELECT artifact_id FROM tag_associations")}
    matched = {row[0] for row in conn.execute("SELECT url_id FROM url_matches")}
    assert sum(1 for chunk in tag_chunks if tagged & set(chunk)) >= 3
    assert sum(1 for chunk in match_chunks if matched & set(chunk)) >= 3


def test_export_below_the_limit_is_the_file_of_the_single_query(url_case, tmp_path, monkeypatch):
    case_data, evidence_id = url_case
    expected = _export_as_before(case_data, evidence_id, tmp_path / "before.csv", monkeypatch)

    assert _export(case_data, evidence_id, tmp_path / "now.csv") == expected


def test_export_of_no_urls_is_the_file_of_before(tmp_path, monkeypatch):
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    conn = _evidence_conn(case_data, evidence_id)
    with conn:
        conn.execute("DELETE FROM urls")
    expected = _export_as_before(case_data, evidence_id, tmp_path / "before.csv", monkeypatch)
    original = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, LOW_LIMIT)
    try:
        exported = _export(case_data, evidence_id, tmp_path / "now.csv")
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)

    assert exported == expected
    assert exported.count(b"\r\n") == 1  # the header only


def test_a_chunk_query_that_fails_writes_no_file(url_case, tmp_path):
    """As before: the error reaches the caller and no file is made."""
    case_data, evidence_id = url_case
    conn = _evidence_conn(case_data, evidence_id)
    model = _model(case_data, evidence_id)
    # Below the two other parameters of the tag query: every tag query fails
    original = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 2)
    output = tmp_path / "failed.csv"
    try:
        with pytest.raises(sqlite3.OperationalError, match="too many SQL variables"):
            model.export_to_csv(output)
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, original)
    assert not output.exists()
