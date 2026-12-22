"""Which rows belong to an extractor, by the text in ``discovered_by`` (#132).

Extractors write their name, or ``<name>:<version>:<run>``. The names are
compared as text: a longer name, another case and the characters ``%``,
``_`` and ``\\`` do not match by accident. The ingestion frame decides with
this condition which rows an ingestion replaces.
"""
from __future__ import annotations

import pytest

from core.database.helpers.generic import discovered_by_condition

OWN = ["ie_history", "ie_history:v0.4.0-beta:run_a"]
OTHERS = [
    "",
    "IE_HISTORY:v0.4.0-beta:run_a",
    "ie_cache_metadata:v0.4.0-beta:run_a",
    "ie_historyx:v0.4.0-beta:run_a",
    "xie_history:v0.4.0-beta:run_a",
]


def _matching(conn, values, names) -> list:
    conn.executemany(
        "INSERT INTO urls (evidence_id, url, discovered_by) VALUES (1, 'https://a.example/', ?)",
        [(value,) for value in values],
    )
    sql, params = discovered_by_condition(names)
    return sorted(
        row[0] for row in conn.execute(f"SELECT discovered_by FROM urls WHERE evidence_id = 1{sql}", params)
    )


def test_only_the_rows_of_the_named_extractor_match(evidence_db):
    assert _matching(evidence_db, OWN + OTHERS, ["ie_history"]) == OWN


def test_several_names(evidence_db):
    names = ("ie_history", "ie_cache_metadata", "ie_history")

    assert _matching(evidence_db, OWN + OTHERS, names) == ["ie_cache_metadata:v0.4.0-beta:run_a", *OWN]


@pytest.mark.parametrize("name, expected", [("a_c", "a_c:1"), ("a%", "a%:1"), ("a\\_c", "a\\_c:1")])
def test_names_are_not_patterns(evidence_db, name, expected):
    values = ("a_c:1", "abc:1", "a%:1", "axyz:1", "a\\_c:1", "a\\bc:1")

    assert _matching(evidence_db, values, [name]) == [expected]


def test_a_row_without_an_extractor_belongs_to_nobody(evidence_db):
    evidence_db.execute(
        "INSERT INTO bookmarks (evidence_id, browser, url, run_id, source_path, discovered_by) "
        "VALUES (1, 'chrome', 'https://a.example/', 'r', '/p', NULL)"
    )
    sql, params = discovered_by_condition(["ie_history"])

    assert evidence_db.execute(f"SELECT COUNT(*) FROM bookmarks WHERE evidence_id = 1{sql}", params).fetchone()[0] == 0


def test_condition_is_parameterised():
    sql, params = discovered_by_condition(["a'b", "c"])

    assert "a'b" not in sql
    assert params == ["a'b", "a'b:", "a'b:", "c", "c:", "c:"]


def test_condition_needs_a_name():
    with pytest.raises(ValueError):
        discovered_by_condition([])
