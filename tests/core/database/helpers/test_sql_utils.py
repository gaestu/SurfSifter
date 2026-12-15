"""Shared SQL helpers: LIKE escaping (issue #67), values safe to bind (issue #134), ids in chunks (issue #65)."""
import sqlite3

import pytest

from core.database.helpers import LIKE_ESCAPE_CHAR, bindable_record, bindable_value, escape_like
from core.database.helpers.sql_utils import FALLBACK_VARIABLE_LIMIT, id_chunks, variable_limit


@pytest.mark.parametrize(
    "value, expected",
    [
        ("plain", "plain"),
        ("50%", "50\\%"),
        ("a_b", "a\\_b"),
        ("a\\b", "a\\\\b"),
        ("\\%_", "\\\\\\%\\_"),
        ("", ""),
    ],
)
def test_escape_like_escapes_metacharacters(value, expected):
    assert escape_like(value) == expected


@pytest.mark.parametrize("needle", ["%", "_", "\\", "a%b", "a_b", "a\\b", "\\%"])
def test_escaped_pattern_matches_literally(needle):
    conn = sqlite3.connect(":memory:")
    haystack = ["a%b", "axb", "a_b", "a\\b", "x\\%y", "plain"]
    rows = [
        value
        for value in haystack
        if conn.execute(
            f"SELECT ? LIKE ? ESCAPE '{LIKE_ESCAPE_CHAR}'", (value, f"%{escape_like(needle)}%")
        ).fetchone()[0]
    ]
    assert rows == [value for value in haystack if needle.lower() in value.lower()]
    conn.close()


BIG = 123456789012345678901234567890


@pytest.mark.parametrize(
    "value",
    [None, True, 0, 2 ** 63 - 1, -(2 ** 63), 1.5, b"\x00\xff", "plain", "\u00e9\u4e2d"],
)
def test_bindable_value_keeps_what_sqlite_stores(value):
    assert bindable_value(value) is value


@pytest.mark.parametrize(
    "value, expected",
    [
        ("evil\ud800", "evil\\ud800"),
        ("k\udfff\u00e9", "k\\udfff\u00e9"),
        (BIG, str(BIG)),
        (2 ** 63, str(2 ** 63)),
        (-(2 ** 63) - 1, str(-(2 ** 63) - 1)),
        ({"a": 1}, '{"a": 1}'),
        (["x", 2], '["x", 2]'),
        ({"k\ud800": "v"}, '{"k\\ud800": "v"}'),
        ({(1, 2): "tuple key"}, "{(1, 2): 'tuple key'}"),
    ],
)
def test_bindable_value_turns_the_rest_into_text(value, expected):
    assert bindable_value(value) == expected


@pytest.mark.parametrize("value", ["evil\ud800", BIG, {"a": "\ud800"}, ["x"], object()])
def test_bindable_value_can_be_stored(value):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (v TEXT)")
    conn.execute("INSERT INTO t VALUES (?)", (bindable_value(value),))
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 1
    conn.close()


def test_bindable_record_makes_every_value_safe_and_keeps_the_input():
    record = {"email": "evil\ud800", "id": BIG, "count": 3}

    assert bindable_record(record) == {"email": "evil\\ud800", "id": str(BIG), "count": 3}
    assert record["id"] == BIG


# --- Ids in chunks below the parameter limit (issue #65) ---

needs_setlimit = pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "setlimit"), reason="Connection.setlimit needs Python 3.11"
)


class _ConnWithoutGetlimit:
    """A connection as Python 3.10 has it: no ``getlimit``."""

    def __init__(self, conn):
        self.execute = conn.execute


@needs_setlimit
def test_variable_limit_is_read_from_the_connection_at_each_call():
    conn = sqlite3.connect(":memory:")
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 7)
    assert variable_limit(conn) == 7
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 12)
    assert variable_limit(conn) == 12
    conn.close()


def test_variable_limit_without_getlimit_is_the_fallback():
    conn = sqlite3.connect(":memory:")
    assert variable_limit(_ConnWithoutGetlimit(conn)) == FALLBACK_VARIABLE_LIMIT
    # At most the lowest default of SQLite (999 before 3.32.0, 32,766 since)
    assert FALLBACK_VARIABLE_LIMIT <= 999
    conn.close()


@needs_setlimit
@pytest.mark.parametrize(
    "limit, other, sizes",
    [
        (12, 2, [10, 10, 5]),
        (27, 2, [25]),  # exactly the limit: one chunk
        (26, 2, [24, 1]),  # one below
        (28, 2, [25]),  # one above
        (2, 2, [1] * 25),  # no room for an id: still one per chunk
        (0, 1, [1] * 25),
    ],
)
def test_id_chunks_fill_the_limit_less_the_other_parameters(limit, other, sizes):
    conn = sqlite3.connect(":memory:")
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)
    ids = list(range(100, 125))
    chunks = list(id_chunks(conn, ids, other))
    assert [len(chunk) for chunk in chunks] == sizes
    assert [value for chunk in chunks for value in chunk] == ids
    conn.close()


def test_id_chunks_without_getlimit_stay_below_the_fallback():
    conn = sqlite3.connect(":memory:")
    ids = list(range(2500))
    chunks = list(id_chunks(_ConnWithoutGetlimit(conn), ids, 2))
    assert [len(chunk) for chunk in chunks] == [997, 997, 506]
    conn.close()


def test_id_chunks_of_no_ids_are_none():
    conn = sqlite3.connect(":memory:")
    assert list(id_chunks(conn, [], 2)) == []
    conn.close()
