"""Shared SQL helpers: LIKE escaping (issue #67), values safe to bind (issue #134)."""
import sqlite3

import pytest

from core.database.helpers import LIKE_ESCAPE_CHAR, bindable_record, bindable_value, escape_like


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
