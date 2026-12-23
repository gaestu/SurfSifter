"""The pieces that read a JSON file entry by entry (``unread_json``, #233)."""
from __future__ import annotations

import json

import pytest

from extractors._shared.unread_json import (
    JsonEntry,
    json_type,
    list_at,
    load_json_object,
    object_at,
    part_at,
    read_entries,
)
from extractors._shared.unread_parts import PartNotRead, UnreadParts

WEBKIT = 13_300_000_000_000_000
WEBKIT_ISO = "2022-06-18T04:26:40+00:00"


@pytest.fixture
def unread():
    return UnreadParts("What", "source", "copy")


@pytest.mark.parametrize("value, name", [
    (None, "null"), (True, "true or false"), (0, "a number"), (1.5, "a number"),
    ("", "a text"), ([], "a list"), ({}, "an object"),
])
def test_the_types_are_named_as_in_json(value, name):
    assert json_type(value) == name


class TestLoad:
    def test_an_object(self, tmp_path):
        path = tmp_path / "file"
        path.write_bytes(b'{"a": "\xff"}')
        assert load_json_object(path) == {"a": "\ufffd"}
        with pytest.raises(UnicodeDecodeError):
            load_json_object(path, errors="strict")

    def test_something_else(self, tmp_path):
        path = tmp_path / "file"
        path.write_text("[1]")
        with pytest.raises(PartNotRead, match="^the content of the file is a list, not an object$"):
            load_json_object(path)

    @pytest.mark.parametrize("content", [b"", b"{", b"\x00" * 50])
    def test_no_json(self, tmp_path, content):
        path = tmp_path / "file"
        path.write_bytes(content)
        with pytest.raises(json.JSONDecodeError):
            load_json_object(path)


class TestPaths:
    DATA = {"a": {"b": {"c": 1}, "list": [1], "null": None}, "text": "x"}

    def test_found(self):
        assert object_at(self.DATA, "a", "b") == {"c": 1}
        assert list_at(self.DATA, "a", "list") == [1]

    @pytest.mark.parametrize("keys", [("z",), ("a", "z"), ("z", "b"), ("a", "null"), ("a", "null", "b")])
    def test_not_there_or_null_is_empty(self, keys):
        assert object_at(self.DATA, *keys) == {}
        assert list_at(self.DATA, *keys) == []

    def test_another_type_is_named_with_its_path(self):
        with pytest.raises(PartNotRead, match=r"^a\.list is a list, not an object$"):
            object_at(self.DATA, "a", "list", "deeper")
        with pytest.raises(PartNotRead, match="^text is a text, not an object$"):
            list_at(self.DATA, "text", "b")
        with pytest.raises(PartNotRead, match=r"^a\.b is an object, not a list$"):
            list_at(self.DATA, "a", "b")

    def test_a_part_of_another_type_is_added_and_empty(self, unread):
        assert part_at(object_at, self.DATA, "a", "b", part="b", unread=unread) == {"c": 1}
        assert not unread
        assert part_at(object_at, self.DATA, "a", "list", part="things", unread=unread) == {}
        assert part_at(list_at, self.DATA, "a", "b", part="others", unread=unread) == []
        assert unread.reasons == [
            "things not read: a.list is a list, not an object", "others not read: a.b is an object, not a list",
        ]
        with pytest.raises(PartNotRead):
            part_at(list_at, self.DATA, "a", "b", part="others", unread=None)


class TestJsonEntry:
    @pytest.mark.parametrize("method, value, expected", [
        ("text", "x", "x"), ("text", "", ""),
        ("number", 0, 0), ("number", 1.5, 1.5), ("number", -(1 << 63), -(1 << 63)),
        ("flag", True, True), ("flag", 0, False), ("flag", 1.0, True),
        ("integer", 5, 5), ("integer", "5", 5), ("integer", 5.0, 5), ("integer", "", None),
        ("webkit_iso", str(WEBKIT), WEBKIT_ISO), ("webkit_iso", WEBKIT, WEBKIT_ISO),
        ("webkit_iso", "0", None),
        ("decimal", 1.5, 1.5), ("decimal", 2, 2.0), ("decimal", "1.5", 1.5),
        ("value", {"a": [1]}, {"a": [1]}), ("list", [1, "x"], [1, "x"]),
    ])
    def test_a_value_that_can_be_used(self, method, value, expected):
        entry = JsonEntry({"v": value})
        assert getattr(entry, method)("v") == expected
        assert entry.errors == []

    @pytest.mark.parametrize("method", ["text", "number", "decimal", "flag", "integer", "value", "webkit_time", "webkit_iso"])
    def test_absent_or_null_is_no_fault(self, method):
        entry = JsonEntry({"null": None})
        assert getattr(entry, method)("null") is None
        assert getattr(entry, method)("absent") is None
        assert entry.errors == []

    def test_a_list_that_is_not_there_is_empty(self):
        entry = JsonEntry({"null": None, "text": "x"})
        assert (entry.list("null"), entry.list("absent"), entry.errors) == ([], [], [])
        assert entry.list("text") == []
        assert [str(error) for error in entry.errors] == ["text is a text, not a list"]

    @pytest.mark.parametrize("depth, usable", [(99, True), (100, False), (5000, False)])
    def test_a_value_nested_too_deeply_cannot_be_used(self, depth, usable):
        value = json.loads('{"a": ' * depth + "[]" + "}" * depth)
        entry = JsonEntry({"v": value})
        assert entry.value("v") == (value if usable else None)
        assert [str(error) for error in entry.errors] == (
            [] if usable else ["v: it is nested deeper than 100 levels"]
        )

    def test_the_errors_are_handed_over(self, unread):
        entry = JsonEntry({"a": 5, "b": 6})
        entry.hand_over(unread, "things")
        assert not unread
        entry.text("a"), entry.text("b")
        entry.hand_over(unread, "things", "thing(s)")
        assert unread.reasons == [
            "things: 2 value(s) of kept thing(s) not read, the first: TypeError: a is a number, not a text"
        ]
        with pytest.raises(PartNotRead, match="^a value of things could not be read: a is a number, not a text$"):
            entry.hand_over(None, "things")

    @pytest.mark.parametrize("method, value, reason", [
        ("text", 5, "v is a number, not a text"),
        ("number", "5", "v is a text, not a number"),
        ("number", True, "v is true or false, not a number"),
        ("number", 1 << 63, "v: the number has more than 64 bits"),
        ("number", float("inf"), "v: inf is no number"),
        ("number", float("nan"), "v: nan is no number"),
        ("decimal", "soon", "v is a text, not a number"),
        ("decimal", "nan", "v: nan is no number"),
        ("decimal", [], "v is a list, not a number"),
        ("flag", 2, "v is a number, not true or false"),
        ("flag", "true", "v is a text, not true or false"),
        ("integer", [1], "v is a list, not an integer"),
        ("integer", False, "v is true or false, not an integer"),
        ("integer", "soon", "v: the value is no integer"),
        ("integer", float("inf"), "v: the value is no integer"),
        ("integer", str(1 << 63), "v: the number has more than 64 bits"),
        ("webkit_iso", "soon", "v: the value is no integer"),
    ])
    def test_a_value_that_cannot_be_used(self, method, value, reason):
        entry = JsonEntry({"v": value})
        assert getattr(entry, method)("v") is None
        assert [str(error) for error in entry.errors] == [reason]

    def test_an_object_inside_shares_the_errors_and_names_its_path(self):
        entry = JsonEntry({"setting": {"score": "x"}})
        inner = entry.object("setting")
        assert inner.number("score") is None
        assert [str(error) for error in entry.errors] == ["setting.score is a text, not a number"]
        assert entry.object("absent").data == {}
        with pytest.raises(PartNotRead, match="^setting.score is a text, not an object$"):
            inner.object("score")


class TestReadEntries:
    ENTRIES = {"good": {"n": 1}, "bad": 5, "side": {"n": "x"}, "other": {"skip": True}, "last": {"n": 2}}

    @staticmethod
    def _record(key, entry):
        return None if "skip" in entry else (key, entry.number("n"))

    def test_only_what_cannot_be_used_is_left_out(self, unread):
        records = read_entries(self.ENTRIES.items(), self._record, part="things", unread=unread)
        assert records == [("good", 1), ("side", None), ("last", 2)]
        assert unread.reasons == [
            "things: 1 record(s) not read, the first: the entry is a number, not an object",
            "things: 1 value(s) of kept record(s) not read, the first: TypeError: n is a text, not a number",
        ]

    def test_a_bad_value_of_an_entry_without_a_record_is_counted(self, unread):
        def record(key, entry):
            entry.number("n")

        assert read_entries(enumerate([{"n": "x"}]), record, part="things", unread=unread) == []
        assert unread.reasons == ["things: 1 value(s) of kept record(s) not read, the first: TypeError: n is a text, not a number"]

    def test_what_the_conversion_raises_costs_only_the_entry(self, unread):
        def record(key, entry):
            return 1 / entry.number("n")

        assert read_entries(enumerate([{"n": 0}, {"n": 2}]), record, part="things", unit="thing(s)", unread=unread) == [0.5]
        [reason] = unread.reasons
        assert reason.startswith("things: 1 thing(s) not read, the first: ZeroDivisionError")

    @pytest.mark.parametrize("entry, reason", [
        (5, "the entry is a number, not an object"), ({"n": "x"}, "n is a text, not a number"),
    ])
    def test_without_the_collector_the_first_one_is_raised(self, entry, reason):
        with pytest.raises(PartNotRead, match=reason):
            read_entries([("key", entry)], self._record, part="things")
