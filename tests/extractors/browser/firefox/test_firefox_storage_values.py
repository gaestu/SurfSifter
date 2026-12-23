"""Values of Firefox Local Storage as Firefox stores them: Snappy, UTF-8 and
UTF-16, and the columns of older versions (#233)."""
from __future__ import annotations

import time
import tracemalloc
from pathlib import Path

import pytest

from extractors._shared import unread_parts
from extractors._shared.unread_parts import TextLimit, UnreadParts
from extractors.browser.firefox.storage._parsers import parse_modern_localstorage, parse_webappsstore
from extractors.browser.firefox.storage._snappy import decompress
from tests.fixtures.files_not_read import execute
from tests.fixtures.firefox_storage_files import (
    ORIGIN, copy, data_sqlite, data_sqlite_4, literal, snappy, varint, webappsstore,
)

LOC = {"logical_path": "p/storage/default/https+++a.example/ls/data.sqlite", "origin": ORIGIN}


def _read(path: Path, parse=parse_modern_localstorage) -> dict:
    """Key -> record; nothing may be unread."""
    unread = UnreadParts("Firefox Local Storage", "x", path)
    records = {record["key"]: record for record, _value in parse(path, LOC, "run", 4096, unread=unread)}
    assert unread.reasons == []
    return records


# ------------------------------------------------------------ Snappy

@pytest.mark.parametrize("data", [b"", b"a", b"x" * 60, b"y" * 61, b"z" * 300, bytes(range(256)) * 300])
def test_bytes_without_a_copy(data: bytes) -> None:
    assert decompress(snappy(data), TextLimit()) == data


@pytest.mark.parametrize("element, expected", [
    (copy(3, 9), b"abcabcabcabc"),                                    # overlaps what it writes
    (bytes([(4 - 4) << 2 | 1, 3]), b"abcabca"),                       # offset of 11 bits
    (bytes([(5 - 1) << 2 | 3]) + (2).to_bytes(4, "little"), b"abcbcbcb"),  # offset of 32 bits
])
def test_the_three_kinds_of_copy(element: bytes, expected: bytes) -> None:
    assert decompress(varint(len(expected)) + literal(b"abc") + element, TextLimit()) == expected


def test_the_upper_bits_of_an_offset() -> None:
    data = bytes(range(256)) * 2
    element = bytes([(1 << 5) | (4 - 4) << 2 | 1, 44])  # 256 + 44 back
    assert decompress(varint(516) + literal(data) + element, TextLimit()) == data + data[212:216]


@pytest.mark.parametrize("value, reason", [
    (b"", "it gives no size"),
    (b"\xff" * 6, "it gives no size"),
    (varint(3) + literal(b"abc")[:-1], "it ends too early"),
    (varint(9) + literal(b"abc") + copy(3, 6)[:-1], "it ends too early"),
    (varint(3) + b"\xf0", "it ends too early"),
    (varint(4) + literal(b"abc"), "it gives 3 bytes, not 4"),
    (varint(2) + literal(b"abc"), "it gives 3 bytes, not 2"),
    (varint(3), "it gives 0 bytes, not 3"),
    (varint(7) + literal(b"abc") + copy(4, 4), "it copies from outside"),
    (varint(7) + literal(b"abc") + copy(0, 4), "it copies from outside"),
    (varint(4) + copy(1, 4), "it copies from outside"),
])
def test_a_damaged_value(value: bytes, reason: str) -> None:
    with pytest.raises(ValueError, match=reason):
        decompress(value, TextLimit())


def test_every_cut_and_every_changed_byte_gives_a_value_or_a_value_error() -> None:
    good = varint(19) + literal(b"abcdefg") + copy(7, 10) + literal(b"hi")
    assert decompress(good, TextLimit()) == b"abcdefgabcdefgabchi"
    changed = [good[:end] for end in range(len(good))] + [
        good[:at] + bytes([byte]) + good[at + 1:] for at in range(len(good)) for byte in range(256)]
    for value in changed:
        try:
            decompress(value, TextLimit())
        except ValueError:
            pass


def test_the_size_is_counted_before_anything_is_decompressed(monkeypatch) -> None:
    """A copy makes 64 bytes of 3: 3 MB from a value of 150 kB."""
    monkeypatch.setattr(unread_parts, "_MIN_TEXT_LIMIT", 1_000_000)
    count = 50_000
    value = varint(1 + 64 * count) + literal(b"x") + copy(1, 64) * count
    tracemalloc.start()
    try:
        with pytest.raises(ValueError, match="together more than"):
            decompress(value, TextLimit())
        _now, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 100_000


def test_a_size_that_is_not_true_takes_no_memory() -> None:
    tracemalloc.start()
    try:
        with pytest.raises(ValueError, match="not 4294967295"):
            decompress(varint(2**32 - 1) + literal(b"abc"), TextLimit())
        _now, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1_000_000


def test_many_small_values_count_together(tmp_path: Path) -> None:
    """40,000 values of 98 bytes that give 1,985 each (79 MB): each is short
    for ``TextLimit``, together they are above the limit."""
    value = varint(1 + 64 * 31) + literal(b"x") + copy(1, 64) * 31
    path = data_sqlite(tmp_path / "data.sqlite", [(f"k{n}", value, 1985, 1, 1) for n in range(40_000)])
    unread = UnreadParts("Firefox Local Storage", "x", path)
    start = time.monotonic()
    empty = sum(record["value"] is None for record, _ in parse_modern_localstorage(path, LOC, "run", 10, unread=unread))
    assert time.monotonic() - start < 30
    assert empty == 40_000 - 64 * 1024 * 1024 // 1985
    assert "together more than" in unread.reasons[0]


# ------------------------------------------------------------ texts

def test_utf8_and_utf16(tmp_path: Path) -> None:
    text = "Grüße 🙂"
    half = "a\ud83d"
    records = _read(data_sqlite(tmp_path / "data.sqlite", [
        ("utf8", text.encode(), 8, 1, 0),
        ("utf8 snappy", snappy(text.encode()), 8, 1, 1),
        ("utf16", half.encode("utf-16-le", "surrogatepass"), 2, 0, 0),
        ("utf16 snappy", snappy(half.encode("utf-16-le", "surrogatepass")), 2, 0, 1),
        ("empty", "", 0, 1, 0),
    ]))
    assert {key: (record["value"], record["value_size"], record["notes"]) for key, record in records.items()} == {
        "utf8": (text, 16, None), "utf8 snappy": (text, 16, "compression=1"),
        "utf16": ("a\\ud83d", 4, None), "utf16 snappy": ("a\\ud83d", 4, "compression=1"),
        "empty": ("", 0, None),
    }
    assert records["empty"]["value_type"] == "empty"


def test_the_type_is_that_of_the_whole_value(tmp_path: Path) -> None:
    text = '{"a": "' + "x" * 5_000 + '"}'
    [record] = _read(data_sqlite(tmp_path / "data.sqlite", [("k", text.encode())])).values()
    assert record["value_type"] == "json" and record["value"] == text[:4096]


def test_the_columns_of_firefox_68(tmp_path: Path) -> None:
    """dom/localstorage/ActorsParent.cpp of Firefox 68 to 95: a compressed
    value was bound as a text, so SQLite gives it the type TEXT."""
    text = "Grüße aus Bern, " * 4
    records = _read(data_sqlite_4(tmp_path / "data.sqlite", [
        ("plain", "v\x001", 3, 0), ("packed", snappy(text.encode()), len(text), 1)]))
    assert [(r["value"], r["value_size"], r["notes"]) for r in records.values()] == [
        ("v\x001", 6, None), (text, 2 * len(text), "compression=1")]


def test_a_database_upgraded_from_version_4(tmp_path: Path) -> None:
    """The upgrade copies the values as they are: they keep the type TEXT."""
    path = data_sqlite(tmp_path / "data.sqlite")
    execute(path, f"INSERT INTO data VALUES ('a', 3, 1, 0, 0, 'abc'),"
                  f" ('b', 18, 1, 1, 0, CAST(X'{snappy(b'a text of the page').hex()}' AS TEXT))")
    assert [record["value"] for record in _read(path).values()] == ["abc", "a text of the page"]


def test_a_database_in_utf16(tmp_path: Path) -> None:
    path = tmp_path / "webappsstore.sqlite"
    execute(path, "PRAGMA encoding = 'UTF-16le'; CREATE TABLE webappsstore2 (scope TEXT, key TEXT, value TEXT);"
                  "INSERT INTO webappsstore2 VALUES ('elpmaxe.a.:https:443', 'k', 'Grüße')")
    [record] = _read(path, parse_webappsstore).values()
    assert (record["origin"], record["value"]) == (ORIGIN, "Grüße")


def test_a_value_after_a_nul(tmp_path: Path) -> None:
    [record] = _read(webappsstore(tmp_path / "w.sqlite", [("k", "a\x00b")]), parse_webappsstore).values()
    assert record["value"] == "a\x00b"
