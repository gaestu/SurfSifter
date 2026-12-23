"""Safari Cookies: the file is read cookie by cookie, and what cannot be read
is reported (#258)."""
from __future__ import annotations

import io
import math
import random
import struct
import time
import tracemalloc
from datetime import datetime, timezone
from pathlib import Path

import binarycookies
import pytest
from binarycookies.models import Cookie, Flag

from core.database.helpers.tags import insert_tag, insert_tag_association
from extractors._shared.unread_parts import PartNotRead, UnreadParts
from extractors.browser.safari._parsers import parse_cookies
from extractors.browser.safari.cookies import SafariCookiesExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    not_read_run,
)

SOURCE = "Users/{}/Library/Cookies/Cookies.binarycookies"
ALICE, BOB = SOURCE.format("alice"), SOURCE.format("bob")
WHAT = "Safari Cookies"
CREATED = 700_000_000.0
CREATED_ISO = "2023-03-08T20:26:40+00:00"
EXPIRES_ISO = "2023-03-09T20:26:40+00:00"
HEADER = 56


def _cookie(name=b"n", value=b"v", domain=b".a.example", path=b"/", *, flags=0, size=None,
            expires=CREATED + 86400, created=CREATED, offsets=None) -> bytes:
    """A cookie as Safari writes it; ``offsets`` replaces those of domain,
    name, path and value by their place."""
    texts, places = b"", []
    for text in (domain, name, path, value):
        places.append(HEADER + len(texts))
        texts += text + b"\0"
    for place, offset in (offsets or {}).items():
        places[place] = offset
    length = HEADER + len(texts) if size is None else size
    return struct.pack("<I4xI4x4I8x2d", length, flags, *places, expires, created) + texts


def _page(*cookies: bytes, count=None, offsets=None, signature=b"\0\0\1\0", footer=b"\0\0\0\0") -> bytes:
    places, place = [], 8 + 4 * len(cookies) + 4
    for cookie in cookies:
        places.append(place)
        place += len(cookie)
    for index, offset in (offsets or {}).items():
        places[index] = offset
    return (signature + struct.pack(f"<{len(cookies) + 1}I", len(cookies) if count is None else count, *places)
            + footer + b"".join(cookies))


def _file(*pages: bytes, count=None, sizes=None) -> bytes:
    lengths = [len(page) for page in pages]
    for index, size in (sizes or {}).items():
        lengths[index] = size
    return (b"cook" + struct.pack(f">{len(pages) + 1}I", len(pages) if count is None else count, *lengths)
            + b"".join(pages) + b"\0\0\0\x4b\x07\x17\x20\x05")


def _named(*numbers: int) -> list[bytes]:
    return [_cookie(name=b"n%d" % number, domain=b".d%d.example" % number) for number in numbers]


def _read(tmp_path: Path, data: bytes) -> tuple[list, list[str]]:
    """The names that are read, and the reasons."""
    path = tmp_path / "Cookies.binarycookies"
    path.write_bytes(data)
    unread = UnreadParts(WHAT, ALICE, path)
    return [cookie.name for cookie in parse_cookies(path, unread=unread)], unread.reasons


# ------------------------------------------------------------ the reader

def test_the_values_of_a_cookie(tmp_path) -> None:
    path = tmp_path / "c"
    path.write_bytes(_file(_page(_cookie(b"sid", b"abc=1; x", b".a.example", b"/app", flags=5))))

    [cookie] = parse_cookies(path)

    assert (cookie.domain, cookie.name, cookie.value, cookie.path) == (".a.example", "sid", "abc=1; x", "/app")
    assert (cookie.creation_time_utc, cookie.expires_utc) == (CREATED_ISO, EXPIRES_ISO)
    assert (cookie.is_secure, cookie.is_httponly) == (True, True)


@pytest.mark.parametrize("flags, secure, httponly", [
    (0, False, False), (1, True, False), (4, False, True), (5, True, True),
    # Other bits do not hide the two; the library gave neither for these
    (0x09, True, False), (0x2C, False, True), (0xFFFFFFFF, True, True), (0x3A, False, False),
])
def test_flags_are_bits(tmp_path, flags, secure, httponly) -> None:
    path = tmp_path / "c"
    path.write_bytes(_file(_page(_cookie(flags=flags))))
    [cookie] = parse_cookies(path)
    assert (cookie.is_secure, cookie.is_httponly) == (secure, httponly)


def test_utf8_is_read(tmp_path) -> None:
    path = tmp_path / "c"
    path.write_bytes(_file(_page(_cookie("grüße".encode(), "日本 €".encode(), "bücher.example".encode()))))
    [cookie] = parse_cookies(path)
    assert (cookie.name, cookie.value, cookie.domain) == ("grüße", "日本 €", "bücher.example")


@pytest.mark.parametrize("data", [
    _file(), _file(_page()), _file(_page(), _page()), binarycookies.dumps([]),
], ids=["no-page", "empty-page", "empty-pages", "library"])
def test_a_file_without_a_cookie(tmp_path, data) -> None:
    assert _read(tmp_path, data) == ([], [])


@pytest.mark.parametrize("data, reason", [
    (b"", "the file is empty"),
    (b"coo", "does not begin with the signature"),
    (b"SQLite format 3\0" + b"\0" * 100, "does not begin with the signature"),
    (b"cook\0\0", "ends inside its header"),
    (b"cook\0\0\0\x01", "names 1 page"),
    (_file(_page(*_named(1)), count=0xFFFFFFFF), "names 4294967295 page"),
])
def test_a_file_that_is_no_cookie_file(tmp_path, data, reason) -> None:
    with pytest.raises(PartNotRead, match=reason):
        _read(tmp_path, data)


THREE = _named(1, 2, 3)
OFFSETS = [8 + 4 * 3 + 4 + sum(map(len, THREE[:index])) for index in range(3)]


@pytest.mark.parametrize("data, names, reasons", [
    # Texts
    (_file(_page(THREE[0], _cookie(name=b"caf\xe9"), THREE[2])), ["n1", "n3"],
     ["cookies: 1 cookie(s) not read, the first: UnicodeDecodeError: 'utf-8' codec can't decode byte 0xe9"]),
    (_file(_page(THREE[0], _cookie(domain=b"\xff"), THREE[2])), ["n1", "n3"], ["cookies: 1 cookie(s) not read"]),
    (_file(_page(THREE[0], _cookie(b"n2", b"caf\xe9"), THREE[2])), ["n1", "n2", "n3"],
     ["cookies: 1 value(s) of kept cookie(s) not read, the first: UnicodeDecodeError"]),
    (_file(_page(THREE[0], _cookie(b"n2", path=b"/\xe9"), THREE[2])), ["n1", "n2", "n3"], ["cookies: 1 value(s)"]),
    # Offsets of the texts
    (_file(_page(THREE[0], _cookie(offsets={0: 9999}), THREE[2])), ["n1", "n3"], ["the domain of a cookie begins at"]),
    (_file(_page(THREE[0], _cookie(offsets={1: 0xFFFFFFFF}), THREE[2])), ["n1", "n3"], ["the name of a cookie begins"]),
    (_file(_page(THREE[0], _cookie(offsets={1: 0}), THREE[2])), ["n1", "n3"], ["begins at offset 0, outside"]),
    (_file(_page(THREE[0], _cookie(b"n2", offsets={3: 9999}), THREE[2])), ["n1", "n2", "n3"], ["the value of a"]),
    # Sizes of a cookie
    (_file(_page(THREE[0], _cookie(b"n2", size=0xFFFFFFFF), THREE[2])), ["n1", "n2", "n3"], []),
    (_file(_page(THREE[0], _cookie(size=0), THREE[2])), ["n1", "n3"], ["a cookie of 0 bytes is smaller"]),
    (_file(_page(THREE[0], _cookie(size=HEADER), THREE[2])), ["n1", "n3"], ["the domain of a cookie"]),
    (_file(_page(THREE[0], _cookie(b"n2", b"value", size=HEADER + 18), THREE[2])), ["n1", "n2", "n3"],
     ["the value of a cookie has no end"]),
    # A size that reaches into the next cookie: no text of that one is taken
    (_file(_page(_cookie(b"n1", size=200, offsets={3: len(_cookie(b"n1")) + HEADER + 12}), *THREE[1:])),
     ["n1", "n2", "n3"], ["the value of a cookie begins at offset"]),
    # Offsets of the cookies
    (_file(_page(*THREE, offsets={1: 0})), ["n1", "n3"], ["a cookie at offset 0 is not in page 1"]),
    (_file(_page(*THREE, offsets={1: 0xFFFFFFFF})), ["n1", "n3"], ["is not in page 1"]),
    (_file(_page(*THREE, offsets={1: 12})), ["n1", "n3"], ["cookies: 1 cookie(s) not read"]),
    (_file(_page(*THREE, offsets={1: OFFSETS[0]})), ["n1", "n3"], ["is named twice in page 1"]),
    (_file(_page(*THREE, offsets={0: OFFSETS[0] + 4})), ["n2", "n3"], ["cookies: 1 cookie(s) not read"]),
    # Count of the cookies
    (_file(_page(*THREE, count=0xFFFFFFFF)), ["n1", "n2", "n3"], [
        "page 1 not read in full: it names 4294967295 cookie(s), its list ends after 4", "cookies: 1 cookie(s)"]),
    (_file(_page(*THREE, count=1)), ["n1"], ["page 1 not read in full: its list goes on after the 1 cookie(s)"]),
    (_file(_page(*THREE, count=0)), [], ["page 1 not read: its list goes on after the 0 cookie(s)"]),
    # Pages
    (_file(_page(*THREE), b"\0\0\1"), ["n1", "n2", "n3"], ["pages: 1 page(s) not read, the first: page 2 has 3 bytes"]),
    (_file(b"\1\2\3\4\0\0\0\0", _page(*THREE)), ["n1", "n2", "n3"], ["page 1 begins with 01020304"]),
    (_file(_page(*THREE), _page(*_named(4)), count=1), [], ["cookies: 60 cookie(s)", "page 1 not read in full"]),
    (_file(_page(*THREE), _page(*_named(4)), sizes={1: 0xFFFFFFFF}), ["n1", "n2", "n3", "n4"],
     ["pages: 1 page(s) not read, the first: the file ends"]),
], ids=[
    "name", "domain", "value", "path", "offset-domain", "offset-name", "offset-in-header", "offset-value",
    "size-huge", "size-0", "size-header", "size-short", "size-into-the-next", "cookie-offset-0", "cookie-offset-huge",
    "cookie-offset-in-list", "cookie-offset-twice", "cookie-offset-inside", "count-huge", "count-1", "count-0",
    "page-short", "page-signature", "page-count", "page-size",
])
def test_damage_costs_only_what_it_hits(tmp_path, data, names, reasons) -> None:
    read, found = _read(tmp_path, data)
    assert read == names
    assert len(found) == len(reasons), found
    for reason in reasons:
        assert any(reason in text for text in found), found


def test_more_pages_than_the_file_names(tmp_path) -> None:
    data = _file(_page(*THREE))[:-8] + _page(*_named(4))
    names, reasons = _read(tmp_path, data)
    assert names == ["n1", "n2", "n3"]
    assert reasons == ["pages not read in full: another page follows the 1 page(s) the file names"]


@pytest.mark.parametrize("data", [
    _file(_page(*THREE), count=0), _file(_page(*THREE), _page(*_named(4)), count=0),
], ids=["one-page", "two-pages"])
def test_a_page_count_of_zero_with_pages(tmp_path, data) -> None:
    names, [reason] = _read(tmp_path, data)
    assert names == []
    assert reason == f"pages not read: the file names no page, but {len(data) - 8} bytes follow"


def test_what_follows_the_footer_is_no_page(tmp_path) -> None:
    assert _read(tmp_path, _file() + b"bplist00" + b"\1" * 100) == ([], [])


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf, 1e300, -1e12, 3e11])
def test_a_time_that_is_none(tmp_path, value) -> None:
    path = tmp_path / "c"
    path.write_bytes(_file(_page(_cookie(b"n1", expires=value), *_named(2))))
    unread = UnreadParts(WHAT, ALICE, path)
    first, second = parse_cookies(path, unread=unread)
    assert (first.expires_utc, first.creation_time_utc, second.expires_utc) == (None, CREATED_ISO, EXPIRES_ISO)
    [reason] = unread.reasons
    assert reason.startswith("cookies: 1 value(s) of kept cookie(s) not read, the first: the expiry of a cookie is no")


def test_a_file_that_is_cut_off_at_any_place(tmp_path) -> None:
    """Every cookie that is whole is read, and the cut is always reported."""
    data = _file(_page(*_named(1, 2)), _page(*_named(3, 4)))
    whole, reasons = _read(tmp_path, data)
    assert (whole, reasons) == (["n1", "n2", "n3", "n4"], [])
    ends = [data.index(cookie) + len(cookie) for cookie in _named(1, 2, 3, 4)]
    for length in range(16, len(data) - 8):
        names, reasons = _read(tmp_path, data[:length])
        expected = [f"n{index + 1}" for index, end in enumerate(ends) if end <= length]
        assert names[:len(expected)] == expected, length
        assert len(names) <= len(expected) + 1
        assert reasons, length


def test_without_the_collector_the_parser_is_strict(tmp_path) -> None:
    path = tmp_path / "c"
    path.write_bytes(_file(_page(*_named(1), _cookie(b"\xff"))))
    with pytest.raises(PartNotRead, match="1 cookie"):
        parse_cookies(path)


@pytest.mark.parametrize("data", [
    # Each offset names a cookie that begins 60 bytes after the one before
    # and whose value goes to the end of the page
    _page(*[_cookie(b"", b"", b"", b"", size=0xFFFFFFFF, offsets={3: 200_000 - index * 60})
            for index in range(2_000)]) + b"x" * 200_000 + b"\0",
    # No text of the page has an end
    _page(*[struct.pack("<I4xI4x4I8x2d", 0xFFFFFFFF, 0, *[HEADER] * 4, 0.0, 0.0).replace(b"\0", b"\1")
            for _ in range(2_000)]) + b"x" * 200_000,
    _page(count=0xFFFFFFFF) + b"\1" * 400_000,
], ids=["one-long-value", "no-end", "count"])
def test_cookies_that_lie_in_each_other_take_no_time_or_memory(tmp_path, data) -> None:
    tracemalloc.start()
    started = time.monotonic()
    _names, reasons = _read(tmp_path, _file(data))
    seconds, (_, peak) = time.monotonic() - started, tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert reasons
    assert seconds < 10 and peak < 60 * len(data)


def test_random_damage_ends_in_a_result_or_a_report(tmp_path) -> None:
    """Any bytes: no other error than ``PartNotRead``."""
    source = random.Random(258)
    data = _file(_page(*_named(1, 2, 3)), _page(*_named(4, 5)))
    path = tmp_path / "c"
    for _ in range(3_000):
        damaged = bytearray(data)
        for _ in range(source.randint(1, 6)):
            damaged[source.randrange(4, len(data))] = source.choice((0, 1, 0x7F, 0xFF, source.randrange(256)))
        path.write_bytes(damaged)
        try:
            parse_cookies(path, unread=UnreadParts(WHAT, ALICE, path))
        except PartNotRead:
            pass


def _row(cookie) -> tuple:
    return (cookie.domain, cookie.name, cookie.value, cookie.path, cookie.expires, cookie.creation_time,
            cookie.is_secure, cookie.is_httponly)


def _library_rows(data: bytes) -> list[tuple]:
    return [
        (cookie.url, cookie.name, cookie.value, cookie.path or "/", cookie.expiry_datetime, cookie.create_datetime,
         "Secure" in cookie.flag.value, "HttpOnly" in cookie.flag.value)
        for cookie in binarycookies.loads(io.BytesIO(data))
    ]


def test_the_result_is_that_of_the_library(tmp_path) -> None:
    """On files both can read: ASCII, the flags 0, 1, 4 and 5, any time."""
    source = random.Random(2580)
    letters = "".join(map(chr, range(32, 127)))

    def text(longest: int) -> str:
        return "".join(source.choices(letters, k=source.randint(0, longest)))

    path = tmp_path / "c"
    for _ in range(60):
        pages = [
            _page(*[
                _cookie(text(20).encode(), text(300).encode(), text(30).encode(), text(10).encode(),
                        flags=source.choice((0, 1, 4, 5)), expires=source.uniform(-1e9, 2e11),
                        created=source.uniform(0, 8e8))
                for _ in range(source.randint(1, 12))
            ])
            for _ in range(source.randint(1, 5))
        ]
        path.write_bytes(_file(*pages))
        assert [_row(cookie) for cookie in parse_cookies(path)] == _library_rows(path.read_bytes())


def test_a_file_the_library_wrote(tmp_path) -> None:
    moment = datetime(2026, 1, 1, tzinfo=timezone.utc)
    path = tmp_path / "c"
    path.write_bytes(binarycookies.dumps([
        Cookie(name=f"n{index}", value="v" * index, url=".a.example", path="/", create_datetime=moment,
               expiry_datetime=moment, flag=flag)
        for index, flag in enumerate((Flag.UNKNOWN, Flag.SECURE, Flag.HTTPONLY, Flag.SECURE_HTTPONLY))
    ]))
    assert [_row(cookie) for cookie in parse_cookies(path)] == _library_rows(path.read_bytes())


# ------------------------------------------------------------ the extractor

def _entry(copy: Path, source: str) -> dict:
    return {"local_path": str(copy), "source_path": source, "artifact_type": "cookies", "browser": "safari"}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(SafariCookiesExtractor())
    run.copy = run.output_dir / "alice_Cookies.binarycookies"
    run.manifest(_entry(run.copy, ALICE))
    return run


def _names(run) -> list:
    return run.values("SELECT name FROM cookies")


TEN = _named(*range(10))


def test_a_file_that_is_read_in_full(run) -> None:
    run.copy.write_bytes(_file(_page(*TEN[:6]), _page(*TEN[6:])))
    run.ingest().assert_success(ALICE)
    assert _names(run) == [f"n{number}" for number in range(10)]


def test_a_file_without_a_cookie_is_a_success(run) -> None:
    """The log said that the library may not be installed."""
    run.copy.write_bytes(_file(_page()))
    run.ingest().assert_success(ALICE)
    assert _names(run) == []


def test_one_cookie_of_ten_that_cannot_be_read(run) -> None:
    """It cost the whole file, and the run ended ``success``."""
    run.copy.write_bytes(_file(_page(*TEN[:4], _cookie(b"caf\xe9"), *TEN[5:])))
    run.ingest().assert_partial(
        WHAT, ALICE, run.copy,
        "cookies: 1 cookie(s) not read, the first: UnicodeDecodeError: 'utf-8' codec can't decode byte 0xe9"
        " in position 3: unexpected end of data",
    )
    assert _names(run) == [f"n{number}" for number in range(10) if number != 4]


def test_a_value_that_cannot_be_read_keeps_the_cookie(run) -> None:
    run.copy.write_bytes(_file(_page(TEN[0], _cookie(b"n1", b"\xff"))))
    run.ingest()
    assert run.rows("SELECT name, value, path FROM cookies ORDER BY name") == [("n0", "v", "/"), ("n1", None, "/")]
    assert run.statuses == ("partial", "partial")


@pytest.mark.parametrize("data, note", [
    (b"", "the file is empty"),
    (b"\0" * 100, "signature"),
    (_file(_page(_cookie(b"\xff"))), "1 cookie(s) not read"),
])
def test_nothing_read_is_an_error(run, data, note) -> None:
    run.copy.write_bytes(data)
    run.ingest().assert_file_failed(ALICE, run.copy, note)
    assert _names(run) == []


def test_one_file_does_not_cost_the_other(run) -> None:
    second = run.output_dir / "bob_Cookies.binarycookies"
    second.write_bytes(b"no cookies")
    run.copy.write_bytes(_file(_page(*TEN)))
    run.manifest(_entry(second, BOB), _entry(run.copy, ALICE))
    run.ingest()
    assert len(_names(run)) == 10
    assert run.inventory[ALICE] == ("ok", None) and run.inventory[BOB][0] == "error"
    assert run.statuses == ("partial", "partial")


def test_the_url_of_a_domain_has_no_last_seen(run) -> None:
    """It was the expiry of the cookie."""
    run.copy.write_bytes(_file(_page(_cookie(domain=b".a.example"))))
    run.ingest()
    assert run.rows("SELECT url, first_seen_utc, last_seen_utc FROM urls") == [("https://a.example/", CREATED_ISO, None)]
    assert run.rows("SELECT expires_utc FROM cookies") == [(EXPIRES_ISO,)]


def test_a_cookie_without_a_creation_time_does_not_stand_for_its_domain(run) -> None:
    run.copy.write_bytes(_file(_page(_cookie(created=math.nan), _cookie(b"m"), _cookie(domain=b"b.example", created=math.nan))))
    run.ingest()
    assert run.rows("SELECT url, first_seen_utc FROM urls ORDER BY url") == [
        ("https://a.example/", CREATED_ISO), ("https://b.example/", None),
    ]


def test_a_tag_stays_on_the_url_of_a_domain(run) -> None:
    """A row of an earlier version has the expiry as last seen."""
    run.copy.write_bytes(_file(_page(_cookie(domain=b".a.example"))))
    run.ingest()
    evidence_id = run.case_context.evidence_id
    run.evidence_db.execute("UPDATE urls SET last_seen_utc = ?", (EXPIRES_ISO,))
    [url_id] = run.values("SELECT id FROM urls")
    insert_tag_association(run.evidence_db, insert_tag(run.evidence_db, evidence_id, "seen"), evidence_id, "url", url_id)
    run.evidence_db.commit()

    run.ingest()

    assert run.rows("SELECT u.last_seen_utc FROM urls u JOIN tag_associations t ON t.artifact_id = u.id") == [(None,)]


def test_the_texts_of_the_evidence_stay_on_one_line(run) -> None:
    source = SOURCE.format(f"alice\n{FORGED}\x1b[31m")
    run.copy.write_bytes(_file(_page(TEN[0], _cookie(b"\xff"))))
    run.manifest(_entry(run.copy, source))
    assert_one_line_in_every_log(run, "1 cookie(s) not read")
