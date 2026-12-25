"""IE INetCookies: the nine-line layout of the cookie files of Internet
Explorer. IE DOM Storage: the origin and the browser of an entry (#273).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from extractors.browser.ie_legacy import _ese_reader
from extractors.browser.ie_legacy.dom_storage.extractor import IEDOMStorageExtractor, _origin
from extractors.browser.ie_legacy.inetcookies import IEINetCookiesExtractor
from tests.fixtures.files_not_read import assert_tags_stay, not_read_run  # noqa: F401 - a fixture

CREATED = "2020-03-01T10:00:00+00:00"
EXPIRES = "2030-01-02T03:04:05+00:00"
SECURE, SESSION, HTTPONLY = 0x1, 0x2, 0x2000
SOURCE = "C:/Users/alice/AppData/Roaming/Microsoft/Windows/Cookies/{}"
PLACEHOLDER = "Cookies are no longer stored in files.  Please use Internet*Cookie* APIs to access cookies."

COLUMNS = "name, value, domain, path, expires_utc, creation_utc, is_secure, is_httponly, samesite"


def filetime_lines(iso: str) -> list[str]:
    seconds = int(datetime.fromisoformat(iso).astimezone(timezone.utc).timestamp())
    value = (seconds + 11_644_473_600) * 10_000_000
    return [str(value & 0xFFFFFFFF), str(value >> 32)]


def cookie(name="sid", value="abc", host="example.com/shop", flags=1024) -> str:
    return "\n".join(
        [name, value, host, str(flags), *filetime_lines(EXPIRES), *filetime_lines(CREATED), "*", ""]
    )


def row(name="sid", value="abc", domain="example.com", path="/shop", expires=EXPIRES, created=CREATED,
        secure=0, httponly=0):
    return (name, value, domain, path, expires, created, secure, httponly, None)


@pytest.fixture
def cookies(not_read_run):  # noqa: F811 - the fixture
    """The stored cookies of one file."""
    def ingest(content, name="alice@example[1].txt"):
        run = not_read_run(IEINetCookiesExtractor())
        (run.output_dir / "copy").mkdir(exist_ok=True)
        path = run.output_dir / "copy" / name
        path.write_bytes(content if isinstance(content, bytes) else content.encode())
        run.manifest({"extracted_path": f"copy/{name}", "logical_path": SOURCE.format(name), "browser": "ie"})
        run.ingest()
        ingest.run = run
        return run.rows(f"SELECT {COLUMNS} FROM cookies ORDER BY id")

    return ingest


@pytest.mark.parametrize("name", ["alice@example[1].txt", "ABCDEFGH.cookie"])
@pytest.mark.parametrize("line_end", ["\n", "\r\n"])
def test_all_cookies_of_a_file_with_their_times(cookies, name, line_end):
    text = cookie() + cookie("lang", "", "www.example.org/") + cookie("b", "2", "10.0.0.1/a/b/")
    assert cookies(text.replace("\n", line_end), name) == [
        row(), row("lang", "", "www.example.org", "/"), row("b", "2", "10.0.0.1", "/a/b/"),
    ]


@pytest.mark.parametrize("flags, secure, httponly", [
    (0, 0, 0), (SECURE, 1, 0), (HTTPONLY, 0, 1), (SECURE | HTTPONLY | 0x400, 1, 1),
    (SESSION, 0, 0), (0xFFFFFFFF, 1, 1),
])
def test_flags(cookies, flags, secure, httponly):
    assert cookies(cookie(flags=flags)) == [row(secure=secure, httponly=httponly)]


def test_a_name_or_value_that_looks_like_the_end_of_a_cookie(cookies):
    assert cookies(cookie("*", "*") + cookie("", " a b ") + cookie()) == [
        row("*", "*"), row("", " a b "), row(),
    ]


def test_cookie_of_a_local_page(cookies):
    text = cookie(host="~~local~~/C:\\Some Folder\\")
    assert cookies(text) == [row(domain="~~local~~", path="/C:\\Some Folder\\")]


@pytest.mark.parametrize("lines, expected", [
    (3, row(expires=None, created=None, secure=None, httponly=None)),
    (4, row(expires=None, created=None, secure=1, httponly=1)),
    (5, row(expires=None, created=None, secure=1, httponly=1)),
    (6, row(created=None, secure=1, httponly=1)),
    (8, row(secure=1, httponly=1)),
])
def test_cut_off_cookie_keeps_what_is_there(cookies, lines, expected):
    text = cookie() + "\n".join(cookie(flags=8193).split("\n")[:lines]) + "\n"
    assert cookies(text) == [row(), expected]


@pytest.mark.parametrize("text, expected", [
    ("sid\nabc\nexample.com/sh", row(path=None, expires=None, created=None, secure=None, httponly=None)),
    ("sid\nabc\nexample.com/shop\n819", row(expires=None, created=None, secure=None, httponly=None)),
    (cookie()[:-6], row(created=None)),
], ids=["path", "flags", "time"])
def test_a_line_that_is_cut_off_is_not_known(cookies, text, expected):
    """The flags 8193, cut to 819, would say Secure and not HttpOnly."""
    assert cookies(text) == [expected]


@pytest.mark.parametrize("name", ["a.txt", "a.cookie"])
@pytest.mark.parametrize("zeros", [1, 2, 401, 4096, 4097])
def test_zeros_at_the_end_cost_no_cookie(cookies, name, zeros):
    assert cookies(cookie().encode() + bytes(zeros), name) == [row()]


@pytest.mark.parametrize("blank", ["\n", "\n\n", "\r\n\n\n"])
@pytest.mark.parametrize("name", ["sid", ""])
def test_blank_lines_do_not_shift_the_fields(cookies, blank, name):
    text = cookie(name)
    assert cookies(blank + text + blank + text) == [row(name), row(name)]


@pytest.mark.parametrize("value", ["abc", "a/b"])
@pytest.mark.parametrize("end, known", [
    ("", {"path": None, "secure": None, "httponly": None}), ("\n", {"secure": None, "httponly": None}),
    ("\n\n", {"secure": None, "httponly": None}), ("\n1024\n", {}),
    ("\n10\0\0", {"secure": None, "httponly": None}),
], ids=["in the host line", "after it", "blank line after it", "after the flags", "in the flags, zeros"])
def test_blank_line_before_a_cookie_that_is_cut_off(cookies, value, end, known):
    text = f"\nsid\n{value}\nexample.com/shop{end}"
    assert cookies(text) == [row(value=value, **{"expires": None, "created": None, **known})]


def test_blank_line_before_a_short_part_and_a_whole_cookie(cookies):
    text = "\nshort\na/b\nexample.com/shop\n1024\n*\n" + cookie()
    assert cookies(text) == [row("short", "a/b", expires=None, created=None), row()]


@pytest.mark.parametrize("year", [1965, 2101, 9999])
def test_expiry_far_away(cookies, year):
    ticks = int((datetime(year, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
                 - datetime(1601, 1, 1, tzinfo=timezone.utc)).total_seconds()) * 10_000_000
    expiry = "\n".join([str(ticks & 0xFFFFFFFF), str(ticks >> 32)])
    text = cookie().replace("\n".join(filetime_lines(EXPIRES)), expiry)
    assert cookies(text) == [row(expires=f"{year}-12-31T23:59:59+00:00")]


@pytest.mark.parametrize("expiry", ["0\n0", "4294967295\n4294967295"], ids=["none", "after the year 9999"])
def test_expiry_that_is_no_time(cookies, expiry):
    assert cookies(cookie().replace("\n".join(filetime_lines(EXPIRES)), expiry)) == [row(expires=None)]


def test_end_of_a_cut_off_cookie_is_not_looked_for_in_the_next(cookies):
    short = "first\nv\nh1.example/\n0\n1\n2\n*\n"
    stored = cookies(short + cookie("second", "*"))
    assert [(item[0], item[2]) for item in stored] == [("first", "h1.example"), ("second", "example.com")]


@pytest.mark.parametrize("flags", ["", "-1", "yes", "4294967296", "9" * 5000, "\u0661"])
def test_flags_that_are_no_number_are_not_known(cookies, flags):
    assert cookies(cookie(flags=flags)) == [row(secure=None, httponly=None)]


def test_a_shorter_part_does_not_cost_the_next_cookie(cookies):
    short = "\n".join(cookie("short").split("\n")[:5]) + "\n*\n"
    assert cookies(short + cookie()) == [row("short", expires=None, created=None), row()]


@pytest.mark.parametrize("content", [
    b"", PLACEHOLDER.encode(), b"\x00" * 512, b"one\ntwo\n", b"a\nb\nno host here\n1\n2\n3\n4\n5\n*\n",
    b"buy\nmilk\nbread\n", b"buy\nmilk\nand/or\nbread\n",
    b"buy\nmilk\nand/or\nbread",
], ids=["empty", "placeholder", "zeros", "two lines", "no host", "list", "slash", "slash, no line end"])
@pytest.mark.parametrize("name", ["a.txt", "a.cookie"])
def test_no_cookie(cookies, content, name):
    assert cookies(content, name) == []


@pytest.mark.parametrize("extra", [b"", b"x"], ids=["odd or even", "the other"])
def test_a_byte_that_is_not_utf8_does_not_cost_the_file(cookies, extra):
    [stored] = cookies(cookie(value="VALUE").encode().replace(b"VALUE", b"caf\xe9" + extra))
    assert stored == row(value="caf\xe9" + extra.decode())


@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-le", "utf-8-sig"])
def test_other_encodings(cookies, encoding):
    assert cookies(cookie().encode(encoding)) == [row()]


@pytest.mark.parametrize("head", ["", "# x\n#\n#/\n", "# https://curl.se/docs/\n\n"])
def test_netscape_file_is_still_read(cookies, head):
    text = f"# Netscape HTTP Cookie File\n{head}.example.com\tTRUE\t/\tTRUE\t1900000000\tsid\tabc\n"
    assert cookies(text) == [
        (  # the format has no HttpOnly
            "sid", "abc", ".example.com", "/", "2030-03-17T17:46:40+00:00", None, 1, None, None,
        ),
    ]


def test_netscape_expiry_that_is_too_large(cookies):
    text = f"example.com\tTRUE\t/\tFALSE\t{'9' * 20}\tsid\tabc\n"
    assert cookies(text) == [("sid", "abc", "example.com", "/", None, None, 0, None, None)]


def test_tags_stay_on_cookies_of_an_earlier_version(cookies):
    cookies(cookie() + cookie("other"))
    assert_tags_stay(
        cookies.run, "cookie", "cookies",
        "expires_utc = NULL, creation_utc = NULL, is_secure = 0, is_httponly = 1, samesite = 'None'",
    )


# ---------------------------------------------------------------- DOM Storage

@pytest.mark.parametrize("url, origin", [
    ("DOMStore:http://www.example.com/", "http://www.example.com"),
    ("domstore:https://example.com:8443/a?b", "https://example.com:8443"),
    ("https://example.com/", "https://example.com"),
    ("DOMStore:example.com", "example.com"),
    ("DOMStore:about:blank", "about:blank"),
    ("DOMStore:http://[bad/", "http://[bad/"),
    (b"DOMStore:https://example.com/", "https://example.com"),
    (5, "5"),
])
def test_origin(url, origin):
    assert _origin(url) == origin


class _Reader:
    """A WebCache with one DOMStore container."""

    def __init__(self, path) -> None:
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        pass

    def get_containers(self, **kwargs):
        return [{"container_id": 5, "name": "DOMStore"}]

    def tables(self):
        return ["Container_5"]

    def read_table(self, *args, **kwargs):
        yield _ese_reader.ESERecord("Container_5", {"Url": "DOMStore:https://ds.example/", "Key": None})


@pytest.fixture
def dom_storage(not_read_run, monkeypatch):  # noqa: F811 - the fixture
    """A DOMStore file (as Internet Explorer writes it) and a WebCache."""
    module = "extractors.browser.ie_legacy.dom_storage.extractor"
    monkeypatch.setattr(f"{module}.WebCacheReader", _Reader)
    monkeypatch.setattr(f"{module}.check_ese_available", lambda: (True, "stand-in"))
    run = not_read_run(IEDOMStorageExtractor())
    webcache = run.output_dir.parent / "ie_webcache"
    webcache.mkdir()
    (webcache / "WebCacheV01.dat").write_bytes(b"")
    (webcache / "manifest.json").write_text(json.dumps({"files": [{
        "file_type": "database", "extracted_path": "WebCacheV01.dat", "user": "alice", "partition_index": 1,
        "browser": "ie_old_windows",
        "logical_path": "C:/Users/alice/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat",
    }]}))

    def ingest(browser, text):
        (run.output_dir / "a.xml").write_text(text)
        run.manifest({"extracted_path": "a.xml", "logical_path": "C:/DOMStore/a.xml", "browser": browser})
        return run.ingest()

    return ingest


@pytest.mark.parametrize("browser", ["ie", "ie_old_windows", "edge_legacy"])
@pytest.mark.parametrize("text", [
    '<root><item name="k" value="v" ltime="1" htime="2" /></root>', "k=v",
])
def test_entry_has_the_browser_of_its_file(dom_storage, browser, text):
    run = dom_storage(browser, text)
    assert run.rows("SELECT browser, key, value FROM local_storage WHERE source_path LIKE '%a.xml'") == [
        (browser, "k", "v"),
    ]


def test_webcache_entry_has_the_origin_of_the_website(dom_storage):
    run = dom_storage("ie", "<root></root>")
    assert run.rows("SELECT browser, origin, key FROM local_storage") == [
        ("ie_old_windows", "https://ds.example", "DOMStore:https://ds.example/"),
    ]


def test_tags_stay_on_storage_of_an_earlier_version(dom_storage):
    run = dom_storage("ie", '<root><item name="k" value="v" /></root>')
    assert_tags_stay(
        run, "local_storage", "local_storage",
        "origin = CASE WHEN origin = '' THEN '' ELSE 'domstore://' END, "
        "browser = CASE WHEN origin = '' THEN 'edge_legacy' ELSE 'ie' END",
    )
