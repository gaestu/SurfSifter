"""Firefox Cache says what of the cache could not be read (#233, step 3c)."""
from __future__ import annotations

import gzip
import json
import struct
import zlib
from pathlib import Path

import pytest
import zstandard

from extractors.browser.firefox.cache import CacheFirefoxExtractor, image_carver
from extractors.browser.firefox.cache import ingestion as cache_ingestion
from extractors._shared import unread_parts
from extractors._shared.extraction_warnings import WARNINGS_PER_FILE
from tests.extractors.browser.firefox.test_cache_deleted import (
    CACHE2,
    CACHE_DIR,
    entry_bytes,
    entry_name,
    entry_path,
    manifest_entry,
    png_bytes,
)
from tests.fixtures.cache2.generate_fixtures import create_cache2_entry
from tests.fixtures.files_not_read import (  # noqa: F401
    FORGED,
    RUN_ID,
    assert_one_line_in_every_log,
    not_read_run,
)

URLS = "SELECT url FROM urls"
GOOD = [f":http://example.com/good{n}.js" for n in range(3)]
GOOD_URLS = [key[1:] for key in GOOD]
PICTURE_KEY = ":http://example.com/logo.png"
PICTURE = f"{CACHE2}/entries/{entry_name(PICTURE_KEY)}".lstrip("/")


class CacheRun:
    """A run of Firefox Cache whose files are given as path -> content."""

    def __init__(self, run) -> None:
        self.run = run
        self.folder = run.output_dir / RUN_ID
        self.folder.mkdir()
        self.entries: list[dict] = []

    def add(self, path: str, content: bytes, **extra) -> str:
        copy = f"{len(self.entries)}_{Path(path).name.replace(':', '_')[:60]}"
        (self.folder / copy).write_bytes(content)
        self.entries.append({**manifest_entry(path, **extra), "extracted_path": copy})
        return path.lstrip("/")

    def add_good(self) -> None:
        for key in GOOD:
            self.add(entry_path(key), entry_bytes(key))

    def write_manifest(self) -> None:
        (self.folder / "manifest.json").write_text(
            json.dumps({"status": "ok", "run_id": RUN_ID, "files": self.entries})
        )

    def ingest(self):
        self.write_manifest()
        return self.run.ingest()

    def copy_of(self, path: str) -> Path:
        [name] = [entry["extracted_path"] for entry in self.entries if entry["source_path"] == path]
        return self.folder / name


@pytest.fixture
def cache(not_read_run) -> CacheRun:  # noqa: F811
    return CacheRun(not_read_run(CacheFirefoxExtractor()))


def damaged(name: str) -> str:
    return f"{CACHE_DIR}/{name * 40}"


def picture_entry(body: bytes, encoding: str = "", content_type: str = "image/png", length: int | None = None) -> bytes:
    head = f"HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\n"
    if encoding:
        head += f"Content-Encoding: {encoding}\r\n"
    if length is not None:
        head += f"Content-Length: {length}\r\n"
    return create_cache2_entry(body=body, cache_key=PICTURE_KEY, elements={"response-head": head})


def assert_no_fault(run) -> None:
    assert run.run_log_warnings == [] and run.log.errors == [] and run.processing_log == []
    assert run.statuses == ("success", "success")
    assert run.result.counts["failed_files"] == 0


# ------------------------------------------------------------ entries

ENCRYPTED = b"\x5a" * 200 + struct.pack(">II", 4, 0x80000000 | 40)


@pytest.mark.parametrize("content, reason", [
    (b"ab", "too small for a cache entry"),
    (b"\0" * 4 + struct.pack(">I", 3) + b"\0" * 4096, "the entry has no key"),
    (b"\0" * 4096, "the version of the entry (0)"),
    (b"garbage " * 100, "beyond the end of the file"),
    (entry_bytes(":http://example.com/x.js")[-40:], "too small for the header"),
    (b"\0" * 4 + struct.pack(">I", 2) + b"\0" * 20 + struct.pack(">II", 9999, 0) + b"\0" * 8, "the key (9999 bytes) goes beyond the end"),
    (ENCRYPTED, "the entry is encrypted"),
    (b"\0" * 4 + struct.pack(">8I", 3, 1, 0, 0, 0, 0, 40, 0) + b"\0" * 60, "the key (40 bytes) has zeros in it"),
    (entry_bytes(":http://example.com/long/x.js").replace(b"ng/x.js", b"\0" * 7), "the key (29 bytes) has zeros in it"),
    (entry_bytes(":http://example.com/x.js").replace(b"x.js\0", b"x.js!"), "the key does not end after"),
    (create_cache2_entry(body=b"x", cache_key=":http://example.com/x.js", version=335544320), "is none of Firefox"),
], ids=lambda value: value if isinstance(value, str) else "")
def test_entry_that_cannot_be_read(cache, content, reason):
    """The others are ingested; the file has the reason in the Browser
    Inventory, and the run is no success."""
    cache.add_good()
    path = cache.add(damaged("A"), content)

    run = cache.ingest()

    assert run.values(URLS) == GOOD_URLS
    status, note = run.inventory[path]
    assert status == "error" and note.startswith("cache entry not read: ") and reason in note
    assert [state for other, state in run.inventory.items() if other != path] == [("ok", None)] * 3
    line = f"Firefox Cache: 1 cache file(s) could not be ingested: {path} ({note})"
    assert run.log.errors == [line]
    assert run.processing_log == [f"ERROR {line}"]
    assert run.statuses == ("partial", "partial")
    assert (run.result.counts["entries_parsed"], run.result.counts["failed_files"]) == (3, 1)


def test_many_entries_give_one_line(cache):
    cache.add_good()
    paths = [cache.add(damaged(name), b"\0" * 64) for name in "0123456789"]

    run = cache.ingest()

    [line] = run.log.errors
    assert "10 cache file(s)" in line and line.endswith("; and 5 more")
    assert [path in line for path in paths] == [True] * 5 + [False] * 5
    assert run.processing_log == [f"ERROR {line}"]
    assert run.run_log_warnings == []
    assert {run.inventory[path][0] for path in paths} == {"error"}
    assert run.result.counts["failed_files"] == 10


def test_rows_of_an_earlier_run_stay_when_nothing_can_be_read(cache):
    cache.add_good()
    cache.ingest()
    for entry in cache.entries:
        (cache.folder / entry["extracted_path"]).write_bytes(b"\0" * 64)

    run = cache.ingest()

    assert run.result.status == "error"
    assert run.values(URLS) == GOOD_URLS


def test_names_of_the_evidence_stay_on_one_line(cache):
    cache.add_good()
    cache.add(f"/x\n{FORGED}\x1b[31m/cache2/entries/{'B' * 40}", b"\0" * 64)
    cache.write_manifest()

    assert_one_line_in_every_log(cache.run, "could not be ingested")


def test_what_is_no_fault(cache):
    """An empty file, an internal key, a body that is no picture, a recovered
    file of other content, the copy of an alternate data stream."""
    cache.add_good()
    empty = cache.add(damaged("A"), b"")
    internal = cache.add(damaged("B"), entry_bytes(":about:home"))
    recovered = cache.add(damaged("C"), b"\0" * 64, deleted=True, content_check="not_checked")
    stream = cache.add(f"{entry_path(GOOD[0])}:Zone.Identifier", b"[ZoneTransfer]\r\nZoneId=3\r\n")
    page = cache.add(PICTURE, picture_entry(b"<html>404</html>" * 100))

    run = cache.ingest()

    assert_no_fault(run)
    assert run.values(URLS) == sorted([*GOOD_URLS, PICTURE_KEY[1:]])
    assert run.inventory[internal] == run.inventory[page] == ("ok", None)
    assert run.inventory[empty] == ("ok", "the file is empty")
    assert run.inventory[recovered] == ("ok", "the recovered file holds no cache entry")
    assert run.inventory[stream] == ("ok", "an alternate data stream, no cache entry")
    # The three that are no entry are not counted as read
    assert run.result.counts["entries_parsed"] == 5


@pytest.mark.parametrize("code", ["2x0", "99999999999999999999"])
def test_status_code_that_cannot_be_read(cache, code):
    """The second one is a number SQLite cannot store: it ended the whole
    ingestion."""
    cache.add_good()
    key = ":http://example.com/odd.js"
    path = cache.add(entry_path(key), create_cache2_entry(
        body=b"x", cache_key=key, elements={"response-head": f"HTTP/1.1 {code} OK\r\nContent-Type: text/css\r\n"},
    ))

    run = cache.ingest()

    assert run.rows(f"SELECT response_code, content_type FROM urls WHERE url = '{key[1:]}'") == [(None, "text/css")]
    note = f"response head: 1 value(s) of kept cache entry not read, the first: the status code is '{code}'"
    assert run.inventory[path] == ("partial", note)
    line = f"Firefox Cache: 1 cache file(s) were not read in full: {path} ({note})"
    assert run.run_log_warnings == [line] and run.processing_log == [f"WARNING {line}"]
    assert run.statuses == ("partial", "partial")


@pytest.mark.parametrize("header", ["Date", "Last-Modified"])
@pytest.mark.parametrize("value", [
    "Thu, 01 Jan 99999999999999999999999 12:00:00 GMT", "Thu, 01 Jan 2026 12:00:00 +99999999999999999",
])
def test_date_of_the_server_does_not_cost_the_address(cache, header, value):
    key = ":http://example.com/odd.js"
    cache.add(entry_path(key), create_cache2_entry(
        body=b"x", cache_key=key, elements={"response-head": f"HTTP/1.1 200 OK\r\n{header}: {value}\r\n"},
    ))

    run = cache.ingest()

    assert_no_fault(run)
    assert run.values(URLS) == [key[1:]]


@pytest.mark.parametrize("lost, note", [
    (b"\0" * 30, "metadata: 1 value(s) of kept cache entry not read, the first: its last 30 byte(s) are"),
    (b"HTTP/2\r\n\0", "response head: 1 value(s) of kept cache entry not read, the first: the status line is 'HTTP/2'"),
], ids=["zeros", "no status code"])
def test_metadata_that_is_lost(cache, lost, note):
    """The address stays; the response head is gone, and that is said."""
    cache.add_good()
    key = ":http://example.com/lost.js"
    whole = create_cache2_entry(body=b"x", cache_key=key, elements={"response-head": "@"})
    path = cache.add(entry_path(key), whole.replace(b"@\0", lost if lost[0] else lost + b"\0"))

    run = cache.ingest()

    assert key[1:] in run.values(URLS)
    status, stored = run.inventory[path]
    assert status == "partial" and stored.startswith(note)


def test_copies_that_failed_are_named(cache):
    cache.add_good()
    cache.add(damaged("A"), b"", success=False)

    run = cache.ingest()

    assert ("warning", "Not ingested: 1 cache file(s) that could not be copied at the extraction") in run.log.lines


def test_address_that_is_malformed_is_stored(cache):
    cache.add_good()
    key = ":http://[broken/x.js"
    cache.add(entry_path(key), entry_bytes(key))

    run = cache.ingest()

    assert run.rows(f"SELECT domain FROM urls WHERE url = '{key[1:]}'") == [(None,)]
    assert run.result.status == "success"


def test_entry_that_cannot_be_stored(cache, monkeypatch):
    """An error of the database costs the file, with an inventory row that
    says so and an error in the log."""
    def fail(*args, **kwargs):
        raise RuntimeError("disk I/O error")

    monkeypatch.setattr(cache_ingestion, "insert_image_with_discovery", fail)
    cache.add_good()
    path = cache.add(PICTURE, picture_entry(png_bytes()))

    run = cache.ingest()

    assert run.values(URLS) == GOOD_URLS
    assert run.inventory[path] == ("error", "cache entry not read: RuntimeError: disk I/O error")
    assert len(run.log.errors) == 1 and path in run.log.errors[0]
    assert run.statuses == ("partial", "partial")


def test_warnings_of_one_file_are_limited(cache):
    head = "HTTP/1.1 200 OK\r\n" + "".join(f"X-Cache-Odd-{n}: 1\r\n" for n in range(WARNINGS_PER_FILE + 50))
    key = ":http://example.com/headers.js"
    cache.add(entry_path(key), create_cache2_entry(body=b"x", cache_key=key, elements={"response-head": head}))

    run = cache.ingest()

    [(count,)] = run.rows("SELECT COUNT(*) FROM extraction_warnings")
    assert count == WARNINGS_PER_FILE + 1


# ------------------------------------------------------------ pictures

SVG = b"<svg xmlns='http://www.w3.org/2000/svg'>" + b"".join(b"<g id='%d'/>" % n for n in range(40_000)) + b"</svg>"


def assert_picture_not_read(cache, path: str, reason: str) -> None:
    run = cache.ingest()

    assert run.values(URLS) == sorted([*GOOD_URLS, PICTURE_KEY[1:]])
    assert run.rows("SELECT COUNT(*) FROM images") == [(0,)]
    status, note = run.inventory[path]
    assert status == "partial" and note.startswith("picture not read: ") and reason in note
    line = f"Firefox Cache: 1 cache file(s) were not read in full: {path} ({note})"
    assert run.run_log_warnings == [line] and run.processing_log == [f"WARNING {line}"]
    assert run.log.errors == []
    assert run.statuses == ("partial", "partial")
    assert run.result.counts["failed_files"] == 1


def test_damaged_picture_body(cache):
    body = bytearray(gzip.compress(SVG))
    body[len(body) // 2:len(body) // 2 + 200] = b"\xff" * 200
    cache.add_good()
    path = cache.add(PICTURE, picture_entry(bytes(body), "gzip"))

    assert_picture_not_read(cache, path, "the body could not be decompressed")


def test_body_made_to_be_large(cache):
    """64 MB is the least a file may give; it is not decompressed further."""
    cache.add_good()
    body = gzip.compress(png_bytes() + bytes(200 * 1024 * 1024), compresslevel=1)
    path = cache.add(PICTURE, picture_entry(body, "gzip"))

    assert_picture_not_read(cache, path, "decompresses to more than 67108864 bytes")


def test_picture_that_cannot_be_saved(cache, monkeypatch):
    def fail(*args):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(image_carver, "save_carved_image", fail)
    cache.add_good()
    path = cache.add(PICTURE, picture_entry(png_bytes()))

    assert_picture_not_read(cache, path, "the picture could not be saved")


def test_download_that_was_cut_off_is_no_fault(cache):
    """Firefox keeps the beginning of a download to go on with it."""
    cache.add_good()
    path = cache.add(PICTURE, picture_entry(gzip.compress(SVG)[:-2000], "gzip", "image/svg+xml"))

    run = cache.ingest()

    assert_no_fault(run)
    assert run.inventory[path] == (
        "ok", "the picture is not saved: only the beginning of it is there, probably an interrupted download",
    )
    assert [line for _, line in run.log.lines if "beginning of a compressed picture" in line and path in line]
    assert run.rows("SELECT COUNT(*) FROM images") == [(0,)]


@pytest.mark.parametrize("encoding, compress", [
    ("gzip", lambda body: gzip.compress(body[:1000]) + gzip.compress(body[1000:])),
    ("deflate", zlib.compress),
    ("zstd", zstandard.ZstdCompressor(write_content_size=False).compress),
    ("br", image_carver.brotli.compress),
    ("zstd", lambda body: b"\x5f\x2a\x4d\x18\x03\0\0\0abc".join(map(zstandard.compress, (body[:1000], body[1000:])))),
    ("gzip", lambda body: body),
], ids=[
    "gzip in two parts", "deflate with zlib header", "zstd without size", "brotli", "zstd in two parts with other data",
    "not compressed at all",
])
def test_picture_bodies_that_are_whole(cache, encoding, compress):
    path = cache.add(PICTURE, picture_entry(compress(SVG), encoding, "image/svg+xml"))

    run = cache.ingest()

    assert_no_fault(run)
    assert run.inventory[path] == ("ok", None)
    assert run.rows("SELECT size_bytes FROM images") == [(len(SVG),)]


@pytest.mark.parametrize("encoding, compress, more", [
    ("gzip", gzip.compress, b"\x1f\x8b"),
    ("gzip", gzip.compress, b"\x1f\x8b" + b"\xff" * 100),
    ("gzip", gzip.compress, b"zz"),
], ids=["cut off", "damaged", "other bytes"])
def test_picture_with_something_after_its_end(cache, encoding, compress, more):
    """The picture is complete; Firefox does not look at what follows."""
    path = cache.add(PICTURE, picture_entry(compress(SVG) + more, encoding, "image/svg+xml"))

    run = cache.ingest()

    assert_no_fault(run)
    assert run.inventory[path] == ("ok", None)
    assert run.rows("SELECT size_bytes FROM images") == [(len(SVG),)]


def test_compressed_picture_that_begins_like_another(cache):
    """This brotli data begins with BM, the signature of a BMP."""
    svg = SVG[:613] + b"</svg>"
    body = image_carver.brotli.compress(svg, lgwin=16)
    assert body.startswith(b"BM")
    cache.add(PICTURE, picture_entry(body, "br", "image/svg+xml"))

    run = cache.ingest()

    assert run.rows("SELECT size_bytes FROM images") == [(len(svg),)]


@pytest.mark.parametrize("encoding, compress", [
    ("br", lambda body: image_carver.brotli.compress(body, quality=0)),
    ("gzip", lambda body: gzip.compress(body, compresslevel=0)),
])
def test_compressed_picture_that_stays_readable(cache, encoding, compress):
    """The compressed data holds <svg as it is; damaged, it is still no SVG."""
    svg = b"<svg xmlns='http://www.w3.org/2000/svg'><path d='M0 0L9 9'/></svg>"
    body = compress(svg)
    assert b"<svg" in body
    path = cache.add(PICTURE, picture_entry(body, encoding, "image/svg+xml"))
    other = f"{CACHE2}/entries/{entry_name('other')}".lstrip("/")
    damaged_body = body[:-12] + b"\xff" * 12
    cache.add(other, picture_entry(damaged_body, encoding, "image/svg+xml", len(body)))

    run = cache.ingest()

    assert run.rows("SELECT size_bytes FROM images") == [(len(svg),)]
    assert run.inventory[path] == ("ok", None) and run.inventory[other][0] == "partial"


def test_picture_in_a_compression_that_is_not_known(cache):
    cache.add_good()
    path = cache.add(PICTURE, picture_entry(b"\x5e\x2a\x4d\x18" + bytes(range(200)), "dcz", "image/svg+xml"))

    assert_picture_not_read(cache, path, "the encoding 'dcz', which is not known")


BMP = b"BM" + (100).to_bytes(4, "little") + bytes(range(150, 244))
LATIN = "<svg xmlns='http://www.w3.org/2000/svg'><text>für</text></svg>".encode("latin-1")


@pytest.mark.parametrize("encoding", ["br", "deflate", "gzip", "zstd", "none", "utf-8"])
@pytest.mark.parametrize("body", [BMP, LATIN, png_bytes()], ids=["bmp", "svg", "png"])
def test_picture_that_is_not_compressed(cache, encoding, body):
    """The header is wrong: the body is the picture."""
    cache.add(PICTURE, picture_entry(body, encoding, length=len(body)))

    run = cache.ingest()

    assert_no_fault(run)
    assert run.rows("SELECT size_bytes FROM images") == [(len(body),)]


def test_compressed_picture_that_begins_with_a_text(cache):
    """Brotli data can hold text that is no part of the content: here 16,449
    letters before the picture."""
    picture = png_bytes()
    body = b"L  " + b"A" * 16_449 + (len(picture) - 1 << 3 | 1 << 19).to_bytes(3, "little") + picture + b"\x03"
    cache.add(PICTURE, picture_entry(body, "br"))
    other = f"{CACHE2}/entries/{entry_name('other')}".lstrip("/")
    cache.add(other, picture_entry(body[:-1], "br", length=len(body) - 1))

    run = cache.ingest()

    assert run.rows("SELECT size_bytes FROM images") == [(len(picture),)]
    assert run.inventory[PICTURE] == ("ok", None) and run.inventory[other][0] == "partial"


@pytest.mark.parametrize("at", [30, 30_000])
def test_gzip_picture_whose_second_part_is_damaged(cache, at):
    """The first part is not all of the picture."""
    second = gzip.compress(SVG[5000:])
    assert len(second) > at + 300
    cache.add_good()
    body = gzip.compress(SVG[:5000]) + second[:at] + b"\xff" * 300 + second[at + 300:]
    path = cache.add(PICTURE, picture_entry(body, "gzip", "image/svg+xml", len(body)))

    assert_picture_not_read(cache, path, "the body")


def test_zstd_picture_whose_second_part_is_damaged(cache):
    """All parts belong to the picture, other than with gzip."""
    body = zstandard.compress(SVG[:5000]) + zstandard.compress(SVG[5000:])[:-500]
    cache.add_good()
    path = cache.add(PICTURE, picture_entry(body, "zstd", "image/svg+xml", len(body)))

    assert_picture_not_read(cache, path, "the body has its full length")


def test_damage_that_looks_like_an_interrupted_download(cache):
    """Zeros up to the end; the header says that all of the body is there."""
    body = gzip.compress(SVG)
    cache.add_good()
    path = cache.add(PICTURE, picture_entry(body[:-4096] + bytes(4096), "gzip", "image/svg+xml", len(body)))

    assert_picture_not_read(cache, path, "the body has its full length")


@pytest.mark.parametrize("encoding", ["gzip", "br", "deflate", "zstd"])
def test_error_page_that_is_not_compressed(cache, encoding):
    """The header says compressed, the body is a text: no picture is missing."""
    cache.add(PICTURE, picture_entry("<html>nicht verfügbar</html>".encode(), encoding))

    assert_no_fault(cache.ingest())


def test_damage_in_a_body_that_is_no_picture(cache):
    """What comes before the damage is a web page: nothing is missing."""
    body = bytearray(gzip.compress(b"<html><p>not found</p>" * 100 + SVG))
    body[len(body) // 2:len(body) // 2 + 200] = b"\xff" * 200
    cache.add(PICTURE, picture_entry(bytes(body), "gzip"))

    assert_no_fault(cache.ingest())


# ------------------------------------------------------------ index and journal

INDEX, JOURNAL = f"{CACHE2}/index", f"{CACHE2}/index.log"
INDEX_ROWS = "SELECT entry_hash FROM firefox_cache_index"


def record(name: str, version: int = 0xD) -> bytes:
    middle = struct.pack(">II", 1700000000, 3) if version == 0xD else struct.pack(">HH", 5, 6)
    return bytes.fromhex(name) + struct.pack(">IQ", 10, 0) + middle + struct.pack(">BI", 3, 0x80000001)


def index_file(names, version: int = 0xD) -> bytes:
    header = struct.pack(">5I", version, 1700000000, 0, 9, 0)[:16 if version == 0xA else 20]
    return header + b"".join(record(name, version) for name in names) + b"\1\2\3\4"


def journal_file(names, version: int = 0xD) -> bytes:
    return b"".join(record(name, version) for name in names) + b"\1\2\3\4"


NAMES = [entry_name(key) for key in GOOD]


@pytest.mark.parametrize("version", [0xA, 0xC, 0xD])
def test_index_and_journal_of_every_version(cache, version):
    """The journal comes first in the list, and is read in the version of the
    index of its folder."""
    cache.add_good()
    cache.add(JOURNAL, journal_file(["ab" * 20, "cd" * 20], version), artifact_type="cache_journal")
    cache.add(INDEX, index_file(NAMES, version), artifact_type="cache_index")

    run = cache.ingest()

    assert_no_fault(run)
    assert run.values(INDEX_ROWS) == sorted([*NAMES, "AB" * 20, "CD" * 20])
    assert run.values(f"{URLS} UNION ALL SELECT url FROM firefox_cache_index WHERE url IS NOT NULL") == sorted(
        GOOD_URLS * 2
    )


@pytest.mark.parametrize("index", [None, b"", index_file(NAMES, 0xB)], ids=["none", "empty", "unknown version"])
def test_journal_without_a_readable_index(cache, index):
    """Its records have no name for their version: no row is made up."""
    cache.add_good()
    if index is not None:
        cache.add(INDEX, index, artifact_type="cache_index")
    # An index of another folder says nothing about it
    cache.add("/Users/bob/x/cache2/index", index_file(NAMES), artifact_type="cache_index")
    path = cache.add(JOURNAL, journal_file(["ab" * 20]), artifact_type="cache_journal")

    run = cache.ingest()

    assert run.values(INDEX_ROWS) == sorted(NAMES)
    assert run.log.errors[-1] == (
        f"Could not read the cache journal {path} (copy {cache.copy_of(path)}): "
        "the format of its records is not known: its folder has no index that could be read"
    )
    assert run.statuses == ("partial", "partial")
    assert run.result.counts["failed_files"] == len(run.log.errors) == (2 if index else 1)


@pytest.mark.parametrize("what, source, content, artifact_type", [
    ("cache index", INDEX, index_file(NAMES)[:-20], "cache_index"),
    ("cache journal", JOURNAL, journal_file(NAMES)[:-20], "cache_journal"),
])
def test_file_that_is_cut_off(cache, what, source, content, artifact_type):
    """The records before the end are kept."""
    cache.add_good()
    if artifact_type == "cache_journal":
        cache.add(INDEX, index_file([]), artifact_type="cache_index")
    path = cache.add(source, content, artifact_type=artifact_type)

    run = cache.ingest()

    assert run.values(INDEX_ROWS) == sorted(NAMES[:2])
    line = (
        f"Firefox {what} {path} (copy {cache.copy_of(path)}): {what} not read in full: the file ends within "
        "a record of 45 bytes: it is cut off, or its last 25 bytes are no record"
    )
    assert run.run_log_warnings == [line] and run.processing_log == [f"WARNING {line}"]
    assert run.statuses == ("partial", "partial")


def test_index_of_zeros_only_is_an_error(cache):
    cache.add_good()
    header = index_file([])[:20]
    path = cache.add(INDEX, header + bytes(45 * 4 + 4), artifact_type="cache_index")

    run = cache.ingest()

    assert run.values(INDEX_ROWS) == []
    [error] = run.log.errors
    assert path in error and "4 record(s) not read, the first: the record is zeros" in error


def test_index_that_names_one_entry_many_times(cache, monkeypatch):
    """Its entry file is read once, and the rows are written in parts."""
    read = []
    parse = cache_ingestion.parse_cache2_entry
    monkeypatch.setattr(cache_ingestion, "parse_cache2_entry", lambda path, *args: read.append(path) or parse(path, *args))
    monkeypatch.setattr(cache_ingestion, "_INDEX_ROWS", 7)
    cache.add_good()
    cache.add(INDEX, index_file([NAMES[0]] * 50), artifact_type="cache_index")

    run = cache.ingest()

    assert run.rows("SELECT COUNT(*), COUNT(DISTINCT url) FROM firefox_cache_index") == [(50, 1)]
    assert run.result.counts["index_entries"] == 50
    assert len(read) == len(GOOD) + 1


@pytest.mark.parametrize("length", [1_000, 30_000])
def test_index_made_to_repeat_an_address(cache, monkeypatch, length):
    """A few bytes of the index per row must not fill the disk: the rows stay,
    without the address from there on."""
    monkeypatch.setattr(unread_parts, "_MIN_TEXT_LIMIT", 0)
    monkeypatch.setattr(unread_parts, "_TEXT_LIMIT_OF_SIZE", length / 100)
    key = ":http://example.com/" + "a" * length
    cache.add(entry_path(key), entry_bytes(key))
    # One limit for the indexes of all profiles
    cache.add(INDEX.replace("abc123", "other"), index_file([]), artifact_type="cache_index")
    path = cache.add(INDEX, index_file([entry_name(key)] * 10), artifact_type="cache_index")

    run = cache.ingest()

    assert run.rows("SELECT COUNT(*), COUNT(url) FROM firefox_cache_index") == [(10, 5)]
    [line] = run.run_log_warnings
    assert path in line and "addresses: 5 value(s) of kept row(s) not read" in line
    assert run.statuses == ("partial", "partial")


def test_doomed_file_that_cannot_be_read(cache):
    """Only the index row says something of it."""
    cache.add_good()
    name = "A" * 40
    cache.add(f"{CACHE2}/doomed/{name}", b"garbage " * 100, artifact_type="cache_doomed")
    path = cache.add(INDEX, index_file([NAMES[0], name]), artifact_type="cache_index")

    run = cache.ingest()

    assert run.rows("SELECT COUNT(*), COUNT(url) FROM firefox_cache_index") == [(2, 1)]
    [line] = run.run_log_warnings
    assert path in line and "addresses: 1 value(s) of kept row(s) not read" in line
