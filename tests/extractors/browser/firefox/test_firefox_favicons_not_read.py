"""Firefox Favicons: icons and pages that cannot be read are reported (#233)."""
from __future__ import annotations

import hashlib
import shutil
import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox.favicons import FirefoxFaviconsExtractor
from extractors.browser.firefox.favicons._parsers import MAX_ICON_SIZE_BYTES, parse_favicons_database
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

SOURCE = "home/a/.mozilla/firefox/{}/favicons.sqlite"
DEFAULT = SOURCE.format("p.default")
MALFORMED = "database disk image is malformed"
WHAT = "Firefox Favicons"


def _favicons(path: Path, *, icons: int = 3) -> Path:
    """toolkit/components/places/nsPlacesTables.h."""
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE moz_icons (id INTEGER PRIMARY KEY, icon_url TEXT NOT NULL, fixed_icon_url_hash INTEGER NOT NULL,
            width INTEGER NOT NULL DEFAULT 0, root INTEGER NOT NULL DEFAULT 0, color INTEGER,
            expire_ms INTEGER NOT NULL DEFAULT 0, flags INTEGER NOT NULL DEFAULT 0, data BLOB);
        CREATE TABLE moz_pages_w_icons (id INTEGER PRIMARY KEY, page_url TEXT NOT NULL, page_url_hash INTEGER NOT NULL);
        CREATE TABLE moz_icons_to_pages (page_id INTEGER NOT NULL, icon_id INTEGER NOT NULL,
            expire_ms INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (page_id, icon_id)) WITHOUT ROWID;
    """)
    for n in range(1, icons + 1):
        conn.execute(
            "INSERT INTO moz_icons (id, icon_url, fixed_icon_url_hash, width, root, data) VALUES (?, ?, ?, 16, 0, ?)",
            (n, f"https://icon{n}.example/i.png", n, b"icon%d" % n),
        )
        conn.execute("INSERT INTO moz_pages_w_icons VALUES (?, ?, ?)", (n, f"https://page{n}.example/", n))
        conn.execute("INSERT INTO moz_icons_to_pages VALUES (?, ?, 0)", (n, n))
    conn.commit()
    conn.close()
    return path


def _entry(copy: Path, source: str = DEFAULT) -> dict:
    return {"browser": "firefox", "profile": "p.default", "local_path": copy.name, "source_path": source}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxFaviconsExtractor())
    run.copy = run.output_dir / "favicons.sqlite"
    run.manifest(_entry(run.copy))
    return run


def _icons(run) -> list:
    return run.values("SELECT icon_url FROM favicons")


def _pages(run) -> list:
    return run.values("SELECT page_url FROM favicon_mappings")


def _urls(run) -> list:
    return run.values("SELECT url FROM urls")


ICONS = [f"https://icon{n}.example/i.png" for n in (1, 2, 3)]
PAGES = [f"https://page{n}.example/" for n in (1, 2, 3)]


# ------------------------------------------------------------ nothing to report

@pytest.mark.parametrize("icons", [3, 0])
def test_a_database_that_is_read_in_full(run, icons: int) -> None:
    _favicons(run.copy, icons=icons)
    run.ingest().assert_success(DEFAULT)
    assert (_icons(run), _pages(run)) == (ICONS[:icons], PAGES[:icons])
    assert _urls(run) == ICONS[:icons] + PAGES[:icons]


def test_the_inventory_row_holds_the_file(run) -> None:
    _favicons(run.copy)
    run.ingest()
    assert run.rows(
        "SELECT artifact_type, browser, profile, partition_index, urls_parsed, records_parsed, file_md5, extracted_path,"
        " forensic_path FROM browser_cache_inventory"
    ) == [("favicons", "firefox", "p.default", 1, 6, 6, "0" * 32, "firefox_favicons/favicons.sqlite", DEFAULT)]
    # A second ingestion replaces the row
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT COUNT(*) FROM browser_cache_inventory") == [(1,)]


def test_the_icon_of_a_whole_site_is_no_touch_icon(run) -> None:
    """``root`` marks /favicon.ico (nsPlacesTables.h); type 2 is a touch icon."""
    set_value(_favicons(run.copy), "moz_icons", "root", 1, 2)
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT DISTINCT icon_type FROM favicons") == [(1,)]


def test_an_icon_without_a_picture_gives_its_addresses(run) -> None:
    set_value(_favicons(run.copy), "moz_icons", "data", None, 2)
    run.ingest().assert_success(DEFAULT)
    assert (_icons(run), _pages(run)) == ([ICONS[0], ICONS[2]], [PAGES[0], PAGES[2]])
    assert _urls(run) == ICONS + PAGES


def test_the_table_of_firefox_before_55(run) -> None:
    execute(run.copy, """
        CREATE TABLE moz_favicons (id INTEGER PRIMARY KEY, url LONGVARCHAR UNIQUE, data BLOB, mime_type VARCHAR(32),
            expiration LONG);
        INSERT INTO moz_favicons VALUES (1, 'https://old.example/favicon.ico', X'0102', 'image/png', 0);
    """)
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT icon_url, notes FROM favicons") == [("https://old.example/favicon.ico", "Legacy schema")]


# ------------------------------------------------------------ read in part

def test_a_picture_that_is_too_large(run) -> None:
    """Its addresses are kept; the picture is not read into memory."""
    execute(_favicons(run.copy), f"UPDATE moz_icons SET data = zeroblob({MAX_ICON_SIZE_BYTES + 1}) WHERE id = 2")
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"icons: 1 row(s) not read, the first: ValueError: the picture has {MAX_ICON_SIZE_BYTES + 1} bytes, "
        f"more than {MAX_ICON_SIZE_BYTES}",
    )
    assert _icons(run) == [ICONS[0], ICONS[2]]
    assert _urls(run) == ICONS + PAGES


def test_a_picture_that_is_a_text(run) -> None:
    set_value(_favicons(run.copy), "moz_icons", "data", "no picture", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "icons: 1 row(s) not read, the first: TypeError: the picture is of the type text, not a blob",
    )
    assert _urls(run) == ICONS + PAGES


def test_an_address_that_cannot_be_used_keeps_the_picture(run) -> None:
    set_text_bytes(_favicons(run.copy), "moz_icons", "icon_url", b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "icons: 1 value(s) of kept row(s) not read, the first: ValueError: the text of icon_url is not valid UTF-8",
    )
    assert run.values("SELECT icon_sha256 FROM favicons") == sorted(
        hashlib.sha256(b"icon%d" % n).hexdigest() for n in (1, 2, 3))
    assert _pages(run) == PAGES


def test_a_width_that_cannot_be_used_keeps_the_icon(run) -> None:
    set_value(_favicons(run.copy), "moz_icons", "width", "abc", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "icons: 1 value(s) of kept row(s) not read, the first: TypeError: width is str, not a number",
    )
    assert _icons(run) == ICONS


@pytest.mark.parametrize(("damage", "error"), [
    (lambda path: set_text_bytes(path, "moz_pages_w_icons", "page_url", b"caf\xe9", 2),
     "the text of page_url is not valid UTF-8"),
    (lambda path: execute(path, "DELETE FROM moz_pages_w_icons WHERE id = 2"),
     "the page of an icon has no URL in moz_pages_w_icons"),
], ids=["not_utf8", "no_page"])
def test_a_page_without_a_usable_address_is_left_out(run, damage, error: str) -> None:
    damage(_favicons(run.copy))
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"page mappings: 1 row(s) not read, the first: ValueError: {error}",
    )
    assert (_icons(run), _pages(run)) == (ICONS, [PAGES[0], PAGES[2]])


@pytest.mark.parametrize(("table", "reason", "icons", "urls"), [
    ("moz_icons", f"icons not read: the query on moz_icons failed: {MALFORMED}", [], PAGES),
    ("moz_pages_w_icons", "page mappings not read: the query on moz_icons_to_pages and moz_pages_w_icons failed: "
     f"{MALFORMED}", ICONS, ICONS),
])
def test_icons_and_pages_are_read_independently(run, table: str, reason: str, icons: list, urls: list) -> None:
    damage_table(_favicons(run.copy), table)
    run.ingest().assert_partial(WHAT, DEFAULT, run.copy, reason)
    assert (_icons(run), _urls(run)) == (icons, urls)


@pytest.mark.parametrize("table", ["moz_icons_to_pages", "moz_pages_w_icons"])
def test_a_file_without_the_tables_of_the_pages(run, table: str) -> None:
    execute(_favicons(run.copy), f"DROP TABLE {table}")
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"page mappings not read: the file has no table {table}",
    )
    assert _icons(run) == _urls(run) == ICONS


def test_a_page_whose_icon_is_not_there(run) -> None:
    execute(_favicons(run.copy), "DELETE FROM moz_icons WHERE id = 2")
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "page mappings: 1 value(s) of kept row(s) not read, the first: "
        "ValueError: moz_icons has no row for the icon of a page",
    )
    assert _pages(run) == [PAGES[0], PAGES[2]]
    assert _urls(run) == [ICONS[0], ICONS[2], *PAGES]


def test_a_picture_that_cannot_be_written_costs_only_the_picture(run, monkeypatch) -> None:
    """Icons from 64 pixels on are images of the case, with a file."""
    execute(_favicons(run.copy), "UPDATE moz_icons SET width = 64")
    write_bytes = Path.write_bytes
    full = hashlib.sha256(b"icon2").hexdigest()

    def disk(path: Path, data: bytes) -> int:
        if path.stem == full:
            write_bytes(path, data[:2])
            raise OSError(28, "No space left on device")
        return write_bytes(path, data)

    monkeypatch.setattr(Path, "write_bytes", disk)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        "icons: 1 picture file(s) not read, the first: OSError: the file could not be written: "
        "[Errno 28] No space left on device",
    )
    assert (_icons(run), _pages(run)) == (ICONS, PAGES)
    pictures = {hashlib.sha256(b"icon%d" % n).hexdigest() for n in (1, 3)}
    assert set(run.values("SELECT sha256 FROM images")) == pictures
    assert {path.stem for path in (run.output_dir / "favicons").rglob("*.*") if path.is_file()} == pictures


def test_a_new_extraction_gives_a_known_picture_its_file_again(run) -> None:
    """It empties the output folder; the image is still in the case."""
    execute(_favicons(run.copy, icons=1), "UPDATE moz_icons SET width = 64")
    run.ingest()
    shutil.rmtree(run.output_dir / "favicons")
    run.ingest().assert_success(DEFAULT)
    [rel_path] = run.values("SELECT rel_path FROM images")
    assert (run.output_dir / rel_path).read_bytes() == b"icon1"


def test_an_image_found_again_gets_no_second_file(run) -> None:
    execute(_favicons(run.copy, icons=1), "UPDATE moz_icons SET width = 64")
    run.ingest()
    [stored] = [path for path in (run.output_dir / "favicons").rglob("*.*") if path.is_file()]
    other = _favicons(run.output_dir / "other.sqlite", icons=1)
    execute(other, "UPDATE moz_icons SET width = 64")
    run.manifest(_entry(run.copy), {**_entry(other, SOURCE.format("p.other")), "browser": "tor"})
    run.ingest().assert_success(DEFAULT, SOURCE.format("p.other"))
    assert [path for path in (run.output_dir / "favicons").rglob("*.*") if path.is_file()] == [stored]
    assert run.rows("SELECT COUNT(*) FROM images") == [(1,)]


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("damage", "note"), [
    (lambda path: execute(path, "DROP TABLE moz_icons"),
     "the file has no table moz_icons and no table moz_favicons"),
    (lambda path: [damage_table(path, table) for table in ("moz_icons", "moz_pages_w_icons")],
     f"icons not read: the query on moz_icons failed: {MALFORMED}; page mappings not read"),
    (lambda path: path.write_bytes(b"no database " * 100), "file is not a database"),
    (lambda path: path.write_bytes(b""), "the file has no table moz_icons"),
    (lambda path: execute(path, "DELETE FROM moz_icons_to_pages; UPDATE moz_icons SET data = 'x', icon_url = X'00'"),
     "icons: 3 row(s) not read"),
], ids=["no_table", "both_damaged", "not_a_database", "zero_bytes", "no_usable_icon"])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_favicons(run.copy))
    good = _favicons(run.output_dir / "other.sqlite")
    run.manifest(_entry(run.copy), _entry(good, SOURCE.format("p.other")))

    run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    assert run.inventory[SOURCE.format("p.other")] == ("ok", None)
    assert _icons(run) == ICONS


@pytest.mark.parametrize("damage", [
    lambda path: damage_table(path, "moz_icons"),
    lambda path: damage_table(path, "moz_pages_w_icons"),
    lambda path: set_value(path, "moz_icons", "data", "text", 2),
    lambda path: set_value(path, "moz_icons", "width", "abc", 2),
], ids=["icons", "pages", "picture", "value"])
def test_without_unread_parts_the_parser_is_strict(tmp_path: Path, damage) -> None:
    path = _favicons(tmp_path / "favicons.sqlite")
    damage(path)
    conn = sqlite3.connect(path)
    try:
        with pytest.raises(PartNotRead):
            parse_favicons_database(conn, "x")
    finally:
        conn.close()


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _favicons(run.output_dir / f"favicons\n{FORGED}\x1b[2J")
    set_value(run.copy, "moz_icons", "width", b"\x00", 1)
    run.manifest(_entry(run.copy, f"{DEFAULT}\n{FORGED}\x1b[31m"))
    assert_one_line_in_every_log(run, "icons: 1 value(s) of kept row(s) not read")
