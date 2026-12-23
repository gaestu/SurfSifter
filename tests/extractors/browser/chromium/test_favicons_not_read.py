"""Chromium Favicons & Top Sites: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.favicons import ChromiumFaviconsExtractor
from extractors.browser.chromium.favicons._parsers import (
    MAX_ICON_SIZE_BYTES,
    parse_favicons_database,
    parse_top_sites_database,
)
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

WEBKIT = 13_300_000_000_000_000
PROFILE = "Users/A/AppData/Local/Google/Chrome/User Data/Default/"
FAVICONS, TOP_SITES = PROFILE + "Favicons", PROFILE + "Top Sites"
ICONS_WHAT, SITES_WHAT = "Chromium Favicons", "Chromium Top Sites"
MALFORMED = "database disk image is malformed"
PNG = b"\x89PNG\r\n\x1a\n"
PAGES = ["https://site1.example/", "https://site2.example/", "https://site3.example/"]

# components/favicon/core/favicon_database.cc
FAVICONS_SQL = """
    CREATE TABLE favicons (id INTEGER PRIMARY KEY, url LONGVARCHAR NOT NULL, icon_type INTEGER DEFAULT 1);
    CREATE TABLE favicon_bitmaps (id INTEGER PRIMARY KEY, icon_id INTEGER NOT NULL,
        last_updated INTEGER DEFAULT 0, image_data BLOB, width INTEGER DEFAULT 0, height INTEGER DEFAULT 0,
        last_requested INTEGER DEFAULT 0);
    CREATE TABLE icon_mapping (id INTEGER PRIMARY KEY, page_url LONGVARCHAR NOT NULL, icon_id INTEGER);
"""
# components/history/core/browser/top_sites_database.cc, version 4 and version 3
TOP_SITES_SQL = "CREATE TABLE top_sites (url TEXT NOT NULL PRIMARY KEY, url_rank INTEGER NOT NULL, title TEXT NOT NULL)"
THUMBNAILS_SQL = (
    "CREATE TABLE thumbnails (url LONGVARCHAR PRIMARY KEY, url_rank INTEGER, title LONGVARCHAR, thumbnail BLOB,"
    " redirects LONGVARCHAR, last_updated INTEGER DEFAULT 0)"
)


def _favicons(path: Path, *, icons: int = 3) -> Path:
    conn = sqlite3.connect(path)
    conn.executescript(FAVICONS_SQL)
    for n in range(1, icons + 1):
        conn.execute("INSERT INTO favicons VALUES (?, ?, 1)", (n, f"https://site{n}.example/icon.png"))
        conn.execute("INSERT INTO favicon_bitmaps VALUES (?, ?, ?, ?, 16, 16, ?)",
                     (n, n, WEBKIT, PNG + bytes([n]) * 20, WEBKIT))
        conn.execute("INSERT INTO icon_mapping VALUES (?, ?, ?)", (n, f"https://site{n}.example/", n))
    conn.commit()
    conn.close()
    return path


def _top_sites(path: Path, *, sites: int = 3) -> Path:
    conn = sqlite3.connect(path)
    conn.execute(TOP_SITES_SQL)
    conn.executemany("INSERT INTO top_sites VALUES (?, ?, ?)",
                     [(PAGES[n], n, f"Site {n + 1}") for n in range(sites)])
    conn.commit()
    conn.close()
    return path


def _thumbnails(path: Path) -> Path:
    conn = sqlite3.connect(path)
    conn.execute(THUMBNAILS_SQL)
    conn.executemany("INSERT INTO thumbnails VALUES (?, ?, ?, ?, '', ?)",
                     [(PAGES[n], n, f"Site {n + 1}", PNG + bytes([n]) * 20, WEBKIT) for n in range(3)])
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumFaviconsExtractor())
    run.icons = run.output_dir / "chrome_Default_Favicons"
    run.sites = run.output_dir / "chrome_Default_Top_Sites"
    return run


def _icons_only(run) -> None:
    run.manifest({"local_path": run.icons.name, "source_path": FAVICONS, "artifact_type": "favicons"})


def _sites_only(run) -> None:
    run.manifest({"local_path": run.sites.name, "source_path": TOP_SITES, "artifact_type": "top_sites"})


def _stored_icons(run) -> list:
    return run.values("SELECT icon_url FROM favicons")


def _stored_pages(run) -> list:
    return run.values("SELECT page_url FROM favicon_mappings")


def _page_urls(run) -> list:
    return run.values("SELECT url FROM urls WHERE context LIKE 'favicon_page:%'")


def _stored_sites(run) -> list:
    return run.values("SELECT url FROM top_sites")


ICON_URLS = [page + "icon.png" for page in PAGES]


# ------------------------------------------------------------ nothing to report

def test_files_that_are_read_in_full(run) -> None:
    _favicons(run.icons)
    _top_sites(run.sites)
    run.manifest(
        {"local_path": run.icons.name, "source_path": FAVICONS, "artifact_type": "favicons"},
        {"local_path": run.sites.name, "source_path": TOP_SITES, "artifact_type": "top_sites"},
    )

    run.ingest().assert_success(FAVICONS, TOP_SITES)

    assert (_stored_icons(run), _stored_pages(run), _stored_sites(run)) == (ICON_URLS, PAGES, PAGES)
    assert run.rows("SELECT artifact_type, records_parsed, urls_parsed, partition_index, file_md5"
                    " FROM browser_cache_inventory ORDER BY id") == [
        ("favicons", 6, 6, 1, "0" * 32), ("top_sites", 3, 3, 1, "0" * 32),
    ]
    # A second ingestion replaces the rows
    run.ingest().assert_success(FAVICONS, TOP_SITES)
    assert run.rows("SELECT COUNT(*) FROM browser_cache_inventory") == [(2,)]


def test_files_without_a_row(run) -> None:
    _favicons(run.icons, icons=0)
    _top_sites(run.sites, sites=0)
    run.manifest(
        {"local_path": run.icons.name, "source_path": FAVICONS, "artifact_type": "favicons"},
        {"local_path": run.sites.name, "source_path": TOP_SITES, "artifact_type": "top_sites"},
    )
    run.ingest().assert_success(FAVICONS, TOP_SITES)


def test_last_requested_is_not_in_every_version(run) -> None:
    _favicons(run.icons)
    execute(run.icons, "ALTER TABLE favicon_bitmaps DROP COLUMN last_requested")
    _icons_only(run)
    run.ingest().assert_success(FAVICONS)
    assert run.rows("SELECT DISTINCT last_requested_utc FROM favicons") == [(None,)]


def test_a_page_whose_icon_has_no_picture_keeps_its_url(run) -> None:
    """Chromium has icons without a picture: nothing is unread."""
    _favicons(run.icons)
    execute(run.icons, "UPDATE favicon_bitmaps SET image_data = NULL WHERE id = 2")
    _icons_only(run)

    run.ingest().assert_success(FAVICONS)

    assert _stored_pages(run) == [PAGES[0], PAGES[2]]
    assert _page_urls(run) == PAGES


def test_the_table_of_older_versions_is_read(run) -> None:
    _thumbnails(run.sites)
    _sites_only(run)
    run.ingest().assert_success(TOP_SITES)
    assert _stored_sites(run) == PAGES
    assert run.rows("SELECT COUNT(*) FROM images") == [(3,)]
    assert run.rows("SELECT COUNT(*) FROM urls WHERE first_seen_utc IS NOT NULL") == [(3,)]


def test_a_malformed_url_costs_nothing(run) -> None:
    _favicons(run.icons)
    set_value(run.icons, "icon_mapping", "page_url", "http://[x", 1)
    _icons_only(run)
    run.ingest().assert_success(FAVICONS)
    assert run.rows("SELECT domain, scheme FROM urls WHERE url = 'http://[x'") == [(None, None)]


# ------------------------------------------------------------ Favicons read in part

@pytest.mark.parametrize("table", ["favicon_bitmaps", "favicons"])
def test_icons_that_cannot_be_read_keep_the_pages(run, table: str) -> None:
    _favicons(run.icons)
    damage_table(run.icons, table)
    _icons_only(run)

    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons,
        f"icons not read: the query on favicon_bitmaps and favicons failed: {MALFORMED}",
    )
    assert (_stored_icons(run), _stored_pages(run)) == ([], [])
    assert _page_urls(run) == PAGES


@pytest.mark.parametrize(("damage", "reason"), [
    (lambda path: damage_table(path, "icon_mapping"), f"the query on icon_mapping failed: {MALFORMED}"),
    (lambda path: execute(path, "DROP TABLE icon_mapping"), "the file has no table icon_mapping"),
], ids=["damaged", "missing"])
def test_pages_that_cannot_be_read_keep_the_icons(run, damage, reason: str) -> None:
    damage(_favicons(run.icons))
    _icons_only(run)

    run.ingest().assert_partial(ICONS_WHAT, FAVICONS, run.icons, f"page mappings not read: {reason}")

    assert (_stored_icons(run), _stored_pages(run)) == (ICON_URLS, [])


@pytest.mark.parametrize(("picture", "reason"), [
    (b"\x00" * (MAX_ICON_SIZE_BYTES + 1),
     f"ValueError: the picture has {MAX_ICON_SIZE_BYTES + 1} bytes, more than {MAX_ICON_SIZE_BYTES}"),
    ("text", "TypeError: the picture is str, not a blob"),
    (5, "TypeError: the picture is int, not a blob"),
], ids=["too_large", "text", "number"])
def test_a_picture_that_is_not_stored_is_counted(run, picture, reason: str) -> None:
    _favicons(run.icons)
    set_value(run.icons, "favicon_bitmaps", "image_data", picture, 2)
    _icons_only(run)

    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons, f"icons: 1 row(s) not read, the first: {reason}",
    )
    assert _stored_icons(run) == [ICON_URLS[0], ICON_URLS[2]]
    assert _page_urls(run) == PAGES


@pytest.mark.parametrize(("column", "stored"), [
    ("last_updated", "last_updated_utc"), ("last_requested", "last_requested_utc"),
    ("width", "width"), ("height", "height"),
])
def test_a_number_of_an_icon_that_cannot_be_used_is_stored_empty(run, column: str, stored: str) -> None:
    _favicons(run.icons)
    set_value(run.icons, "favicon_bitmaps", column, "abc", 2)
    _icons_only(run)

    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons,
        f"icons: 1 value(s) of kept row(s) not read, the first: TypeError: {column} is str, not a number",
    )
    assert run.rows(f"SELECT icon_url FROM favicons WHERE {stored} IS NULL") == [(ICON_URLS[1],)]


def test_an_icon_type_that_cannot_be_used_is_stored_empty(run) -> None:
    _favicons(run.icons)
    set_value(run.icons, "favicons", "icon_type", b"\x01", 2)
    _icons_only(run)
    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons,
        "icons: 1 value(s) of kept row(s) not read, the first: TypeError: icon_type is bytes, not a number",
    )
    assert run.rows("SELECT icon_url FROM favicons WHERE icon_type IS NULL") == [(ICON_URLS[1],)]


def test_an_icon_whose_address_cannot_be_used_is_kept(run) -> None:
    _favicons(run.icons)
    set_text_bytes(run.icons, "favicons", "url", b"caf\xe9", 2)
    _icons_only(run)
    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons,
        "icons: 1 value(s) of kept row(s) not read, the first: ValueError: the text of icon_url is not valid UTF-8",
    )
    assert _stored_icons(run) == ["", ICON_URLS[0], ICON_URLS[2]]
    assert _stored_pages(run) == PAGES


def test_a_page_whose_address_cannot_be_used_is_left_out(run) -> None:
    _favicons(run.icons)
    set_text_bytes(run.icons, "icon_mapping", "page_url", b"caf\xe9", 2)
    _icons_only(run)
    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons,
        "page mappings: 1 row(s) not read, the first: ValueError: the text of page_url is not valid UTF-8",
    )
    assert _stored_pages(run) == [PAGES[0], PAGES[2]]


# ------------------------------------------------------------ Top Sites read in part

@pytest.mark.parametrize(("build", "table"), [(_top_sites, "top_sites"), (_thumbnails, "thumbnails")])
def test_a_site_without_a_usable_address_is_left_out(run, build, table: str) -> None:
    build(run.sites)
    set_text_bytes(run.sites, table, "url", b"caf\xe9", 2)
    _sites_only(run)
    run.ingest().assert_partial(
        SITES_WHAT, TOP_SITES, run.sites,
        "top sites: 1 row(s) not read, the first: ValueError: the text of url is not valid UTF-8",
    )
    assert _stored_sites(run) == [PAGES[0], PAGES[2]]


@pytest.mark.parametrize(("column", "value", "error"), [
    ("title", b"\x00", "title is bytes, not a text"),
    ("url_rank", "abc", "url_rank is str, not a number"),
])
def test_a_side_value_of_a_site_keeps_the_site(run, column: str, value, error: str) -> None:
    _top_sites(run.sites)
    set_value(run.sites, "top_sites", column, value, 2)
    _sites_only(run)
    run.ingest().assert_partial(
        SITES_WHAT, TOP_SITES, run.sites,
        f"top sites: 1 value(s) of kept row(s) not read, the first: TypeError: {error}",
    )
    assert _stored_sites(run) == PAGES
    assert run.rows(f"SELECT url FROM top_sites WHERE {column} IS NULL") == [(PAGES[1],)]


@pytest.mark.parametrize(("make_unusable", "reason"), [
    (lambda path: set_value(path, "thumbnails", "thumbnail", "text", 2),
     "value(s) of kept row(s) not read, the first: TypeError: thumbnail is str, not a blob"),
    (lambda path: set_text_bytes(path, "thumbnails", "thumbnail", b"\xff\xd8\xff", 2),
     "value(s) of kept row(s) not read, the first: TypeError: thumbnail is str, not a blob"),
    (lambda path: set_value(path, "thumbnails", "thumbnail", b"\x00" * (MAX_ICON_SIZE_BYTES + 1), 2),
     f"picture(s) not read, the first: ValueError: the picture has {MAX_ICON_SIZE_BYTES + 1} bytes, "
     f"more than {MAX_ICON_SIZE_BYTES}"),
], ids=["text", "undecoded", "too_large"])
def test_a_picture_of_a_site_that_cannot_be_used_keeps_the_site(run, make_unusable, reason: str) -> None:
    make_unusable(_thumbnails(run.sites))
    _sites_only(run)
    run.ingest().assert_partial(
        SITES_WHAT, TOP_SITES, run.sites,
        f"top sites: 1 {reason}",
    )
    assert _stored_sites(run) == PAGES
    assert run.rows("SELECT COUNT(*) FROM images") == [(2,)]


@pytest.mark.parametrize("make_unusable", [
    lambda path, table: set_value(path, table, "icon_id", b"\x01", 2),
    lambda path, table: set_text_bytes(path, table, "icon_id", b"caf\xe9", 2),
], ids=["blob", "text"])
@pytest.mark.parametrize(("table", "part"), [("favicon_bitmaps", "icons"), ("icon_mapping", "page mappings")])
def test_an_icon_id_that_cannot_be_used_costs_only_the_mapping(run, make_unusable, table: str, part: str) -> None:
    make_unusable(_favicons(run.icons), table)
    _icons_only(run)

    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons,
        f"{part}: 1 value(s) of kept row(s) not read, the first: TypeError: icon_id is bytes, not a number",
    )
    assert run.rows("SELECT COUNT(*) FROM favicons") == [(3,)]
    assert _stored_pages(run) == [PAGES[0], PAGES[2]]
    assert _page_urls(run) == PAGES


def test_a_picture_without_its_icon_is_kept_and_counted(run) -> None:
    execute(_favicons(run.icons), "DELETE FROM favicons WHERE id = 2")
    _icons_only(run)
    run.ingest().assert_partial(
        ICONS_WHAT, FAVICONS, run.icons,
        "icons: 1 value(s) of kept row(s) not read, the first: "
        "ValueError: the table favicons has no row for the icon of a picture",
    )
    assert _stored_icons(run) == ["", ICON_URLS[0], ICON_URLS[2]]
    assert _stored_pages(run) == PAGES


def test_an_icon_without_address_does_not_hide_the_address_of_the_same_picture(run) -> None:
    """A picture is stored once per file: the row has the address that is there."""
    execute(_favicons(run.icons), """
        UPDATE favicon_bitmaps SET image_data = (SELECT image_data FROM favicon_bitmaps WHERE id = 1) WHERE id = 2;
        DELETE FROM favicons WHERE id = 1;
    """)
    _icons_only(run)
    run.ingest()
    assert run.inventory[FAVICONS][0] == "partial"
    assert _stored_icons(run) == [ICON_URLS[1], ICON_URLS[2]]
    assert _stored_pages(run) == PAGES


def test_the_inventory_counts_the_urls_that_are_stored(run) -> None:
    set_value(_favicons(run.icons), "favicons", "url", "data:image/png;base64,AA", 1)
    _icons_only(run)
    run.ingest().assert_success(FAVICONS)
    assert run.rows("SELECT urls_parsed FROM browser_cache_inventory") == run.rows("SELECT COUNT(*) FROM urls")


# ------------------------------------------------------------ nothing read

def _all_icons_damaged(path: Path) -> None:
    damage_table(path, "favicon_bitmaps")
    damage_table(path, "icon_mapping")


@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(_all_icons_damaged, f"page mappings not read: the query on icon_mapping failed: {MALFORMED}",
                 id="damaged"),
    pytest.param(lambda path: path.write_bytes(b""),
                 "icons not read: the file has no table favicons and no table favicon_bitmaps; "
                 "page mappings not read: the file has no table icon_mapping", id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100), "file is not a database", id="no_database"),
])
def test_favicons_of_which_nothing_can_be_read_are_an_error(run, damage, note: str) -> None:
    damage(_favicons(run.icons))
    _top_sites(run.sites)
    run.manifest(
        {"local_path": run.icons.name, "source_path": FAVICONS, "artifact_type": "favicons"},
        {"local_path": run.sites.name, "source_path": TOP_SITES, "artifact_type": "top_sites"},
    )
    run.ingest().assert_file_failed(FAVICONS, run.icons, note)
    assert run.inventory[TOP_SITES] == ("ok", None)
    assert _stored_sites(run) == PAGES


@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "top_sites"),
                 f"top sites not read: the query on top_sites failed: {MALFORMED}", id="damaged"),
    pytest.param(lambda path: execute(path, "ALTER TABLE top_sites RENAME COLUMN url TO address"),
                 "top sites not read: the query on top_sites failed: no such column: url", id="no_column"),
    pytest.param(lambda path: (path.unlink(), damage_table(_thumbnails(path), "thumbnails")),
                 f"top sites not read: the query on thumbnails failed: {MALFORMED}", id="older_table_damaged"),
    pytest.param(lambda path: execute(path, "DROP TABLE top_sites"),
                 "top sites not read: the file has no table top_sites and no table thumbnails", id="no_table"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100), "file is not a database", id="no_database"),
])
def test_top_sites_of_which_nothing_can_be_read_are_an_error(run, damage, note: str) -> None:
    damage(_top_sites(run.sites))
    _favicons(run.icons)
    run.manifest(
        {"local_path": run.sites.name, "source_path": TOP_SITES, "artifact_type": "top_sites"},
        {"local_path": run.icons.name, "source_path": FAVICONS, "artifact_type": "favicons"},
    )
    run.ingest().assert_file_failed(TOP_SITES, run.sites, note)
    assert run.inventory[FAVICONS] == ("ok", None)


def test_a_file_of_an_unknown_type_is_an_error(run) -> None:
    _favicons(run.icons)
    _top_sites(run.sites)
    run.manifest(
        {"local_path": run.icons.name, "source_path": FAVICONS, "artifact_type": "pictures"},
        {"local_path": run.sites.name, "source_path": TOP_SITES, "artifact_type": "top_sites"},
    )
    run.ingest().assert_file_failed(FAVICONS, run.icons, "the type of the file is not known: pictures")


@pytest.mark.parametrize(("build", "parse", "damage"), [
    (_favicons, parse_favicons_database, lambda path: damage_table(path, "icon_mapping")),
    (_favicons, parse_favicons_database, lambda path: set_value(path, "favicon_bitmaps", "width", "x", 2)),
    (_top_sites, parse_top_sites_database, lambda path: damage_table(path, "top_sites")),
    (_thumbnails, parse_top_sites_database, lambda path: set_value(path, "thumbnails", "thumbnail", "x", 2)),
], ids=["part", "value", "sites", "picture"])
def test_without_unread_parts_the_parsers_are_strict(
    tmp_path: Path, evidence_db, case_context, build, parse, damage
) -> None:
    path = build(tmp_path / "copy")
    damage(path)
    with pytest.raises(PartNotRead):
        parse(path, evidence_db, case_context.evidence_id, "run", "chrome", "Default", {}, tmp_path, "x", "1")
    assert evidence_db.execute("SELECT COUNT(*) FROM favicons").fetchone()[0] == 0


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.icons = _favicons(run.output_dir / f"Favicons\n{FORGED}\x1b[2J")
    set_value(run.icons, "favicon_bitmaps", "width", "x", 1)
    run.manifest({"local_path": run.icons.name, "source_path": f"{FAVICONS}\n{FORGED}\x1b[31m",
                  "artifact_type": "favicons"})
    assert_one_line_in_every_log(run, "icons: 1 value(s) of kept row(s) not read")
