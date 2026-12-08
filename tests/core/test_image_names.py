"""The name a picture is shown under, and its sources in a fixed order (issue #158).

``images.filename`` is the name of the copy in the case folder and comes from
the extractor that ingested the picture first. The name shown is worked out
from the finds: the name on the file system, then the file name of the cache
URL, then the name the carver gave, then the name of the copy.
"""
from __future__ import annotations

import itertools
import sqlite3
from typing import Any, Dict, List, Optional, Tuple

import pytest

from core.database.helpers.image_names import (
    CACHE_URL_SOURCES,
    NAME_FROM_CACHE_URL,
    NAME_FROM_CARVER,
    NAME_FROM_FILE_SYSTEM,
    NAME_OF_COPY,
    SOURCE_CACHE_URL,
    SOURCE_CARVER,
    SOURCE_FILE_SYSTEM,
    SOURCE_OTHER,
    ImageSource,
    fetch_image_sources,
    get_image_display_name,
    image_name_sql,
    image_name_sql_for,
)
from core.database.helpers.images import insert_image_with_discovery

FS_PATH = "Users/alice/Pictures/holiday_2019.jpg"
CACHE_URL = "https://cdn.example.com/img/IMG_0042.jpg?w=800#top"
OFFSET = 123456 * 512

# The finds of the example of the issue: (image data, discovery data)
CARVER = (
    {"rel_path": "foremost/jpg/00123456.jpg", "filename": "00123456.jpg"},
    {"discovered_by": "foremost_carver", "run_id": "r-carver",
     "carved_offset_bytes": OFFSET, "carved_tool_output": "jpg/00123456.jpg"},
)
FILE_SYSTEM = (
    {"rel_path": FS_PATH, "filename": "holiday_2019.jpg"},
    {"discovered_by": "filesystem_images", "run_id": "r-fs", "fs_path": FS_PATH, "partition_index": 2},
)
CACHE = (
    {"rel_path": "cache_simple/carved/abababababababab.jpg", "filename": "abababababababab.jpg"},
    {"discovered_by": "cache_simple", "run_id": "r-cache", "cache_url": CACHE_URL,
     "cache_key": CACHE_URL, "cache_filename": "abababababababab_0"},
)


def ingest(conn, evidence_id: int, sha: str, finds) -> int:
    image_id = None
    for image_data, discovery_data in finds:
        image_id, _ = insert_image_with_discovery(
            conn, evidence_id, {**image_data, "sha256": sha, "size_bytes": 10}, dict(discovery_data),
        )
    conn.commit()
    return image_id


def name_of(conn, evidence_id: int, image_id: int) -> Tuple[str, str]:
    return get_image_display_name(conn, evidence_id, image_id)


def add_image(conn, evidence_id: int, sha: str, filename: str = "copy.jpg") -> int:
    return conn.execute(
        "INSERT INTO images(evidence_id, rel_path, filename, sha256, first_discovered_by) "
        "VALUES (?, ?, ?, ?, 'x')",
        (evidence_id, f"copies/{filename}", filename, sha),
    ).lastrowid


def add_find(conn, evidence_id: int, image_id: int, discovered_by: str, run_id: str = "r", **columns: Any) -> None:
    names = ["evidence_id", "image_id", "discovered_by", "run_id", *columns]
    conn.execute(
        f"INSERT INTO image_discoveries({', '.join(names)}) VALUES ({', '.join('?' * len(names))})",
        (evidence_id, image_id, discovered_by, run_id, *columns.values()),
    )


# ---------------------------------------------------------------------------
# The example of the issue: the order of the ingestions does not matter
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "finds, expected",
    [
        ((CARVER, FILE_SYSTEM, CACHE), ("holiday_2019.jpg", NAME_FROM_FILE_SYSTEM)),
        ((CARVER, CACHE), ("IMG_0042.jpg", NAME_FROM_CACHE_URL)),
        ((CARVER,), ("00123456.jpg", NAME_FROM_CARVER)),
    ],
    ids=["three_kinds", "cache_and_carver", "carver_only"],
)
def test_every_order_of_the_ingestions_gives_the_same_name(evidence_db, case_context, finds, expected):
    ev = case_context.evidence_id
    copy_names = set()
    for number, order in enumerate(itertools.permutations(finds)):
        image_id = ingest(evidence_db, ev, f"{number:064x}", order)
        assert name_of(evidence_db, ev, image_id) == expected, [find[1]["discovered_by"] for find in order]
        copy_names.add(evidence_db.execute("SELECT filename FROM images WHERE id = ?", (image_id,)).fetchone()[0])
    # The stored name of the copy still is the one of the first ingestion
    assert copy_names == {image_data["filename"] for image_data, _ in finds}


def test_a_name_on_the_file_system_is_never_hidden_by_an_offset_or_a_hash(evidence_db, case_context):
    ev = case_context.evidence_id
    image_id = ingest(evidence_db, ev, "a" * 64, (CACHE, CARVER, FILE_SYSTEM))

    assert evidence_db.execute("SELECT filename FROM images WHERE id = ?", (image_id,)).fetchone()[0] == "abababababababab.jpg"
    assert name_of(evidence_db, ev, image_id) == ("holiday_2019.jpg", NAME_FROM_FILE_SYSTEM)


# ---------------------------------------------------------------------------
# The file name of a cache URL
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "url, expected",
    [
        ("https://a.example/x/photo.jpg", "photo.jpg"),
        ("https://a.example/x/photo.jpg?w=200&h=100", "photo.jpg"),
        ("https://a.example/x/photo.jpg#part", "photo.jpg"),
        ("https://a.example/x/photo.jpg#frag?x=/y.png", "photo.jpg"),
        ("https://a.example/x/photo.jpg?next=/other/y.png", "photo.jpg"),
        ("HTTPS://A.EXAMPLE/X/Photo.JPG", "Photo.JPG"),
        # As written in the URL: percent-encoding is not decoded
        ("https://a.example/x/my%20photo%2Fx.jpg", "my%20photo%2Fx.jpg"),
        # Without an extension
        ("https://pbs.example/media/ABC123?format=jpg&name=small", "ABC123"),
        ("chrome-extension://abcdef/img/icon.png", "icon.png"),
        ("file:///C:/Users/alice/x.png", "x.png"),
        # A very long last part is kept whole
        ("https://a.example/" + "n" * 600 + ".jpg", "n" * 600 + ".jpg"),
        # No usable name: the name of the copy
        ("https://a.example/folder/", None),
        ("https://a.example", None),
        ("https://a.example?x=/a.jpg", None),
        ("https://a.example/#/a.jpg", None),
        ("data:image/png;base64,iVBORw0KGgo=", None),
        ("data:text/html,<a href='https://x.example/y.jpg'>", None),
        ("blob:https://a.example/0b1c2d3e-aaaa-bbbb-cccc-1234567890ab", None),
        ("1/0/_dk_https://a.example https://a.example https://cdn.example/i.png", None),
        ("no/scheme/a.jpg", None),
        ("", None),
    ],
)
def test_file_name_of_a_cache_url(evidence_db, case_context, url, expected):
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "b" * 64)
    add_find(evidence_db, ev, image_id, "cache_firefox", cache_url=url)

    if expected is None:
        assert name_of(evidence_db, ev, image_id) == ("copy.jpg", NAME_OF_COPY)
    else:
        assert name_of(evidence_db, ev, image_id) == (expected, NAME_FROM_CACHE_URL)


def test_every_browser_cache_gives_the_name_of_its_url(evidence_db, case_context):
    ev = case_context.evidence_id
    for number, source in enumerate(CACHE_URL_SOURCES):
        image_id = add_image(evidence_db, ev, f"{number:064x}")
        add_find(evidence_db, ev, image_id, source, cache_url=f"https://a.example/{source}.gif")
        assert name_of(evidence_db, ev, image_id) == (f"{source}.gif", NAME_FROM_CACHE_URL)


def test_of_several_urls_the_first_by_text_that_gives_a_name(evidence_db, case_context):
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "c" * 64)
    for run, url in enumerate([
        "https://b.example/second.jpg",
        "data:image/jpeg;base64,AAAA",  # first by text, no name
        "https://a.example/folder/",  # no name
        "https://a.example/first.jpg",
    ]):
        add_find(evidence_db, ev, image_id, "cache_simple", f"r{run}", cache_url=url)

    assert name_of(evidence_db, ev, image_id) == ("first.jpg", NAME_FROM_CACHE_URL)


# ---------------------------------------------------------------------------
# The file system, the carvers and the other sources
# ---------------------------------------------------------------------------

def test_of_several_paths_the_first_by_partition_and_path(evidence_db, case_context):
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "d" * 64)
    for run, (path, partition) in enumerate([
        ("Users/bob/a_first_by_path.jpg", None),  # partition not recorded: last
        ("Users/carol/zebra.jpg", 1),
        ("Users/alice/apple.jpg", 1),
        ("Users/alice/aardvark.jpg", 2),
    ]):
        add_find(evidence_db, ev, image_id, "filesystem_images", f"r{run}", fs_path=path, partition_index=partition)

    assert name_of(evidence_db, ev, image_id) == ("apple.jpg", NAME_FROM_FILE_SYSTEM)
    names = image_name_sql("i")
    first, count = evidence_db.execute(
        f"SELECT {names.first_path}, {names.path_count} FROM images i WHERE i.id = ?", (image_id,)
    ).fetchone()
    assert (first, count) == ("Users/alice/apple.jpg", 4)


def test_a_path_without_partition_next_to_the_same_path_with_one_is_not_counted(evidence_db, case_context):
    """A run ingested before #122 and one after: the same file."""
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "e" * 64)
    add_find(evidence_db, ev, image_id, "filesystem_images", "old", fs_path=FS_PATH)
    add_find(evidence_db, ev, image_id, "filesystem_images", "new", fs_path=FS_PATH, partition_index=1)
    add_find(evidence_db, ev, image_id, "filesystem_images", "new", fs_path=FS_PATH, partition_index=3)

    names = image_name_sql("i")
    count = evidence_db.execute(f"SELECT {names.path_count} FROM images i WHERE i.id = ?", (image_id,)).fetchone()[0]
    assert count == 2
    [sources] = fetch_image_sources(evidence_db, ev, [image_id]).values()
    assert [(s.path, s.partition) for s in sources] == [(FS_PATH, 1), (FS_PATH, 3)]


def test_carver_name_is_the_last_part_of_its_output_path(evidence_db, case_context):
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "f" * 64)
    # Written on Windows: a backslash between folder and file
    add_find(evidence_db, ev, image_id, "scalpel", "r1", carved_offset_bytes=10, carved_tool_output="jpg-1-0\\00000099.jpg")
    add_find(evidence_db, ev, image_id, "foremost_carver", "r2", carved_offset_bytes=20, carved_tool_output="jpg/00000040.jpg")
    add_find(evidence_db, ev, image_id, "foremost_carver", "r3", carved_offset_bytes=5, carved_tool_output="jpg/00000010.jpg")

    # By extractor, then offset
    assert name_of(evidence_db, ev, image_id) == ("00000010.jpg", NAME_FROM_CARVER)


@pytest.mark.parametrize(
    "discovered_by, columns",
    [
        # Their fs_path is the database or folder the picture was stored in,
        # their cache_url a page, an origin or the URL of an icon
        ("chromium_favicons", {"fs_path": "Users/a/AppData/Chrome/Default/Favicons", "cache_url": "https://site.example/favicon.ico"}),
        ("chromium_favicons", {"fs_path": "Users/a/AppData/Chrome/Default/Top Sites", "cache_url": "https://site.example/index.html"}),
        ("firefox_favicons", {"fs_path": "Users/a/favicons.sqlite", "cache_url": "https://site.example/icon.png"}),
        ("safari_favicons", {"cache_url": "https://site.example/apple-touch-icon.png"}),
        ("media_history", {"fs_path": "Users/a/Default/Media History", "cache_url": "https://music.example/album/42"}),
        ("browser_storage_indexeddb", {"fs_path": "Users/a/Default/IndexedDB/https_x_0.indexeddb.leveldb", "cache_url": "https://x.example", "partition_index": 1}),
        ("cache_blockfile_orphan:1.0:run1", {"cache_key": "orphan:f_000012"}),
    ],
)
def test_other_sources_give_no_name(evidence_db, case_context, discovered_by, columns):
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "1" * 64, "0123456789abcdef.png")
    add_find(evidence_db, ev, image_id, discovered_by, **columns)

    assert name_of(evidence_db, ev, image_id) == ("0123456789abcdef.png", NAME_OF_COPY)


def test_the_kinds_in_their_order(evidence_db, case_context):
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "2" * 64)
    add_find(evidence_db, ev, image_id, "chromium_favicons", "r0", fs_path="Users/a/Favicons", cache_url="https://s.example/fav.ico")
    assert name_of(evidence_db, ev, image_id) == ("copy.jpg", NAME_OF_COPY)
    add_find(evidence_db, ev, image_id, "swiftbeaver", "r1", carved_offset_bytes=7, carved_tool_output="out/7.jpg")
    assert name_of(evidence_db, ev, image_id) == ("7.jpg", NAME_FROM_CARVER)
    add_find(evidence_db, ev, image_id, "safari_cache", "r2", cache_url="https://s.example/pic.png")
    assert name_of(evidence_db, ev, image_id) == ("pic.png", NAME_FROM_CACHE_URL)
    add_find(evidence_db, ev, image_id, "filesystem_images", "r3", fs_path="Users/a/real.png")
    assert name_of(evidence_db, ev, image_id) == ("real.png", NAME_FROM_FILE_SYSTEM)


# ---------------------------------------------------------------------------
# Existing cases and databases not opened by the application
# ---------------------------------------------------------------------------

def _dump(conn) -> List[tuple]:
    rows = []
    for table in ("images", "image_discoveries"):
        rows.extend((table, *row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY id"))
    return rows


def test_existing_rows_are_only_read(evidence_db, case_context):
    """An existing case shows the name without a new extraction; nothing is written."""
    ev = case_context.evidence_id
    image_id = ingest(evidence_db, ev, "3" * 64, (CARVER, CACHE, FILE_SYSTEM))
    before = _dump(evidence_db)
    changes = evidence_db.total_changes

    assert name_of(evidence_db, ev, image_id) == ("holiday_2019.jpg", NAME_FROM_FILE_SYSTEM)
    fetch_image_sources(evidence_db, ev, [image_id])

    assert _dump(evidence_db) == before
    assert evidence_db.total_changes == changes


def test_database_without_discoveries_shows_the_name_of_the_copy():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE images (id INTEGER PRIMARY KEY, evidence_id INTEGER, filename TEXT)")
    conn.execute("INSERT INTO images VALUES (1, 1, 'copy.jpg')")

    assert get_image_display_name(conn, 1, 1) == ("copy.jpg", NAME_OF_COPY)
    assert get_image_display_name(conn, 1, 2) is None
    assert fetch_image_sources(conn, 1, [1]) == {}
    conn.close()


def test_database_without_partition_column_orders_by_path():
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE images (id INTEGER PRIMARY KEY, evidence_id INTEGER, filename TEXT);
        CREATE TABLE image_discoveries (id INTEGER PRIMARY KEY, evidence_id INTEGER, image_id INTEGER,
            discovered_by TEXT, fs_path TEXT, cache_url TEXT, carved_offset_bytes INTEGER,
            carved_tool_output TEXT);
        INSERT INTO images VALUES (1, 1, 'copy.jpg');
        INSERT INTO image_discoveries(evidence_id, image_id, discovered_by, fs_path)
            VALUES (1, 1, 'filesystem_images', 'b/second.jpg'), (1, 1, 'filesystem_images', 'a/first.jpg');
        """
    )
    names = image_name_sql_for(conn, "i")

    assert conn.execute(f"SELECT {names.name}, {names.first_path}, {names.path_count} FROM images i").fetchone() == (
        "first.jpg", "a/first.jpg", 2,
    )
    [sources] = fetch_image_sources(conn, 1, [1]).values()
    assert [source.path for source in sources] == ["a/first.jpg", "b/second.jpg"]
    conn.close()


# ---------------------------------------------------------------------------
# Sources in a fixed order
# ---------------------------------------------------------------------------

def test_sources_are_in_a_fixed_order_whatever_the_order_of_the_ingestions(evidence_db, case_context):
    ev = case_context.evidence_id
    favicon = ({"rel_path": "f/x.png", "filename": "x.png"},
               {"discovered_by": "chromium_favicons", "run_id": "r-fav", "source_path": "Users/a/Favicons",
                "cache_url": "https://s.example/favicon.ico"})
    second_path = ({"rel_path": "y.jpg", "filename": "y.jpg"},
                   {"discovered_by": "filesystem_images", "run_id": "r-fs2", "fs_path": "Backup/holiday_2019.jpg",
                    "partition_index": 1})
    finds = (CARVER, FILE_SYSTEM, CACHE, favicon, second_path)
    results = set()
    for number, order in enumerate(itertools.permutations(finds)):
        image_id = ingest(evidence_db, ev, f"{number + 100:064x}", order)
        [sources] = fetch_image_sources(evidence_db, ev, [image_id]).values()
        results.add(tuple(sources))
    assert len(results) == 1
    assert list(results.pop()) == [
        ImageSource(SOURCE_FILE_SYSTEM, "filesystem_images", path="Backup/holiday_2019.jpg", partition=1),
        ImageSource(SOURCE_FILE_SYSTEM, "filesystem_images", path=FS_PATH, partition=2),
        ImageSource(SOURCE_CACHE_URL, "cache_simple", url=CACHE_URL),
        ImageSource(SOURCE_CARVER, "foremost_carver", offset=OFFSET, output="jpg/00123456.jpg"),
        # insert_image_with_discovery does not store the source_path of a favicon
        ImageSource(SOURCE_OTHER, "chromium_favicons", url="https://s.example/favicon.ico"),
    ]


def test_the_same_find_in_two_runs_is_one_source(evidence_db, case_context):
    ev = case_context.evidence_id
    image_id = add_image(evidence_db, ev, "4" * 64)
    add_find(evidence_db, ev, image_id, "cache_simple", "r1", cache_url="https://a.example/p.jpg")
    add_find(evidence_db, ev, image_id, "cache_simple", "r2", cache_url="https://a.example/p.jpg")

    assert fetch_image_sources(evidence_db, ev, [image_id]) == {
        image_id: [ImageSource(SOURCE_CACHE_URL, "cache_simple", url="https://a.example/p.jpg")]
    }


def test_many_pictures_are_read_in_chunks(evidence_db, case_context):
    ev = case_context.evidence_id
    ids = []
    for number in range(1200):
        image_id = add_image(evidence_db, ev, f"{number + 5000:064x}")
        add_find(evidence_db, ev, image_id, "filesystem_images", fs_path=f"p/{number}.jpg")
        ids.append(image_id)

    sources = fetch_image_sources(evidence_db, ev, ids)

    assert len(sources) == 1200
    assert sources[ids[-1]][0].path == "p/1199.jpg"
