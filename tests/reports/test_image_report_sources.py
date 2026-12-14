"""Sources and the name shown in the image report modules (issue #158).

The Images module and the Image List appendix name every source of a picture
with its fact (path and partition on the file system, URL of a cache entry,
offset of a carver) in a fixed order, and the Images module shows the name
worked out from the finds. The order of the ingestions changes neither.
"""
from __future__ import annotations

import itertools
import re
import sqlite3
from typing import List

import pytest

from core.database.helpers.images import insert_image_with_discovery
from core.database.schema.validator import _baseline_connection
from reports.appendix.image_list.module import AppendixImageListModule
from reports.image_sources import IMAGE_LIST_CARD, IMAGES_CARD, card_source_lines, image_source_lines
from reports.locales import get_translations
from reports.modules.images.module import ImagesModule

EV = 1
# The source limits of a card (#212): the same number of lines on both cards;
# a source of digits is as many characters wide as it is long
CARD_SOURCE_LINES = IMAGE_LIST_CARD.source_lines
CARD_SOURCE_CHARS = IMAGE_LIST_CARD.source_chars
assert IMAGES_CARD.source_lines == CARD_SOURCE_LINES
# A folder name wider than the sources of either card
TOO_WIDE = "0" * max(IMAGES_CARD.source_chars, IMAGE_LIST_CARD.source_chars)
FS_PATH = "Users/alice/Pictures/holiday_2019.jpg"
CACHE_URL = "https://cdn.example.com/img/IMG_0042.jpg?w=800"
OFFSET = 123456 * 512
CARVER = (
    {"rel_path": "foremost/jpg/00123456.jpg", "filename": "00123456.jpg"},
    {"discovered_by": "foremost_carver", "run_id": "r-carver",
     "carved_offset_bytes": OFFSET, "carved_tool_output": "jpg/00123456.jpg"},
)
FILE_SYSTEM = (
    {"rel_path": FS_PATH, "filename": "holiday_2019.jpg"},
    {"discovered_by": "filesystem_images", "run_id": "r-fs", "fs_path": FS_PATH, "partition_index": 2},
)
SECOND_PATH = (
    {"rel_path": "Backup/holiday_2019.jpg", "filename": "holiday_2019.jpg"},
    {"discovered_by": "filesystem_images", "run_id": "r-fs2", "fs_path": "Backup/holiday_2019.jpg",
     "partition_index": 1},
)
CACHE = (
    {"rel_path": "cache_simple/carved/abababababababab.jpg", "filename": "abababababababab.jpg"},
    {"discovered_by": "cache_simple", "run_id": "r-cache", "cache_url": CACHE_URL, "cache_key": CACHE_URL},
)

EXPECTED_LINES = [
    "Filesystem: Backup/holiday_2019.jpg (Partition 1)",
    "Filesystem: Users/alice/Pictures/holiday_2019.jpg (Partition 2)",
    f"Chromium Cache: {CACHE_URL}",
    "Foremost Carver: offset 63209472 (0x3C48000)",
]


def database(finds, sha: str = "a" * 64) -> sqlite3.Connection:
    """An evidence database with one picture ingested by ``finds``, in that order."""
    conn = _baseline_connection()
    for image_data, discovery_data in finds:
        insert_image_with_discovery(
            conn, EV, {**image_data, "sha256": sha, "md5": "b" * 32, "size_bytes": 10}, dict(discovery_data),
        )
    conn.commit()
    return conn


def render_images(conn, locale: str = "en", **config) -> str:
    return ImagesModule().render(conn, EV, {
        "_translations": get_translations(locale), "_locale": locale, **config,
    })


def render_appendix(conn, locale: str = "en", **config) -> str:
    return AppendixImageListModule().render(conn, EV, {
        "_translations": get_translations(locale), "_locale": locale, **config,
    })


def texts(html: str, css_class: str) -> List[str]:
    """Text of every ``<div class="css_class">``, whitespace collapsed."""
    found = []
    for match in re.finditer(rf'<div class="{css_class}"[^>]*>(.*?)</div>', html, re.S):
        found.append(" ".join(re.sub(r"<[^>]+>", "", match.group(1)).split()))
    return found


FINDS = (CARVER, FILE_SYSTEM, CACHE, SECOND_PATH)


@pytest.mark.parametrize("render", [render_images, render_appendix], ids=["images", "appendix"])
@pytest.mark.parametrize("config", [{}, {"include_url": True, "include_cache_key": True}], ids=["defaults", "urls"])
def test_every_order_of_the_ingestions_gives_the_same_report(render, config):
    reports = set()
    for order in itertools.permutations(FINDS):
        conn = database(order)
        reports.add(render(conn, **config))
        conn.close()

    assert len(reports) == 1


def test_images_module_shows_the_name_and_every_source():
    conn = database((CARVER, CACHE, FILE_SYSTEM, SECOND_PATH))

    html = render_images(conn)

    assert texts(html, "image-filename") == ["holiday_2019.jpg"]
    assert texts(html, "image-source") == EXPECTED_LINES
    conn.close()


def test_appendix_lists_every_source_under_found_by():
    conn = database((CACHE, CARVER, SECOND_PATH, FILE_SYSTEM))

    html = render_appendix(conn)

    assert texts(html, "appendix-image-source") == EXPECTED_LINES
    conn.close()


def test_the_copy_path_is_labelled():
    conn = database((CARVER, FILE_SYSTEM))

    assert texts(render_images(conn, include_filepath=True), "image-path") == ["Copy: foremost/jpg/00123456.jpg"]
    conn.close()


def test_images_module_without_sources():
    conn = database((CARVER, FILE_SYSTEM))

    html = render_images(conn, include_sources=False)

    assert texts(html, "image-source") == []
    assert texts(html, "image-filename") == ["holiday_2019.jpg"]
    conn.close()


def test_partition_is_named_only_with_more_than_one():
    conn = database((CARVER, FILE_SYSTEM))

    assert texts(render_images(conn), "image-source") == [
        f"Filesystem: {FS_PATH}",
        "Foremost Carver: offset 63209472 (0x3C48000)",
    ]
    conn.close()


def test_german_labels():
    conn = database(FINDS)

    assert texts(render_images(conn, "de"), "image-source") == [
        "Filesystem: Backup/holiday_2019.jpg (Partition 1)",
        "Filesystem: Users/alice/Pictures/holiday_2019.jpg (Partition 2)",
        f"Chromium Cache: {CACHE_URL}",
        "Foremost Carver: Offset 63209472 (0x3C48000)",
    ]
    assert texts(render_images(conn, "de", include_filepath=True), "image-path") == [
        "Kopie: foremost/jpg/00123456.jpg"
    ]
    conn.close()


def test_sort_by_filename_uses_the_name_shown():
    conn = _baseline_connection()
    for number, (copy_name, path) in enumerate([("00000001.jpg", "z/zebra.jpg"), ("ffff.jpg", "a/apple.jpg")]):
        insert_image_with_discovery(
            conn, EV, {"rel_path": copy_name, "filename": copy_name, "sha256": f"{number:064x}"},
            {"discovered_by": "filesystem_images", "run_id": "r", "fs_path": path},
        )
    conn.commit()

    assert texts(render_images(conn, sort_by="filename_asc"), "image-filename") == ["apple.jpg", "zebra.jpg"]
    assert texts(render_images(conn, sort_by="filename_desc"), "image-filename") == ["zebra.jpg", "apple.jpg"]
    conn.close()


def _many_paths(count: int, folder: str = "Windows/WinSxS") -> sqlite3.Connection:
    conn = _baseline_connection()
    for number in range(count):
        insert_image_with_discovery(
            conn, EV, {"rel_path": "x.jpg", "filename": "x.jpg", "sha256": "c" * 64, "md5": "e" * 32},
            {"discovered_by": "filesystem_images", "run_id": "r", "fs_path": f"{folder}/{number:03d}/icon.png"},
        )
    conn.commit()
    return conn


@pytest.mark.parametrize(
    "render, prefix", [(render_images, "image"), (render_appendix, "appendix-image")], ids=["images", "appendix"],
)
def test_a_picture_with_many_paths_lists_every_one_after_the_grid(render, prefix):
    conn = _many_paths(60)
    every_line = [f"Filesystem: Windows/WinSxS/{number:03d}/icon.png" for number in range(60)]

    html = render(conn)

    # The card holds the first ten in the fixed order and the number of the others
    assert texts(html, f"{prefix}-source") == every_line[:CARD_SOURCE_LINES]
    assert texts(html, f"{prefix}-sources-more") == ["and 50 more, listed after the images"]
    # After the grid: the picture and every source
    assert texts(html, f"{prefix}-sources-entry-name") == [f"icon.png (MD5: {'e' * 32})"]
    assert texts(html, f"{prefix}-source-listed") == every_line
    conn.close()


@pytest.mark.parametrize(
    "render, prefix", [(render_images, "image"), (render_appendix, "appendix-image")], ids=["images", "appendix"],
)
def test_a_card_holds_only_as_many_characters_as_fit_a_page(render, prefix):
    conn = _many_paths(3, folder="Users/" + TOO_WIDE)

    html = render(conn)

    assert texts(html, f"{prefix}-source") == []
    assert texts(html, f"{prefix}-sources-more") == ["3 sources, listed after the images"]
    assert len(texts(html, f"{prefix}-source-listed")) == 3
    conn.close()


def test_short_source_lists_stay_on_the_card():
    conn = _many_paths(CARD_SOURCE_LINES)

    html = render_appendix(conn)

    assert len(texts(html, "appendix-image-source")) == CARD_SOURCE_LINES
    assert texts(html, "appendix-image-sources-more") == []
    assert 'class="appendix-image-sources-after"' not in html
    conn.close()


@pytest.mark.parametrize(
    "lengths, shown",
    [
        ([], 0),
        ([10] * CARD_SOURCE_LINES, CARD_SOURCE_LINES),
        ([10] * (CARD_SOURCE_LINES + 1), CARD_SOURCE_LINES),
        ([CARD_SOURCE_CHARS // 2, CARD_SOURCE_CHARS // 2, 1], 2),
        ([CARD_SOURCE_CHARS + 1, 1], 0),
    ],
)
def test_card_source_lines(lengths, shown):
    lines = [str(number) * length for number, length in enumerate(lengths)]

    card, left_out = card_source_lines(lines, IMAGE_LIST_CARD)

    assert card == lines[:shown]
    assert left_out == len(lines) - shown


def test_images_module_without_sources_lists_none_after_the_grid():
    conn = _many_paths(60)

    html = render_images(conn, include_sources=False)

    assert 'class="image-sources-after"' not in html
    conn.close()


def test_other_sources_and_evidence_text_are_escaped():
    conn = _baseline_connection()
    insert_image_with_discovery(
        conn, EV, {"rel_path": "x.png", "filename": "0123.png", "sha256": "d" * 64},
        {"discovered_by": "media_history", "run_id": "r", "fs_path": "Users/a/Media History",
         "cache_url": "https://music.example/<b>album</b>"},
    )
    insert_image_with_discovery(
        conn, EV, {"rel_path": "x.png", "filename": "0123.png", "sha256": "d" * 64},
        {"discovered_by": "scalpel", "run_id": "r", "carved_tool_output": "png-0-1/00000077.png"},
    )
    conn.commit()

    html = render_images(conn)

    assert "<b>album</b>" not in html
    assert texts(html, "image-source") == [
        "Scalpel: png-0-1/00000077.png",
        "Chromium Media History: https://music.example/&lt;b&gt;album&lt;/b&gt;, Users/a/Media History",
    ]
    assert texts(html, "image-filename") == ["00000077.png"]
    conn.close()


def test_database_without_discoveries_gives_no_lines():
    conn = sqlite3.connect(":memory:")

    assert image_source_lines(conn, EV, [1], get_translations("en")) == {}
    conn.close()


def test_german_text_of_a_long_source_list():
    conn = _many_paths(12)

    html = render_appendix(conn, "de")

    assert texts(html, "appendix-image-sources-more") == ["und 2 weitere, nach den Bildern aufgeführt"]
    assert texts(html, "appendix-image-sources-after-title") == ["Quellen der Bilder mit langen Quellenlisten"]
    conn.close()


TWINS = [
    ({"rel_path": f"carved/{copy}.jpg", "filename": f"{copy}.jpg", "sha256": sha, "md5": md5,
      "ts_utc": "2025-01-01T00:00:00Z"},
     {"discovered_by": "filesystem_images", "run_id": "r", "fs_path": f"{folder}/IMG_0001.jpg"})
    for copy, sha, md5, folder in (
        ("00000001", "1" * 64, "1" * 32, "Users/a"),
        ("00000002", "2" * 64, "2" * 32, "Users/b"),
    )
]


@pytest.mark.parametrize("render", [render_images, render_appendix], ids=["images", "appendix"])
@pytest.mark.parametrize("sort_by", ["filename_asc", "filename_desc", "date_desc", "date_asc"])
def test_pictures_with_one_name_keep_their_order_whatever_the_ingestion_order(render, sort_by):
    reports = []
    for order in (TWINS, TWINS[::-1]):
        conn = _baseline_connection()
        for image_data, discovery_data in order:
            insert_image_with_discovery(conn, EV, dict(image_data), dict(discovery_data))
        conn.commit()
        reports.append(render(conn, sort_by=sort_by, include_filepath=True, limit=1))
        reports.append(render(conn, sort_by=sort_by, include_filepath=True))
        conn.close()

    assert reports[0] == reports[2]  # Max Images 1 picks the same picture
    assert reports[1] == reports[3]
    assert "1" * 32 in reports[1] and "2" * 32 in reports[1]


@pytest.mark.parametrize(
    "locale, expected",
    [("en", "1 source, listed after the images"), ("de", "1 Quelle, nach den Bildern aufgeführt")],
)
@pytest.mark.parametrize(
    "render, prefix", [(render_images, "image"), (render_appendix, "appendix-image")], ids=["images", "appendix"],
)
def test_one_overlong_source_is_named_in_the_singular(render, prefix, locale, expected):
    conn = _many_paths(1, folder="Users/" + TOO_WIDE)

    html = render(conn, locale)

    assert texts(html, f"{prefix}-sources-more") == [expected]
    assert len(texts(html, f"{prefix}-source-listed")) == 1
    conn.close()
