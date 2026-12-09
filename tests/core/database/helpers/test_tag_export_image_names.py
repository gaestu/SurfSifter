"""The images of the Tag Summary workbook are named and ordered by the name shown (issue #178).

A picture is stored once per evidence; the name of its copy
(``images.filename``) comes from the extractor that ingested it first. The
tagged images and the hash matches of the workbook take the name shown (as
in the Images tab and the image report modules, #158) as their name column
and order by it, pictures with the same name by SHA-256. So the order of the
ingestions does not change the names, nor the order of pictures with the
same time stamp.
"""
from __future__ import annotations

import itertools
import sqlite3
from typing import List, Tuple

import pytest

from core.database.helpers.images import insert_image_with_discovery
from core.database.helpers.tag_export import (
    get_reference_list_match_export,
    get_tagged_artifact_export,
)
from core.database.schema.validator import _baseline_connection

EV = 1
TS = "2024-03-01T10:00:00+00:00"
FS_PATH = "Users/alice/Pictures/holiday_2019.jpg"
OTHER_PATH = "Backup/holiday_2019.jpg"
CACHE_URL = "https://cdn.example.com/img/IMG_0042.jpg?w=800"
# Two different pictures with the same name on the file system; the one
# with the smaller SHA-256 is listed first
SHA_HOLIDAY_A = "1" * 64
SHA_HOLIDAY_B = "2" * 64
SHA_CACHE = "3" * 64
SHA_CARVER = "4" * 64

FILE_SYSTEM = "file system"
CACHE = "cache"
CARVER = "carver"


def _carved(sha: str, offset_sectors: int, ext: str = "jpg"):
    name = f"{offset_sectors:08d}.{ext}"
    return (sha, {"rel_path": f"foremost/{ext}/{name}", "filename": name},
            {"discovered_by": "foremost_carver", "run_id": "r-carver",
             "carved_offset_bytes": offset_sectors * 512, "carved_tool_output": f"{ext}/{name}"})


# Per extractor, the finds it ingests: (sha256, image data, discovery data)
FINDS = {
    FILE_SYSTEM: [
        (SHA_HOLIDAY_A, {"rel_path": FS_PATH, "filename": "holiday_2019.jpg"},
         {"discovered_by": "filesystem_images", "run_id": "r-fs", "fs_path": FS_PATH,
          "partition_index": 2}),
        (SHA_HOLIDAY_B, {"rel_path": OTHER_PATH, "filename": "holiday_2019.jpg"},
         {"discovered_by": "filesystem_images", "run_id": "r-fs", "fs_path": OTHER_PATH,
          "partition_index": 2}),
    ],
    CACHE: [
        (SHA_HOLIDAY_A, {"rel_path": "cache_simple/carved/abababababababab.jpg",
                         "filename": "abababababababab.jpg"},
         {"discovered_by": "cache_simple", "run_id": "r-cache", "cache_url": CACHE_URL,
          "cache_key": CACHE_URL}),
        (SHA_CACHE, {"rel_path": "cache_simple/carved/cdcdcdcdcdcdcdcd.png",
                     "filename": "cdcdcdcdcdcdcdcd.png"},
         {"discovered_by": "cache_simple", "run_id": "r-cache",
          "cache_url": "https://example.org/static/banner.png",
          "cache_key": "https://example.org/static/banner.png"}),
    ],
    CARVER: [
        _carved(SHA_HOLIDAY_A, 123456),
        _carved(SHA_HOLIDAY_B, 777),
        _carved(SHA_CACHE, 222222, "png"),
        _carved(SHA_CARVER, 999999),
    ],
}

# Names shown and SHA-256, in the order of the workbook (all with the same
# time stamp, so by name, then SHA-256)
EXPECTED = [
    ("00999999.jpg", SHA_CARVER),
    ("banner.png", SHA_CACHE),
    ("holiday_2019.jpg", SHA_HOLIDAY_A),
    ("holiday_2019.jpg", SHA_HOLIDAY_B),
]

# Every order of the three extractors: file system, cache or carver first
ORDERS = list(itertools.permutations((FILE_SYSTEM, CACHE, CARVER)))
ORDER_IDS = ["-".join(order).replace(" ", "_") for order in ORDERS]


def database(order, *, time_stamp_from_cache_only: bool = False) -> sqlite3.Connection:
    """An evidence database whose extractors ran in ``order``; every picture tagged and matched.

    Every find carries a time stamp, and the picture keeps the one of its
    first find, unless ``time_stamp_from_cache_only``: then only the cache
    finds carry one, as the ingestions do (Filesystem Images and the carvers
    give none).
    """
    conn = _baseline_connection()
    for number, extractor in enumerate(order):
        finds = FINDS[extractor]
        ts = None if time_stamp_from_cache_only and extractor != CACHE else TS
        # The pictures of one extractor in changing order, so the ids change too
        for sha, image_data, discovery_data in (finds if number % 2 else reversed(finds)):
            insert_image_with_discovery(
                conn, EV, {**image_data, "sha256": sha, "md5": sha[:32], "ts_utc": ts,
                           "size_bytes": 10},
                dict(discovery_data),
            )
    tag_id = conn.execute(
        "INSERT INTO tags (evidence_id, name, name_normalized, created_by) VALUES (?, 'T', 't', 'test')",
        (EV,),
    ).lastrowid
    for (image_id, md5) in conn.execute("SELECT id, md5 FROM images ORDER BY id").fetchall():
        conn.execute(
            "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id, tagged_by) "
            "VALUES (?, ?, 'image', ?, 'test')",
            (tag_id, EV, image_id),
        )
        conn.execute(
            "INSERT INTO hash_matches (evidence_id, image_id, db_name, db_md5, list_name) "
            "VALUES (?, ?, 'L', ?, 'L')",
            (EV, image_id, md5),
        )
    conn.commit()
    return conn


def sha_by_id(conn) -> dict:
    return {row[0]: row[1] for row in conn.execute("SELECT id, sha256 FROM images")}


def tagged_images(conn) -> List[Tuple[str, str]]:
    (tag,) = get_tagged_artifact_export(conn, EV, top_n=10)
    (section,) = tag["sections"]
    assert section["artifact_type"] == "image"
    shas = sha_by_id(conn)
    return [
        (row[0], shas[meta["image_id"]])
        for row, meta in zip(section["rows"], section["row_metadata"])
    ]


def matched_images(conn) -> List[Tuple[str, str]]:
    (bucket,) = [b for b in get_reference_list_match_export(conn, EV, top_n=10) if b["kind"] == "image"]
    shas = sha_by_id(conn)
    return [
        (row[0], shas[meta["image_id"]])
        for row, meta in zip(bucket["rows"], bucket["row_metadata"])
    ]


@pytest.mark.parametrize("order", ORDERS, ids=ORDER_IDS)
def test_tagged_images_have_the_name_shown_in_a_fixed_order(order):
    conn = database(order)

    assert tagged_images(conn) == EXPECTED
    conn.close()


@pytest.mark.parametrize("order", ORDERS, ids=ORDER_IDS)
def test_hash_matches_have_the_name_shown_in_a_fixed_order(order):
    conn = database(order)

    assert matched_images(conn) == EXPECTED
    conn.close()


def test_the_position_of_a_picture_with_a_time_stamp_still_depends_on_the_first_ingestion():
    """Pins the behaviour as it is, not a wanted one.

    The names are the same in every order of the ingestions. The time stamp,
    the first key of the order (newest first, without one last), is the one
    of the first ingestion, and of the extractors only the Chromium and
    Firefox caches give one: a picture the cache stored first comes before the
    pictures without a time stamp, so its position depends on the first
    ingestion.
    """
    orders = {}
    for order in ORDERS:
        conn = database(order, time_stamp_from_cache_only=True)
        tagged, matched = tagged_images(conn), matched_images(conn)
        assert matched == tagged
        assert sorted(tagged) == sorted(EXPECTED)
        orders[order] = tagged
        conn.close()

    # Cache first: the two pictures it stored have a time stamp and come first
    assert orders[(CACHE, FILE_SYSTEM, CARVER)] == [
        ("banner.png", SHA_CACHE),
        ("holiday_2019.jpg", SHA_HOLIDAY_A),
        ("00999999.jpg", SHA_CARVER),
        ("holiday_2019.jpg", SHA_HOLIDAY_B),
    ]
    # Carver first: no picture has a time stamp, so all are ordered by name
    assert orders[(CARVER, CACHE, FILE_SYSTEM)] == EXPECTED
    assert len({tuple(names) for names in orders.values()}) > 1


def test_a_picture_matched_in_two_lists_has_one_row_in_each_under_the_name_shown():
    conn = database((CARVER, CACHE, FILE_SYSTEM))
    for (image_id, md5) in conn.execute("SELECT id, md5 FROM images ORDER BY id DESC").fetchall():
        conn.execute(
            "INSERT INTO hash_matches (evidence_id, image_id, db_name, db_md5, list_name) "
            "VALUES (?, ?, 'M', ?, 'M')",
            (EV, image_id, md5),
        )
    conn.commit()
    shas = sha_by_id(conn)

    buckets = [b for b in get_reference_list_match_export(conn, EV, top_n=10) if b["kind"] == "image"]

    assert [b["list_name"] for b in buckets] == ["L", "M"]
    for bucket in buckets:
        assert bucket["total"] == 4
        assert [
            (row[0], shas[meta["image_id"]])
            for row, meta in zip(bucket["rows"], bucket["row_metadata"])
        ] == EXPECTED
    conn.close()


def test_top_n_takes_the_first_pictures_of_the_order():
    for order in ORDERS:
        conn = database(order)
        (tag,) = get_tagged_artifact_export(conn, EV, top_n=3)
        (bucket,) = [
            b for b in get_reference_list_match_export(conn, EV, top_n=3) if b["kind"] == "image"
        ]

        assert [row[0] for row in tag["sections"][0]["rows"]] == [name for name, _ in EXPECTED[:3]]
        assert tag["sections"][0]["total"] == 4
        assert [row[0] for row in bucket["rows"]] == [name for name, _ in EXPECTED[:3]]
        assert bucket["total"] == 4
        conn.close()


def test_a_newer_picture_still_comes_first():
    """The time stamp stays the first key of the order; the name shown breaks its ties."""
    conn = database((CARVER, CACHE, FILE_SYSTEM))
    conn.execute(
        "UPDATE images SET ts_utc = '2025-01-01T00:00:00+00:00' WHERE sha256 = ?", (SHA_HOLIDAY_B,)
    )

    assert tagged_images(conn)[0] == ("holiday_2019.jpg", SHA_HOLIDAY_B)
    assert matched_images(conn)[0] == ("holiday_2019.jpg", SHA_HOLIDAY_B)
    conn.close()


def test_exporting_changes_no_row_of_the_pictures():
    conn = database((CARVER, CACHE, FILE_SYSTEM))
    before = [tuple(row) for row in conn.execute("SELECT * FROM images ORDER BY id")]
    finds_before = [tuple(row) for row in conn.execute("SELECT * FROM image_discoveries ORDER BY id")]

    get_tagged_artifact_export(conn, EV, top_n=10)
    get_reference_list_match_export(conn, EV, top_n=10)

    assert [tuple(row) for row in conn.execute("SELECT * FROM images ORDER BY id")] == before
    assert [tuple(row) for row in conn.execute("SELECT * FROM image_discoveries ORDER BY id")] == finds_before
    # The copy keeps the name the first ingestion gave it
    assert conn.execute(
        "SELECT filename FROM images WHERE sha256 = ?", (SHA_HOLIDAY_A,)
    ).fetchone()[0] == "00123456.jpg"
    conn.close()


def test_a_database_without_finds_uses_the_name_of_the_copy():
    conn = database((CARVER, CACHE, FILE_SYSTEM))
    conn.execute("DROP TABLE image_discoveries")

    names = [name for name, _ in tagged_images(conn)]

    assert names == ["00000777.jpg", "00123456.jpg", "00222222.png", "00999999.jpg"]
    assert [name for name, _ in matched_images(conn)] == names
    conn.close()
