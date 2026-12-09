"""The notes of the Timeline events of images use the name shown (issue #178).

A picture is stored once per evidence; the name of its copy
(``images.filename``) comes from the extractor that ingested it first. The
notes of the image events are built from the name shown (as in the Images
tab, #158), so a note names a picture the same way in whichever order the
extractors ran (whether the picture has an image event still depends on the
first ingestion).
"""
from __future__ import annotations

import dataclasses
import itertools
import sqlite3
from typing import Dict, List

import pytest

from app.features.timeline.config import DEFAULT_TIMELINE_CONFIG, TimelineConfig
from app.features.timeline.engine import (
    build_timeline,
    map_image_discoveries_to_events,
    map_images_to_events,
)
from core.database.helpers.images import insert_image_with_discovery
from core.database.schema.validator import _baseline_connection

EV = 1
TS = "2024-03-01T10:00:00+00:00"
FS_PATH = "Users/alice/Pictures/holiday_2019.jpg"
CACHE_URL = "https://cdn.example.com/img/IMG_0042.jpg?w=800"
SHA_THREE = "1" * 64
SHA_CACHE = "2" * 64
SHA_CARVER = "3" * 64

FILE_SYSTEM = "file system"
CACHE = "cache"
CARVER = "carver"

# Per extractor, the finds it ingests: (sha256, image data, discovery data)
FINDS = {
    FILE_SYSTEM: [
        (SHA_THREE, {"rel_path": FS_PATH, "filename": "holiday_2019.jpg"},
         {"discovered_by": "filesystem_images", "run_id": "r-fs", "fs_path": FS_PATH,
          "partition_index": 2}),
    ],
    CACHE: [
        (SHA_THREE, {"rel_path": "cache_simple/carved/abababababababab.jpg",
                     "filename": "abababababababab.jpg"},
         {"discovered_by": "cache_simple", "run_id": "r-cache", "cache_url": CACHE_URL,
          "cache_key": CACHE_URL, "cache_response_time": TS}),
        (SHA_CACHE, {"rel_path": "cache_simple/carved/cdcdcdcdcdcdcdcd.png",
                     "filename": "cdcdcdcdcdcdcdcd.png"},
         {"discovered_by": "cache_simple", "run_id": "r-cache",
          "cache_url": "https://example.org/static/banner.png",
          "cache_key": "https://example.org/static/banner.png", "cache_response_time": TS}),
    ],
    CARVER: [
        (SHA_THREE, {"rel_path": "foremost/jpg/00123456.jpg", "filename": "00123456.jpg"},
         {"discovered_by": "foremost_carver", "run_id": "r-carver",
          "carved_offset_bytes": 123456 * 512, "carved_tool_output": "jpg/00123456.jpg"}),
        (SHA_CACHE, {"rel_path": "foremost/png/00222222.png", "filename": "00222222.png"},
         {"discovered_by": "foremost_carver", "run_id": "r-carver",
          "carved_offset_bytes": 222222 * 512, "carved_tool_output": "png/00222222.png"}),
        (SHA_CARVER, {"rel_path": "foremost/jpg/00999999.jpg", "filename": "00999999.jpg"},
         {"discovered_by": "foremost_carver", "run_id": "r-carver",
          "carved_offset_bytes": 999999 * 512, "carved_tool_output": "jpg/00999999.jpg"}),
    ],
}

# Every order of the three extractors: file system, cache or carver first
ORDERS = list(itertools.permutations((FILE_SYSTEM, CACHE, CARVER)))
ORDER_IDS = ["-".join(order).replace(" ", "_") for order in ORDERS]


def database(order, *, time_stamp_from_cache_only: bool = False) -> sqlite3.Connection:
    """An evidence database whose extractors ran in ``order``.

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
                conn, EV, {**image_data, "sha256": sha, "ts_utc": ts, "size_bytes": 10},
                dict(discovery_data),
            )
    conn.commit()
    return conn


def sha_of(conn, table: str, ref_id: int) -> str:
    if table == "images":
        return conn.execute("SELECT sha256 FROM images WHERE id = ?", (ref_id,)).fetchone()[0]
    return conn.execute(
        "SELECT i.sha256 FROM image_discoveries d JOIN images i ON i.id = d.image_id WHERE d.id = ?",
        (ref_id,),
    ).fetchone()[0]


def notes_by_picture(conn, events) -> Dict[str, List[str]]:
    notes: Dict[str, List[str]] = {}
    for event in events:
        notes.setdefault(sha_of(conn, event.ref_table, event.ref_id), []).append(event.note)
    return {sha: sorted(texts) for sha, texts in notes.items()}


def config_with(sources) -> TimelineConfig:
    return dataclasses.replace(DEFAULT_TIMELINE_CONFIG, sources=sources)


def discoveries_config() -> TimelineConfig:
    # The mapper of image_discoveries runs only when it is configured; its
    # default templates are used
    return config_with({"image_discoveries": {"confidence": "medium"}})


@pytest.mark.parametrize("order", ORDERS, ids=ORDER_IDS)
def test_image_notes_use_the_name_shown(order):
    conn = database(order)

    events = map_images_to_events(conn, EV, DEFAULT_TIMELINE_CONFIG)

    assert notes_by_picture(conn, events) == {
        SHA_THREE: ["Image: holiday_2019.jpg"],
        SHA_CACHE: ["Image: banner.png"],
        SHA_CARVER: ["Image: 00999999.jpg"],
    }
    conn.close()


@pytest.mark.parametrize("order", ORDERS, ids=ORDER_IDS)
def test_discovery_notes_use_the_name_shown(order):
    conn = database(order)

    events = map_image_discoveries_to_events(conn, EV, discoveries_config())

    assert notes_by_picture(conn, events) == {
        SHA_THREE: sorted([
            "Image discovered by filesystem_images: holiday_2019.jpg",
            "Image discovered by cache_simple: holiday_2019.jpg",
            "Image discovered by foremost_carver: holiday_2019.jpg",
            f"Image cached: holiday_2019.jpg ({CACHE_URL})",
        ]),
        SHA_CACHE: sorted([
            "Image discovered by cache_simple: banner.png",
            "Image discovered by foremost_carver: banner.png",
            "Image cached: banner.png (https://example.org/static/banner.png)",
        ]),
        SHA_CARVER: ["Image discovered by foremost_carver: 00999999.jpg"],
    }
    conn.close()


def test_every_order_gives_the_same_notes_in_a_built_timeline():
    config = config_with({**DEFAULT_TIMELINE_CONFIG.sources, **discoveries_config().sources})
    results = set()
    for order in ORDERS:
        conn = database(order)
        events = build_timeline(conn, EV, config)
        results.add(tuple(sorted(
            (event.kind, sha_of(conn, event.ref_table, event.ref_id), event.note) for event in events
        )))
        conn.close()

    assert len(results) == 1
    # Three image events and eight discovery events (a mapper that fails is
    # skipped by build_timeline, so the count shows that both ran)
    (events,) = results
    assert len(events) == 11
    assert ("image_extracted", SHA_THREE, "Image: holiday_2019.jpg") in events


@pytest.mark.parametrize("order", ORDERS, ids=ORDER_IDS)
def test_whether_a_picture_has_an_image_event_still_depends_on_the_first_ingestion(order):
    """Pins the behaviour as it is, not a wanted one.

    ``images.ts_utc`` is the time stamp of the first ingestion, and of the
    extractors only the Chromium and Firefox caches give one. An image event
    is made only for a picture with a time stamp: with the cache first the
    picture has an event, and its note has the name on the file system; with
    the file system or the carver first it has none.
    """
    conn = database(order, time_stamp_from_cache_only=True)

    notes = notes_by_picture(conn, map_images_to_events(conn, EV, DEFAULT_TIMELINE_CONFIG))

    if order[0] == CACHE:
        assert notes[SHA_THREE] == ["Image: holiday_2019.jpg"]
    else:
        assert SHA_THREE not in notes
    conn.close()


def test_building_changes_no_row_of_the_pictures():
    conn = database((CARVER, CACHE, FILE_SYSTEM))
    before = [tuple(row) for row in conn.execute("SELECT * FROM images ORDER BY id")]
    finds_before = [tuple(row) for row in conn.execute("SELECT * FROM image_discoveries ORDER BY id")]

    map_images_to_events(conn, EV, DEFAULT_TIMELINE_CONFIG)
    map_image_discoveries_to_events(conn, EV, discoveries_config())

    assert [tuple(row) for row in conn.execute("SELECT * FROM images ORDER BY id")] == before
    assert [tuple(row) for row in conn.execute("SELECT * FROM image_discoveries ORDER BY id")] == finds_before
    # The copy keeps the name the first ingestion gave it
    assert conn.execute(
        "SELECT filename FROM images WHERE sha256 = ?", (SHA_THREE,)
    ).fetchone()[0] == "00123456.jpg"
    conn.close()


def test_a_template_with_filename_gets_the_name_shown():
    """A template of an existing configuration keeps working with ``{filename}``."""
    conn = database((CARVER, FILE_SYSTEM, CACHE))
    config = config_with({"images": {"mappings": [
        {"timestamp_field": "ts_utc", "kind": "image_extracted",
         "note_template": "{filename} | {rel_path} | {discovered_by}"},
    ]}})

    events = map_images_to_events(conn, EV, config)

    assert notes_by_picture(conn, events)[SHA_THREE] == [
        "holiday_2019.jpg | foremost/jpg/00123456.jpg | foremost_carver"
    ]
    conn.close()


def test_a_database_without_finds_uses_the_name_of_the_copy():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        "CREATE TABLE images (id INTEGER PRIMARY KEY, evidence_id INTEGER, filename TEXT, "
        "first_discovered_by TEXT, ts_utc TEXT, rel_path TEXT)"
    )
    conn.execute(
        "INSERT INTO images VALUES (1, ?, 'copy.jpg', 'foremost_carver', ?, 'carved/copy.jpg')",
        (EV, TS),
    )

    events = map_images_to_events(conn, EV, DEFAULT_TIMELINE_CONFIG)

    assert [event.note for event in events] == ["Image: copy.jpg"]
    conn.close()
