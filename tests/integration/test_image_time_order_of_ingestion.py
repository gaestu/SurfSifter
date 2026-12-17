"""The time of a picture does not depend on the order of the ingestions (issue #193).

Acceptance criteria of the issue:

- the same picture found by a cache extractor and by Filesystem Images has
  the same time, Timeline event and position in the workbook in both orders
  of ingestion;
- a picture without any find that gives a time has none.

The pictures are ingested with ``insert_image_with_discovery``, as the
extractors do: a browser cache writes the time of its entry into
``images.ts_utc`` and ``cache_response_time``; Filesystem Images writes no
``ts_utc``, only ``fs_mtime_epoch``; a carver and a favicon extractor write
no time (a favicon find may carry a URL, never a cache time).

Every view is checked in the same case: the helper, the rows of the Images
tab (data access), the Timeline, the Tag Summary workbook and the two image
report modules.
"""
from __future__ import annotations

import re
import sqlite3
from typing import Any, Dict, List, Tuple

import pytest

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.timeline.config import DEFAULT_TIMELINE_CONFIG
from app.features.timeline.engine import build_timeline, map_images_to_events
from core.database.helpers.image_times import (
    TIME_FROM_CACHE_ENTRY,
    TIME_FROM_FILE_MODIFIED,
    get_image_time,
)
from core.database.helpers.images import insert_image_with_discovery
from core.database.helpers.tag_export import get_tagged_artifact_export
from reports.appendix.image_list.module import AppendixImageListModule
from reports.locales import get_translations
from reports.modules.images.module import ImagesModule

pytestmark = pytest.mark.integration

# The picture of the criterion: found by a browser cache and on the file
# system. Its file is older than its cache entry; the cache entry gives the
# time in either order.
SHA_BOTH = "1" * 64
CACHE_TIME = "2024-03-01T10:00:00+00:00"
BOTH_MTIME = 1577836800  # 2020-01-01T00:00:00Z
# A picture found on the file system only: the modified time of its file,
# between the two times of the first picture
SHA_FILE = "2" * 64
FILE_MTIME = 1654041600  # 2022-06-01T00:00:00Z
FILE_TIME = "2022-06-01T00:00:00+00:00"
# Pictures without a find that gives a time: a carved one and a favicon
# (whose stored time stamp is set, to show that it is not read)
SHA_CARVED = "3" * 64
SHA_FAVICON = "4" * 64
STORED_TS = "2030-01-01T00:00:00+00:00"

CACHE = "cache"
FILE_SYSTEM = "file system"
CARVER = "carver"
FAVICON = "favicon"

# Per extractor, the finds it ingests: (sha256, image data, discovery data)
FINDS: Dict[str, List[Tuple[str, Dict[str, Any], Dict[str, Any]]]] = {
    CACHE: [
        (SHA_BOTH,
         {"rel_path": "cache_simple/carved/abababababababab.jpg", "filename": "abababababababab.jpg",
          "ts_utc": CACHE_TIME},
         {"discovered_by": "cache_simple", "run_id": "r-cache",
          "cache_url": "https://cdn.example.com/img/IMG_0042.jpg", "cache_key": "k1",
          "cache_response_time": CACHE_TIME}),
    ],
    FILE_SYSTEM: [
        (SHA_BOTH, {"rel_path": "Users/alice/Pictures/holiday_2019.jpg", "filename": "holiday_2019.jpg"},
         {"discovered_by": "filesystem_images", "run_id": "r-fs",
          "fs_path": "Users/alice/Pictures/holiday_2019.jpg", "partition_index": 1,
          "fs_mtime_epoch": BOTH_MTIME}),
        (SHA_FILE, {"rel_path": "Users/alice/Pictures/sunset.jpg", "filename": "sunset.jpg"},
         {"discovered_by": "filesystem_images", "run_id": "r-fs",
          "fs_path": "Users/alice/Pictures/sunset.jpg", "partition_index": 1,
          "fs_mtime_epoch": FILE_MTIME}),
    ],
    CARVER: [
        (SHA_BOTH, {"rel_path": "foremost/jpg/00123456.jpg", "filename": "00123456.jpg"},
         {"discovered_by": "foremost_carver", "run_id": "r-carver",
          "carved_offset_bytes": 123456 * 512, "carved_tool_output": "jpg/00123456.jpg"}),
        (SHA_CARVED, {"rel_path": "foremost/jpg/00999999.jpg", "filename": "00999999.jpg",
                      "ts_utc": STORED_TS},
         {"discovered_by": "foremost_carver", "run_id": "r-carver",
          "carved_offset_bytes": 999999 * 512, "carved_tool_output": "jpg/00999999.jpg"}),
    ],
    FAVICON: [
        (SHA_FAVICON, {"rel_path": "favicons/firefox/44/icon.png", "filename": "icon.png",
                       "ts_utc": STORED_TS},
         {"discovered_by": "firefox_favicons", "run_id": "r-fav",
          "cache_url": "https://example.org/favicon.png"}),
    ],
}

# The two orders of the criterion (cache first, file system first), with
# the pictures without a time ingested before, between and after
ORDERS = [
    (CACHE, FILE_SYSTEM, CARVER, FAVICON),
    (FILE_SYSTEM, CACHE, FAVICON, CARVER),
    (CARVER, FAVICON, FILE_SYSTEM, CACHE),
    (FAVICON, CACHE, CARVER, FILE_SYSTEM),
]
ORDER_IDS = ["-".join(order).replace(" ", "_") for order in ORDERS]

# Newest first; the pictures without a time last, by name
EXPECTED_ORDER = [SHA_BOTH, SHA_FILE, SHA_CARVED, SHA_FAVICON]
EXPECTED_TIMES = {
    SHA_BOTH: (CACHE_TIME, TIME_FROM_CACHE_ENTRY),
    SHA_FILE: (FILE_TIME, TIME_FROM_FILE_MODIFIED),
    SHA_CARVED: (None, None),
    SHA_FAVICON: (None, None),
}


def test_both_orders_of_the_criterion_are_checked():
    first = {order.index(CACHE) < order.index(FILE_SYSTEM) for order in ORDERS}
    assert first == {True, False}


@pytest.fixture
def ingested(case_factory, request):
    """A case whose extractors ran in ``request.param``; every picture tagged."""
    order = request.param
    ctx = case_factory()
    conn = ctx.manager.get_evidence_conn(ctx.evidence_id, ctx.evidence_label)
    ev = ctx.evidence_id
    for extractor in order:
        for sha, image_data, discovery_data in FINDS[extractor]:
            insert_image_with_discovery(
                conn, ev, {**image_data, "sha256": sha, "md5": sha[:32], "size_bytes": 10},
                dict(discovery_data),
            )
    tag_id = conn.execute(
        "INSERT INTO tags (evidence_id, name, name_normalized, created_by) VALUES (?, 'T', 't', 'test')",
        (ev,),
    ).lastrowid
    for (image_id,) in conn.execute("SELECT id FROM images ORDER BY id").fetchall():
        conn.execute(
            "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id, tagged_by) "
            "VALUES (?, ?, 'image', ?, 'test')",
            (tag_id, ev, image_id),
        )
    conn.commit()
    access = CaseDataAccess(ctx.case_dir, ctx.case_db_path)
    try:
        yield order, ctx, conn, access
    finally:
        access.close()
        discard_case_stats_cache(ctx.case_db_path)
        conn.close()
        ctx.case_conn.close()


def shas(conn: sqlite3.Connection) -> Dict[int, str]:
    return {row[0]: row[1] for row in conn.execute("SELECT id, sha256 FROM images")}


def ids(conn: sqlite3.Connection) -> Dict[str, int]:
    return {sha: image_id for image_id, sha in shas(conn).items()}


def stored_ts(conn: sqlite3.Connection, sha: str):
    return conn.execute("SELECT ts_utc FROM images WHERE sha256 = ?", (sha,)).fetchone()[0]


def text_positions(html: str, names: List[str]) -> List[int]:
    return [html.index(name) for name in names]


def card_times(html: str, css_class: str) -> List[str]:
    """Text of every time line of the cards, in card order, whitespace collapsed."""
    lines = []
    for match in re.finditer(rf'<div class="{css_class}">(.*?)</div>', html, re.S):
        text = re.sub(r"<[^>]+>", "", match.group(1))
        lines.append(" ".join(text.split()))
    return lines


@pytest.mark.parametrize("ingested", ORDERS, ids=ORDER_IDS, indirect=True)
def test_the_time_of_a_picture_does_not_depend_on_the_order_of_the_ingestions(ingested):
    order, ctx, conn, access = ingested
    ev = ctx.evidence_id
    by_sha = ids(conn)

    # The stored time stamp is that of the first ingestion: it differs
    # between the orders and is not read
    first = min((CACHE, FILE_SYSTEM, CARVER), key=order.index)
    assert stored_ts(conn, SHA_BOTH) == (CACHE_TIME if first == CACHE else None)

    # The helper
    assert {sha: get_image_time(conn, ev, by_sha[sha]) for sha in EXPECTED_ORDER} == EXPECTED_TIMES

    # The rows of the Images tab: the time, its kind and the default order
    # (newest first, without a time last)
    rows = access.iter_images(ev, limit=100)
    assert [(row["sha256"], row["ts_utc"], row["ts_kind"]) for row in rows][:2] == [
        (SHA_BOTH, CACHE_TIME, TIME_FROM_CACHE_ENTRY),
        (SHA_FILE, FILE_TIME, TIME_FROM_FILE_MODIFIED),
    ]
    assert {(row["sha256"], row["ts_utc"], row["ts_kind"]) for row in rows[2:]} == {
        (SHA_CARVED, None, None), (SHA_FAVICON, None, None),
    }
    # Sorted by the Timestamp column, oldest first: without a time first
    rows_up = access.iter_images(ev, limit=100, order_by="timestamp", descending=False)
    assert [row["sha256"] for row in rows_up][2:] == [SHA_FILE, SHA_BOTH]
    rows_down = access.iter_images(ev, limit=100, order_by="timestamp", descending=True)
    assert [row["sha256"] for row in rows_down][:2] == [SHA_BOTH, SHA_FILE]
    # One picture, and the pictures of a tag
    one = access.get_image(ev, by_sha[SHA_BOTH])
    assert (one["ts_utc"], one["ts_kind"]) == (CACHE_TIME, TIME_FROM_CACHE_ENTRY)
    tagged = access.get_images_by_tag(ev, "t")
    assert [(row["sha256"], row["ts_utc"], row["ts_kind"]) for row in tagged][:2] == [
        (SHA_BOTH, CACHE_TIME, TIME_FROM_CACHE_ENTRY),
        (SHA_FILE, FILE_TIME, TIME_FROM_FILE_MODIFIED),
    ]
    assert {row["ts_utc"] for row in tagged[2:]} == {None}

    # The Timeline: one event per picture with a time, none for the others
    sha_of = shas(conn)
    events = map_images_to_events(conn, ev, DEFAULT_TIMELINE_CONFIG)
    assert [
        (sha_of[event.ref_id], event.ts_utc.isoformat(), event.kind, event.note, event.provenance)
        for event in events
    ] == [
        (SHA_FILE, FILE_TIME, "image_extracted", "Image: sunset.jpg (file modified time)",
         "discovered_by:filesystem_images"),
        (SHA_BOTH, CACHE_TIME, "image_extracted", "Image: holiday_2019.jpg (cache entry time)",
         "discovered_by:cache_simple"),
    ]
    built = [
        (sha_of[event.ref_id], event.ts_utc.isoformat(), event.note, event.provenance)
        for event in build_timeline(conn, ev, DEFAULT_TIMELINE_CONFIG)
        if event.ref_table == "images"
    ]
    assert sorted(built) == sorted(
        (sha_of[e.ref_id], e.ts_utc.isoformat(), e.note, e.provenance) for e in events
    )

    # The workbook: position, Timestamp and Time from
    (tag,) = get_tagged_artifact_export(conn, ev, top_n=10)
    (section,) = tag["sections"]
    assert [
        (sha_of[meta["image_id"]], row[0], row[2], row[3])
        for row, meta in zip(section["rows"], section["row_metadata"])
    ] == [
        (SHA_BOTH, "holiday_2019.jpg", CACHE_TIME, "Cache entry"),
        (SHA_FILE, "sunset.jpg", FILE_TIME, "File modified"),
        (SHA_CARVED, "00999999.jpg", "", ""),
        (SHA_FAVICON, "icon.png", "", ""),
    ]

    # The Images report module, newest first: the time with its kind, no
    # time line without a time
    t = get_translations("en")
    html = ImagesModule().render(conn, ev, {"_translations": t, "_locale": "en", "sort_by": "date_desc"})
    positions = text_positions(html, ["holiday_2019.jpg", "sunset.jpg", "00999999.jpg", "icon.png"])
    assert positions == sorted(positions)
    times = card_times(html, "image-timestamp")
    assert len(times) == 2
    assert times[0].startswith("Cache entry time (UTC): ") and "2024" in times[0]
    assert times[1].startswith("File modified time (UTC): ") and "2022" in times[1]
    assert "2030" not in html and "2020" not in "".join(times)

    # The Image List appendix, by date
    html = AppendixImageListModule().render(conn, ev, {"_translations": t, "_locale": "en", "sort_by": "date_desc"})
    positions = text_positions(html, ["holiday_2019.jpg", "sunset.jpg", "00999999.jpg", "icon.png"])
    assert positions == sorted(positions)
    times = card_times(html, "appendix-image-timestamp")
    assert len(times) == 2
    assert times[0].startswith("Cache entry time (UTC): ") and "2024" in times[0]
    assert times[1].startswith("File modified time (UTC): ") and "2022" in times[1]
    assert "2030" not in html


def test_every_order_gives_the_same_views(case_factory):
    """The two orders of the criterion give equal results in every view,
    compared by SHA-256 (the ids depend on the order)."""
    results = set()
    for order in ORDERS:
        ctx = case_factory()
        conn = ctx.manager.get_evidence_conn(ctx.evidence_id, ctx.evidence_label)
        ev = ctx.evidence_id
        try:
            for extractor in order:
                for sha, image_data, discovery_data in FINDS[extractor]:
                    insert_image_with_discovery(
                        conn, ev, {**image_data, "sha256": sha, "md5": sha[:32], "size_bytes": 10},
                        dict(discovery_data),
                    )
            conn.commit()
            sha_of = shas(conn)
            times = tuple(
                (sha_of[image_id], *get_image_time(conn, ev, image_id)) for image_id in sorted(sha_of)
            )
            events = tuple(sorted(
                (sha_of[e.ref_id], e.ts_utc.isoformat(), e.kind, e.note, e.provenance)
                for e in map_images_to_events(conn, ev, DEFAULT_TIMELINE_CONFIG)
            ))
            results.add((tuple(sorted(times, key=str)), events))
        finally:
            conn.close()
            ctx.case_conn.close()

    assert len(results) == 1
