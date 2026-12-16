"""The time of a picture, worked out from all its finds (issue #193).

``core.database.helpers.image_times`` gives the time of a picture by a fixed
rule: the earliest ``cache_response_time`` of its browser cache finds, else
the earliest modified time of its file on the file system (Filesystem
Images), else none. The stored ``images.ts_utc`` is not read while the
database has ``image_discoveries``.
"""
from __future__ import annotations

import sqlite3
from typing import Any, Optional

import pytest

from core.database.helpers.image_names import CACHE_URL_SOURCES, FILE_SYSTEM_SOURCE
from core.database.helpers.image_times import (
    TIME_FROM_CACHE_ENTRY,
    TIME_FROM_FILE_MODIFIED,
    TIME_KIND_LABELS,
    file_time_text,
    get_image_time,
    image_time_label,
    image_time_sql,
    image_time_sql_for,
)

STORED_TS = "1999-09-09T09:09:09+00:00"
# 2023-11-14T22:13:20Z
EPOCH = 1700000000
EPOCH_TEXT = "2023-11-14T22:13:20+00:00"


def add_image(conn: sqlite3.Connection, evidence_id: int, sha: str, ts_utc: Optional[str] = STORED_TS) -> int:
    """A picture whose stored time stamp is ``ts_utc`` (never read with finds)."""
    image_id = conn.execute(
        "INSERT INTO images(evidence_id, rel_path, filename, sha256, ts_utc, first_discovered_by) "
        "VALUES (?, ?, ?, ?, ?, 'x')",
        (evidence_id, f"copies/{sha[:8]}.jpg", f"{sha[:8]}.jpg", sha, ts_utc),
    ).lastrowid
    conn.commit()
    return image_id


_RUNS = iter(range(1_000_000))


def add_find(conn: sqlite3.Connection, evidence_id: int, image_id: int, discovered_by: str, **columns: Any) -> None:
    """One find of a picture; every find has a run of its own."""
    names = ["evidence_id", "image_id", "discovered_by", "run_id", *columns]
    conn.execute(
        f"INSERT INTO image_discoveries({', '.join(names)}) VALUES ({', '.join('?' * len(names))})",
        (evidence_id, image_id, discovered_by, f"r{next(_RUNS)}", *columns.values()),
    )
    conn.commit()


def source_of(conn: sqlite3.Connection, evidence_id: int, image_id: int) -> Optional[str]:
    times = image_time_sql_for(conn, "i")
    return conn.execute(
        f"SELECT {times.source} FROM images i WHERE i.evidence_id = ? AND i.id = ?",
        (evidence_id, image_id),
    ).fetchone()[0]


def sort_key_of(conn: sqlite3.Connection, evidence_id: int, image_id: int) -> Optional[float]:
    times = image_time_sql_for(conn, "i")
    return conn.execute(
        f"SELECT {times.sort_key} FROM images i WHERE i.evidence_id = ? AND i.id = ?",
        (evidence_id, image_id),
    ).fetchone()[0]


@pytest.fixture
def ev(case_context) -> int:
    return case_context.evidence_id


# ---------------------------------------------------------------------------
# 1. The time of the cache entry
# ---------------------------------------------------------------------------

def test_the_earliest_cache_entry_of_several_extractors_and_formats(evidence_db, ev):
    """Compared as a time, not as a text: the fraction, ``Z`` and an offset
    are read; the value is given as it is stored."""
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, "cache_simple", cache_response_time="2024-03-01T10:00:00+00:00")
    # Earliest: 09:30 UTC, written with an offset
    add_find(evidence_db, ev, image_id, "cache_firefox", cache_response_time="2024-03-01T11:30:00+02:00")
    add_find(evidence_db, ev, image_id, "safari_cache", cache_response_time="2024-03-01T09:45:00.123456Z")
    add_find(evidence_db, ev, image_id, "cache_blockfile", cache_response_time="2024-03-02T00:00:00+00:00")

    assert get_image_time(evidence_db, ev, image_id) == ("2024-03-01T11:30:00+02:00", TIME_FROM_CACHE_ENTRY)
    assert source_of(evidence_db, ev, image_id) == "cache_firefox"


def test_a_fraction_of_a_second_decides(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, "cache_simple", cache_response_time="2024-03-01T10:00:00.500+00:00")
    add_find(evidence_db, ev, image_id, "cache_appcache", cache_response_time="2024-03-01T10:00:00.250+00:00")

    assert get_image_time(evidence_db, ev, image_id) == ("2024-03-01T10:00:00.250+00:00", TIME_FROM_CACHE_ENTRY)
    assert source_of(evidence_db, ev, image_id) == "cache_appcache"


@pytest.mark.parametrize("first", ["cache_simple", "cache_blockfile"])
def test_equal_times_are_decided_by_their_text_then_by_the_extractor(evidence_db, ev, first):
    """The same instant written in two ways: the smaller text; the same text
    from two extractors: the extractor first by name. The order of the
    finds does not matter."""
    image_id = add_image(evidence_db, ev, "a" * 64)
    finds = [
        ("cache_simple", "2024-03-01T10:00:00Z"),
        ("cache_blockfile", "2024-03-01T10:00:00+00:00"),
        ("cache_appcache", "2024-03-01T10:00:00+00:00"),
    ]
    if first == "cache_blockfile":
        finds.reverse()
    for discovered_by, value in finds:
        add_find(evidence_db, ev, image_id, discovered_by, cache_response_time=value)

    # "+" sorts before "Z"
    assert get_image_time(evidence_db, ev, image_id) == ("2024-03-01T10:00:00+00:00", TIME_FROM_CACHE_ENTRY)
    assert source_of(evidence_db, ev, image_id) == "cache_appcache"


# A bare number is a Julian day number to julianday() ("0" is in 4713 BC):
# a cache time must begin with a year
@pytest.mark.parametrize(
    "unreadable", ["not a time", "", "2024-13-45T99:99:99", "0", "2451545.0", " 2024-01-01T00:00:00+00:00"]
)
def test_an_unreadable_cache_time_is_passed_over_for_the_next_cache_find(evidence_db, ev, unreadable):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, "cache_simple", cache_response_time=unreadable)
    add_find(evidence_db, ev, image_id, "cache_firefox", cache_response_time="2024-05-05T05:05:05+00:00")

    assert get_image_time(evidence_db, ev, image_id) == ("2024-05-05T05:05:05+00:00", TIME_FROM_CACHE_ENTRY)
    assert source_of(evidence_db, ev, image_id) == "cache_firefox"


def test_an_unreadable_cache_time_falls_back_to_the_file_system(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, "cache_simple", cache_response_time="garbage")
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_mtime_epoch=EPOCH)

    assert get_image_time(evidence_db, ev, image_id) == (EPOCH_TEXT, TIME_FROM_FILE_MODIFIED)
    assert source_of(evidence_db, ev, image_id) == FILE_SYSTEM_SOURCE


def test_a_cache_find_without_a_time_falls_back_to_the_file_system(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, "cache_simple", cache_response_time=None)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_mtime_epoch=EPOCH)

    assert get_image_time(evidence_db, ev, image_id) == (EPOCH_TEXT, TIME_FROM_FILE_MODIFIED)


@pytest.mark.parametrize("discovered_by", ["firefox_favicons", "chromium_favicons", "foremost_carver", "cache_firefox:1.0:run"])
def test_a_find_that_is_no_browser_cache_gives_no_time(evidence_db, ev, discovered_by):
    """Only the extractors of ``CACHE_URL_SOURCES`` give the time of a cache
    entry, even when another find has a ``cache_response_time``."""
    assert discovered_by not in CACHE_URL_SOURCES
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, discovered_by, cache_response_time="2024-03-01T10:00:00+00:00")

    assert get_image_time(evidence_db, ev, image_id) == (None, None)
    assert source_of(evidence_db, ev, image_id) is None


@pytest.mark.parametrize("discovered_by", CACHE_URL_SOURCES)
def test_every_browser_cache_gives_the_time_of_its_entry(evidence_db, ev, discovered_by):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, discovered_by, cache_response_time="2024-03-01T10:00:00+00:00")

    assert get_image_time(evidence_db, ev, image_id) == ("2024-03-01T10:00:00+00:00", TIME_FROM_CACHE_ENTRY)
    assert source_of(evidence_db, ev, image_id) == discovered_by


def test_the_cache_entry_wins_over_an_earlier_modified_time(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_mtime_epoch=1000000000)
    add_find(evidence_db, ev, image_id, "cache_simple", cache_response_time="2024-03-01T10:00:00+00:00")

    assert get_image_time(evidence_db, ev, image_id) == ("2024-03-01T10:00:00+00:00", TIME_FROM_CACHE_ENTRY)
    assert source_of(evidence_db, ev, image_id) == "cache_simple"


# ---------------------------------------------------------------------------
# 2. The modified time of the file
# ---------------------------------------------------------------------------

def test_the_earliest_modified_time_over_paths_and_partitions(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_path="Pictures/a.jpg", partition_index=1,
             fs_mtime_epoch=EPOCH + 3600)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_path="Backup/a.jpg", partition_index=2,
             fs_mtime_epoch=EPOCH)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_path="Old/a.jpg", partition_index=None,
             fs_mtime_epoch=EPOCH + 60)
    # A path without a modified time is passed over
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_path="None/a.jpg", partition_index=3,
             fs_mtime_epoch=None)

    assert get_image_time(evidence_db, ev, image_id) == (EPOCH_TEXT, TIME_FROM_FILE_MODIFIED)
    assert source_of(evidence_db, ev, image_id) == FILE_SYSTEM_SOURCE


@pytest.mark.parametrize(
    "epoch, text",
    [
        (EPOCH, EPOCH_TEXT),
        (float(EPOCH), EPOCH_TEXT),
        (EPOCH + 0.5, "2023-11-14T22:13:20.500+00:00"),
        (EPOCH + 0.123, "2023-11-14T22:13:20.123+00:00"),
        (0, "1970-01-01T00:00:00+00:00"),
        (-86400, "1969-12-31T00:00:00+00:00"),
    ],
    ids=["integer", "integer_as_real", "half", "milliseconds", "zero", "before_1970"],
)
def test_a_modified_time_is_written_as_iso_8601_utc(evidence_db, ev, epoch, text):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_mtime_epoch=epoch)

    assert get_image_time(evidence_db, ev, image_id) == (text, TIME_FROM_FILE_MODIFIED)


@pytest.mark.parametrize("out_of_range", [1e15, -1e15])
def test_a_modified_time_that_cannot_be_written_is_passed_over(evidence_db, ev, out_of_range):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_path="x/a.jpg", fs_mtime_epoch=out_of_range)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_path="y/a.jpg", fs_mtime_epoch=EPOCH)

    assert get_image_time(evidence_db, ev, image_id) == (EPOCH_TEXT, TIME_FROM_FILE_MODIFIED)


def test_a_modified_time_of_another_extractor_gives_no_time(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, "foremost_carver", fs_mtime_epoch=EPOCH)

    assert get_image_time(evidence_db, ev, image_id) == (None, None)


# ---------------------------------------------------------------------------
# 3. No time
# ---------------------------------------------------------------------------

def test_a_carved_picture_has_no_time_and_its_stored_time_is_not_read(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64, ts_utc=STORED_TS)
    add_find(evidence_db, ev, image_id, "foremost_carver", carved_offset_bytes=512)
    add_find(evidence_db, ev, image_id, "scalpel", carved_offset_bytes=1024)

    assert get_image_time(evidence_db, ev, image_id) == (None, None)
    assert source_of(evidence_db, ev, image_id) is None
    assert sort_key_of(evidence_db, ev, image_id) is None


def test_a_picture_without_any_find_has_no_time(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64, ts_utc=STORED_TS)

    assert get_image_time(evidence_db, ev, image_id) == (None, None)


def test_the_stored_time_is_not_read_when_a_find_gives_one(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64, ts_utc=STORED_TS)
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_mtime_epoch=EPOCH)

    assert get_image_time(evidence_db, ev, image_id) == (EPOCH_TEXT, TIME_FROM_FILE_MODIFIED)


def test_a_missing_picture_gives_none(evidence_db, ev):
    assert get_image_time(evidence_db, ev, 424242) is None
    image_id = add_image(evidence_db, ev, "a" * 64)
    # The picture of another evidence
    assert get_image_time(evidence_db, ev + 1, image_id) is None


def test_the_finds_of_another_evidence_are_not_read(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev + 1, image_id, "cache_simple", cache_response_time="2024-03-01T10:00:00+00:00")

    assert get_image_time(evidence_db, ev, image_id) == (None, None)


def test_the_sort_key_orders_by_the_instant(evidence_db, ev):
    early = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, early, "cache_simple", cache_response_time="2024-03-01T11:00:00+02:00")
    late = add_image(evidence_db, ev, "b" * 64)
    add_find(evidence_db, ev, late, FILE_SYSTEM_SOURCE, fs_mtime_epoch=1709290800)  # 2024-03-01T11:00:00Z

    assert sort_key_of(evidence_db, ev, early) < sort_key_of(evidence_db, ev, late)


def test_reading_the_time_changes_no_row(evidence_db, ev):
    image_id = add_image(evidence_db, ev, "a" * 64)
    add_find(evidence_db, ev, image_id, "cache_simple", cache_response_time="2024-03-01T10:00:00+00:00")
    add_find(evidence_db, ev, image_id, FILE_SYSTEM_SOURCE, fs_mtime_epoch=EPOCH)
    before = [tuple(row) for row in evidence_db.execute("SELECT * FROM images ORDER BY id")]
    finds = [tuple(row) for row in evidence_db.execute("SELECT * FROM image_discoveries ORDER BY id")]

    get_image_time(evidence_db, ev, image_id)

    assert [tuple(row) for row in evidence_db.execute("SELECT * FROM images ORDER BY id")] == before
    assert [tuple(row) for row in evidence_db.execute("SELECT * FROM image_discoveries ORDER BY id")] == finds


# ---------------------------------------------------------------------------
# A database without image_discoveries
# ---------------------------------------------------------------------------

def test_a_database_without_finds_has_the_stored_time_of_no_kind():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE images (id INTEGER PRIMARY KEY, evidence_id INTEGER, ts_utc TEXT)")
    conn.execute("INSERT INTO images VALUES (1, 1, ?)", (STORED_TS,))
    conn.execute("INSERT INTO images VALUES (2, 1, NULL)")

    times = image_time_sql_for(conn, "i")

    assert get_image_time(conn, 1, 1) == (STORED_TS, None)
    assert get_image_time(conn, 1, 2) == (None, None)
    assert get_image_time(conn, 1, 3) is None
    assert conn.execute(f"SELECT {times.source} FROM images i WHERE i.id = 1").fetchone()[0] is None
    assert times.time == "i.ts_utc"
    conn.close()


def test_the_expressions_use_the_alias():
    times = image_time_sql("img")

    for expr in (times.time, times.kind, times.source, times.sort_key):
        assert "img.id" in expr and "img.evidence_id" in expr
        assert "i.id" not in expr.replace("img.id", "")


# ---------------------------------------------------------------------------
# Labels
# ---------------------------------------------------------------------------

def test_the_labels_of_the_kinds():
    assert image_time_label(TIME_FROM_CACHE_ENTRY) == "Cache entry time"
    assert image_time_label(TIME_FROM_FILE_MODIFIED) == "File modified time"
    assert image_time_label(None) == ""
    assert image_time_label("") == ""
    assert image_time_label("unknown") == ""
    assert set(TIME_KIND_LABELS) == {TIME_FROM_CACHE_ENTRY, TIME_FROM_FILE_MODIFIED}


# ---------------------------------------------------------------------------
# The time of a file as text in Python, as the rule writes it in SQL
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "epoch",
    [EPOCH, float(EPOCH), EPOCH + 0.5, EPOCH + 0.1234, EPOCH + 0.0005, 0, -5, -0.5, 1.0001,
     253402300799, 253402300800, 1e15, -1e15],
)
def test_file_time_text_is_the_text_of_the_rule(epoch):
    conn = sqlite3.connect(":memory:")
    try:
        in_sql = conn.execute(
            "SELECT strftime(CASE WHEN ? = CAST(? AS INTEGER) THEN '%Y-%m-%dT%H:%M:%S' "
            "ELSE '%Y-%m-%dT%H:%M:%f' END, ?, 'unixepoch') || '+00:00'",
            (epoch, epoch, epoch),
        ).fetchone()[0]
    finally:
        conn.close()
    assert file_time_text(epoch) == in_sql


@pytest.mark.parametrize("value", [None, "abc", True, float("nan"), float("inf")])
def test_file_time_text_of_no_time(value):
    assert file_time_text(value) is None
