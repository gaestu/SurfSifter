"""Chromium Media History: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.media_history import MediaHistoryExtractor
from extractors.browser.chromium.media_history._parsers import (
    parse_album_art,
    parse_origins,
    parse_playback,
    parse_sessions,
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

SECONDS = 13_300_000_000
SOURCE = "Users/A/AppData/Local/Google/Chrome/User Data/{}/Media History"
DEFAULT = SOURCE.format("Default")
WHAT = "Media History"
MALFORMED = "database disk image is malformed"

# chrome/browser/media/history/media_history_*_table.cc
TABLES_SQL = """
    CREATE TABLE origin (id INTEGER PRIMARY KEY AUTOINCREMENT, origin TEXT NOT NULL UNIQUE,
        last_updated_time_s INTEGER, aggregate_watchtime_audio_video_s INTEGER DEFAULT 0);
    CREATE TABLE playback (id INTEGER PRIMARY KEY AUTOINCREMENT, origin_id INTEGER NOT NULL, url TEXT,
        watch_time_s INTEGER, has_video INTEGER, has_audio INTEGER, last_updated_time_s BIGINT NOT NULL);
    CREATE TABLE playbackSession (id INTEGER PRIMARY KEY AUTOINCREMENT, origin_id INTEGER NOT NULL,
        url TEXT NOT NULL UNIQUE, duration_ms INTEGER, position_ms INTEGER, last_updated_time_s BIGINT NOT NULL,
        title TEXT, artist TEXT, album TEXT, source_title TEXT);
    CREATE TABLE mediaImage (id INTEGER PRIMARY KEY AUTOINCREMENT, playback_origin_id INTEGER NOT NULL,
        url TEXT NOT NULL, mime_type TEXT);
"""
PICTURE = b"\x89PNG\r\n\x1a\n" + b"\x00" * 20
ORIGINS = ["https://site1.example", "https://site2.example"]
WATCHED = [origin + "/watch" for origin in ORIGINS]
LISTENED = [origin + "/listen" for origin in ORIGINS]


def _media_history(path: Path, *, rows: bool = True, pictures: bool = False) -> Path:
    conn = sqlite3.connect(path)
    conn.executescript(TABLES_SQL)
    if pictures:
        conn.execute("ALTER TABLE mediaImage ADD COLUMN data BLOB")
    for n, origin in enumerate(ORIGINS if rows else [], start=1):
        conn.execute("INSERT INTO origin VALUES (?, ?, ?, 0)", (n, origin, SECONDS))
        conn.execute("INSERT INTO playback VALUES (?, ?, ?, 60, 1, 1, ?)", (n, n, WATCHED[n - 1], SECONDS))
        conn.execute("INSERT INTO playbackSession VALUES (?, ?, ?, 1000, 250, ?, 'Title', 'Artist', 'Album', 'Source')",
                     (n, n, LISTENED[n - 1], SECONDS))
        conn.execute("INSERT INTO mediaImage (id, playback_origin_id, url, mime_type) VALUES (?, ?, ?, 'image/png')",
                     (n, n, f"{origin}/art.png"))
        if pictures:
            conn.execute("UPDATE mediaImage SET data = ? WHERE id = ?", (PICTURE + bytes([n]), n))
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(MediaHistoryExtractor())
    run.copy = run.output_dir / "chrome_Default_Media_History"
    run.manifest({"extracted_path": run.copy.name, "logical_path": DEFAULT})
    return run


def _stored(run) -> tuple:
    return (
        run.values("SELECT origin FROM media_origins"),
        run.values("SELECT url FROM media_playback"),
        run.values("SELECT url FROM media_sessions"),
    )


ALL = (ORIGINS, WATCHED, LISTENED)


# ------------------------------------------------------------ nothing to report

def test_a_database_that_is_read_in_full(run) -> None:
    """The table mediaImage of the browser has no column with the picture."""
    _media_history(run.copy)

    run.ingest().assert_success(DEFAULT)

    assert _stored(run) == ALL
    assert run.rows("SELECT origin, watch_time_seconds, has_video, has_audio, last_played_utc IS NOT NULL"
                    " FROM media_playback ORDER BY id") == [(origin, 60.0, 1, 1, 1) for origin in ORIGINS]
    assert run.rows("SELECT DISTINCT title, artist, album, source_title, duration_ms, position_ms, completion_percent"
                    " FROM media_sessions") == [("Title", "Artist", "Album", "Source", 1000, 250, 25.0)]
    assert run.result.counts["images"] == 0


def test_an_empty_database(run) -> None:
    _media_history(run.copy, rows=False)
    run.ingest().assert_success(DEFAULT)
    assert _stored(run) == ([], [], [])


def test_tables_that_older_versions_do_not_have(run) -> None:
    _media_history(run.copy)
    execute(run.copy, "DROP TABLE playbackSession; DROP TABLE mediaImage")
    run.ingest().assert_success(DEFAULT)
    assert _stored(run) == (ORIGINS, WATCHED, [])


def test_pictures_are_stored(run) -> None:
    _media_history(run.copy, pictures=True)
    run.ingest().assert_success(DEFAULT)
    assert run.rows("SELECT COUNT(*) FROM images") == [(2,)]
    assert len(list((run.output_dir / "album_art").iterdir())) == 2


def test_a_playback_without_an_address_or_with_a_malformed_one(run) -> None:
    _media_history(run.copy)
    set_value(run.copy, "playback", "url", None, 1)
    set_value(run.copy, "playback", "url", "http://[x", 2)
    run.ingest().assert_success(DEFAULT)
    assert _stored(run)[1] == ["", "http://[x"]


# ------------------------------------------------------------ read in part

DAMAGE = [
    pytest.param(lambda path: damage_table(path, "origin"),
                 f"origins not read: the query on origin failed: {MALFORMED}", 0, id="origin"),
    pytest.param(lambda path: execute(path, "DROP TABLE origin"),
                 "origins not read: the file has no table origin", 0, id="no_origin"),
    pytest.param(lambda path: damage_table(path, "playback"),
                 f"playback not read: the query on playback failed: {MALFORMED}", 1, id="playback"),
    pytest.param(lambda path: execute(path, "DROP TABLE playback"),
                 "playback not read: the file has no table playback", 1, id="no_playback"),
    pytest.param(lambda path: damage_table(path, "playbackSession"),
                 f"sessions not read: the query on playbackSession failed: {MALFORMED}", 2, id="sessions"),
]


@pytest.mark.parametrize(("damage", "reason", "lost"), DAMAGE)
def test_a_table_that_cannot_be_read_costs_only_itself(run, damage, reason: str, lost: int) -> None:
    damage(_media_history(run.copy))

    run.ingest().assert_partial(WHAT, DEFAULT, run.copy, reason)

    assert _stored(run) == tuple([] if n == lost else rows for n, rows in enumerate(ALL))


def test_pictures_that_cannot_be_read_keep_the_rest(run) -> None:
    damage_table(_media_history(run.copy, pictures=True), "mediaImage")
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"album art not read: the query on mediaImage failed: {MALFORMED}"
    )
    assert _stored(run) == ALL


@pytest.mark.parametrize(("table", "column", "part", "index"), [
    ("origin", "origin", "origins", 0), ("playback", "url", "playback", 1), ("playbackSession", "url", "sessions", 2),
])
def test_a_row_without_a_usable_address_is_left_out(run, table: str, column: str, part: str, index: int) -> None:
    set_text_bytes(_media_history(run.copy), table, column, b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"{part}: 1 row(s) not read, the first: ValueError: the text of {column} is not valid UTF-8",
    )
    assert _stored(run) == tuple(rows[:1] if n == index else rows for n, rows in enumerate(ALL))


@pytest.mark.parametrize(("table", "column", "part", "stored"), [
    ("origin", "last_updated_time_s", "origins", "media_origins.last_updated_utc"),
    ("playback", "watch_time_s", "playback", "media_playback.watch_time_seconds"),
    ("playback", "has_video", "playback", "media_playback.has_video"),
    ("playback", "has_audio", "playback", "media_playback.has_audio"),
    ("playback", "last_updated_time_s", "playback", "media_playback.last_played_utc"),
    ("playbackSession", "duration_ms", "sessions", "media_sessions.duration_ms"),
    ("playbackSession", "position_ms", "sessions", "media_sessions.position_ms"),
    ("playbackSession", "last_updated_time_s", "sessions", "media_sessions.last_played_utc"),
])
def test_a_number_that_cannot_be_used_is_stored_empty(run, table: str, column: str, part: str, stored: str) -> None:
    set_value(_media_history(run.copy), table, column, "abc", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"{part}: 1 value(s) of kept row(s) not read, the first: TypeError: {column} is str, not a number",
    )
    assert _stored(run) == ALL
    stored_table, stored_column = stored.split(".")
    assert run.rows(f"SELECT COUNT(*) FROM {stored_table} WHERE {stored_column} IS NULL") == [(1,)]


@pytest.mark.parametrize("column", ["title", "artist", "album", "source_title"])
def test_a_text_that_cannot_be_used_keeps_the_session(run, column: str) -> None:
    set_text_bytes(_media_history(run.copy), "playbackSession", column, b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy,
        f"sessions: 1 value(s) of kept row(s) not read, the first: ValueError: the text of {column} is not valid UTF-8",
    )
    assert _stored(run) == ALL


@pytest.mark.parametrize(("value", "error"), [
    ("text of some length", "TypeError: the picture is str, not a blob"),
    (b"\x00", "ValueError: the picture has only 1 bytes"),
])
def test_a_picture_that_cannot_be_used_is_counted(run, value, error: str) -> None:
    set_value(_media_history(run.copy, pictures=True), "mediaImage", "data", value, 2)
    run.ingest().assert_partial(
        WHAT, DEFAULT, run.copy, f"album art: 1 row(s) not read, the first: {error}"
    )
    assert run.rows("SELECT COUNT(*) FROM images") == [(1,)]


@pytest.mark.parametrize("make_unusable", [
    lambda path: set_value(path, "mediaImage", "image_type", b"\x01", 2),
    lambda path: set_text_bytes(path, "mediaImage", "image_type", b"caf\xe9", 2),
], ids=["blob", "text"])
def test_a_side_value_of_a_picture_keeps_the_picture(run, make_unusable) -> None:
    _media_history(run.copy, pictures=True)
    execute(run.copy, "ALTER TABLE mediaImage ADD COLUMN image_type")
    make_unusable(run.copy)
    run.ingest()
    assert run.statuses == ("partial", "partial")
    assert "album art: 1 value(s) of kept row(s) not read" in run.inventory[DEFAULT][1]
    assert run.rows("SELECT COUNT(*) FROM images") == [(2,)]


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: path.write_bytes(b""),
                 "origins not read: the file has no table origin; playback not read: the file has no table playback",
                 id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100), "file is not a database", id="no_database"),
])
def test_one_file_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(_media_history(run.copy))
    good = _media_history(run.output_dir / "chrome_Profile_1_Media_History")
    other = SOURCE.format("Profile 1")
    run.manifest({"extracted_path": run.copy.name, "logical_path": DEFAULT},
                 {"extracted_path": good.name, "logical_path": other})

    run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    assert run.inventory[other] == ("ok", None)
    assert _stored(run) == ALL


@pytest.mark.parametrize(("table", "parse"), [
    ("origin", parse_origins), ("playback", lambda conn: parse_playback(conn, {})),
    ("playbackSession", parse_sessions), ("mediaImage", parse_album_art),
])
def test_without_unread_parts_the_parsers_are_strict(tmp_path: Path, table: str, parse) -> None:
    path = _media_history(tmp_path / "Media History", pictures=True)
    damage_table(path, table)
    conn = sqlite3.connect(path)
    try:
        with pytest.raises(PartNotRead):
            parse(conn)
    finally:
        conn.close()


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _media_history(run.output_dir / f"Media History\n{FORGED}\x1b[2J")
    set_value(run.copy, "playback", "watch_time_s", "x", 1)
    run.manifest({"extracted_path": run.copy.name, "logical_path": f"{DEFAULT}\n{FORGED}\x1b[31m"})
    assert_one_line_in_every_log(run, "playback: 1 value(s) of kept row(s) not read")
