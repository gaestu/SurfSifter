"""
Reads the tables of a Chromium Media History database.

Every function takes an open connection to the copy and returns records
without the fields of the source file; the extractor adds those and writes.
What cannot be read is added to ``unread`` (#233); without it a function is
strict and raises ``PartNotRead``.

Tables of the browser (chrome/browser/media/history, database versions 1 to
6): ``origin`` and ``playback`` are in every file. ``playbackSession`` and
``mediaImage`` came later without a new database version, so a file without
them is complete. ``mediaImage`` holds the address and the MIME type of a
picture, not the picture: a file without its column ``data`` is complete too.
"""
from __future__ import annotations

import sqlite3
from typing import Any, Dict, List, Optional

from ...._shared.timestamps import webkit_to_iso
from ...._shared.unread_parts import (
    UnreadParts,
    column_list,
    has_table,
    read_all,
    read_rows,
    require_tables,
    table_columns,
)

# A shorter value cannot be a picture
MIN_IMAGE_BYTES = 8

# Seconds in the versions the browser released, microseconds in a variant
_TIMES = ("last_updated_time_s", "last_updated_time")


def parse_origins(conn: sqlite3.Connection, unread: Optional[UnreadParts] = None) -> List[Dict[str, Any]]:
    """The sites that played media: ``id``, ``origin``, ``last_updated_utc``."""
    def rows():
        require_tables(conn, "origin")
        yield from read_rows(
            conn,
            f"SELECT id, origin, {column_list(table_columns(conn, 'origin'), _TIMES)} FROM origin",
            "origin", _origin,
            texts=("origin",), side_numbers=_TIMES, unread=unread, part="origins",
        )

    return read_all(rows(), "origins", unread)


def _origin(row: Dict[str, Any]) -> Dict[str, Any]:
    if row["origin"] is None:
        raise TypeError("origin is NULL")
    return {"id": row["id"], "origin": row["origin"], "last_updated_utc": _time(row)}


def parse_playback(
    conn: sqlite3.Connection, origins: Dict[Any, str], unread: Optional[UnreadParts] = None
) -> List[Dict[str, Any]]:
    """
    The rows of ``playback``.

    Args:
        origins: Id -> origin, as ``parse_origins`` read them. The tables are
            not joined, so that a damaged ``origin`` costs no playback.
    """
    def rows():
        require_tables(conn, "playback")
        columns = table_columns(conn, "playback")
        optional = column_list(
            columns, ("origin_id", "watch_time_s", "has_video", "has_audio", *_TIMES),
            older={"watch_time_s": ("watchtime",)},
        )

        def playback(row: Dict[str, Any]) -> Dict[str, Any]:
            return {
                "url": row["url"] or "",
                "origin": origins.get(row["origin_id"], ""),
                "watch_time_seconds": row["watch_time_s"],
                "has_video": _flag(row["has_video"]),
                # Audio is assumed when the table does not say
                "has_audio": _flag(row["has_audio"]) if "has_audio" in columns else 1,
                "last_played_utc": _time(row),
            }

        yield from read_rows(
            conn, f"SELECT url, {optional} FROM playback", "playback", playback,
            texts=("url",),
            side_numbers=("origin_id", "watch_time_s", "has_video", "has_audio", *_TIMES),
            unread=unread, part="playback",
        )

    return read_all(rows(), "playback", unread)


def parse_sessions(conn: sqlite3.Connection, unread: Optional[UnreadParts] = None) -> List[Dict[str, Any]]:
    """The rows of ``playbackSession``; none when the file has no such table."""
    texts = ("title", "artist", "album", "source_title")

    def rows():
        if not has_table(conn, "playbackSession"):
            return
        optional = column_list(
            table_columns(conn, "playbackSession"), (*texts, "duration_ms", "position_ms", *_TIMES),
            older={"duration_ms": ("duration",), "position_ms": ("position",)},
        )

        def session(row: Dict[str, Any]) -> Dict[str, Any]:
            duration, position = row["duration_ms"], row["position_ms"]
            known = duration is not None and duration > 0 and position is not None
            return {
                "url": row["url"] or "",
                "origin": "",
                **{name: row[name] for name in texts},
                "duration_ms": duration,
                "position_ms": position,
                "completion_percent": round(position / duration * 100, 1) if known else None,
                "last_played_utc": _time(row),
            }

        yield from read_rows(
            conn, f"SELECT url, {optional} FROM playbackSession", "playbackSession", session,
            texts=("url",), side_texts=texts, side_numbers=("duration_ms", "position_ms", *_TIMES),
            unread=unread, part="sessions",
        )

    return read_all(rows(), "sessions", unread)


def parse_album_art(conn: sqlite3.Connection, unread: Optional[UnreadParts] = None) -> List[Dict[str, Any]]:
    """The rows of ``mediaImage`` that hold a picture; none when the table or
    its column ``data`` is not there."""
    def rows():
        if not has_table(conn, "mediaImage"):
            return
        columns = table_columns(conn, "mediaImage")
        if "data" not in columns:
            return
        optional = column_list(
            columns, ("url", "src_url", "mime_type", "image_type", "playback_origin_id")
        )
        yield from read_rows(
            conn, f"SELECT data, {optional} FROM mediaImage WHERE length(data) > 0", "mediaImage", _picture,
            side_texts=("url", "src_url", "mime_type"), side_numbers=("playback_origin_id",),
            side_values=("image_type",),
            unread=unread, part="album art",
        )

    return read_all(rows(), "album art", unread)


def _picture(row: Dict[str, Any]) -> Dict[str, Any]:
    data = row["data"]
    if not isinstance(data, bytes):
        raise TypeError(f"the picture is {type(data).__name__}, not a blob")
    if len(data) < MIN_IMAGE_BYTES:
        raise ValueError(f"the picture has only {len(data)} bytes")
    return row


def _flag(value: Any) -> Optional[int]:
    return None if value is None else int(bool(value))


def _time(row: Dict[str, Any]) -> Optional[str]:
    if row["last_updated_time_s"]:
        return webkit_to_iso(row["last_updated_time_s"] * 1_000_000)
    return webkit_to_iso(row["last_updated_time"])


__all__ = ["parse_album_art", "parse_origins", "parse_playback", "parse_sessions"]
