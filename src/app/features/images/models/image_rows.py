"""Texts of an image row of ``iter_images`` for the Grid, the Table and the export (issue #158)."""

from __future__ import annotations

from pathlib import PurePosixPath
from typing import Any, Dict

from app.common.local_files import PICTURE_EXTENSIONS
from core.database.helpers.image_times import image_time_label


def display_name(row: Dict[str, Any]) -> str:
    """The name shown: worked out from the finds; the name of the copy otherwise."""
    return row.get("display_name") or row.get("filename") or ""


def first_path_text(row: Dict[str, Any]) -> str:
    """The first path on the file system and the number of further paths.

    ``Users/a/x.jpg`` for one path, ``Users/a/x.jpg (+2 more)`` for three;
    empty without a path. The paths are ordered by partition and path.
    """
    path = row.get("fs_path") or ""
    if not path:
        return ""
    more = int(row.get("fs_path_count") or 1) - 1
    if more > 0:
        return f"{path} (+{more} more)"
    return path


def time_text(row: Dict[str, Any]) -> str:
    """The time of the picture with its kind (issue #193).

    ``2024-01-02T03:04:05+00:00 (Cache entry time)``; the time alone when
    its kind is not known (a database without finds); empty without a time.
    """
    time = row.get("ts_utc") or ""
    if not time:
        return ""
    label = image_time_label(row.get("ts_kind"))
    if label:
        return f"{time} ({label})"
    return time


def export_name(row: Dict[str, Any]) -> str:
    """The name of an exported copy: the name shown, by the rule for its extension.

    The name shown keeps its extension when it is, ignoring case, the
    extension of the copy in the case folder or a picture extension
    (``PICTURE_EXTENSIONS``). A name with another extension, or without one,
    gets the extension of the copy appended (``thumb.php`` becomes
    ``thumb.php.jpg``, ``ABC123`` becomes ``ABC123.jpg``). When the copy has
    no extension, a name without one stays as it is, and a name whose
    extension is not a picture extension is replaced by the name of the copy.
    """
    name = display_name(row)
    copy_name = row.get("filename") or ""
    if not name:
        return copy_name
    suffix = PurePosixPath(name).suffix.lower()
    copy_suffix = PurePosixPath(copy_name).suffix
    if suffix and (suffix == copy_suffix.lower() or suffix in PICTURE_EXTENSIONS):
        return name
    if copy_suffix:
        return name + copy_suffix
    if not suffix:
        return name
    return copy_name or name
