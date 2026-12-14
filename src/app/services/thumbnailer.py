from __future__ import annotations

import hashlib
import re
import threading
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional, Tuple

from PIL import Image

from core.image_codecs import ensure_pillow_heif_registered


# Thumbnails kept per cache folder and requested size. Every size has its
# own limit: the views of the Images tab show the same images at different
# sizes, and with one shared limit each view would delete the files of the
# other. Every folder has its own limit for the same reason.
MAX_CACHE_ITEMS = 200
_CACHE_INDEX: "Dict[Tuple[Path, Tuple[int, int]], OrderedDict[str, Path]]" = {}
# ensure_thumbnail is called from the GUI thread and from pool threads (the
# download post-processing): the index is only changed under this lock.
_CACHE_LOCK = threading.Lock()

# Name of a cache file without its size part: the md5 of the image path
_KEY_PATTERN = r"[0-9a-f]{32}"

# Cache file of a version that did not put the size in the name
# (<md5 of the image path>.jpg). Such a file is never used again.
_UNSIZED_NAME = re.compile(_KEY_PATTERN + r"\.jpg")


# Minimum valid JPEG size (header + minimal data)
_MIN_VALID_THUMB_SIZE = 100  # bytes
MAX_SVG_FILE_SIZE_BYTES = 20 * 1024 * 1024  # 20 MiB

# Why make_thumbnail made no thumbnail (ThumbnailOutcome.failure)
# The image file was not found: opening or reading it gave "no such file"
# (or a part of its path is not a folder)
SOURCE_MISSING = "source_missing"
# Opening or reading the image file failed with another error of the
# operating system (no permission, an input/output error, a folder)
SOURCE_NOT_READ = "source_not_read"
# The image file is there, but no picture could be made of it (for example
# a format that cannot be decoded, a cut-off file, a picture over the pixel
# limit of Pillow or of a mode the thumbnail cannot be made from, an SVG
# file over the size limit). A cut-off file counts here only when Pillow
# does not load the part that is there: ImageFile.LOAD_TRUNCATED_IMAGES is
# off, or too little of the file is there. The setting holds for the whole
# process, and WeasyPrint switches it on when it is imported.
NOT_A_PICTURE = "not_a_picture"
# The picture was made, but writing the thumbnail file to the cache folder failed
NOT_WRITTEN = "not_written"
# No thumbnail for another reason: a size that is not usable, SVG support
# that cannot be loaded, a thumbnail file that came out empty, an error that
# is none of the above
NOT_MADE = "not_made"


@dataclass(frozen=True)
class ThumbnailOutcome:
    """What make_thumbnail did: the thumbnail file, or why there is none."""

    path: Optional[Path]
    failure: Optional[str] = None
    # The text of the error of the operating system, where there is one
    error: str = ""


def _error_text(exc: BaseException) -> str:
    """The error of the operating system without the path ("Permission denied")."""
    if isinstance(exc, OSError) and exc.strerror:
        return exc.strerror
    return str(exc)


def _source_failure(exc: BaseException) -> ThumbnailOutcome:
    """Why no picture was made of the image file, from the error of opening and decoding it."""
    if isinstance(exc, (FileNotFoundError, NotADirectoryError)):
        return ThumbnailOutcome(None, SOURCE_MISSING, _error_text(exc))
    # Pillow reports a format it does not know as an OSError without an
    # error number, and so a cut-off file and a decoder error while
    # ImageFile.LOAD_TRUNCATED_IMAGES is off; an error of the operating
    # system has one. With the setting on (WeasyPrint switches it on for the
    # process when it is imported), Pillow raises no decoder error, a
    # cut-off file raises only when it ends before its picture data begins,
    # and the part that could not be decoded is filled with one colour.
    if isinstance(exc, OSError) and exc.errno is not None:
        return ThumbnailOutcome(None, SOURCE_NOT_READ, _error_text(exc))
    return ThumbnailOutcome(None, NOT_A_PICTURE)


def _normalized_size(size: Tuple[int, int]) -> Tuple[int, int]:
    return max(1, int(size[0])), max(1, int(size[1]))


def _size_suffix(size: Tuple[int, int]) -> str:
    """End of the name of every cache file of ``size`` (a normalized size)."""
    return f"_{size[0]}x{size[1]}.jpg"


def thumbnail_cache_path(image_path: Path, cache_dir: Path, size: Tuple[int, int] = (200, 200)) -> Path:
    """
    Cache file of the thumbnail of ``image_path`` at ``size``.

    The requested size is part of the name, so a thumbnail is only reused
    for the size it was made for.
    """
    key = hashlib.md5(str(image_path).encode("utf-8")).hexdigest()
    return cache_dir / (key + _size_suffix(_normalized_size(size)))


def ensure_thumbnail(
    image_path: Path,
    cache_dir: Path,
    size: Tuple[int, int] = (200, 200),
    *,
    remove_unsized: bool = False,
) -> Optional[Path]:
    """
    Generate or retrieve a cached thumbnail for an image.

    Returns the path of the thumbnail file, or None if there is none;
    ``make_thumbnail`` also says why there is none.
    """
    return make_thumbnail(image_path, cache_dir, size, remove_unsized=remove_unsized).path


def make_thumbnail(
    image_path: Path,
    cache_dir: Path,
    size: Tuple[int, int] = (200, 200),
    *,
    remove_unsized: bool = False,
) -> ThumbnailOutcome:
    """
    Generate or retrieve a cached thumbnail for an image, and say why there is none.

    The cache keeps one file per image and requested size
    (``thumbnail_cache_path``), so a thumbnail is only reused for the size it
    was made for.

    Args:
        image_path: Path to the source image
        cache_dir: Directory to store cached thumbnails
        size: Target thumbnail size (width, height)
        remove_unsized: After a thumbnail was written, also remove the cache
            files of earlier versions from ``cache_dir`` (32 hex digits +
            ``.jpg``, without a size). Only for a folder that holds nothing
            but thumbnails made here; anything else with such a name would
            be deleted.

    Returns:
        The path of the thumbnail file; or no path and the failure
        (``SOURCE_MISSING``, ``SOURCE_NOT_READ``, ``NOT_A_PICTURE``,
        ``NOT_WRITTEN``, ``NOT_MADE``) with the text of the error, where
        there is one.

    Makes no empty placeholder file on failure.
    Also validates existing thumbnails aren't empty/corrupted.
    An error while the cache folder is made is raised.
    """
    cache_dir.mkdir(parents=True, exist_ok=True)
    try:
        size = _normalized_size(size)
    except (TypeError, ValueError, IndexError):
        # Not a usable size (for example a damaged settings value)
        return ThumbnailOutcome(None, NOT_MADE)
    thumb_path = thumbnail_cache_path(image_path, cache_dir, size)

    # Check for valid cached thumbnail
    if thumb_path.exists():
        try:
            stat = thumb_path.stat()
            # Validate: must be newer than source AND have actual content
            if stat.st_mtime >= image_path.stat().st_mtime and stat.st_size >= _MIN_VALID_THUMB_SIZE:
                # No file was added, so the folder needs no pruning
                _touch_cache(thumb_path, cache_dir, size)
                return ThumbnailOutcome(thumb_path)
            # Cached thumbnail is invalid (empty/stale) - regenerate
            thumb_path.unlink(missing_ok=True)
        except OSError:
            # Source file missing or inaccessible
            pass

    try:
        if image_path.suffix.lower() == ".svg":
            failure = _render_svg_thumbnail(image_path, thumb_path, size)
        else:
            ensure_pillow_heif_registered()
            # The picture is made first and written after: an error of the
            # first step is one of the image file, of the second one of the
            # cache folder
            try:
                with Image.open(image_path) as img:
                    img.thumbnail(size)
                    thumbnail = img.convert("RGB")
            except Exception as exc:
                failure = _source_failure(exc)
            else:
                try:
                    thumbnail.save(thumb_path, format="JPEG")
                    failure = None
                except Exception as exc:
                    failure = ThumbnailOutcome(None, NOT_WRITTEN, _error_text(exc))

        if failure is not None:
            thumb_path.unlink(missing_ok=True)
            return failure

        # Verify the generated thumbnail is valid
        if thumb_path.exists() and thumb_path.stat().st_size >= _MIN_VALID_THUMB_SIZE:
            _touch_cache(thumb_path, cache_dir, size)
            _prune_disk(cache_dir, size, remove_unsized=remove_unsized)
            return ThumbnailOutcome(thumb_path)
        # Generated file too small/empty - remove it
        thumb_path.unlink(missing_ok=True)
        return ThumbnailOutcome(None, NOT_MADE)
    except Exception as exc:
        # Don't cache the failure, so the caller can show a placeholder
        thumb_path.unlink(missing_ok=True)
        return ThumbnailOutcome(None, NOT_MADE, _error_text(exc))


def _render_svg_thumbnail(
    image_path: Path, thumb_path: Path, size: Tuple[int, int]
) -> Optional[ThumbnailOutcome]:
    """Write the thumbnail of an SVG file; None if it was written, else why not."""
    try:
        if image_path.stat().st_size > MAX_SVG_FILE_SIZE_BYTES:
            return ThumbnailOutcome(None, NOT_A_PICTURE)
    except OSError as exc:
        return _source_failure(exc)

    try:
        from PySide6.QtCore import QRectF, QSize
        from PySide6.QtGui import QImage, QPainter
        from PySide6.QtSvg import QSvgRenderer
    except Exception:
        return ThumbnailOutcome(None, NOT_MADE)

    try:
        svg_data = image_path.read_bytes()
    except OSError as exc:
        return _source_failure(exc)

    renderer = QSvgRenderer(svg_data)
    if not renderer.isValid():
        return ThumbnailOutcome(None, NOT_A_PICTURE)

    target_width = max(1, int(size[0]))
    target_height = max(1, int(size[1]))

    target = QImage(target_width, target_height, QImage.Format.Format_RGB32)
    target.fill(0xFFFFFFFF)

    painter = QPainter(target)
    if not painter.isActive():
        painter.end()
        return ThumbnailOutcome(None, NOT_MADE)

    painter.setRenderHint(QPainter.RenderHint.Antialiasing, True)
    painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform, True)

    source_size: QSize = renderer.defaultSize()
    source_width = float(source_size.width())
    source_height = float(source_size.height())
    if source_width <= 0.0 or source_height <= 0.0:
        view_box = renderer.viewBoxF()
        source_width = view_box.width()
        source_height = view_box.height()
    if source_width <= 0.0 or source_height <= 0.0:
        source_width = float(target_width)
        source_height = float(target_height)

    scale = min(target_width / source_width, target_height / source_height)
    render_width = source_width * scale
    render_height = source_height * scale
    x = (target_width - render_width) / 2.0
    y = (target_height - render_height) / 2.0
    target_rect = QRectF(x, y, render_width, render_height)

    try:
        renderer.render(painter, target_rect)
    finally:
        painter.end()
    if target.save(str(thumb_path), "JPEG"):
        return None
    return ThumbnailOutcome(None, NOT_WRITTEN)


def _touch_cache(thumb_path: Path, cache_dir: Path, size: Tuple[int, int]) -> None:
    """Record a use of ``thumb_path``; drop the least recently used file of its folder and size."""
    with _CACHE_LOCK:
        index = _CACHE_INDEX.setdefault((cache_dir, size), OrderedDict())
        key = str(thumb_path)
        if key in index:
            index.move_to_end(key)
        else:
            index[key] = thumb_path
        while len(index) > MAX_CACHE_ITEMS:
            _, stale_path = index.popitem(last=False)
            try:
                stale_path.unlink(missing_ok=True)
            except OSError:
                pass


def _prune_disk(cache_dir: Path, size: Tuple[int, int], *, remove_unsized: bool = False) -> None:
    """Keep the folder within the limit for ``size``; called after a file was written.

    Above twice the limit, the newest ``MAX_CACHE_ITEMS`` cache files of that
    size stay. Files of other sizes and files not named like a cache file
    are not counted and not touched. With ``remove_unsized``, files named
    like the cache files of earlier versions (no size in the name) are
    removed: they can no longer be used.
    """
    sized_name = re.compile(_KEY_PATTERN + re.escape(_size_suffix(size)))
    sized = []
    try:
        names = [entry.name for entry in cache_dir.iterdir()]
    except OSError:
        return
    for name in names:
        if sized_name.fullmatch(name):
            sized.append(cache_dir / name)
        elif remove_unsized and _UNSIZED_NAME.fullmatch(name):
            try:
                (cache_dir / name).unlink()
            except OSError:
                pass

    if len(sized) <= MAX_CACHE_ITEMS * 2:
        return
    try:
        sized.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    except OSError:
        return
    with _CACHE_LOCK:
        index = _CACHE_INDEX.get((cache_dir, size))
        for stale in sized[MAX_CACHE_ITEMS:]:
            try:
                stale.unlink()
            except OSError:
                pass
            if index is not None:
                index.pop(str(stale), None)
