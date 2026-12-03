from __future__ import annotations

import hashlib
import re
import threading
from collections import OrderedDict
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
        Path to the thumbnail file, or None if generation failed.

    Returns None on failure instead of creating empty placeholder.
    Also validates existing thumbnails aren't empty/corrupted.
    """
    cache_dir.mkdir(parents=True, exist_ok=True)
    try:
        size = _normalized_size(size)
    except (TypeError, ValueError, IndexError):
        # Not a usable size (for example a damaged settings value)
        return None
    thumb_path = thumbnail_cache_path(image_path, cache_dir, size)

    # Check for valid cached thumbnail
    if thumb_path.exists():
        try:
            stat = thumb_path.stat()
            # Validate: must be newer than source AND have actual content
            if stat.st_mtime >= image_path.stat().st_mtime and stat.st_size >= _MIN_VALID_THUMB_SIZE:
                # No file was added, so the folder needs no pruning
                _touch_cache(thumb_path, cache_dir, size)
                return thumb_path
            # Cached thumbnail is invalid (empty/stale) - regenerate
            thumb_path.unlink(missing_ok=True)
        except OSError:
            # Source file missing or inaccessible
            pass

    try:
        generated = False
        if image_path.suffix.lower() == ".svg":
            generated = _render_svg_thumbnail(image_path, thumb_path, size)
        else:
            ensure_pillow_heif_registered()
            with Image.open(image_path) as img:
                img.thumbnail(size)
                img.convert("RGB").save(thumb_path, format="JPEG")
            generated = True

        if not generated:
            thumb_path.unlink(missing_ok=True)
            return None

        # Verify the generated thumbnail is valid
        if thumb_path.exists() and thumb_path.stat().st_size >= _MIN_VALID_THUMB_SIZE:
            _touch_cache(thumb_path, cache_dir, size)
            _prune_disk(cache_dir, size, remove_unsized=remove_unsized)
            return thumb_path
        # Generated file too small/empty - remove it
        thumb_path.unlink(missing_ok=True)
        return None
    except Exception:
        # Image processing failed (unsupported format, corrupted file, etc.)
        # Don't cache the failure - return None so placeholder icon is used
        thumb_path.unlink(missing_ok=True)
        return None


def _render_svg_thumbnail(image_path: Path, thumb_path: Path, size: Tuple[int, int]) -> bool:
    try:
        if image_path.stat().st_size > MAX_SVG_FILE_SIZE_BYTES:
            return False
    except OSError:
        return False

    try:
        from PySide6.QtCore import QRectF, QSize
        from PySide6.QtGui import QImage, QPainter
        from PySide6.QtSvg import QSvgRenderer
    except Exception:
        return False

    try:
        svg_data = image_path.read_bytes()
    except OSError:
        return False

    renderer = QSvgRenderer(svg_data)
    if not renderer.isValid():
        return False

    target_width = max(1, int(size[0]))
    target_height = max(1, int(size[1]))

    target = QImage(target_width, target_height, QImage.Format.Format_RGB32)
    target.fill(0xFFFFFFFF)

    painter = QPainter(target)
    if not painter.isActive():
        painter.end()
        return False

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
    return target.save(str(thumb_path), "JPEG")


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
