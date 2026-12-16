from __future__ import annotations

from pathlib import Path
from typing import Dict, Optional

from PIL import UnidentifiedImageError
from PIL.Image import DecompressionBombError

from core.image_codecs import open_picture
from core.logging import get_logger

LOGGER = get_logger("extractors._shared.carving.exif")


def extract_exif(path: Path) -> Dict[str, str]:
    """Extract a subset of EXIF metadata using Pillow.

    Never raises: what was read before an error is returned. ``getexif`` of
    some formats (PNG) decodes the whole picture, and a decoder can raise
    more than ``OSError`` (``SyntaxError`` for a broken PNG, ``ValueError``,
    ``struct.error``, ...), so every exception is caught; the record of the
    picture keeps its hashes (#197).
    """
    metadata: Dict[str, str] = {}
    try:
        with open_picture(path) as img:
            info = img.getexif()
            for tag, value in info.items():
                metadata[str(tag)] = str(value)
    except Exception as exc:
        LOGGER.debug("EXIF extraction failed for %s: %s: %s", path, type(exc).__name__, exc)
    return metadata


def generate_thumbnail(path: Path, out_path: Path, size: tuple[int, int] = (256, 256)) -> Optional[Path]:
    """Generate a thumbnail for the provided image."""
    try:
        with open_picture(path) as img:
            img.thumbnail(size)
            img.save(out_path)
            return out_path
    except (FileNotFoundError, UnidentifiedImageError, OSError, DecompressionBombError) as exc:
        LOGGER.debug("Thumbnail generation failed for %s: %s", path, exc)
        return None
