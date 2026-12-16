"""Pictures that cannot be decoded, and one that can (#197).

- a truncated JPEG: its header is read, decoding ends with
  ``OSError: image file is truncated``
- a truncated HEIC: its header is read, decoding fails in libheif
- a PNG with damaged picture data: bytes of its ``IDAT`` chunk are changed,
  so the checksum of the chunk no longer matches and Pillow raises
  ``SyntaxError: broken PNG file``

Each builder returns the bytes; ``write_pictures`` writes them into a folder.
"""
from __future__ import annotations

import hashlib
import io
import random
from pathlib import Path
from typing import Dict

# What the note of each picture names: (file name, text in the note)
REASONS: Dict[str, str] = {
    "truncated.jpg": "No perceptual hash: OSError: image file is truncated",
    "truncated.heic": "No perceptual hash: ValueError:",
    "damaged.png": "PIL decode failed: SyntaxError: broken PNG file",
}


def _picture(seed: int, size=(160, 120)):
    from PIL import Image

    rnd = random.Random(seed)
    small = Image.frombytes("RGB", (8, 8), bytes(rnd.randrange(256) for _ in range(8 * 8 * 3)))
    return small.resize(size)


def good_jpeg(seed: int = 1) -> bytes:
    buffer = io.BytesIO()
    _picture(seed).save(buffer, "JPEG", quality=90)
    return buffer.getvalue()


def truncated_jpeg() -> bytes:
    data = good_jpeg(2)
    return data[: len(data) // 2]


def truncated_heic() -> bytes:
    from core.image_codecs import ensure_pillow_heif_registered

    if not ensure_pillow_heif_registered():  # pragma: no cover - pillow-heif is a dependency
        raise RuntimeError("pillow-heif is not available")
    buffer = io.BytesIO()
    _picture(3).save(buffer, "HEIF")
    data = buffer.getvalue()
    return data[: len(data) * 2 // 3]


def damaged_png() -> bytes:
    buffer = io.BytesIO()
    _picture(4).save(buffer, "PNG")
    data = bytearray(buffer.getvalue())
    start = data.find(b"IDAT") + 4
    for index in range(start + 10, start + 70):
        data[index] ^= 0xA5
    return bytes(data)


BUILDERS = {
    "truncated.jpg": truncated_jpeg,
    "truncated.heic": truncated_heic,
    "damaged.png": damaged_png,
}


def write_pictures(folder: Path) -> Dict[str, bytes]:
    """Write the three pictures that cannot be decoded and ``good.jpg``; returns the bytes by name."""
    folder.mkdir(parents=True, exist_ok=True)
    written = {name: build() for name, build in BUILDERS.items()}
    written["good.jpg"] = good_jpeg()
    for name, data in written.items():
        (folder / name).write_bytes(data)
    return written


def md5_sha256(data: bytes):
    return hashlib.md5(data).hexdigest(), hashlib.sha256(data).hexdigest()
