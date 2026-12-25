"""
Firefox Cache2 Image Carver

Extracts and processes image content from Firefox cache2 response bodies.
Handles decompression (gzip/brotli/zstd), format detection via magic bytes,
and generates MD5, SHA-256, and perceptual hashes.

Uses unified image signature detection from image_signatures.py.
"""

from __future__ import annotations

import codecs
import hashlib
import zlib
from io import BytesIO
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, Optional, Tuple

from core.logging import get_logger
from core.output_paths import safe_name
from core.phash import compute_phash
from ...._shared.unread_parts import PartNotRead, TextLimit
from ....image_signatures import detect_image_type as unified_detect_image_type

LOGGER = get_logger("extractors.cache_firefox.image_carver")

# Try to import brotli for brotli-compressed content
try:
    import brotli
    BROTLI_AVAILABLE = True
except ImportError:
    BROTLI_AVAILABLE = False
    LOGGER.debug("brotli library not available; brotli-compressed content will not be decompressed")

# Try to import zstandard for zstd-compressed content (Firefox 90+)
try:
    import zstandard
    ZSTD_AVAILABLE = True
except ImportError:
    ZSTD_AVAILABLE = False
    LOGGER.debug("zstandard library not available; zstd-compressed content will not be decompressed")


# What the signature of a picture is searched in
_START = 1024

# How much of a body is decompressed at once. The compression decides how much
# it can give: about 16 MB for gzip and deflate, 32 MB for zstd.
_FIRST_PIECE = 256
_ZLIB_PIECE = 16 * 1024
_ZSTD_PIECE = 1024
_BROTLI_PIECE = 16 * 1024
_BROTLI_OUTPUT = 1024 * 1024


# With the one method of compression that gzip has
_GZIP_START = (b"\x1f\x8b\x08",)
# Of a frame, and of the sixteen kinds of frames that hold no data
_ZSTD_START = (b"\x28\xb5\x2f\xfd", *(bytes([number]) + b"\x2a\x4d\x18" for number in range(0x50, 0x60)))


class BodyCutOff(Exception):
    """A compressed body ends before its data does. No fault: Firefox keeps
    the beginning of a download that was interrupted, to go on with it."""


def extract_body(
    data: bytes,
    meta_offset: int,
    content_encoding: Optional[str] = None,
    content_length: Optional[int] = None,
) -> bytes:
    """
    The response body of a cache2 entry, decompressed.

    A body that is not compressed although its header says so is returned as
    it is. A body that turns out to be no picture is not decompressed to its
    end: what is returned is then its beginning.

    Args:
        data: Full cache2 entry file content
        meta_offset: Offset where metadata begins (body ends)
        content_encoding: HTTP Content-Encoding header value
        content_length: HTTP Content-Length: the length of the whole body as
            it was sent, so compressed

    Raises:
        PartNotRead: The body is damaged, or decompresses to more than
            ``TextLimit`` allows for its size
        BodyCutOff: The body is a beginning only
    """
    body = data[:meta_offset]
    encoding = (content_encoding or "").strip().lower()
    if not body or encoding in ("", "identity"):
        return body
    failed: Optional[Exception] = None
    result = bytearray()
    try:
        _decompress(body, encoding, result)
    except (PartNotRead, BodyCutOff) as error:
        failed = error
    # The body itself only now: compressed data can look like a picture or a text
    if not detect_image_type(result) and _is_not_compressed(body, encoding):
        return body
    if isinstance(failed, BodyCutOff) and content_length and len(body) >= content_length:
        raise PartNotRead("the body has its full length, but its compressed data does not end") from failed
    if failed:
        raise failed
    return bytes(result)


def _is_not_compressed(body: bytes, encoding: str) -> bool:
    """Whether a body that gave no picture is not compressed at all, although
    the header says so: it is a text (an SVG, an error page) or a picture.

    Damaged compressed data can look like a picture: it can hold a readable
    ``<svg``, and brotli data can begin with ``BM``, the signature of a BMP.
    """
    try:
        text = codecs.getincrementaldecoder("utf-8")().decode(body[:_START])
        if all(char >= " " or char in "\t\r\n\f" for char in text):
            return True
    except UnicodeDecodeError:
        pass
    starts = _GZIP_START if "gzip" in encoding else _ZSTD_START if "zstd" in encoding else ()
    kind = None if body.startswith(starts) else detect_image_type(body)
    if kind is None:
        return False
    if kind[0] == "svg":
        return body.lstrip().startswith(b"<")
    if kind[0] == "bmp" and ("br" in encoding or "deflate" in encoding):
        # A BMP has the size of the file after its signature
        return int.from_bytes(body[2:6], "little") == len(body)
    return True


def _decompress(body: bytes, encoding: str, result: bytearray) -> None:
    """Put the decompressed body into ``result``, or its beginning when it is
    no picture. After an error ``result`` holds what came before it."""
    pieces = _decompressed(body, encoding)
    limit = TextLimit(len(body)).limit
    is_picture = False
    try:
        for piece in pieces:
            result += piece
            if not is_picture and len(result) >= _START:
                if not detect_image_type(result):
                    return
                is_picture = True
            if len(result) > limit:
                raise PartNotRead(f"the body decompresses to more than {limit} bytes")
    except (PartNotRead, BodyCutOff):
        raise
    except Exception as error:
        raise PartNotRead(f"the body could not be decompressed: {type(error).__name__}: {error}") from error


def _decompressed(body: bytes, encoding: str) -> Iterator[bytes]:
    """The decompressed body in pieces."""
    if "gzip" in encoding:
        return _streams(body, lambda: zlib.decompressobj(16 + zlib.MAX_WBITS), _GZIP_START, _ZLIB_PIECE)
    if "br" in encoding:
        return _brotli_stream(body)
    if "zstd" in encoding:
        if not ZSTD_AVAILABLE:
            raise PartNotRead("the body is compressed with zstd, and the library zstandard is not installed")
        return _streams(body, lambda: zstandard.ZstdDecompressor().decompressobj(), _ZSTD_START, _ZSTD_PIECE)
    if "deflate" in encoding:
        # HTTP means the zlib format; some servers send the data without its header
        zlib_header = len(body) >= 2 and body[0] & 0x0F == 8 and int.from_bytes(body[:2], "big") % 31 == 0
        wbits = zlib.MAX_WBITS if zlib_header else -zlib.MAX_WBITS
        return _streams(body, lambda: zlib.decompressobj(wbits), (), _ZLIB_PIECE)
    raise PartNotRead(f"the body has the encoding {encoding[:50]!r}, which is not known")


def _piece(body: bytes, position: int, size: int) -> bytes:
    """The next piece of ``body``. The first ones are small: of a body with a
    damage near its beginning, what comes before it says whether it is a
    picture."""
    return body[position:position + (_FIRST_PIECE if position < 16 * _FIRST_PIECE else size)]


def _streams(
    body: bytes, start: Callable[[], Any], begins: Tuple[bytes, ...], size: int
) -> Iterator[bytes]:
    """The output of one compressed stream after the other; ``begins`` is how
    a further one can begin. Anything else after the end is left alone, as
    Firefox does with gzip."""
    decompressor = start()
    position = 0
    while position < len(body):
        piece = _piece(body, position, size)
        yield decompressor.decompress(piece)
        position += len(piece)
        if decompressor.eof:
            position -= len(decompressor.unused_data)
            if not body.startswith(begins, position):
                return
            decompressor = start()
    raise BodyCutOff("the compressed body ends before its data does")


def _brotli_stream(body: bytes) -> Iterator[bytes]:
    if not BROTLI_AVAILABLE:
        raise PartNotRead("the body is compressed with brotli, and the library brotli is not installed")
    decompressor = brotli.Decompressor()
    position = 0
    while position < len(body):
        piece = _piece(body, position, _BROTLI_PIECE)
        yield decompressor.process(piece, output_buffer_limit=_BROTLI_OUTPUT)
        while not decompressor.is_finished() and not decompressor.can_accept_more_data():
            yield decompressor.process(b"", output_buffer_limit=_BROTLI_OUTPUT)
        if decompressor.is_finished():
            return
        position += len(piece)
    raise BodyCutOff("the compressed body ends before its data does")


def detect_image_type(body: bytes) -> Optional[Tuple[str, str]]:
    """
    Detect image format using magic byte signatures, in the first bytes of the
    body (an SVG is recognised at any size).

    Delegates to unified image_signatures module for consistency.

    Args:
        body: Decompressed response body

    Returns:
        Tuple of (format_name, extension) or None if not an image
    """
    return unified_detect_image_type(bytes(body[:_START]))


def compute_hashes(body: bytes) -> Tuple[str, str]:
    """
    Compute MD5 and SHA-256 hashes of body content.

    Args:
        body: Image body bytes

    Returns:
        Tuple of (md5_hex, sha256_hex)
    """
    md5 = hashlib.md5(body).hexdigest()
    sha256 = hashlib.sha256(body).hexdigest()
    return md5, sha256


def save_carved_image(
    body: bytes,
    run_dir: Path,
    cache_filename: str,
    image_type: Tuple[str, str],
) -> Dict[str, Any]:
    """
    Save carved image to disk and compute hashes.

    Args:
        body: Decompressed image body bytes
        run_dir: Extraction run directory
        cache_filename: Original cache entry filename (hash-based)
        image_type: Tuple of (format_name, extension) from detect_image_type

    Returns:
        Dict with carved image metadata:
        {
            "rel_path": str,      # Relative path from run_dir parent
            "filename": str,      # Saved filename
            "md5": str,           # MD5 hash
            "sha256": str,        # SHA-256 hash
            "phash": str | None,  # Perceptual hash (None if computation fails)
            "size_bytes": int,    # File size
            "format": str,        # Image format (jpeg, png, etc.)
        }
    """
    fmt, ext = image_type

    # Create carved_images directory
    images_dir = run_dir / "carved_images"
    images_dir.mkdir(exist_ok=True)

    # Save with cache filename + detected extension. Two cache entries can
    # have the same file name (the same URL in two profiles): an image with
    # other content gets a number, the same content is written once. A run
    # that is ingested again gets the same names.
    base_name = safe_name(cache_filename, 200)
    number = 1
    while True:
        name = f"{base_name}{ext}" if number == 1 else f"{base_name}_{number}{ext}"
        dest_path = images_dir / name
        if not dest_path.exists():
            dest_path.write_bytes(body)
            break
        if dest_path.is_file() and dest_path.stat().st_size == len(body) and dest_path.read_bytes() == body:
            break
        number += 1

    # Compute hashes
    md5, sha256 = compute_hashes(body)

    # Compute perceptual hash
    try:
        phash = compute_phash(BytesIO(body))
    except Exception as e:
        LOGGER.debug("Failed to compute phash for %s: %s", cache_filename, e)
        phash = None

    # Calculate relative path from run_dir's parent (output_dir)
    # This ensures consistency with manifest paths
    try:
        rel_path = str(dest_path.relative_to(run_dir.parent))
    except ValueError:
        # Fallback if paths don't have expected relationship
        rel_path = str(dest_path)

    return {
        "rel_path": rel_path,
        "filename": dest_path.name,
        "md5": md5,
        "sha256": sha256,
        "phash": phash,
        "size_bytes": len(body),
        "format": fmt,
    }


def carve_image_from_cache_entry(
    data: bytes,
    meta_offset: int,
    content_encoding: Optional[str],
    content_type: Optional[str],
    run_dir: Path,
    cache_filename: str,
    content_length: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """
    High-level function to extract and save image from cache entry.

    Combines body extraction, decompression, format detection, and saving.

    Args:
        data: Full cache2 entry file content
        meta_offset: Offset where metadata begins
        content_encoding: HTTP Content-Encoding (gzip, br, etc.)
        content_type: HTTP Content-Type (image/jpeg, etc.)
        run_dir: Extraction run directory
        cache_filename: Cache entry filename
        content_length: HTTP Content-Length

    Returns:
        Dict with carved image metadata, or None if not an image

    Raises:
        PartNotRead: The body could not be decompressed, or the picture could
            not be saved
        BodyCutOff: The body is only the beginning of a compressed one
    """
    # Quick check: if content_type is known and not image, skip
    if content_type:
        ct_lower = content_type.lower()
        # Accept explicit image types
        is_image_content_type = (
            ct_lower.startswith('image/') or
            'svg' in ct_lower or
            ct_lower == 'application/octet-stream'  # May be image
        )
        # Skip known non-image types
        if not is_image_content_type and not ct_lower.startswith('application/octet-stream'):
            if any(x in ct_lower for x in ['text/', 'application/json', 'application/javascript']):
                LOGGER.debug("Skipping non-image content type: %s", content_type)
                return None

    # Extract and decompress body
    body = extract_body(data, meta_offset, content_encoding, content_length)
    if not body:
        LOGGER.debug("Empty body for cache entry %s", cache_filename)
        return None

    # Detect image type via magic bytes
    image_type = detect_image_type(body)
    if not image_type:
        LOGGER.debug("No image signature detected in %s", cache_filename)
        return None

    # Save carved image
    try:
        result = save_carved_image(body, run_dir, cache_filename, image_type)
    except OSError as error:
        raise PartNotRead(f"the picture could not be saved: {type(error).__name__}: {error}") from error
    LOGGER.info(
        "Carved %s image from %s: %d bytes, SHA256: %s",
        result["format"],
        cache_filename,
        result["size_bytes"],
        result["sha256"][:16] + "..."
    )
    return result
