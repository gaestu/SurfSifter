"""Perceptual hashing utilities for image similarity detection."""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Dict, Iterable, List, Optional, Tuple

from .image_codecs import DEFAULT_MAX_IMAGE_PIXELS, open_picture

try:
    import imagehash
    IMAGEHASH_AVAILABLE = True
except ImportError:
    IMAGEHASH_AVAILABLE = False

from .logging import get_logger

LOGGER = get_logger("core.phash")


@dataclass(frozen=True)
class PhashResult:
    """The perceptual hash of a picture, or why there is none (#197).

    Attributes:
        phash: 16 hex digits, or None when no hash could be made
        reason: Why there is no hash (None when there is one): the error of
            the decoder as ``<kind>: <text>``, the pixel limit, or the
            missing ``imagehash`` library
    """

    phash: Optional[str]
    reason: Optional[str] = None


def compute_phash_result(image_path_or_stream: Path | BinaryIO) -> PhashResult:
    """
    Compute the perceptual hash (average hash) of a picture, with the reason
    when there is none.

    Args:
        image_path_or_stream: Path to image file or opened binary stream

    Returns:
        ``PhashResult``: the hash as 16 hex digits, or None and the reason

    Notes:
        - Uses average hash (aHash) algorithm from imagehash library
        - Never raises: every error of the decoder is the reason of the result
    """
    if not IMAGEHASH_AVAILABLE:
        LOGGER.debug("imagehash library not available; skipping phash computation")
        return PhashResult(None, "the imagehash library is not available")

    try:
        with open_picture(image_path_or_stream) as img:
            if img.width * img.height > DEFAULT_MAX_IMAGE_PIXELS:
                LOGGER.debug(
                    "Skipping phash for oversized image: %sx%s pixels",
                    img.width,
                    img.height,
                )
                return PhashResult(
                    None,
                    f"the picture has {img.width:d}x{img.height:d} pixels, "
                    f"more than the limit of {DEFAULT_MAX_IMAGE_PIXELS:,d}",
                )
            phash = imagehash.average_hash(img)
            return PhashResult(str(phash))
    except Exception as exc:
        LOGGER.debug("Failed to compute phash: %s", exc)
        # Some decoders (libheif) end their text with a line feed
        return PhashResult(None, f"{type(exc).__name__}: {str(exc).strip()}")


def compute_phash(image_path_or_stream: Path | BinaryIO) -> Optional[str]:
    """
    Compute perceptual hash (average hash) for an image.

    Args:
        image_path_or_stream: Path to image file or opened binary stream

    Returns:
        Hexadecimal string representation of the perceptual hash, or None if unavailable

    Notes:
        - Uses average hash (aHash) algorithm from imagehash library
        - Returns 16-character hex string (64-bit hash)
        - Gracefully returns None if imagehash not available or image unreadable;
          ``compute_phash_result`` also says why
    """
    return compute_phash_result(image_path_or_stream).phash


def compute_phash_prefix(phash: Optional[str]) -> Optional[int]:
    """
    Convert first 4 hex characters of phash to integer.

    Args:
        phash: Perceptual hash as 16-character hex string

    Returns:
        Integer value of first 16 bits (0-65535), or None if invalid

    Notes:
        - Written to ``images.phash_prefix`` (indexed) on every insert.
        - Find Similar no longer reads that column (#137): a range of
          prefixes is not a distance in bits, so filtering by it left out
          images within the threshold. The column, its index and this
          function stay; removing them would need a migration.
    """
    if not phash or len(phash) < 4:
        return None
    try:
        return int(phash[:4], 16)
    except ValueError:
        return None


# A stored perceptual hash: 64 bits as exactly 16 hex digits, either case
# (``str(ImageHash)`` writes lower case).
_PHASH_HEX = re.compile(r"[0-9A-Fa-f]{16}")


def phash_to_int(phash: object) -> Optional[int]:
    """
    Return the 64-bit value of a perceptual hash, or None if it is not valid.

    Only a string of exactly 16 hex digits (upper or lower case) is valid.
    Unlike ``int(value, 16)``, whitespace, a sign, ``0x``, ``_``, non-ASCII
    digits and other lengths are refused, so a hash is never compared as a
    value it does not spell out.
    """
    if isinstance(phash, str) and _PHASH_HEX.fullmatch(phash) is not None:
        return int(phash, 16)
    return None


def phash_matches(
    target: int,
    candidates: Iterable[Tuple[int, object]],
    threshold: int,
) -> Tuple[Dict[int, int], int]:
    """
    Compare every candidate hash with the target by the number of differing bits.

    Args:
        target: Target hash as integer (see ``phash_to_int``)
        candidates: ``(key, phash)`` pairs, e.g. ``(images.id, images.phash)``
        threshold: Largest distance in bits that counts as a match

    Returns:
        A pair: ``{key: distance}`` of the candidates within the threshold,
        and the number of candidates skipped because their hash is not valid
        (see ``phash_to_int``)

    Notes:
        - Every candidate is compared; nothing is filtered out beforehand.
        - The loop is kept here rather than calling ``phash_to_int`` per
          candidate: on 200,000 hashes the extra call costs about 0.2 s.
    """
    matches: Dict[int, int] = {}
    skipped = 0
    fullmatch = _PHASH_HEX.fullmatch
    for key, phash in candidates:
        if not isinstance(phash, str) or fullmatch(phash) is None:
            skipped += 1
            continue
        distance = (int(phash, 16) ^ target).bit_count()
        if distance <= threshold:
            matches[key] = distance
    return matches, skipped


def phash_matches_counted(
    target: int,
    candidates: Iterable[Tuple[int, object]],
    threshold: int,
) -> Tuple[Dict[int, int], int, int]:
    """
    ``phash_matches`` that also counts the candidates it compared.

    Returns:
        ``{key: distance}`` of the matches, the number of candidates whose
        hash was compared (the valid ones), and the number skipped because
        their hash is not valid
    """
    seen = 0

    def counting() -> Iterable[Tuple[int, object]]:
        nonlocal seen
        for candidate in candidates:
            seen += 1
            yield candidate

    matches, skipped = phash_matches(target, counting(), threshold)
    return matches, seen - skipped, skipped


@dataclass(frozen=True)
class SimilarSearch:
    """Result of Find Similar for one reference picture (#165).

    Attributes:
        reference: The row of the picture searched for
        matches: The rows within the threshold, each with ``hamming_distance``,
            nearest first; the reference itself is not among them
        compared: Number of other pictures whose hash was compared with the
            reference's; 0 when the hash of the reference is not valid
        not_valid: Number of other pictures whose stored hash is not 16 hex
            digits, so it was not compared; 0 when the hash of the reference
            is not valid (then nothing is compared or counted)
        without_phash: Number of pictures without a perceptual hash (NULL or
            empty), which were not compared; counted also when the hash of
            the reference is not valid
    """

    reference: Dict[str, Any]
    matches: List[Dict[str, Any]]
    compared: int
    not_valid: int
    without_phash: int


def hamming_distance(hash1: str, hash2: str) -> int:
    """
    Compute Hamming distance between two perceptual hashes.

    Args:
        hash1: First hash as hex string
        hash2: Second hash as hex string

    Returns:
        Number of differing bits (0-64 for 64-bit hashes)

    Notes:
        - Lower distance = more similar images
        - Typical similarity threshold: ≤10 bits
        - Find Similar does not use this function but ``phash_matches()``,
          which skips a hash that is not 16 hex digits; this function
          returns 64 for a hash it cannot read (#137).
    """
    if not IMAGEHASH_AVAILABLE:
        return 64  # Maximum distance if library unavailable

    try:
        h1 = imagehash.hex_to_hash(hash1)
        h2 = imagehash.hex_to_hash(hash2)
        return h1 - h2  # imagehash overloads subtraction for Hamming distance
    except Exception:
        # No log line: this is called once per pair (for clusters, every
        # image with every other one), and the text of the error quotes the
        # hashes, which come from the database. A caller counts the hashes
        # that are not valid with phash_to_int() and reports them once.
        return 64  # Return maximum distance on error
