"""
Parallel image processing worker for forensic analysis.

This module provides parallel processing of images using ProcessPoolExecutor for CPU-bound
operations (hashing, perceptual hashing, EXIF extraction).

Maintains forensic integrity through:
- Deterministic ordering (results sorted by input path)
- Complete error handling and logging
- Reproducible results independent of processing order
"""
from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Optional, List
from concurrent.futures import ProcessPoolExecutor, wait, FIRST_COMPLETED, TimeoutError as FuturesTimeoutError

from PIL.Image import DecompressionBombError

from core.hashing import hash_file
from core.image_codecs import open_picture
from core.phash import compute_phash_result
from core.logging import get_logger
from .exif import extract_exif

LOGGER = get_logger("extractors._shared.carving.processor")
DEFAULT_MAX_IMAGE_PIXELS = 175_000_000  # keep below Pillow default to retain safety margin
DEFAULT_IMAGE_TIMEOUT = 30  # seconds per image - prevents hanging on corrupted files
DEFAULT_BATCH_TIMEOUT_BUFFER = 120  # extra seconds for batch completion
DEFAULT_STUCK_THRESHOLD = 60  # seconds without progress before considering stuck


@dataclass(slots=True)
class ImageProcessResult:
    """Result of processing a single image."""
    path: Path
    rel_path: str
    filename: str
    md5: Optional[str] = None
    sha256: Optional[str] = None
    phash: Optional[str] = None
    exif_json: str = "{}"
    size_bytes: Optional[int] = None
    error: Optional[str] = None
    notes: Optional[str] = None  # For fallback/warning messages
    # The sequential processing gave the picture up: its decoder did not
    # return within the limit (#197). Not stored; the callers report it
    given_up: bool = False

    def to_db_record(self, discovered_by: str) -> dict:
        """Convert to database record format."""
        return {
            "rel_path": self.rel_path,
            "filename": self.filename,
            "md5": self.md5,
            "sha256": self.sha256,
            "phash": self.phash,
            "exif_json": self.exif_json,
            "size_bytes": self.size_bytes,
            "discovered_by": discovered_by,
            "notes": self.notes,
        }


def safe_probe_image(image_path: Path, max_pixels: int = DEFAULT_MAX_IMAGE_PIXELS) -> tuple[int, int]:
    """
    Open image headers safely and enforce a pixel cap before heavy processing.

    Raises:
        DecompressionBombError if pixel count exceeds cap or Pillow detects bomb
        Any error of the decoder for a file that cannot be read as a picture:
        ``UnidentifiedImageError``, ``OSError``, but also ``SyntaxError`` from
        ``verify()`` for a broken PNG (#197) and others
    """
    with open_picture(image_path) as img:
        width, height = img.size
        pixels = width * height
        if pixels > max_pixels:
            raise DecompressionBombError(
                f"Image pixels {pixels} exceeds limit of {max_pixels}"
            )
        # Verify basic integrity without decoding full image
        img.verify()
        return width, height


def _rel_path(image_path: Path, out_dir: Path) -> str:
    """The path of a picture relative to the output folder, or the full path."""
    try:
        return image_path.relative_to(out_dir).as_posix()
    except ValueError:
        return image_path.as_posix()


def _shown_path(text: str, image_path: Path, rel_path: str) -> str:
    """``text`` with the full path of the picture replaced by its path in the
    output folder, and without white space around it.

    The texts of Pillow and of the operating system name the file with the
    path it was opened with, the case folder included; a note or an error
    is stored and exported, so it names the picture as ``rel_path`` does
    (#197, as #174 for the stored paths). The log keeps the full path.

    Pillow and the operating system quote the path with ``repr()``, which
    escapes a backslash (every path on Windows) and a character that is not
    printable (DEL, C1 controls, U+200B, ...): the escaped form is replaced
    by the escaped path in the output folder, then the plain form.
    """
    full = str(image_path)
    text = text.replace(repr(full)[1:-1], repr(rel_path)[1:-1])
    return text.replace(full, rel_path).strip()


def _error_text(exc: BaseException, image_path: Path, rel_path: str) -> str:
    """``<kind>: <text>`` of an error, for a note or an error of a result."""
    return f"{type(exc).__name__}: {_shown_path(str(exc), image_path, rel_path)}"


def _error_result(
    image_path: Path, rel_path: str, error: str, size_bytes: Optional[int] = None
) -> ImageProcessResult:
    """A result with ``error`` set: no row is written for it by the carvers."""
    return ImageProcessResult(
        path=image_path,
        rel_path=rel_path,
        filename=image_path.name,
        size_bytes=size_bytes,
        error=error,
    )


def _hash_only_result(
    image_path: Path,
    rel_path: str,
    size_bytes: int,
    md5: str,
    sha256: str,
    note: str,
    *,
    given_up: bool = False,
) -> ImageProcessResult:
    """The record of a picture that has its hashes, but no perceptual hash and no EXIF."""
    return ImageProcessResult(
        path=image_path,
        rel_path=rel_path,
        filename=image_path.name,
        md5=md5,
        sha256=sha256,
        size_bytes=size_bytes,
        notes=note,
        given_up=given_up,
    )


def _hashes(image_path: Path) -> tuple[str, str]:
    """MD5 and SHA-256 of a file; they work on any file."""
    return hash_file(image_path, alg="md5"), hash_file(image_path, alg="sha256")


def process_image_worker(image_path: Path, out_dir: Path) -> ImageProcessResult:
    """
    Worker function to process a single image (CPU-bound operations).

    This function must be picklable (top-level function, no closures) for ProcessPoolExecutor.

    Args:
        image_path: Path to the image file
        out_dir: Output directory for carved files (for relative path calculation)

    Returns:
        ImageProcessResult with computed hashes and EXIF

    Notes:
        - A decompression bomb gives ``error`` and is not hashed (it is
          skipped on purpose); so does a file that cannot be read
        - Otherwise MD5 and SHA256 are computed and kept whatever a later
          step raises: a picture that cannot be decoded gets a note that
          names the reason (#197)
        - Notes and errors name the picture by its path in the output folder
        - Results are deterministic given the same input
    """
    rel_path = _rel_path(image_path, out_dir)

    def failed(exc: BaseException) -> ImageProcessResult:
        LOGGER.warning("Failed to read image %s: %s: %s", image_path, type(exc).__name__, exc)
        return _error_result(image_path, rel_path, _error_text(exc, image_path, rel_path))

    try:
        size_bytes = image_path.stat().st_size
    except Exception as exc:
        return failed(exc)

    # Lightweight header check to avoid decompression bombs or unreadable images
    probe_error: Optional[Exception] = None
    try:
        safe_probe_image(image_path)
    except DecompressionBombError as exc:
        # Decompression bomb - skip entirely for safety
        LOGGER.warning("Skipping potential decompression bomb %s: %s", image_path, exc)
        return _error_result(image_path, rel_path, _error_text(exc, image_path, rel_path), size_bytes)
    except Exception as exc:
        # Not only UnidentifiedImageError and OSError: a broken PNG raises
        # SyntaxError in verify() (#197). The record keeps its hashes
        probe_error = exc

    # From here on the record keeps its hashes
    try:
        md5, sha256 = _hashes(image_path)
    except Exception as exc:
        return failed(exc)

    if probe_error is not None:
        LOGGER.info("PIL cannot decode %s, creating hash-only record: %s", image_path, probe_error)
        return _hash_only_result(
            image_path, rel_path, size_bytes, md5, sha256,
            f"PIL decode failed: {_error_text(probe_error, image_path, rel_path)}",
        )

    try:
        # Perceptual hash: None for a picture that cannot be decoded (carved
        # false positives, truncated files); the reason becomes the note
        phash_result = compute_phash_result(image_path)

        # EXIF; never raises
        exif_json = json.dumps(extract_exif(image_path), sort_keys=True)
    except Exception as exc:
        # Nothing above is expected to raise; the hashes are kept anyway
        LOGGER.warning("PIL decode error for %s: %s - creating hash-only record", image_path, exc)
        return _hash_only_result(
            image_path, rel_path, size_bytes, md5, sha256,
            f"PIL decode error: {_error_text(exc, image_path, rel_path)}",
        )

    notes = None
    if phash_result.reason is not None:
        notes = f"No perceptual hash: {_shown_path(phash_result.reason, image_path, rel_path)}"
        LOGGER.info("No perceptual hash for %s: %s", image_path, phash_result.reason)

    return ImageProcessResult(
        path=image_path,
        rel_path=rel_path,
        filename=image_path.name,
        md5=md5,
        sha256=sha256,
        phash=phash_result.phash,
        exif_json=exif_json,
        size_bytes=size_bytes,
        notes=notes,
    )


def _given_up_result(image_path: Path, out_dir: Path, limit: float) -> ImageProcessResult:
    """The record of a picture whose processing did not end within ``limit`` seconds."""
    rel_path = _rel_path(image_path, out_dir)
    note = f"Given up after {limit:g} s: the decoder did not return"
    try:
        size_bytes = image_path.stat().st_size
        md5, sha256 = _hashes(image_path)
    except Exception as exc:
        result = _error_result(image_path, rel_path, f"{note}; {_error_text(exc, image_path, rel_path)}")
        result.given_up = True
        return result
    return _hash_only_result(image_path, rel_path, size_bytes, md5, sha256, note, given_up=True)


def process_image_with_limit(image_path: Path, out_dir: Path, limit: float) -> ImageProcessResult:
    """
    ``process_image_worker`` in a thread of its own, waited for ``limit`` seconds.

    The sequential processing uses it, so that a picture on which a decoder
    does not return is given up and the next one is processed (#197). The
    given-up picture gets a record with its hashes and a note, and
    ``given_up`` set. A thread cannot be stopped: it runs on in the
    background until the decoder returns or the application ends (it is a
    daemon thread), and its result is dropped.
    """
    outcome: list = []

    def run() -> None:
        try:
            outcome.append(process_image_worker(image_path, out_dir))
        except BaseException as exc:  # process_image_worker catches; stay safe
            outcome.append(exc)

    thread = threading.Thread(target=run, name=f"image-{image_path.name}", daemon=True)
    thread.start()
    thread.join(limit)
    if thread.is_alive():
        LOGGER.warning(
            "Gave up processing %s after %gs: the decoder did not return", image_path, limit
        )
        return _given_up_result(image_path, out_dir, limit)
    result = outcome[0] if outcome else None
    if isinstance(result, ImageProcessResult):
        return result
    LOGGER.error("Unexpected error processing %s: %s", image_path, result)
    rel_path = _rel_path(image_path, out_dir)
    return _error_result(image_path, rel_path, f"Unexpected: {_shown_path(str(result), image_path, rel_path)}")


# Files named one by one in the warning about given-up pictures
_GIVEN_UP_NAMED = 20


def report_given_up(results: List[ImageProcessResult], callbacks) -> int:
    """
    Warn in the log of the run about the pictures that were given up (#197).

    Such a picture is stored with its hashes and the note, but without a
    perceptual hash and EXIF, and a run on a faster workstation can give
    the full record: the run says so. Returns the number of given-up
    pictures.
    """
    names = [result.path.name for result in results if result.given_up]
    if names:
        listed = ", ".join(names[:_GIVEN_UP_NAMED])
        if len(names) > _GIVEN_UP_NAMED:
            listed += f" and {len(names) - _GIVEN_UP_NAMED:d} more"
        callbacks.on_log(
            f"{len(names):d} picture(s) given up because the decoder did not return within the "
            f"time limit; stored with their hashes, without perceptual hash and EXIF: {listed}",
            level="warning",
        )
    return len(names)


class ParallelImageProcessor:
    """
    Parallel image processor using ProcessPoolExecutor.

    Processes multiple images in parallel while maintaining forensic integrity through
    deterministic ordering and complete error handling.
    """

    def __init__(
        self,
        max_workers: Optional[int] = None,
        enable_parallel: bool = True,
        timeout_per_image: float = DEFAULT_IMAGE_TIMEOUT
    ):
        """
        Initialize parallel image processor.

        Args:
            max_workers: Maximum number of worker processes (None = CPU count)
            enable_parallel: If False, process sequentially
            timeout_per_image: Max seconds the sequential processing waits for
                a single image before it gives the image up with a note
                (#197); the parallel path uses DEFAULT_STUCK_THRESHOLD
        """
        self.max_workers = max_workers
        self.enable_parallel = enable_parallel
        self.timeout_per_image = timeout_per_image

    def process_images(
        self,
        image_paths: List[Path],
        out_dir: Path,
    ) -> List[ImageProcessResult]:
        """
        Process multiple images in parallel.

        Args:
            image_paths: List of image paths to process
            out_dir: Output directory for carved files

        Returns:
            List of ImageProcessResult in deterministic order (sorted by path)

        Notes:
            - Results are always returned in the same order (sorted by path)
            - Failed images return ImageProcessResult with error field set
            - Logs processing statistics (success/failure counts)
        """
        if not image_paths:
            LOGGER.debug("No images to process")
            return []

        # Sort input for deterministic ordering
        sorted_paths = sorted(image_paths)

        LOGGER.info("Processing %d images with parallel=%s, timeout=%ds",
                    len(sorted_paths), self.enable_parallel, self.timeout_per_image)

        if not self.enable_parallel:
            # Sequential processing; a picture is given up after its limit
            results = self._process_sequentially(sorted_paths, out_dir)
        else:
            # Parallel processing with stuck detection
            try:
                path_to_result = {}
                with ProcessPoolExecutor(max_workers=self.max_workers) as executor:
                    # Submit all tasks
                    future_to_path = {
                        executor.submit(process_image_worker, img_path, out_dir): img_path
                        for img_path in sorted_paths
                    }

                    completed_count = 0
                    last_progress_time = time.monotonic()
                    stuck_timeout = DEFAULT_STUCK_THRESHOLD  # seconds without progress = stuck

                    # Collect results with stuck detection
                    pending = set(future_to_path.keys())
                    while pending:
                        # Wait for next completion with short timeout for responsiveness
                        done, pending = wait(pending, timeout=5.0, return_when=FIRST_COMPLETED)

                        if done:
                            # Made progress - reset stuck timer
                            last_progress_time = time.monotonic()

                            for future in done:
                                img_path = future_to_path[future]
                                try:
                                    result = future.result(timeout=1.0)  # Already done, should be instant
                                    path_to_result[img_path] = result
                                except Exception as exc:
                                    LOGGER.error("Unexpected error processing %s: %s", img_path, exc)
                                    path_to_result[img_path] = ImageProcessResult(
                                        path=img_path,
                                        rel_path=str(img_path),
                                        filename=img_path.name,
                                        error=f"Unexpected: {exc}",
                                    )
                                completed_count += 1
                                # Progress logging every 100 images
                                if completed_count % 100 == 0:
                                    LOGGER.info("Processed %d/%d images...", completed_count, len(sorted_paths))
                        else:
                            # No progress in this iteration - check if stuck
                            elapsed = time.monotonic() - last_progress_time
                            if elapsed > stuck_timeout:
                                stuck_count = len(pending)
                                LOGGER.warning(
                                    "No progress for %.0fs - %d workers appear stuck, aborting remaining",
                                    elapsed, stuck_count
                                )
                                # Mark all pending as failed and break out
                                for future in pending:
                                    img_path = future_to_path[future]
                                    path_to_result[img_path] = ImageProcessResult(
                                        path=img_path,
                                        rel_path=str(img_path),
                                        filename=img_path.name,
                                        error=f"Worker stuck - no progress for {elapsed:.0f}s",
                                    )
                                    future.cancel()
                                # Force shutdown executor - kills stuck workers
                                executor.shutdown(wait=False, cancel_futures=True)
                                break
                            else:
                                # Still within timeout, log waiting status
                                LOGGER.debug(
                                    "Waiting for %d pending images (%.0fs since last progress)...",
                                    len(pending), elapsed
                                )

                # Re-sort results to match input order (deterministic)
                results = [path_to_result[img_path] for img_path in sorted_paths]
            except PermissionError as exc:
                LOGGER.warning(
                    "Parallel processing unavailable (%s); falling back to sequential",
                    exc,
                )
                results = self._process_sequentially(sorted_paths, out_dir)
                completed_count = len(results)
                if completed_count >= 100:
                    LOGGER.info(
                        "Processed %d/%d images...",
                        min(100, completed_count),
                        len(sorted_paths),
                    )

        # Log statistics
        success_count = sum(1 for r in results if r.error is None)
        error_count = len(results) - success_count
        given_up_count = sum(1 for r in results if r.given_up)
        LOGGER.info(
            "Processed %d images: %d success, %d errors, %d given up",
            len(results), success_count, error_count, given_up_count,
        )

        return results

    def _process_sequentially(self, sorted_paths: List[Path], out_dir: Path) -> List[ImageProcessResult]:
        """
        Process the pictures one after the other.

        Each picture is waited for ``timeout_per_image`` seconds at most: a
        picture on which a decoder does not return is given up with a note
        and the next one is processed (#197; ``process_image_with_limit``).
        The parallel path has its own stuck detection.
        """
        return [
            process_image_with_limit(img_path, out_dir, self.timeout_per_image)
            for img_path in sorted_paths
        ]
