"""
Image Carving Ingestion - Database Import Logic

Processes carved images with perceptual hashing and EXIF extraction.
Supports order-independent enrichment via image_discoveries table.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Dict, Any, List, Optional

from extractors.callbacks import ExtractorCallbacks
from core.logging import get_logger
from .processor import ParallelImageProcessor, ImageProcessResult, report_given_up
from .enrichment import ingest_with_enrichment
from core.config import ParallelConfig
from ..extracted_paths import resolve_stored_path
from ..file_unit import file_unit

LOGGER = get_logger("extractors._shared.carving.ingestion")
LARGE_IMAGE_THRESHOLD = 20000  # Fallback to sequential when the carved set is huge


def run_image_ingestion(
    output_dir: Path,
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    manifest_data: Dict[str, Any],
    callbacks: ExtractorCallbacks,
    discovered_by: str = "image_carving",
    extractor_version: Optional[str] = None,
    offset_map: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, int]:
    """
    Ingest carved images into database with perceptual hashing and enrichment support.

    Workflow:
        1. Collect carved image files
        2. Process in parallel (hashes, phash, EXIF)
        3. Insert to images table with enrichment (handles duplicates)
        4. Return statistics

    The earlier finds of the extractor are deleted by the ingestion frame
    before this runs (#155). A carved file that could not be processed or
    written is left out and reported with ``callbacks.on_error``, so the
    ingestion does not end ``success``.

    Args:
        output_dir: Directory containing carved images
        evidence_conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        manifest_data: Manifest metadata from extraction
        callbacks: Progress callbacks
        discovered_by: Extractor name for provenance
        extractor_version: Extractor version string
        offset_map: Optional dict mapping filename -> {carved_offset_bytes, carved_block_size}

    Returns:
        Dict with statistics: {"inserted": int, "enriched": int, "errors": int, "total": int}
    """
    run_id = manifest_data.get("run_id")
    if not run_id:
        callbacks.on_error("Manifest missing run_id - required for ingestion")
        return {"inserted": 0, "enriched": 0, "errors": 0, "total": 0}

    callbacks.on_step("Collecting carved images")

    # Collect all carved files. The folder the manifest names is relative
    # to the output folder; an absolute one of an earlier version is mapped
    # to it (#174)
    carved_dir = carved_dir_of(manifest_data, output_dir)
    if not carved_dir.exists():
        LOGGER.warning("No carved directory found at %s", carved_dir)
        return {"inserted": 0, "enriched": 0, "errors": 0, "total": 0}

    image_files = _collect_image_files(carved_dir)
    total_files = len(image_files)

    if total_files == 0:
        LOGGER.info("No carved images to ingest")
        return {"inserted": 0, "enriched": 0, "errors": 0, "total": 0}

    callbacks.on_step(f"Processing {total_files} images")
    LOGGER.info("Processing %d carved images", total_files)

    # Process images in parallel (CPU-bound: hashes, phash, EXIF)
    parallel_cfg = ParallelConfig.from_environment()
    enable_parallel = parallel_cfg.enable_parallel
    if enable_parallel and total_files >= LARGE_IMAGE_THRESHOLD:
        enable_parallel = False
        LOGGER.warning(
            "Large carved image set detected (%d files); running sequentially to avoid worker pool stalls",
            total_files,
        )
        callbacks.on_log(
            f"Large carved image set detected ({total_files} files); running sequentially to avoid worker pool stalls",
            level="warning",
        )

    processor = ParallelImageProcessor(
        max_workers=parallel_cfg.max_workers,
        enable_parallel=enable_parallel,
    )

    try:
        results = processor.process_images(image_files, output_dir)
    except Exception as exc:
        LOGGER.warning("Parallel image ingestion failed (%s); retrying sequentially", exc)
        callbacks.on_log("Parallel ingestion failed; retrying sequentially", level="warning")
        processor = ParallelImageProcessor(enable_parallel=False)
        results = processor.process_images(image_files, output_dir)
    report_given_up(results, callbacks)

    # Insert to database with enrichment support
    inserted = 0
    enriched = 0
    error_count = 0
    unreadable: List[str] = []
    write_errors: List[str] = []

    callbacks.on_step(f"Inserting {len(results)} images to database")

    for result in results:
        if callbacks.is_cancelled():
            break
        if result.error is not None:
            error_count += 1
            unreadable.append(f"{result.path.name} ({result.error})")
            LOGGER.warning("Skipping failed image %s: %s", result.path, result.error)
            continue

        try:
            # Build image data from processing result
            # NOTE: Do not set run_id on image record - provenance tracked via discoveries
            record = result.to_db_record(discovered_by)

            # Get carved tool output path (relative path in carved directory)
            carved_tool_output = str(result.path.relative_to(output_dir))

            # Get offset info if available
            filename = result.path.name
            offset_info = offset_map.get(filename, {}) if offset_map else {}

            # Insert with enrichment; each picture is one unit: a failed
            # write takes back the picture and its find only
            with file_unit(evidence_conn) as conn:
                image_id, was_inserted = ingest_with_enrichment(
                    conn=conn,
                    evidence_id=evidence_id,
                    image_data=record,
                    discovered_by=discovered_by,
                    run_id=run_id,
                    extractor_version=extractor_version,
                    carved_offset_bytes=offset_info.get("carved_offset_bytes"),
                    carved_block_size=offset_info.get("carved_block_size"),
                    carved_tool_output=carved_tool_output,
                )

            if was_inserted:
                inserted += 1
            else:
                enriched += 1

        except Exception as e:
            error_count += 1
            write_errors.append(f"{result.path.name} ({e})")
            LOGGER.warning("Error ingesting %s: %s", result.path, e)

    if unreadable:
        callbacks.on_error(
            f"{len(unreadable)} carved image(s) could not be processed", _first_named(unreadable)
        )
    if write_errors:
        callbacks.on_error(
            f"{len(write_errors)} carved image(s) could not be written", _first_named(write_errors)
        )

    # Count how many have phash
    phash_count = sum(1 for r in results if r.error is None and r.phash)
    LOGGER.info(
        "Ingestion complete: %d inserted, %d enriched, %d errors, %d with phash",
        inserted, enriched, error_count, phash_count
    )

    return {
        "inserted": inserted,
        "enriched": enriched,
        "skipped_duplicates": enriched,  # For backward compatibility
        "errors": error_count,
        "total": total_files,
    }


# Files named one by one in an error message; above that the rest is counted
_NAMED_FILES = 20


def _first_named(items: List[str]) -> str:
    """The first files of a list for an error message; the log names all."""
    text = "; ".join(items[:_NAMED_FILES])
    if len(items) > _NAMED_FILES:
        text += f"; and {len(items) - _NAMED_FILES} more"
    return text


def carved_dir_of(manifest_data: Dict[str, Any], output_dir: Path) -> Path:
    """The folder of the carved files: ``output.carved_dir`` of the manifest, or ``carved``."""
    stored = (manifest_data.get("output") or {}).get("carved_dir")
    if not stored:
        return output_dir / "carved"
    if str(stored).strip() == ".":
        return output_dir
    return resolve_stored_path(stored, output_dir)


def carving_stored_paths(manifest_data: Dict[str, Any]) -> List[Optional[str]]:
    """
    The stored paths of a carving manifest that the ingestion reads: the
    folder of the carved files and the carved files it lists (#174).
    """
    carved_dir = (manifest_data.get("output") or {}).get("carved_dir")
    # "." is the output folder itself
    paths: List[Optional[str]] = [carved_dir if carved_dir != "." else None]
    paths.extend(entry.get("rel_path") for entry in manifest_data.get("carved_files") or [])
    return paths


def _collect_image_files(carved_dir: Path) -> List[Path]:
    """
    Collect all image files from carved directory.

    Args:
        carved_dir: Directory containing carved files

    Returns:
        Sorted list of image file paths
    """
    # Expanded extension list to include modern image formats
    image_extensions = {
        ".jpg", ".jpeg", ".png", ".gif", ".bmp", ".tiff", ".tif",
        ".webp", ".avif", ".heic", ".heif", ".svg", ".ico"
    }
    files: List[Path] = []

    for path in carved_dir.rglob("*"):
        if path.is_file() and path.suffix.lower() in image_extensions:
            files.append(path)

    return sorted(files)  # Deterministic ordering
