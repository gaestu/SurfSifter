"""
Concurrent extraction workers for cache extraction.

Handles parallel file extraction from E01 images with per-worker
EWF handles for thread safety.
"""

from __future__ import annotations

import hashlib
import queue
import re
import threading
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from core.logging import get_logger
from extractors._shared.extracted_paths import stored_path
from extractors._shared.listed_file_copy import remove_partial_output
from extractors._shared.listed_file_read import open_listed_file
from extractors._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe

LOGGER = get_logger("extractors.cache_simple.workers")

# Configuration constants
CHUNK_SIZE = 1024 * 1024  # 1MB - optimal for streaming copy


class ResumeAction(Enum):
    """User's choice when incomplete extraction is detected."""
    CANCEL = "cancel"
    OVERWRITE = "overwrite"
    CONTINUE = "continue"


@dataclass
class ExtractionResult:
    """Result from a single file extraction by a worker."""
    source_path: str
    extracted_path: str
    size_bytes: int
    md5: Optional[str]
    sha256: Optional[str]
    browser: str
    profile: str
    success: bool
    file_type: str = "unknown"  # entry, sparse, index, block, unknown
    entry_hash: Optional[str] = None  # 16-char hex hash from filename
    error: Optional[str] = None
    cache_type: Optional[str] = None  # disk_cache or cache_storage (#162)
    # How the file was read, for its manifest entry: read_by, and stored_as
    # for a file that was stored compressed (ListedFile.record, #227)
    read_record: Optional[Dict[str, str]] = None


def get_cache_file_type(filename: str) -> str:
    """
    Determine cache file type from filename.

    Returns:
        'entry': Primary cache entry files (hash_0) - simple cache
        'sparse': Sparse/stream files (hash_1, hash_s) - simple cache
        'index': Index files (index, the-real-index) - both formats
        'block': Block files (f_NNNNNN) - both formats (external data)
        'data_block': Blockfile data files (data_0/1/2/3) - blockfile format
        'unknown': Unrecognized file type
    """
    if filename in ('index', 'the-real-index'):
        return 'index'
    if filename.startswith('f_'):
        return 'block'
    # Blockfile data files: data_0, data_1, data_2, data_3
    if re.match(r'^data_[0-3]$', filename):
        return 'data_block'
    # Entry files: 16 hex chars + _0, _1, or _s
    if re.match(r'^[0-9a-f]{16}_0$', filename):
        return 'entry'
    if re.match(r'^[0-9a-f]{16}_[1s]$', filename):
        return 'sparse'
    return 'unknown'


def get_entry_hash_from_filename(filename: str) -> Optional[str]:
    """
    Extract the 16-character entry hash from a cache filename.

    Entry files are named: {16-hex-hash}_0/1/s
    The hash is derived from the cache key (URL) using SuperFastHash.

    Returns:
        The 16-character hex hash, or None if not an entry file.
    """
    match = re.match(r'^([0-9a-f]{16})_[01s]$', filename)
    if match:
        return match.group(1)
    return None


def stream_copy_hash(
    chunks: Iterable[bytes],
    dest_path: Path,
    compute_hash: bool = True
) -> Tuple[int, Optional[str], Optional[str]]:
    """
    Copy file with streaming hash, return (size, md5, sha256).

    Reads in chunks to avoid loading entire file into memory.
    Computes MD5 + SHA-256 inline with write operations in single pass.

    The read of the file happens while the chunks are taken (#227), after
    the destination was opened: a copy that fails leaves no partly written
    destination file, and the error is raised.

    Args:
        chunks: The chunks of the file (``open_listed_file(...).chunks``)
        dest_path: Destination path in workspace
        compute_hash: If False, skip hashing (for deferred hash mode)

    Returns:
        (size_bytes, md5_hex, sha256_hex) or (size_bytes, None, None) if compute_hash=False
    """
    md5 = hashlib.md5() if compute_hash else None
    sha256 = hashlib.sha256() if compute_hash else None
    size = 0
    try:
        with open(dest_path, "wb") as dst:
            for chunk in chunks:
                dst.write(chunk)
                if compute_hash:
                    md5.update(chunk)
                    sha256.update(chunk)
                size += len(chunk)
    except BaseException:
        remove_partial_output(dest_path)
        raise
    return size, (md5.hexdigest() if md5 else None), (sha256.hexdigest() if sha256 else None)


# Characters of the folder id of a cache folder (hex, from SHA-256)
CACHE_DIR_ID_LENGTH = 32
# The id of versions up to 0.5.0-beta: 8 hex characters of MD5. A run that
# was started with it keeps it when it is resumed.
SHORT_CACHE_DIR_ID_LENGTH = 8


def cache_dir_id(source_cache_path: str, short: bool = False) -> str:
    """
    The name of the output folder of one cache folder of the evidence.

    Cache folders that share the same (partition, browser, profile) need
    output folders of their own, because their files have the same names
    (``index``, ``data_0``, ...). The name is made from the path of the
    cache folder alone, so every worker thread and a resumed run get the
    same one without asking each other.

    The id is long enough that two paths with the same id cannot be made:
    with the 8 characters of earlier versions two cache folders of a
    prepared evidence could share one output folder, where their files
    replaced each other. A path is hashed as the text it is, also when it
    holds a character that is not valid Unicode.

    Args:
        source_cache_path: The ``cache_dir_info["path"]`` value, i.e.
            the logical path on the evidence filesystem to the cache
            directory (e.g. ``"APPLICATION/cache"`` or
            ``"Users/PC/.../Cache/Cache_Data"``).
        short: The id of earlier versions, for a run that was started
            with it (see ``resumed_run_has_short_cache_dir_ids``).

    Returns:
        32 lowercase hex characters (8 with ``short``), safe as a
        directory name.
    """
    if short:
        data = source_cache_path.encode("utf-8", errors="replace")
        return hashlib.md5(data).hexdigest()[:SHORT_CACHE_DIR_ID_LENGTH]
    data = source_cache_path.encode("utf-8", errors="surrogatepass")
    return hashlib.sha256(data).hexdigest()[:CACHE_DIR_ID_LENGTH]


def resumed_run_has_short_cache_dir_ids(recorded_length: Any, manifest_files: List[Dict[str, Any]]) -> bool:
    """
    True if a resumed run names its cache folders by the short id.

    The files of one cache folder must stay together in one output folder,
    so a run goes on with the ids it started with. A run records the length
    of its ids in the partial manifest (``cache_dir_id_length``, here
    ``recorded_length``). A partial manifest without it was written by a
    version up to 0.5.0-beta, which had the short id only: if that run has
    copied a file (``manifest_files``), it keeps the short id.

    Nothing is read from the paths of the copied files: their names come
    from the evidence.
    """
    if recorded_length is None:
        return bool(manifest_files)
    return recorded_length == SHORT_CACHE_DIR_ID_LENGTH


def extraction_worker(
    ewf_paths: List[Path],
    partition_index: int,
    work_queue: queue.Queue,
    result_queue: queue.Queue,
    output_dir: Path,
    run_id: str,
    compute_hash: bool,
    stop_event: threading.Event,
    worker_id: int,
) -> None:
    """
    Worker thread for concurrent extraction.

    Each worker opens its own handle of the partition with
    ``open_partition_handle``, which refuses a filesystem of another
    partition (#111). A worker that cannot open the partition puts one
    ``__WORKER_INIT_ERROR__`` result and ends.

    Args:
        ewf_paths: List of E01 segment paths
        partition_index: Pre-computed partition index from main thread
        work_queue: Queue of (file_info, cache_dir_info) tuples to extract
        result_queue: Queue for extraction results
        output_dir: Base output directory
        run_id: The name of the run's folder in ``output_dir`` (the run id,
            or for a resumed run the id of the run it resumes)
        compute_hash: Whether to compute hashes inline
        stop_event: Signal to stop the worker
        worker_id: Worker identifier for logging
    """
    from extractors._shared.file_list_discovery import (
        PartitionUnavailable,
        close_partition_handle,
        open_partition_handle,
    )

    evidence_fs = None
    try:
        # Each worker opens its own E01 handle, of the partition asked for
        # (open_partition_handle opens one handle at a time)
        evidence_fs = open_partition_handle(ewf_paths, partition_index)
        LOGGER.debug("Worker %d initialized with E01 handle", worker_id)

        while not stop_event.is_set():
            try:
                # Get next file to process (with timeout for shutdown check)
                work_item = work_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            if work_item is None:  # Poison pill - shutdown
                work_queue.task_done()
                break

            file_info, cache_dir_info = work_item

            try:
                # Extract browser and profile info
                browser = cache_dir_info["browser"]
                profile = cache_dir_info.get("profile", "Default")
                source_path = file_info["path"]
                filename = file_info["filename"]

                # Determine file type and entry hash from filename
                file_type = get_cache_file_type(filename)
                entry_hash = get_entry_hash_from_filename(filename)

                # Create profile-specific subdirectory per source cache dir
                # The run decides the form of the id (a resumed run of an
                # earlier version keeps the short one) and hands it over
                source_cache_path = cache_dir_info.get("path", "")
                subdir_id = cache_dir_info.get("output_dir_id") or cache_dir_id(source_cache_path)
                profile_dir = output_dir / run_id / f"p{partition_index}_{browser}_{profile}" / subdir_id
                profile_dir.mkdir(parents=True, exist_ok=True)

                # Destination path
                dest_path = profile_dir / filename

                # Stream copy with inline hashes. The cache files are found
                # by a search of the partition, not by file list rows: the
                # file is read by its path (#227)
                listed = open_listed_file(evidence_fs, source_path, chunk_size=CHUNK_SIZE)
                size_bytes, md5, sha256 = stream_copy_hash(listed.chunks, dest_path, compute_hash)

                # Create result
                result = ExtractionResult(
                    source_path=source_path,
                    extracted_path=stored_path(dest_path, output_dir),
                    size_bytes=size_bytes,
                    md5=md5,
                    sha256=sha256,
                    browser=browser,
                    profile=profile,
                    success=True,
                    file_type=file_type,
                    entry_hash=entry_hash,
                    cache_type=cache_dir_info.get("cache_type"),
                    read_record=listed.record(),
                )

            except Exception as e:
                LOGGER.warning(
                    "Worker %d failed to extract %s: %s", worker_id,
                    log_safe(file_info.get("path", "?"), EVIDENCE_TEXT_LIMIT), log_safe(e, EVIDENCE_TEXT_LIMIT),
                )
                result = ExtractionResult(
                    source_path=file_info.get("path", ""),
                    extracted_path="",
                    size_bytes=0,
                    md5=None,
                    sha256=None,
                    browser=cache_dir_info.get("browser", ""),
                    profile=cache_dir_info.get("profile", ""),
                    success=False,
                    error=str(e),
                )

            result_queue.put(result)
            work_queue.task_done()

    except Exception as e:
        LOGGER.error("Worker %d failed to initialize: %s", worker_id, log_safe(e, EVIDENCE_TEXT_LIMIT))
        # Put error result to signal main thread. The error is the reason
        # for the skip record of the partition's files (#111).
        if isinstance(e, PartitionUnavailable):
            reason = e.reason
        else:
            reason = f"the partition could not be opened ({type(e).__name__}: {e})"
        result_queue.put(ExtractionResult(
            source_path="__WORKER_INIT_ERROR__",
            extracted_path="",
            size_bytes=0,
            md5=None,
            sha256=None,
            browser="",
            profile="",
            success=False,
            error=reason,
        ))
    finally:
        # Cleanup
        if evidence_fs is not None:
            close_partition_handle(evidence_fs, partition_index)
        LOGGER.debug("Worker %d shutdown", worker_id)


# Backward compatibility aliases
_get_cache_file_type = get_cache_file_type
_get_entry_hash_from_filename = get_entry_hash_from_filename
_stream_copy_hash = stream_copy_hash
_extraction_worker = extraction_worker
_cache_dir_id = cache_dir_id
