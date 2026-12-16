"""
Safari storage discovery for LocalStorage and IndexedDB.

Extends the shared Safari discovery infrastructure to find storage files
across multiple partitions. Handles both legacy paths
(``~/Library/Safari/LocalStorage/``) and modern WebsiteData paths
(``~/Library/WebKit/com.apple.Safari/WebsiteData/``).

Provides file-level extraction helpers (copy from evidence to workspace)
mirroring the Firefox storage ``extract_storage_file()`` pattern.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any, Dict, List, Optional

from core.output_paths import OutputNames, safe_name

from ...._shared.extracted_paths import stored_path
from ...._shared.file_list_discovery import require_file_list
from ...._shared.listed_file_read import read_listed_file
from ...._shared.sqlite_companions import copy_sqlite_companions
from .._discovery import discover_safari_files
from core.logging import get_logger

LOGGER = get_logger(__name__)


# ─────────────────────────────────────────────────────────────────────
# Discovery
# ─────────────────────────────────────────────────────────────────────


def discover_storage_files(
    evidence_conn: Any,
    evidence_id: int,
    config: Dict[str, Any],
    callbacks: Any = None,
) -> Dict[int, List[Dict[str, Any]]]:
    """
    Discover Safari storage files across all partitions.

    Searches for both LocalStorage and IndexedDB artifacts using the
    shared Safari discovery infrastructure with ``file_list`` multi-partition
    queries. The file list is the only source: no filesystem is searched.

    Args:
        evidence_conn: Evidence database connection (None raises
            ``FileListMissingError``).
        evidence_id: Evidence ID.
        config: Extraction config (``local_storage``, ``indexeddb`` booleans).
        callbacks: Optional ExtractorCallbacks.

    Returns:
        Dict mapping partition_index → list of file-info dicts enriched
        with ``storage_type`` and ``storage_format`` fields. Empty when the
        file list has no matches.

    Raises:
        FileListMissingError: If there is no connection or ``file_list`` has
            no rows for this evidence.
        FileListQueryError: If a ``file_list`` query fails (database error).
    """
    include_ls = config.get("local_storage", True)
    include_idb = config.get("indexeddb", True)

    # Build artifact names to search for
    artifact_names: List[str] = []
    if include_ls:
        artifact_names.extend(["local_storage", "local_storage_websitedata"])
    if include_idb:
        artifact_names.extend(["indexeddb", "indexeddb_websitedata"])

    if not artifact_names:
        # Nothing is selected. A run without a file list still ends with an
        # error, as it does for every other selection.
        require_file_list(evidence_conn, evidence_id)
        return {}

    # Multi-partition discovery via file_list
    files_by_partition = discover_safari_files(
        evidence_conn,
        evidence_id,
        artifact_names=artifact_names,
        callbacks=callbacks,
    )

    if not files_by_partition:
        return {}

    # Enrich file info with storage type classification
    enriched: Dict[int, List[Dict[str, Any]]] = {}

    for partition_idx, files_list in files_by_partition.items():
        enriched_files: List[Dict[str, Any]] = []
        for file_info in files_list:
            classified = _classify_storage_file(file_info)
            if classified is not None:
                enriched_files.append(classified)

        if enriched_files:
            enriched[partition_idx] = enriched_files

    return enriched


def _classify_storage_file(
    file_info: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """
    Classify a discovered file as local_storage or indexeddb.

    Returns a *copy* of the file_info dict enriched with ``storage_type``
    and ``storage_format``, or None if the file is not relevant
    (e.g., WAL/SHM files, non-storage files).  The original dict is
    never mutated.
    """
    path = file_info.get("logical_path", "")
    filename = file_info.get("file_name", "")
    # Shallow copy to avoid mutating the caller's dict
    file_info = dict(file_info)
    path_lower = path.lower()

    # Skip WAL/SHM/journal files — we only parse main SQLite files
    if filename.endswith(("-wal", "-shm", "-journal")):
        return None

    # Classify by path
    if "localstorage" in path_lower or filename.endswith(".localstorage"):
        file_info["storage_type"] = "local_storage"
        file_info["storage_format"] = "safari_localstorage"
        # Extract origin from filename
        if filename.endswith(".localstorage"):
            from ._parsers import parse_origin_from_localstorage_filename
            file_info["origin"] = parse_origin_from_localstorage_filename(filename)
        return file_info

    if "indexeddb" in path_lower or "___indexeddb" in path_lower:
        if filename.endswith(".sqlite"):
            file_info["storage_type"] = "indexeddb"
            file_info["storage_format"] = "webkit_indexeddb"
            # Extract origin from path
            from ._parsers import parse_origin_from_indexeddb_path
            file_info["origin"] = parse_origin_from_indexeddb_path(path)
            return file_info
        # Skip non-SQLite files in IndexedDB directories
        return None

    # Fallback: .sqlite in a storage/database path is likely IndexedDB
    if filename.endswith(".sqlite") and ("storage" in path_lower or "database" in path_lower):
        file_info["storage_type"] = "indexeddb"
        file_info["storage_format"] = "webkit_indexeddb"
        from ._parsers import parse_origin_from_indexeddb_path
        file_info["origin"] = parse_origin_from_indexeddb_path(path)
        return file_info

    return None


# ─────────────────────────────────────────────────────────────────────
# File Extraction (copy from evidence to workspace)
# ─────────────────────────────────────────────────────────────────────


def extract_storage_file(
    evidence_fs: Any,
    loc: Dict[str, Any],
    output_dir: Path,
    callbacks: Any = None,
    output_names: Optional[OutputNames] = None,
    *,
    manifest_data: Optional[Dict[str, Any]] = None,
    evidence_conn: Any = None,
    evidence_id: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Extract (copy) a single storage file from evidence to workspace.

    Creates a safe filename incorporating the partition index and a path
    hash for deduplication. Computes MD5 and SHA256 hashes. The ``-wal``,
    ``-journal`` and ``-shm`` files go beside the copy (#151).

    Args:
        evidence_fs: Evidence filesystem to read from.
        loc: File location dict (from discovery), also the file list row
            of the file for its read (the keys of ``listed_row``, #227).
        output_dir: Target directory for extracted files.
        callbacks: Optional ExtractorCallbacks.
        output_names: The names given in this run. A second file that would
            get the same name (the hash in the name is short) gets a
            numbered copy.
        manifest_data: Manifest of the run; gets a companion file that the
            file list has and that cannot be copied.
        evidence_conn: Evidence database (file list of the companion files).
        evidence_id: Evidence of the file list rows.

    Returns:
        Enriched location dict with ``extracted_path``, ``md5``, ``sha256``,
        ``copy_status`` fields, and ``read_by`` (``stored_as``) of the read.
    """
    result = dict(loc)
    path_str = loc["logical_path"]

    try:
        read = read_listed_file(evidence_fs, path_str, loc)
        content = read.content

        # Build safe filename with path hash for uniqueness
        original_name = Path(path_str).name
        path_hash = hashlib.sha256(path_str.encode()).hexdigest()[:8]
        partition_idx = loc.get("partition_index", 0)
        user = loc.get("user", "unknown")
        storage_type = loc.get("storage_type", "storage")

        local_name = f"safari_{user}_p{partition_idx}_{path_hash}_{original_name}"
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(local_name, 200), path_str)
        dest_path.write_bytes(content)

        md5 = hashlib.md5(content).hexdigest()
        sha256 = hashlib.sha256(content).hexdigest()

        # Relative to the output folder (#174)
        result["extracted_path"] = stored_path(dest_path, output_dir)
        result["md5"] = md5
        result["sha256"] = sha256
        result["size_bytes"] = len(content)
        result["copy_status"] = "ok"
        result.update(read.record())

        if callbacks:
            callbacks.on_log(f"Extracted: {path_str}", "debug")

        # The journal files of the database, beside its copy (#151)
        result["companion_files"] = copy_sqlite_companions(
            evidence_fs, path_str, dest_path, output_dir,
            output_names=output_names, partition_index=partition_idx,
            manifest_data=manifest_data, callbacks=callbacks,
            evidence_conn=evidence_conn, evidence_id=evidence_id,
        )

    except Exception as e:
        LOGGER.warning("Failed to extract storage file %s: %s", path_str, e)
        result["copy_status"] = "error"
        result["error_message"] = str(e)
        if callbacks:
            callbacks.on_log(f"Failed to extract: {path_str} — {e}", "warning")

    return result
