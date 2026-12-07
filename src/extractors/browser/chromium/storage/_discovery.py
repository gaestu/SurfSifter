"""
Multi-partition discovery for Chromium Browser Storage Extractor.

Provides discovery of Local Storage, Session Storage, and IndexedDB
directories across ALL partitions using file_list SQL queries.

Initial implementation with multi-partition support
Added path hash to prevent overwrites, use _patterns.py for discovery
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Dict, Any, List, Optional, Set, TYPE_CHECKING

from .._patterns import CHROMIUM_BROWSERS, get_patterns
from .._parsers import detect_browser_from_path, extract_profile_from_path
from .._embedded_discovery import (
    discover_artifacts_with_embedded_roots,
    discover_embedded_roots,
    EmbeddedRootPathIndex,
)
from core.output_paths import OutputNames, safe_name, safe_relative_path
from extractors._shared.file_list_discovery import glob_to_sql_like, require_file_list
from core.logging import get_logger

if TYPE_CHECKING:
    from extractors.callbacks import ExtractorCallbacks

LOGGER = get_logger(__name__)


def discover_storage_multi_partition(
    evidence_conn,
    evidence_id: int,
    browsers: List[str],
    config: Dict[str, Any],
    callbacks: "ExtractorCallbacks",
    discovery_notes: Optional[List[str]] = None,
) -> Dict[int, List[Dict]]:
    """
    Discover storage directories across ALL partitions.

    Uses file_list SQL queries. The file list is the only source: no
    filesystem is searched.

    Args:
        evidence_conn: Evidence database connection, or None
        evidence_id: Evidence ID
        browsers: List of browser keys to search
        config: Extraction config
        callbacks: Extractor callbacks
        discovery_notes: If given, the notes of the search (embedded roots
            it left out, #109) are added to it, for record_discovery_notes

    Returns:
        Dict mapping partition_index -> list of storage location dicts;
        empty if the file list has no match

    Raises:
        FileListMissingError: If the evidence has no file list
        FileListQueryError: If a file_list query failed
    """
    count = require_file_list(evidence_conn, evidence_id)
    callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

    files_by_partition: Dict[int, List[Dict]] = {}

    # Storage types to search for
    storage_configs = []
    if config.get("local_storage", True):
        storage_configs.append("local_storage")
    if config.get("session_storage", True):
        storage_configs.append("session_storage")
    if config.get("indexeddb", True):
        storage_configs.append("indexeddb")

    # Discovered once for all storage types (#100)
    embedded_roots = (
        discover_embedded_roots(evidence_conn, evidence_id, callbacks=callbacks)
        if storage_configs
        else []
    )
    # Root paths per partition, normalised once (#130)
    root_paths = EmbeddedRootPathIndex(embedded_roots)

    for storage_type in storage_configs:
        # Build patterns using _patterns.py
        combined_patterns = _build_storage_path_patterns(browsers, storage_type)

        if not combined_patterns:
            continue

        # Query file_list for directories matching storage patterns
        # We look for files INSIDE the storage directories (e.g., MANIFEST, .ldb files)
        # For local_storage, also look for old-format *.localstorage SQLite files
        # (pre-LevelDB CefSharp/CEF), which are parsed by _parse_old_localstorage_files()
        filename_pats = ["MANIFEST-*", "*.ldb", "*.log", "CURRENT", "LOCK"]
        if storage_type == "local_storage":
            filename_pats.append("*.localstorage")

        result, _ = discover_artifacts_with_embedded_roots(
            evidence_conn,
            evidence_id,
            artifact=storage_type,
            filename_patterns=filename_pats,
            path_patterns=combined_patterns if combined_patterns else None,
            embedded_roots=embedded_roots,
        )
        if discovery_notes is not None:
            discovery_notes.extend(result.notes)

        if result.is_empty:
            callbacks.on_log(f"No {storage_type} found in file_list", "debug")
            continue

        # Group by storage directory (parent of the matched files)
        for partition_idx, matches in result.matches_by_partition.items():
            seen_dirs: Set[str] = set()
            embedded_paths = root_paths.for_partition(partition_idx)

            for match in matches:
                # Get parent directory (the LevelDB directory)
                dir_path = str(Path(match.file_path).parent)

                if dir_path in seen_dirs:
                    continue
                seen_dirs.add(dir_path)

                # Detect browser from path
                browser = detect_browser_from_path(dir_path, embedded_roots=embedded_paths)
                if browser and browser not in browsers and browser != "chromium_embedded":
                    continue  # Skip browsers not in selection

                profile = extract_profile_from_path(dir_path) or "Default"
                display_name = (
                    CHROMIUM_BROWSERS.get(browser, {}).get("display_name", browser)
                    if browser in CHROMIUM_BROWSERS
                    else "Embedded Chromium"
                )

                loc = {
                    "logical_path": dir_path,
                    "browser": browser or "chromium",
                    "profile": profile,
                    "storage_type": storage_type,
                    "display_name": display_name,
                    "partition_index": partition_idx,
                    "inode": match.inode,
                }

                if partition_idx not in files_by_partition:
                    files_by_partition[partition_idx] = []
                files_by_partition[partition_idx].append(loc)

                callbacks.on_log(
                    f"Found {browser or 'chromium'} {storage_type} on partition {partition_idx}: {dir_path}",
                    "info"
                )

    if not files_by_partition:
        callbacks.on_log("No storage found in file_list", "info")

    # Log summary
    total_locations = sum(len(locs) for locs in files_by_partition.values())
    if len(files_by_partition) > 1:
        callbacks.on_log(
            f"Found {total_locations} storage locations across {len(files_by_partition)} partitions",
            "info"
        )

    return files_by_partition


def _build_storage_path_patterns(browsers: List[str], storage_type: str) -> List[str]:
    """
    Build SQL LIKE patterns for browser storage paths using _patterns.py.

    Args:
        browsers: List of browser keys to build patterns for
        storage_type: Storage type key ("local_storage", "session_storage", "indexeddb")

    Returns:
        List of SQL LIKE patterns for file_list queries
    """
    patterns = set()

    for browser in browsers:
        if browser not in CHROMIUM_BROWSERS:
            continue

        try:
            # Use the canonical patterns from _patterns.py
            artifact_patterns = get_patterns(browser, storage_type)
            for pattern in artifact_patterns:
                # Note: trailing wildcard for directory artifacts is handled by
                # discover_artifacts_with_embedded_roots based on _DIRECTORY_ARTIFACTS
                patterns.add(glob_to_sql_like(pattern))
        except ValueError:
            # Artifact type not defined for this browser
            LOGGER.debug("No %s patterns defined for %s", storage_type, browser)
            continue

    return sorted(patterns)


def extract_storage_directory(
    evidence_fs,
    loc: Dict,
    output_dir: Path,
    run_id: str,
    callbacks: "ExtractorCallbacks",
    output_names: Optional[OutputNames] = None,
) -> Dict:
    """
    Copy storage directory from evidence to workspace.

    Includes partition_index in output path to prevent overwrites.

    Args:
        evidence_fs: Evidence filesystem handle
        loc: Location dict with logical_path, browser, profile, partition_index
        output_dir: Output directory
        run_id: Run ID
        callbacks: Extractor callbacks
        output_names: The folders given in this run. A second location that
            would get the same folder (the hash in the name is short) gets
            a numbered one.

    Returns:
        Dict with copy status and metadata
    """
    try:
        source_path = loc["logical_path"]
        browser = loc["browser"]
        profile = loc["profile"]
        storage_type = loc["storage_type"]
        partition_index = loc.get("partition_index", 0)

        safe_profile = profile.replace(' ', '_').replace('/', '_')
        # Include partition_index AND path hash in dest name to prevent overwrites
        # (handles case where same browser/profile exists in different user folders)
        path_hash = hashlib.md5(source_path.encode()).hexdigest()[:8]
        dest_name = safe_name(
            f"{browser}_{safe_profile}_p{partition_index}_{path_hash}_{storage_type}", 200
        )
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique_folder(dest_name, source_path)
        dest_name = dest_path.name
        # The files of the folder: every name from the evidence is made one
        # safe path part, and no two files get one destination
        names = OutputNames(dest_path)

        callbacks.on_log(f"Copying {source_path} to {dest_name}", "info")

        # Copy directory recursively
        normalized_source = source_path.strip("/")
        dest_path.mkdir(parents=True, exist_ok=True)
        file_count = 0
        failed_count = 0
        total_size = 0

        # Collect all file paths
        callbacks.on_log(f"Scanning {storage_type} directory...", "info")
        file_paths = list(evidence_fs.walk_directory(normalized_source))
        total_files = len(file_paths)

        if total_files == 0:
            callbacks.on_log(f"No files found in {storage_type}", "warning")
            return {
                "copy_status": "ok",
                "browser": browser,
                "profile": profile,
                "storage_type": storage_type,
                "logical_path": source_path,
                "extracted_path": str(dest_name),
                "partition_index": partition_index,
                "file_count": 0,
                "failed_count": 0,
                "total_size": 0,
            }

        callbacks.on_log(f"Found {total_files} files to copy", "info")

        for idx, file_path in enumerate(file_paths):
            if callbacks.is_cancelled():
                callbacks.on_log("Extraction cancelled", "warning")
                return {
                    "copy_status": "cancelled",
                    "browser": browser,
                    "profile": profile,
                    "storage_type": storage_type,
                    "logical_path": source_path,
                    "extracted_path": str(dest_name),
                    "partition_index": partition_index,
                    "file_count": file_count,
                    "failed_count": failed_count,
                    "total_size": total_size,
                }

            if idx % 10 == 0:
                pct = int((idx / total_files) * 100)
                callbacks.on_log(f"Copying file {idx + 1}/{total_files} ({pct}%)", "debug")

            try:
                normalized_file = file_path.strip("/")

                # Calculate relative path from source directory
                if normalized_file.startswith(normalized_source + "/"):
                    rel_path = normalized_file[len(normalized_source) + 1:]
                else:
                    rel_path = Path(normalized_file).name

                dest_file = names.unique(safe_relative_path(rel_path), file_path)
                dest_file.parent.mkdir(parents=True, exist_ok=True)

                # Use streaming for memory efficiency
                file_size = 0
                try:
                    with open(dest_file, "wb") as out_f:
                        for chunk in evidence_fs.open_for_stream(file_path):
                            out_f.write(chunk)
                            file_size += len(chunk)
                except AttributeError:
                    # Fallback if open_for_stream not available
                    content = evidence_fs.read_file(file_path)
                    dest_file.write_bytes(content)
                    file_size = len(content)

                file_count += 1
                total_size += file_size
            except Exception as e:
                failed_count += 1
                LOGGER.debug("Failed to copy %s: %s", file_path, e)

        callbacks.on_log(f"Copied {file_count} files ({total_size:,} bytes)", "info")

        return {
            "copy_status": "ok",
            "browser": browser,
            "profile": profile,
            "storage_type": storage_type,
            "logical_path": source_path,
            "extracted_path": str(dest_name),
            "partition_index": partition_index,
            "file_count": file_count,
            "failed_count": failed_count,
            "total_size": total_size,
        }

    except Exception as e:
        callbacks.on_log(f"Failed to extract {loc['logical_path']}: {e}", "error")
        return {
            "copy_status": "error",
            "browser": loc.get("browser"),
            "profile": loc.get("profile"),
            "storage_type": loc.get("storage_type"),
            "logical_path": loc.get("logical_path"),
            "partition_index": loc.get("partition_index", 0),
            "error_message": str(e),
        }
