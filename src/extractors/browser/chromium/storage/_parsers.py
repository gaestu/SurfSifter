"""
LevelDB parsing methods for Chromium Browser Storage Extractor.

Contains parsing logic for Local Storage, Session Storage, and IndexedDB,
with extraction warning support for unknown schemas and parse errors.

Extracted from extractor.py with schema warning integration
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Dict, Any, Optional, List, TYPE_CHECKING

from extractors._shared.sqlite_helpers import open_copy_readonly
from core.database.helpers.sql_utils import bindable_record
from core.logging import get_logger
from ....image_signatures import detect_image_type

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

from ._schemas import (
    KNOWN_LOCAL_STORAGE_PREFIXES,
    KNOWN_SESSION_STORAGE_PREFIXES,
    ARTIFACT_TYPE_LOCAL_STORAGE,
    ARTIFACT_TYPE_SESSION_STORAGE,
    ARTIFACT_TYPE_INDEXEDDB,
    ARTIFACT_TYPE_INDEXEDDB_BLOB,
    extract_unknown_prefix,
    is_interesting_indexeddb_origin,
)

LOGGER = get_logger("extractors.browser.chromium.storage.parsers")

# image_discoveries.discovered_by of an image carved from an IndexedDB value:
# the name the Images tab, the reports and v_image_sources know
INDEXEDDB_IMAGE_SOURCE = "browser_storage_indexeddb"


def indexeddb_origin_to_url(origin_str: Optional[str]) -> Optional[str]:
    """Convert an IndexedDB origin identifier to a URL.

    Chromium stores the origin of an IndexedDB database as an identifier:
    - https_example.com_0@1  -> https://example.com
    - http_localhost_8080@2  -> http://localhost:8080
    - file__0                -> file://

    Returns None for a text that is not such an identifier.
    """
    if not origin_str:
        return None

    # Remove the @N suffix (storage bucket marker)
    if "@" in origin_str:
        origin_str = origin_str.rsplit("@", 1)[0]

    # Split by underscore: scheme_domain_port
    parts = origin_str.split("_")
    if len(parts) < 2 or not parts[0]:
        return None

    scheme = parts[0]
    # Rejoin middle parts (domain might have underscores)
    rest = "_".join(parts[1:])

    # Check if last underscore-separated part is a port
    last_underscore_idx = rest.rfind("_")
    if last_underscore_idx >= 0:
        potential_port = rest[last_underscore_idx + 1:]
        if potential_port.isdigit() and potential_port != "0":
            domain = rest[:last_underscore_idx]
            return f"{scheme}://{domain}:{potential_port}"
        elif potential_port == "0":
            # Port 0 means default port (omit from URL)
            domain = rest[:last_underscore_idx]
            return f"{scheme}://{domain}"

    # No port found, whole rest is domain
    return f"{scheme}://{rest}"


def classify_value_type(value: str) -> str:
    """Classify the type of a storage value."""
    if not value:
        return "empty"

    value = value.strip()

    if value.startswith("{") or value.startswith("["):
        try:
            json.loads(value)
            return "json"
        except Exception:
            pass

    if value.lower() in ("true", "false"):
        return "boolean"

    try:
        float(value)
        return "number"
    except ValueError:
        pass

    return "string"


def format_kv_record(
    browser: str,
    profile: str,
    origin: str,
    key: str,
    value: str,
    storage_type: str,
    loc: Dict,
    run_id: str,
    excerpt_size: int
) -> Dict:
    """Format a key-value record for database insertion."""
    value_str = str(value) if value else ""
    value_bytes = value_str.encode('utf-8', errors='replace')

    return {
        "run_id": run_id,
        "browser": browser,
        "profile": profile,
        "origin": origin,
        "key": key,
        "value": value_str[:excerpt_size] if len(value_str) > excerpt_size else value_str,
        "value_type": classify_value_type(value_str),
        "value_size": len(value_bytes),
        "source_path": loc.get("logical_path"),
        "partition_index": loc.get("partition_index"),
        "fs_type": loc.get("fs_type"),
        "logical_path": loc.get("logical_path"),
        "forensic_path": loc.get("forensic_path"),
        "notes": None,
    }


def _parse_origin_from_localstorage_filename(filename: str) -> str:
    """
    Extract the origin URL from an old-format .localstorage filename.

    Old Chromium/CefSharp stores Local Storage as SQLite files named:
        ``{scheme}_{host}_{port}.localstorage``

    Examples:
        ``https_example.net_0.localstorage``        → ``https://example.net``
        ``https_www.youtube-nocookie.com_0.localstorage`` → ``https://www.youtube-nocookie.com``
        ``http_localhost_8080.localstorage``         → ``http://localhost:8080``

    Args:
        filename: Basename of the .localstorage file (no directory component).

    Returns:
        Reconstructed origin URL, or the raw stem if parsing fails.
    """
    stem = filename.replace(".localstorage", "")
    parts = stem.split("_")
    if len(parts) < 3:
        return stem  # Unparseable — return as-is

    scheme = parts[0]
    port = parts[-1]
    host = "_".join(parts[1:-1])

    if port == "0":
        return f"{scheme}://{host}"
    return f"{scheme}://{host}:{port}"


def _parse_old_localstorage_files(
    localstorage_files: List[Path],
    loc: Dict,
    run_id: str,
    excerpt_size: int,
    source_file: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
) -> List[Dict]:
    """
    Parse old-format .localstorage SQLite files (pre-LevelDB CefSharp/CEF).

    Each file is a SQLite database with a single table:
        ``ItemTable (key TEXT UNIQUE, value BLOB NOT NULL)``

    Values are stored as UTF-16LE encoded BLOBs.
    The origin is encoded in the filename (see :func:`_parse_origin_from_localstorage_filename`).

    Args:
        localstorage_files: List of Path objects to .localstorage SQLite files.
        loc: Location dict with browser, profile, partition_index, etc.
        run_id: Extraction run ID.
        excerpt_size: Max size for value excerpt.
        source_file: Source path string for warning context.
        warning_collector: Optional collector for extraction warnings.

    Returns:
        List of record dicts for database insertion (same format as LevelDB records).
    """
    records: List[Dict] = []
    browser = loc.get("browser", "unknown")
    profile = loc.get("profile")
    total_parsed = 0
    total_errors = 0

    for ls_file in localstorage_files:
        origin = _parse_origin_from_localstorage_filename(ls_file.name)
        file_records = 0

        try:
            conn = open_copy_readonly(ls_file)
            try:
                cursor = conn.execute("SELECT key, value FROM ItemTable")
                for key, value_blob in cursor:
                    try:
                        if isinstance(value_blob, bytes):
                            value_str = value_blob.decode("utf-16-le")
                        elif value_blob is not None:
                            value_str = str(value_blob)
                        else:
                            value_str = ""
                    except (UnicodeDecodeError, Exception) as decode_err:
                        # Fallback: try UTF-8, then raw repr
                        LOGGER.debug(
                            "UTF-16LE decode failed for key %r in %s: %s",
                            key, ls_file.name, decode_err,
                        )
                        if isinstance(value_blob, bytes):
                            value_str = value_blob.decode("utf-8", errors="replace")
                        else:
                            value_str = str(value_blob) if value_blob else ""

                    records.append(format_kv_record(
                        browser, profile, origin, str(key), value_str,
                        "local_storage", loc, run_id, excerpt_size,
                    ))
                    file_records += 1
            finally:
                conn.close()

            total_parsed += file_records
            LOGGER.debug(
                "Parsed %d records from old .localstorage file: %s (origin=%s)",
                file_records, ls_file.name, origin,
            )

        except Exception as e:
            total_errors += 1
            LOGGER.warning(
                "Failed to parse old .localstorage file %s: %s",
                ls_file.name, e,
            )
            if warning_collector:
                from extractors._shared.extraction_warnings import (
                    WARNING_TYPE_LEVELDB_PARSE_ERROR,
                    CATEGORY_LEVELDB,
                    SEVERITY_WARNING,
                )
                warning_collector.add_warning(
                    warning_type=WARNING_TYPE_LEVELDB_PARSE_ERROR,
                    item_name=ls_file.name,
                    severity=SEVERITY_WARNING,
                    category=CATEGORY_LEVELDB,
                    artifact_type=ARTIFACT_TYPE_LOCAL_STORAGE,
                    source_file=source_file,
                    item_value=f"Failed to parse old .localstorage SQLite: {e}",
                )

    LOGGER.info(
        "Old .localstorage parsing complete: %d records from %d files (%d errors)",
        total_parsed, len(localstorage_files), total_errors,
    )

    return records


def parse_leveldb_storage(
    path: Path,
    loc: Dict,
    run_id: str,
    evidence_id: int,
    storage_type: str,
    excerpt_size: int,
    include_deleted: bool,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
) -> List[Dict]:
    """
    Parse LevelDB storage directory.

    Args:
        path: Path to extracted LevelDB directory
        loc: Location dict with browser, profile, partition_index etc.
        run_id: Extraction run ID
        evidence_id: Evidence ID
        storage_type: "local_storage" or "session_storage"
        excerpt_size: Max size for value excerpt
        include_deleted: Include deleted/historical records
        warning_collector: Optional collector for extraction warnings

    Returns:
        List of record dicts for database insertion
    """
    from extractors._shared.leveldb_wrapper import LevelDBWrapper, is_leveldb_available

    records = []
    browser = loc.get("browser", "unknown")
    profile = loc.get("profile")
    source_file = loc.get("logical_path", str(path))
    unknown_prefixes_seen: set = set()

    # Detect old-format .localstorage SQLite files (pre-LevelDB CefSharp/CEF).
    # These are SQLite databases with ItemTable, not LevelDB — parse directly.
    if path.is_dir():
        localstorage_files = list(path.glob("*.localstorage"))
        if localstorage_files:
            LOGGER.info(
                "Found old-format .localstorage directory (pre-LevelDB): %s "
                "(%d SQLite files)",
                source_file, len(localstorage_files),
            )
            if warning_collector:
                from extractors._shared.extraction_warnings import (
                    CATEGORY_LEVELDB,
                    SEVERITY_INFO,
                )
                warning_collector.add_warning(
                    warning_type="old_localstorage_format",
                    item_name=str(path.name),
                    severity=SEVERITY_INFO,
                    category=CATEGORY_LEVELDB,
                    artifact_type=ARTIFACT_TYPE_LOCAL_STORAGE,
                    source_file=source_file,
                    item_value=(
                        f"Pre-LevelDB .localstorage format ({len(localstorage_files)} SQLite files). "
                        "Parsing via old-format Local Storage handler."
                    ),
                )
            return _parse_old_localstorage_files(
                localstorage_files, loc, run_id, excerpt_size, source_file,
                warning_collector=warning_collector,
            )

    if not is_leveldb_available():
        LOGGER.warning("ccl_chromium_reader not available for LevelDB parsing")
        if warning_collector:
            from extractors._shared.extraction_warnings import (
                WARNING_TYPE_LEVELDB_PARSE_ERROR,
                CATEGORY_LEVELDB,
                SEVERITY_ERROR,
            )
            warning_collector.add_warning(
                warning_type=WARNING_TYPE_LEVELDB_PARSE_ERROR,
                item_name="ccl_chromium_reader",
                severity=SEVERITY_ERROR,
                category=CATEGORY_LEVELDB,
                artifact_type=ARTIFACT_TYPE_LOCAL_STORAGE if storage_type == "local_storage" else ARTIFACT_TYPE_SESSION_STORAGE,
                source_file=source_file,
                item_value="Library not installed - LevelDB parsing unavailable",
            )
        return records

    try:
        wrapper = LevelDBWrapper(path, include_deleted=include_deleted)
        try:
            if storage_type == "local_storage":
                for rec in wrapper.iter_local_storage():
                    records.append(format_kv_record(
                        browser, profile, rec.origin, rec.key, rec.value,
                        storage_type, loc, run_id, excerpt_size
                    ))
            else:
                for rec in wrapper.iter_session_storage():
                    records.append(format_kv_record(
                        browser, profile, rec.origin, rec.key, rec.value,
                        storage_type, loc, run_id, excerpt_size
                    ))

            # Check for unknown prefixes in raw records if warning collector provided
            if warning_collector:
                _check_unknown_prefixes(
                    wrapper, storage_type, source_file,
                    unknown_prefixes_seen, warning_collector
                )

        finally:
            wrapper.close()
    except Exception as e:
        LOGGER.warning("LevelDB parsing failed for %s: %s", path, e)
        if warning_collector:
            from extractors._shared.extraction_warnings import (
                WARNING_TYPE_LEVELDB_PARSE_ERROR,
                CATEGORY_LEVELDB,
                SEVERITY_ERROR,
            )
            warning_collector.add_warning(
                warning_type=WARNING_TYPE_LEVELDB_PARSE_ERROR,
                item_name=str(path.name),
                severity=SEVERITY_ERROR,
                category=CATEGORY_LEVELDB,
                artifact_type=ARTIFACT_TYPE_LOCAL_STORAGE if storage_type == "local_storage" else ARTIFACT_TYPE_SESSION_STORAGE,
                source_file=source_file,
                item_value=str(e),
            )

    return records


def _check_unknown_prefixes(
    wrapper,
    storage_type: str,
    source_file: str,
    seen_prefixes: set,
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """Check for unknown LevelDB key prefixes and report them."""
    from extractors._shared.extraction_warnings import (
        WARNING_TYPE_LEVELDB_UNKNOWN_PREFIX,
        CATEGORY_LEVELDB,
        SEVERITY_INFO,
    )

    known_prefixes = (
        KNOWN_LOCAL_STORAGE_PREFIXES
        if storage_type == "local_storage"
        else KNOWN_SESSION_STORAGE_PREFIXES
    )
    artifact_type = (
        ARTIFACT_TYPE_LOCAL_STORAGE
        if storage_type == "local_storage"
        else ARTIFACT_TYPE_SESSION_STORAGE
    )

    try:
        # Sample first 100 raw records to check for unknown prefixes
        count = 0
        for record in wrapper.iterate_records_raw():
            if count >= 100:
                break
            count += 1

            unknown_prefix = extract_unknown_prefix(record.key, known_prefixes)
            if unknown_prefix and unknown_prefix not in seen_prefixes:
                seen_prefixes.add(unknown_prefix)
                warning_collector.add_warning(
                    warning_type=WARNING_TYPE_LEVELDB_UNKNOWN_PREFIX,
                    item_name=unknown_prefix,
                    severity=SEVERITY_INFO,
                    category=CATEGORY_LEVELDB,
                    artifact_type=artifact_type,
                    source_file=source_file,
                    item_value=f"Unknown key prefix in {storage_type}",
                )
    except Exception as e:
        LOGGER.debug("Error checking unknown prefixes: %s", e)


def parse_indexeddb_storage(
    path: Path,
    loc: Dict,
    run_id: str,
    evidence_id: int,
    excerpt_size: int,
    include_deleted: bool,
    extract_images: bool,
    images_dir: Path,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
) -> List[tuple]:
    """
    Parse IndexedDB storage directory.

    Args:
        path: Path to extracted IndexedDB directory
        loc: Location dict with browser, profile, partition_index etc.
        run_id: Extraction run ID
        evidence_id: Evidence ID
        excerpt_size: Max size for value excerpt
        include_deleted: Include deleted/historical records
        extract_images: Extract images from blob values
        images_dir: Directory to save extracted images
        warning_collector: Optional collector for extraction warnings

    Returns:
        List of tuples: (db_record, entries, extracted_images). The keys of
        db_record and of the entries are columns of indexeddb_databases and
        indexeddb_entries, plus ``origin_identifier`` in db_record (the
        origin as stored; ``origin`` holds its URL form when it can be
        converted). extracted_images holds (image_data, discovery_data) for
        insert_image_with_discovery().
    """
    from extractors._shared.leveldb_wrapper import LevelDBWrapper, is_leveldb_available

    results = []
    browser = loc.get("browser", "unknown")
    profile = loc.get("profile")
    source_file = loc.get("logical_path", str(path))

    if not is_leveldb_available():
        LOGGER.warning("ccl_chromium_reader not available for IndexedDB parsing")
        if warning_collector:
            from extractors._shared.extraction_warnings import (
                WARNING_TYPE_LEVELDB_PARSE_ERROR,
                CATEGORY_LEVELDB,
                SEVERITY_ERROR,
            )
            warning_collector.add_warning(
                warning_type=WARNING_TYPE_LEVELDB_PARSE_ERROR,
                item_name="ccl_chromium_reader",
                severity=SEVERITY_ERROR,
                category=CATEGORY_LEVELDB,
                artifact_type=ARTIFACT_TYPE_INDEXEDDB,
                source_file=source_file,
                item_value="Library not installed - IndexedDB parsing unavailable",
            )
        return results

    try:
        wrapper = LevelDBWrapper(path, include_deleted=include_deleted)
        try:
            for db_info in wrapper.iter_indexeddb_databases():
                origin_identifier = db_info.get("origin") or ""
                db_name = db_info.get("name") or ""
                # The URL form, as Local Storage and Session Storage write
                # it; the identifier as stored is kept in the notes (#139)
                origin_url = indexeddb_origin_to_url(origin_identifier)
                origin = origin_url or origin_identifier
                store_names = [name for name in db_info.get("object_stores") or [] if name]
                raw_entries = db_info.get("entries") or []

                db_record = bindable_record({
                    "run_id": run_id,
                    "browser": browser,
                    "profile": profile,
                    "origin": origin,
                    "origin_identifier": origin_identifier,
                    "database_name": db_name,
                    "database_version": db_info.get("version"),
                    "object_stores": json.dumps(store_names, ensure_ascii=False) if store_names else None,
                    "total_entries": len(raw_entries),
                    "source_path": loc.get("logical_path"),
                    "partition_index": loc.get("partition_index"),
                    "fs_type": loc.get("fs_type"),
                    "logical_path": loc.get("logical_path"),
                    "forensic_path": loc.get("forensic_path"),
                    "notes": f"origin identifier: {origin_identifier}" if origin_url else None,
                })

                entries = []
                extracted_images = []

                # Log interesting origins
                if warning_collector and is_interesting_indexeddb_origin(origin_identifier):
                    from extractors._shared.extraction_warnings import (
                        SEVERITY_INFO,
                        CATEGORY_LEVELDB,
                    )
                    warning_collector.add_warning(
                        warning_type="interesting_origin",
                        item_name=origin_identifier,
                        severity=SEVERITY_INFO,
                        category=CATEGORY_LEVELDB,
                        artifact_type=ARTIFACT_TYPE_INDEXEDDB,
                        source_file=source_file,
                        item_value=f"Database: {db_name}",
                        context_json={"database_name": db_name, "object_store_count": db_info.get("object_store_count", 0)},
                    )

                for entry in raw_entries:
                    value = entry.get("value")
                    # A stored 0 or false is a value, not an empty one
                    value_str = "" if value is None else str(value)
                    object_store = entry.get("object_store") or ""
                    key = str(entry.get("key", ""))
                    key_type = entry.get("key_type") or "string"

                    entry_record = bindable_record({
                        "run_id": run_id,
                        "object_store": object_store,
                        "key": key,
                        "value": value_str[:excerpt_size] if len(value_str) > excerpt_size else value_str,
                        "value_type": classify_value_type(value_str),
                        "value_size": len(value_str.encode('utf-8', errors='replace')),
                        # The text of a number key and of a string key can
                        # be the same
                        "notes": None if key_type == "string" else f"key_type={key_type}",
                    })
                    entries.append(entry_record)

                    # Check for image blobs
                    if extract_images and isinstance(value, bytes):
                        img_result = extract_image_from_blob(
                            value, origin, key,
                            run_id, evidence_id, images_dir,
                            warning_collector=warning_collector,
                            source_file=source_file,
                            record_context={
                                "browser": browser,
                                "profile": profile,
                                "origin_identifier": origin_identifier,
                                "database_name": db_name,
                                "object_store": object_store,
                                "key_type": key_type,
                                "source_path": loc.get("logical_path"),
                                "partition_index": loc.get("partition_index"),
                            },
                        )
                        if img_result:
                            extracted_images.append(img_result)

                results.append((db_record, entries, extracted_images))
        finally:
            wrapper.close()
    except Exception as e:
        LOGGER.warning("IndexedDB parsing failed for %s: %s", path, e)
        if warning_collector:
            from extractors._shared.extraction_warnings import (
                WARNING_TYPE_LEVELDB_PARSE_ERROR,
                CATEGORY_LEVELDB,
                SEVERITY_ERROR,
            )
            warning_collector.add_warning(
                warning_type=WARNING_TYPE_LEVELDB_PARSE_ERROR,
                item_name=str(path.name),
                severity=SEVERITY_ERROR,
                category=CATEGORY_LEVELDB,
                artifact_type=ARTIFACT_TYPE_INDEXEDDB,
                source_file=source_file,
                item_value=str(e),
            )

    return results


def extract_image_from_blob(
    blob_data: bytes,
    origin: str,
    key: str,
    run_id: str,
    evidence_id: int,
    images_dir: Path,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    source_file: Optional[str] = None,
    record_context: Optional[Dict[str, Any]] = None,
) -> Optional[tuple]:
    """
    Extract image from IndexedDB blob data.

    Args:
        blob_data: Raw blob bytes
        origin: IndexedDB origin (the URL form when it could be converted)
        key: Record key as text
        run_id: Extraction run ID
        evidence_id: Evidence ID
        images_dir: Directory to save extracted images
            (``<output folder>/<run id>/indexeddb_images``)
        warning_collector: Optional collector for extraction warnings
        source_file: Source file for warning context
        record_context: Where the value was stored: browser, profile,
            origin_identifier, database_name, object_store, key_type,
            source_path (the IndexedDB folder on the evidence) and
            partition_index

    Returns:
        Tuple of (image_data, discovery_data) for
        insert_image_with_discovery(), or None
    """
    if len(blob_data) < 8:
        return None

    detected = detect_image_type(blob_data)
    if not detected:
        return None
    image_format, ext = detected

    # Calculate hashes
    md5 = hashlib.md5(blob_data).hexdigest()
    sha256 = hashlib.sha256(blob_data).hexdigest()

    # Save image
    filename = f"{sha256[:16]}{ext or '.bin'}"
    dest_path = images_dir / filename

    try:
        dest_path.write_bytes(blob_data)
    except Exception as e:
        LOGGER.warning("Failed to save image blob: %s", e)
        if warning_collector:
            from extractors._shared.extraction_warnings import (
                WARNING_TYPE_BINARY_FORMAT_ERROR,
                CATEGORY_BINARY,
                SEVERITY_WARNING,
            )
            warning_collector.add_warning(
                warning_type=WARNING_TYPE_BINARY_FORMAT_ERROR,
                item_name=filename,
                severity=SEVERITY_WARNING,
                category=CATEGORY_BINARY,
                artifact_type=ARTIFACT_TYPE_INDEXEDDB_BLOB,
                source_file=source_file,
                item_value=f"Failed to save: {e}",
            )
        return None

    context = record_context or {}
    origin_identifier = context.get("origin_identifier") or origin
    database_name = context.get("database_name") or ""
    object_store = context.get("object_store") or ""
    key_type = context.get("key_type") or "string"

    # Build image record. rel_path is relative to the extractor's output
    # folder, where core.image_paths looks for images of this source.
    image_data = {
        "rel_path": f"{images_dir.parent.name}/{images_dir.name}/{filename}",
        "filename": filename,
        "md5": md5,
        "sha256": sha256,
        "size_bytes": len(blob_data),
    }

    # The record the value was stored in. It is part of the unique key of
    # image_discoveries, so the same image in two records gives two rows.
    record_address = f"{origin_identifier}/{database_name}/{object_store}/{key}"
    if key_type != "string":
        record_address += f" ({key_type})"

    discovery_data = {
        "discovered_by": INDEXEDDB_IMAGE_SOURCE,
        "run_id": run_id,
        "fs_path": context.get("source_path"),
        "partition_index": context.get("partition_index"),
        "cache_url": origin,
        "cache_key": record_address,
        "source_metadata_json": {
            "browser": context.get("browser"),
            "profile": context.get("profile"),
            "origin": origin,
            "origin_identifier": origin_identifier,
            "database_name": database_name,
            "object_store": object_store,
            "key": key,
            "key_type": key_type,
            "image_format": image_format,
        },
    }

    return (bindable_record(image_data), discovery_data)
