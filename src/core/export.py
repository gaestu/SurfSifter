"""
Case export system for packaging cases into ZIP archives.

Enables investigators to create portable case packages for archival, sharing,
or migration. Supports selective inclusion of large artifacts with SHA256
checksums for integrity verification.

Module design per  requirements Q2 (selective export), Q3 (no encryption).
"""
from __future__ import annotations

import getpass
import hashlib
import json
import os
import re
import sqlite3
import stat
import time
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, List, Optional

from .database import DatabaseManager
from .logging import get_logger
from .output_paths import safe_name

LOGGER = get_logger("core.export")

# Export format version (for future compatibility tracking)
EXPORT_FORMAT_VERSION = "1.0"

# Chunk size for streaming large files (100 MB)
CHUNK_SIZE = 100 * 1024 * 1024


def _find_case_database(case_folder: Path) -> Optional[Path]:
    """
    Find the case database file in the case folder.

    Delegates to the shared find_case_database() for primary + legacy pattern lookup.

    Args:
        case_folder: Path to case workspace

    Returns:
        Path to case database file, or None if not found
    """
    from core.database import find_case_database
    result = find_case_database(case_folder)
    if result is None:
        LOGGER.warning("No case database found in %s", case_folder)
    return result


@dataclass
class ExportOptions:
    """
    User-configurable export options.

    Attributes:
        include_source_evidence: Include E01/raw evidence files (can be 100+ GB)
        include_cached_artifacts: Include carved/, cache/, thumbnails/ directories
        include_logs: Include case audit and evidence log files
        include_reports: Include reports/ directory

    Note:
        The following are ALWAYS included (not configurable):
        - Case database and companion -wal/-shm/-journal files
        - Evidence databases (and companion files)
        - Multi-segment E01 files (all segments)
        - Process logs (embedded in evidence databases)
        - Manifests (embedded in evidence databases)
    """
    include_source_evidence: bool = False
    include_cached_artifacts: bool = False
    include_logs: bool = False
    include_reports: bool = True  # Default to True


@dataclass
class FileEntry:
    """
    Single file entry in export manifest.

    Attributes:
        Rel paths are relative to case root (e.g., "CASE-001_surfsifter.sqlite", "evidences/evidence_1.sqlite")
        size_bytes: File size in bytes
        sha256: SHA256 checksum (hex string)
        category: File category ("database", "evidence", "artifact", "log")
    """
    rel_path: str
    size_bytes: int
    sha256: str
    category: str


# Why the source of an evidence is not in the package: the ``reason`` of an
# entry of ``evidence_sources`` in export_manifest.json (None: included).
# SOURCE_INCOMPLETE: a numbered segment of an E01, Ex01 or S01 image is
# missing between the first one and the highest one found.
SOURCE_NOT_SELECTED = "not_selected"
SOURCE_FOLDER = "folder"
SOURCE_NOT_FOUND = "not_found"
SOURCE_NOT_READABLE = "not_readable"
SOURCE_NOT_A_FILE = "not_a_file"
SOURCE_INCOMPLETE = "incomplete"

SOURCE_REASON_TEXTS = {
    SOURCE_NOT_SELECTED: "the option Source evidence files was not chosen",
    SOURCE_FOLDER: "a folder (folders are not exported)",
    SOURCE_NOT_FOUND: "not found at this path",
    SOURCE_NOT_READABLE: "not readable",
    SOURCE_NOT_A_FILE: "not a regular file",
    SOURCE_INCOMPLETE: "incomplete (a segment of the image is missing)",
}

# Images whose segments are collected from their folder
_MULTI_SEGMENT_SUFFIXES = ('.e01', '.ex01', '.s01')
# A segment extension that ends in two digits: .E01-.E99, .Ex01-.Ex99, .S01-.S99
_NUMBERED_SEGMENT = re.compile(r"^(\.(?:e|ex|s))(\d\d)$", re.IGNORECASE)


# The entry the export writes itself; no file of the case gets this name
MANIFEST_NAME = "export_manifest.json"


class SourceEvidenceError(Exception):
    """A file of a source evidence could not be copied into the package."""


class DuplicateEntryNameError(Exception):
    """Two files of the export would get the same entry name in the package."""


def source_entry_folder(evidence_id: int, label: str) -> str:
    """The folder of the source files of one evidence in the package.

    ``evidence_sources/<evidence id>_<label>``. The id makes the folder of
    each evidence a folder of its own. The label is made one usable folder
    name (``core.output_paths.safe_name``): it has no path separator and
    cannot be ``.`` or ``..``, so it adds no folder level. A label that
    ``safe_name`` leaves unchanged (an ordinary label) stays as it is; a
    changed one gets ``~`` and eight hex characters at its end.
    """
    return f"evidence_sources/{evidence_id}_{safe_name(label)}"


def _check_entry_names_unique(files_to_export: List[tuple]) -> None:
    """Raise DuplicateEntryNameError if two files would get one entry name.

    Compares the entry names of all files of the export with each other and
    with the name of the manifest; the writers call it before the ZIP file
    is opened.
    """
    seen = {MANIFEST_NAME: "the manifest of the package"}
    for path, arcname, _category in files_to_export:
        first = seen.get(arcname)
        if first is not None:
            raise DuplicateEntryNameError(
                f"two files would get the name {arcname} in the package ({first} and {path}). "
                "No package was written."
            )
        seen[arcname] = str(path)


@dataclass
class SourceEvidence:
    """
    Whether the source of one evidence goes into the package.

    Made by plan_source_evidence(); the dialog, both writers and the manifest
    use the same list.

    Attributes:
        evidence_id: Id of the evidence in the case database
        label: Evidence label (``evidence_<id>`` if the label is empty)
        source_path: Source path as stored in the case database
        reason: None if the source is included, else one of the SOURCE_* codes
        files: (path, arcname, "evidence") tuples of the files to copy; the
            arcname is ``<source_entry_folder()>/<file name>``
    """
    evidence_id: int
    label: str
    source_path: str
    reason: Optional[str] = None
    files: List[tuple] = field(default_factory=list)

    @property
    def included(self) -> bool:
        return self.reason is None

    @property
    def reason_text(self) -> str:
        return SOURCE_REASON_TEXTS.get(self.reason, self.reason or "")

    def to_manifest_dict(self) -> dict:
        return {
            "evidence_id": self.evidence_id,
            "label": self.label,
            "source_path": self.source_path,
            "included": self.included,
            "reason": self.reason,
            "files": [arcname for _path, arcname, _category in self.files],
        }


@dataclass
class ExportManifest:
    """
    Manifest embedded in export package.

    Contains metadata and file checksums for integrity verification.
    Serialized as JSON and included in ZIP root as "export_manifest.json".

    Attributes:
        export_version: Export format version (e.g., "1.0")
        case_id: Case identifier
        case_title: Case title
        investigator: Investigator name (may be None)
        exported_at_utc: ISO 8601 timestamp of export
        exported_by: System username or "unknown"
        schema_version: Database schema version (from migrations)
        evidence_count: Number of evidences in case
        file_list: List of all files with checksums
        total_size_bytes: Total size of all files
        evidence_sources: One entry per evidence: whether its source is
            included, and if not, why
    """
    export_version: str
    case_id: str
    case_title: str
    investigator: Optional[str]
    exported_at_utc: str
    exported_by: str
    schema_version: int
    evidence_count: int
    file_list: List[FileEntry]
    total_size_bytes: int
    evidence_sources: List[SourceEvidence] = field(default_factory=list)

    def to_dict(self) -> dict:
        """Convert manifest to dictionary for JSON serialization."""
        return {
            "export_version": self.export_version,
            "case_id": self.case_id,
            "case_title": self.case_title,
            "investigator": self.investigator,
            "exported_at_utc": self.exported_at_utc,
            "exported_by": self.exported_by,
            "schema_version": self.schema_version,
            "evidence_count": self.evidence_count,
            "file_list": [
                {
                    "rel_path": entry.rel_path,
                    "size_bytes": entry.size_bytes,
                    "sha256": entry.sha256,
                    "category": entry.category,
                }
                for entry in self.file_list
            ],
            "total_size_bytes": self.total_size_bytes,
            "evidence_sources": [source.to_manifest_dict() for source in self.evidence_sources],
        }


@dataclass
class ExportResult:
    """
    Result of export operation.

    Attributes:
        success: True if export completed successfully
        export_path: Path to created ZIP file (None if failed)
        exported_files: Number of files exported
        total_size_bytes: Total size of exported data
        duration_seconds: Time taken to complete export
        error_message: Error message if failed (None if succeeded)
        source_evidence: The source plan the export used (set on success)
    """
    success: bool
    export_path: Optional[Path] = None
    exported_files: int = 0
    total_size_bytes: int = 0
    duration_seconds: float = 0.0
    error_message: Optional[str] = None
    source_evidence: List[SourceEvidence] = field(default_factory=list)


def estimate_export_size(
    case_folder: Path,
    options: ExportOptions,
    *,
    progress_callback: Optional[Callable[[int, int], None]] = None,
) -> int:
    """
    Calculate total size of files to be exported.

    Walks file tree and sums sizes for selected categories. Used to show
    size estimate in ExportDialog before creating package.

    Args:
        case_folder: Path to case workspace
        options: Export options (which categories to include)
        progress_callback: Optional callback(current_file_index, total_files)

    Returns:
        Total size in bytes

    Raises:
        FileNotFoundError: If case_folder doesn't exist
        PermissionError: If files not readable

    Example:
        >>> options = ExportOptions(include_source_evidence=True)
        >>> size = estimate_export_size(Path("/cases/CASE-001"), options)
        >>> print(f"Export size: {size / (1024**3):.2f} GB")
        Export size: 2.45 GB
    """
    if not case_folder.exists():
        LOGGER.error("Case folder not found: %s", case_folder)
        raise FileNotFoundError(f"Case folder not found: {case_folder}")

    LOGGER.info("Estimating export size for %s", case_folder)

    total_size = 0
    files_to_scan: List[Path] = []

    # Always include: case database (any name) and evidences/**/*.sqlite
    case_db = _find_case_database(case_folder)
    if case_db:
        files_to_scan.append(case_db)
    else:
        LOGGER.warning("No case database found in %s", case_folder)

    evidences_dir = case_folder / "evidences"
    if evidences_dir.exists():
        # Evidence DBs are in subdirectories: evidences/<slug>/evidence_<slug>.sqlite
        files_to_scan.extend(evidences_dir.rglob("*.sqlite"))

    # Optional: Source evidence files
    if options.include_source_evidence:
        # The files the export will copy (an image with its segments)
        try:
            for source in plan_source_evidence(case_folder, options):
                files_to_scan.extend(path for path, _arcname, _category in source.files)
        except Exception as exc:
            LOGGER.warning("Failed to query evidence source paths: %s", exc)

    # Optional: Cached artifacts (all extractor outputs and thumbnails)
    if options.include_cached_artifacts:
        # Case-level artifact directories
        for artifact_dir in ["carved", "cache", "thumbnails", ".thumbs"]:
            artifact_path = case_folder / artifact_dir
            if artifact_path.exists():
                files_to_scan.extend(artifact_path.rglob("*"))

        # Evidence-level: Include ALL files in evidence subdirectories
        # (except .sqlite and companion files which are already handled)
        evidences_dir = case_folder / "evidences"
        if evidences_dir.exists():
            for evidence_subdir in evidences_dir.iterdir():
                if evidence_subdir.is_dir():
                    for f in evidence_subdir.rglob("*"):
                        if f.is_file() and f.suffix != ".sqlite" and not _is_sqlite_companion_file(f):
                            files_to_scan.append(f)

    # Optional: Reports
    if options.include_reports:
        reports_dir = case_folder / "reports"
        if reports_dir.exists():
            files_to_scan.extend(reports_dir.rglob("*"))

    # Optional: Log files
    if options.include_logs:
        # Case audit log
        case_audit_log = case_folder / "case_audit.log"
        if case_audit_log.exists():
            files_to_scan.append(case_audit_log)
        # Rotated case logs
        for backup in case_folder.glob("case_audit.log.*"):
            files_to_scan.append(backup)

        # Evidence logs
        logs_dir = case_folder / "logs"
        if logs_dir.exists():
            files_to_scan.extend(logs_dir.glob("evidence_*.log*"))

    # Calculate total size
    total_files = len(files_to_scan)
    for idx, file_path in enumerate(files_to_scan):
        if file_path.is_file():
            try:
                total_size += file_path.stat().st_size
            except OSError as exc:
                LOGGER.warning("Failed to stat file %s: %s", file_path, exc)

        if progress_callback and idx % 10 == 0:
            progress_callback(idx, total_files)

    if progress_callback:
        progress_callback(total_files, total_files)

    LOGGER.info("Estimated export size: %d bytes (%d files)", total_size, total_files)
    return total_size


def _calculate_file_sha256(file_path: Path, chunk_size: int = CHUNK_SIZE) -> str:
    """
    Calculate SHA256 checksum of a file.

    Streams file in chunks to handle large files without memory issues.

    Args:
        file_path: Path to file
        chunk_size: Size of chunks to read (default: 100 MB)

    Returns:
        SHA256 checksum as hex string
    """
    sha256_hash = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(chunk_size):
            sha256_hash.update(chunk)
    return sha256_hash.hexdigest()


# SQLite companion file suffixes (WAL mode, journal mode)
_SQLITE_COMPANION_SUFFIXES = ("-wal", "-shm", "-journal")


def _is_sqlite_companion_file(path: Path) -> bool:
    """Check if a path is a SQLite companion file (WAL, SHM, or journal).

    These files are handled separately by _add_sqlite_with_companions and
    should not be collected again during artifact scanning.

    Args:
        path: Path to check

    Returns:
        True if this is a SQLite companion file
    """
    name = path.name
    return any(name.endswith(suffix) for suffix in _SQLITE_COMPANION_SUFFIXES)


def _add_sqlite_with_companions(
    files_to_export: List[tuple],
    db_path: Path,
    arcname: str,
    category: str
) -> None:
    """Add SQLite database and its WAL/journal companions to export list.

    Args:
        files_to_export: List to append (source_path, arcname, category) tuples
        db_path: Path to the .sqlite file
        arcname: Archive name for the main database
        category: Category string ("database", "artifact", etc.)
    """
    # Add main database
    files_to_export.append((db_path, arcname, category))

    # Add companion files with matching arcnames
    # WAL/journal files must be alongside the DB in archive for SQLite to use them
    for suffix in ["-wal", "-shm", "-journal"]:
        companion = db_path.parent / (db_path.name + suffix)
        if companion.exists():
            companion_arcname = arcname + suffix
            files_to_export.append((companion, companion_arcname, category))


def _collect_multi_segment_evidence(
    source_path: Path,
    entry_folder: str,
) -> List[tuple]:
    """Collect all segments of multi-segment evidence files (E01, etc.).

    Args:
        source_path: Path to the first segment (e.g., image.E01)
        entry_folder: Folder of the entries in the package
            (source_entry_folder()); an arcname is ``<entry_folder>/<file name>``

    Returns:
        List of (source_path, arcname, category) tuples
    """
    files_to_export = []
    source_lower = source_path.suffix.lower()

    # Check if this is a multi-segment format
    if source_lower in ('.e01', '.ex01', '.s01'):
        base_name = source_path.stem
        parent = source_path.parent

        # Find all segments with case-insensitive matching (Linux compatibility)
        all_segments = []
        for f in parent.iterdir():
            if f.is_file() and f.stem.lower() == base_name.lower():
                suffix_lower = f.suffix.lower()
                # Match .e01-.e99, .eaa-.ezz patterns (EWF segments)
                if len(suffix_lower) == 4 and suffix_lower.startswith('.e'):
                    # Check if it's a valid segment suffix (e01-e99 or eaa-ezz)
                    suffix_chars = suffix_lower[2:]
                    if suffix_chars.isdigit() or suffix_chars.isalpha():
                        all_segments.append(f)
                # Also match .s01 (split raw) and .ex01 (EnCase v7+)
                elif suffix_lower.startswith('.s') or suffix_lower.startswith('.ex'):
                    all_segments.append(f)

        # Sort segments for deterministic ordering
        all_segments.sort(key=lambda p: p.suffix.lower())

        for segment in all_segments:
            arcname = f"{entry_folder}/{segment.name}"
            files_to_export.append((segment, arcname, "evidence"))
    else:
        # Single file evidence (DD, raw, etc.)
        arcname = f"{entry_folder}/{source_path.name}"
        files_to_export.append((source_path, arcname, "evidence"))

    return files_to_export


def _has_segment_gap(source_path: Path, files: List[tuple]) -> bool:
    """True if a numbered segment of an E01, Ex01 or S01 image is missing.

    Looks at the collected files whose extension is that of the source path
    with other two digits (``.E02`` for ``.E01``, case ignored): a number
    missing between 01 and the highest one found is a gap. Extensions with
    letters (``.EAA``) are not looked at, and a missing last segment cannot
    be seen.
    """
    source = _NUMBERED_SEGMENT.match(source_path.suffix)
    if source is None or source_path.suffix.lower() not in _MULTI_SEGMENT_SUFFIXES:
        return False
    prefix = source.group(1).lower()
    numbers = set()
    for path, _arcname, _category in files:
        match = _NUMBERED_SEGMENT.match(path.suffix)
        if match and match.group(1).lower() == prefix:
            numbers.add(int(match.group(2)))
    first = int(source.group(2))
    return any(number not in numbers for number in range(first, max(numbers, default=first) + 1))


def _check_source(source_path: Path, entry_folder: str) -> tuple[Optional[str], List[tuple]]:
    """Return (reason, files) for one source path; reason None means included.

    The path is looked at with stat. For an E01, Ex01 or S01 image its folder
    is listed (_collect_multi_segment_evidence()) and a gap in the numbered
    segments gives SOURCE_INCOMPLETE. Each collected file is opened for
    reading and closed again.
    """
    try:
        mode = source_path.stat().st_mode
    except (FileNotFoundError, NotADirectoryError):
        return SOURCE_NOT_FOUND, []
    except OSError as exc:
        LOGGER.warning("Source evidence %s is not readable: %s", source_path, exc)
        return SOURCE_NOT_READABLE, []

    if stat.S_ISDIR(mode):
        return SOURCE_FOLDER, []
    if not stat.S_ISREG(mode):
        return SOURCE_NOT_A_FILE, []

    try:
        files = _collect_multi_segment_evidence(source_path, entry_folder)
        if _has_segment_gap(source_path, files):
            return SOURCE_INCOMPLETE, []
        for path, _arcname, _category in files:
            with open(path, "rb"):
                pass
    except OSError as exc:
        LOGGER.warning("Source evidence %s is not readable: %s", source_path, exc)
        return SOURCE_NOT_READABLE, []
    return None, files


def plan_source_evidence(case_folder: Path, options: ExportOptions) -> List[SourceEvidence]:
    """
    Work out for each evidence of the case whether its source goes into the package.

    Without the option include_source_evidence each evidence gets the reason
    SOURCE_NOT_SELECTED and no source path is looked at. With it, a source
    is included when its path is a regular file whose files can be opened
    for reading and, for an E01/Ex01/S01 image, whose folder can be listed
    and whose numbered segments have no gap; otherwise the reason is
    SOURCE_FOLDER, SOURCE_NOT_FOUND (also for an empty path),
    SOURCE_NOT_A_FILE, SOURCE_NOT_READABLE or SOURCE_INCOMPLETE.

    Args:
        case_folder: Path to case workspace
        options: Export options

    Returns:
        One SourceEvidence per evidence, ordered by evidence id

    Raises:
        FileNotFoundError: If the case database doesn't exist
        sqlite3.DatabaseError: If the query of the evidences fails
    """
    case_db = _find_case_database(case_folder)
    if not case_db:
        raise FileNotFoundError(f"No case database found in {case_folder}")

    db_mgr = DatabaseManager(case_folder, case_db_path=case_db)
    conn = db_mgr.get_case_conn()
    try:
        rows = conn.execute("SELECT id, label, source_path FROM evidences ORDER BY id").fetchall()
    finally:
        conn.close()

    plan: List[SourceEvidence] = []
    for evidence_id, label, source_path in rows:
        label = label or f"evidence_{evidence_id}"
        if not options.include_source_evidence:
            reason, files = SOURCE_NOT_SELECTED, []
        elif not (source_path or "").strip():
            # Path("") is ".", the working directory of the process
            reason, files = SOURCE_NOT_FOUND, []
        else:
            reason, files = _check_source(Path(source_path), source_entry_folder(evidence_id, label))
        plan.append(SourceEvidence(
            evidence_id=evidence_id,
            label=label,
            source_path=source_path,
            reason=reason,
            files=files,
        ))
    return plan


def _get_schema_version(case_folder: Path) -> int:
    """
    Get current schema version from case database.

    Args:
        case_folder: Path to case workspace

    Returns:
        Schema version (e.g., 9 for migration 0009)
    """
    try:
        db_path = _find_case_database(case_folder)
        if not db_path:
            LOGGER.warning("No case database found for schema version check")
            return 0

        conn = sqlite3.connect(db_path)
        cursor = conn.execute("SELECT MAX(version) FROM schema_version")
        row = cursor.fetchone()
        conn.close()
        return row[0] if row and row[0] else 0
    except Exception as exc:
        LOGGER.warning("Failed to get schema version: %s", exc)
        return 0


def generate_export_manifest(
    case_folder: Path,
    file_list: List[FileEntry],
    options: ExportOptions,
    source_evidence: Optional[List[SourceEvidence]] = None,
) -> ExportManifest:
    """
    Generate export manifest with metadata and file checksums.

    Queries case database for case metadata and constructs manifest.

    Args:
        case_folder: Path to case workspace
        file_list: List of files included in export (with checksums)
        options: Export options used
        source_evidence: The source plan of the export; made with
            plan_source_evidence() if None

    Returns:
        ExportManifest ready for JSON serialization

    Raises:
        FileNotFoundError: If case database doesn't exist
        sqlite3.DatabaseError: If database query fails
    """
    db_path = _find_case_database(case_folder)
    if not db_path:
        raise FileNotFoundError(f"No case database found in {case_folder}")

    if source_evidence is None:
        source_evidence = plan_source_evidence(case_folder, options)

    try:
        # Pass the detected database path to DatabaseManager
        db_mgr = DatabaseManager(case_folder, case_db_path=db_path)
        conn = db_mgr.get_case_conn()
        conn.row_factory = sqlite3.Row

        # Query case metadata - with fallback to folder name if no record exists
        cursor = conn.execute("SELECT case_id, title, investigator FROM cases LIMIT 1")
        row = cursor.fetchone()

        if row:
            case_id = row["case_id"]
            case_title = row["title"] or "Untitled Case"
            investigator = row["investigator"] or "Unknown"
        else:
            # Fallback: use folder name if no case record exists
            LOGGER.warning("No case record found, using folder name as case_id")
            case_id = case_folder.name
            case_title = case_folder.name
            investigator = "Unknown"

        # Count evidences
        cursor = conn.execute("SELECT COUNT(*) as count FROM evidences")
        evidence_count = cursor.fetchone()["count"]

        conn.close()

        # Get schema version
        schema_version = _get_schema_version(case_folder)

        # Calculate total size
        total_size = sum(entry.size_bytes for entry in file_list)

        # Get system username
        try:
            exported_by = getpass.getuser()
        except Exception:
            exported_by = "unknown"

        manifest = ExportManifest(
            export_version=EXPORT_FORMAT_VERSION,
            case_id=case_id,
            case_title=case_title,
            investigator=investigator,
            exported_at_utc=datetime.now(tz=timezone.utc).isoformat(),
            exported_by=exported_by,
            schema_version=schema_version,
            evidence_count=evidence_count,
            file_list=file_list,
            total_size_bytes=total_size,
            evidence_sources=source_evidence,
        )

        LOGGER.info(
            "Generated manifest: case_id=%s, %d files, %d bytes",
            case_id, len(file_list), total_size
        )

        return manifest

    except sqlite3.DatabaseError as exc:
        LOGGER.exception("Database error generating manifest")
        raise


def create_export_package(
    case_folder: Path,
    dest_path: Path,
    options: ExportOptions,
    *,
    progress_callback: Optional[Callable[[int, int, str], None]] = None,
    source_plan: Optional[List[SourceEvidence]] = None,
) -> ExportResult:
    """
    Create ZIP export package with manifest and checksums.

    Creates a ZIP file containing selected case artifacts with SHA256
    checksums for integrity verification. Generates export_manifest.json
    and includes it in the package root.

    A file of a source evidence that cannot be copied ends the export with
    an error, and the partial ZIP file is removed. Two files that would get
    the same entry name end the export with an error before the ZIP file is
    opened, so nothing is written to dest_path.

    Args:
        case_folder: Path to case workspace
        dest_path: Destination path for ZIP file (e.g., /exports/CASE-001.zip)
        options: Export options controlling what to include
        progress_callback: Optional callback(current_bytes, total_bytes, current_file)
        source_plan: The sources to take, from plan_source_evidence() with the
            same options; made here if None

    Returns:
        ExportResult with success status and metadata

    Raises:
        FileNotFoundError: If case_folder doesn't exist
        PermissionError: If destination not writable
        OSError: If ZIP creation fails

    Example:
        >>> result = create_export_package(
        ...     Path("/cases/CASE-001"),
        ...     Path("/exports/CASE-001.zip"),
        ...     options
        ... )
        >>> if result.success:
        ...     print(f"Exported {result.exported_files} files to {result.export_path}")

    ZIP Structure:
        CASE-2025-001.zip/
        ├── export_manifest.json         # Manifest with checksums
        ├── CASE-2025-001_surfsifter.sqlite # Case database
        ├── CASE-2025-001_surfsifter.sqlite-wal  # SQLite WAL (if exists)
        ├── evidences/
        │   ├── evidence_1_evid-e01.sqlite
        │   ├── evidence_2_test-img.sqlite
        │   └── ...
        ├── evidence_sources/            # If include_source_evidence
        │   ├── 1_EVID-E01/              # <evidence id>_<label>
        │   │   ├── EVID-E01.E01
        │   │   ├── EVID-E01.E02         # All segments included
        │   │   └── ...
        │   └── ...
        ├── reports/                     # If include_reports (default)
        │   └── *.pdf
        ├── carved/                      # If include_cached_artifacts
        ├── cache/
        └── thumbnails/
    """
    start_time = time.time()

    if not case_folder.exists():
        error_msg = f"Case folder not found: {case_folder}"
        LOGGER.error(error_msg)
        return ExportResult(success=False, error_message=error_msg)

    # Ensure destination directory exists
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    LOGGER.info("Starting export: %s -> %s", case_folder, dest_path)

    try:
        # Collect files to export
        files_to_export: List[tuple[Path, str, str]] = []  # (source_path, arcname, category)

        # Always include: case database with companion files
        case_db = _find_case_database(case_folder)
        if case_db:
            arcname = case_db.name
            _add_sqlite_with_companions(files_to_export, case_db, arcname, "database")

        # Always include: evidences/**/*.sqlite with companions
        evidences_dir = case_folder / "evidences"
        if evidences_dir.exists():
            for evidence_db in evidences_dir.rglob("*.sqlite"):
                # Skip companion files (handled by _add_sqlite_with_companions)
                if any(evidence_db.name.endswith(s) for s in ["-wal", "-shm", "-journal"]):
                    continue
                rel_path = evidence_db.relative_to(case_folder)
                arcname = str(rel_path)
                _add_sqlite_with_companions(files_to_export, evidence_db, arcname, "database")

        # The files of the sources the plan includes (an image with its segments)
        if source_plan is None:
            source_plan = plan_source_evidence(case_folder, options)
        for source in source_plan:
            files_to_export.extend(source.files)

        # Optional: Cached artifacts (all extractor outputs and thumbnails)
        if options.include_cached_artifacts:
            # Case-level artifact directories (carved, cache, thumbnails, .thumbs)
            for artifact_dir_name in ["carved", "cache", "thumbnails", ".thumbs"]:
                artifact_dir = case_folder / artifact_dir_name
                if artifact_dir.exists():
                    for artifact_file in artifact_dir.rglob("*"):
                        if artifact_file.is_file():
                            rel_path = artifact_file.relative_to(case_folder)
                            arcname = str(rel_path)
                            files_to_export.append((artifact_file, arcname, "artifact"))

            # Evidence-level: Include ALL files in evidence subdirectories
            # (except .sqlite and companion files which are already handled)
            # Leaves out every name the database loop above matches with
            # rglob("*.sqlite") (f.match uses the same rule, also for case):
            # also the name ".sqlite", whose suffix is empty
            if evidences_dir.exists():
                for evidence_subdir in evidences_dir.iterdir():
                    if evidence_subdir.is_dir():
                        for f in evidence_subdir.rglob("*"):
                            if f.is_file() and not f.match("*.sqlite") and not _is_sqlite_companion_file(f):
                                rel_path = f.relative_to(case_folder)
                                arcname = str(rel_path)
                                files_to_export.append((f, arcname, "artifact"))

        # Optional: Reports directory
        if options.include_reports:
            reports_dir = case_folder / "reports"
            if reports_dir.exists():
                for report_file in reports_dir.rglob("*"):
                    if report_file.is_file():
                        rel_path = report_file.relative_to(case_folder)
                        arcname = str(rel_path)
                        files_to_export.append((report_file, arcname, "report"))

        # Optional: Log files
        if options.include_logs:
            # Case audit log
            case_audit_log = case_folder / "case_audit.log"
            if case_audit_log.exists():
                files_to_export.append((case_audit_log, "case_audit.log", "log"))
            # Rotated case logs
            for backup in case_folder.glob("case_audit.log.*"):
                files_to_export.append((backup, backup.name, "log"))

            # Evidence logs directory
            logs_dir = case_folder / "logs"
            if logs_dir.exists():
                for log_file in logs_dir.glob("evidence_*.log*"):
                    arcname = f"logs/{log_file.name}"
                    files_to_export.append((log_file, arcname, "log"))

        # No entry name twice in the package; checked before the ZIP file is opened
        _check_entry_names_unique(files_to_export)

        # Calculate total size for progress tracking
        total_bytes = sum(f[0].stat().st_size for f in files_to_export if f[0].is_file())
        current_bytes = 0

        # Create ZIP file
        file_entries: List[FileEntry] = []

        with zipfile.ZipFile(dest_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            for source_path, arcname, category in files_to_export:
                try:
                    if not source_path.is_file():
                        if category == "evidence":
                            raise SourceEvidenceError(f"Source evidence file not found: {source_path}")
                        continue

                    # Calculate checksum while reading file
                    LOGGER.debug("Adding to ZIP: %s -> %s", source_path, arcname)
                    sha256 = _calculate_file_sha256(source_path)
                    size_bytes = source_path.stat().st_size

                    # Add to ZIP
                    zipf.write(source_path, arcname)
                except OSError as exc:
                    if category == "evidence":
                        raise SourceEvidenceError(
                            f"Could not copy source evidence file {source_path}: {exc}"
                        ) from exc
                    raise

                # Record in manifest
                file_entries.append(FileEntry(
                    rel_path=arcname,
                    size_bytes=size_bytes,
                    sha256=sha256,
                    category=category,
                ))

                # Update progress
                current_bytes += size_bytes
                if progress_callback:
                    progress_callback(current_bytes, total_bytes, arcname)

            # Generate and add manifest
            manifest = generate_export_manifest(case_folder, file_entries, options, source_plan)
            manifest_json = json.dumps(manifest.to_dict(), indent=2, sort_keys=True)
            zipf.writestr(MANIFEST_NAME, manifest_json)

        duration = time.time() - start_time

        LOGGER.info(
            "Export complete: %d files, %d bytes, %.2f seconds",
            len(file_entries), total_bytes, duration
        )

        return ExportResult(
            success=True,
            export_path=dest_path,
            exported_files=len(file_entries),
            total_size_bytes=total_bytes,
            duration_seconds=duration,
            source_evidence=source_plan,
        )

    except DuplicateEntryNameError as exc:
        # Raised before the ZIP file is opened: a file at dest_path is not ours
        error_msg = f"Export failed: {exc}"
        LOGGER.error(error_msg)
        return ExportResult(success=False, error_message=error_msg, duration_seconds=time.time() - start_time)

    except SourceEvidenceError as exc:
        error_msg = f"Export failed: {exc}"
        LOGGER.error(error_msg)
        # Clean up partial ZIP file
        if dest_path.exists():
            try:
                dest_path.unlink()
                LOGGER.info("Cleaned up partial export file: %s", dest_path)
            except Exception:
                pass
        return ExportResult(success=False, error_message=error_msg, duration_seconds=time.time() - start_time)

    except PermissionError as exc:
        error_msg = f"Permission denied writing to {dest_path}: {exc}"
        LOGGER.error(error_msg)
        return ExportResult(success=False, error_message=error_msg, duration_seconds=time.time() - start_time)

    except OSError as exc:
        error_msg = f"OS error during export: {exc}"
        LOGGER.exception(error_msg)
        # Clean up partial ZIP file
        if dest_path.exists():
            try:
                dest_path.unlink()
                LOGGER.info("Cleaned up partial export file: %s", dest_path)
            except Exception:
                pass
        return ExportResult(success=False, error_message=error_msg, duration_seconds=time.time() - start_time)

    except Exception as exc:
        error_msg = f"Unexpected error during export: {exc}"
        LOGGER.exception(error_msg)
        # Clean up partial ZIP file
        if dest_path.exists():
            try:
                dest_path.unlink()
            except Exception:
                pass
        return ExportResult(success=False, error_message=error_msg, duration_seconds=time.time() - start_time)


def create_export_package_cancellable(
    case_folder: Path,
    dest_path: Path,
    options: ExportOptions,
    *,
    cancel_check: Callable[[], bool],
    progress_callback: Optional[Callable[[int, int, str], None]] = None,
    source_plan: Optional[List[SourceEvidence]] = None,
) -> ExportResult:
    """Create ZIP export package with cancellation support.

    Same as create_export_package but checks cancel_check before each file.
    Cleans up partial ZIP on cancellation. Two files that would get the same
    entry name end the export with an error before the ZIP file is opened.

    Args:
        case_folder: Path to case workspace
        dest_path: Destination path for ZIP file
        options: Export options controlling what to include
        cancel_check: Callable that returns True if cancellation requested
        progress_callback: Optional callback(current_bytes, total_bytes, current_file)
        source_plan: The sources to take, from plan_source_evidence() with the
            same options; made here if None

    Returns:
        ExportResult with success=False and error_message="Cancelled by user" if cancelled
    """
    start_time = time.time()

    if not case_folder.exists():
        error_msg = f"Case folder not found: {case_folder}"
        LOGGER.error(error_msg)
        return ExportResult(success=False, error_message=error_msg)

    dest_path.parent.mkdir(parents=True, exist_ok=True)

    LOGGER.info("Starting cancellable export: %s -> %s", case_folder, dest_path)

    try:
        # Collect files (same logic as create_export_package)
        files_to_export: List[tuple[Path, str, str]] = []

        case_db = _find_case_database(case_folder)
        if case_db:
            arcname = case_db.name
            _add_sqlite_with_companions(files_to_export, case_db, arcname, "database")

        evidences_dir = case_folder / "evidences"
        if evidences_dir.exists():
            for evidence_db in evidences_dir.rglob("*.sqlite"):
                if any(evidence_db.name.endswith(s) for s in ["-wal", "-shm", "-journal"]):
                    continue
                rel_path = evidence_db.relative_to(case_folder)
                arcname = str(rel_path)
                _add_sqlite_with_companions(files_to_export, evidence_db, arcname, "database")

        if source_plan is None:
            source_plan = plan_source_evidence(case_folder, options)
        for source in source_plan:
            files_to_export.extend(source.files)

        if options.include_cached_artifacts:
            # Case-level artifact directories (carved, cache, thumbnails, .thumbs)
            for artifact_dir_name in ["carved", "cache", "thumbnails", ".thumbs"]:
                artifact_dir = case_folder / artifact_dir_name
                if artifact_dir.exists():
                    for artifact_file in artifact_dir.rglob("*"):
                        if artifact_file.is_file():
                            rel_path = artifact_file.relative_to(case_folder)
                            files_to_export.append((artifact_file, str(rel_path), "artifact"))
            # Evidence-level: Include ALL files in evidence subdirectories
            # (except .sqlite and companion files which are already handled)
            # Leaves out every name the database loop above matches with
            # rglob("*.sqlite") (f.match uses the same rule, also for case):
            # also the name ".sqlite", whose suffix is empty
            if evidences_dir.exists():
                for evidence_subdir in evidences_dir.iterdir():
                    if evidence_subdir.is_dir():
                        for f in evidence_subdir.rglob("*"):
                            if f.is_file() and not f.match("*.sqlite") and not _is_sqlite_companion_file(f):
                                rel_path = f.relative_to(case_folder)
                                files_to_export.append((f, str(rel_path), "artifact"))

        if options.include_reports:
            reports_dir = case_folder / "reports"
            if reports_dir.exists():
                for report_file in reports_dir.rglob("*"):
                    if report_file.is_file():
                        rel_path = report_file.relative_to(case_folder)
                        files_to_export.append((report_file, str(rel_path), "report"))

        if options.include_logs:
            case_audit_log = case_folder / "case_audit.log"
            if case_audit_log.exists():
                files_to_export.append((case_audit_log, "case_audit.log", "log"))
            for backup in case_folder.glob("case_audit.log.*"):
                files_to_export.append((backup, backup.name, "log"))
            logs_dir = case_folder / "logs"
            if logs_dir.exists():
                for log_file in logs_dir.glob("evidence_*.log*"):
                    files_to_export.append((log_file, f"logs/{log_file.name}", "log"))

        # No entry name twice in the package; checked before the ZIP file is opened
        _check_entry_names_unique(files_to_export)

        total_bytes = sum(f[0].stat().st_size for f in files_to_export if f[0].is_file())
        current_bytes = 0
        file_entries: List[FileEntry] = []

        with zipfile.ZipFile(dest_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            for source_path, arcname, category in files_to_export:
                # Check for cancellation before each file
                if cancel_check():
                    LOGGER.info("Export cancelled by user")
                    zipf.close()
                    # Clean up partial ZIP
                    if dest_path.exists():
                        try:
                            dest_path.unlink()
                            LOGGER.info("Cleaned up partial export: %s", dest_path)
                        except Exception:
                            pass
                    return ExportResult(
                        success=False,
                        error_message="Cancelled by user",
                        duration_seconds=time.time() - start_time
                    )

                try:
                    if not source_path.is_file():
                        if category == "evidence":
                            raise SourceEvidenceError(f"Source evidence file not found: {source_path}")
                        continue

                    LOGGER.debug("Adding to ZIP: %s -> %s", source_path, arcname)
                    sha256 = _calculate_file_sha256(source_path)
                    size_bytes = source_path.stat().st_size
                    zipf.write(source_path, arcname)
                except OSError as exc:
                    if category == "evidence":
                        raise SourceEvidenceError(
                            f"Could not copy source evidence file {source_path}: {exc}"
                        ) from exc
                    raise

                file_entries.append(FileEntry(
                    rel_path=arcname,
                    size_bytes=size_bytes,
                    sha256=sha256,
                    category=category,
                ))

                current_bytes += size_bytes
                if progress_callback:
                    progress_callback(current_bytes, total_bytes, arcname)

            manifest = generate_export_manifest(case_folder, file_entries, options, source_plan)
            manifest_json = json.dumps(manifest.to_dict(), indent=2, sort_keys=True)
            zipf.writestr(MANIFEST_NAME, manifest_json)

        duration = time.time() - start_time
        LOGGER.info("Export complete: %d files, %d bytes, %.2f seconds", len(file_entries), total_bytes, duration)

        return ExportResult(
            success=True,
            export_path=dest_path,
            exported_files=len(file_entries),
            total_size_bytes=total_bytes,
            duration_seconds=duration,
            source_evidence=source_plan,
        )

    except DuplicateEntryNameError as exc:
        # Raised before the ZIP file is opened: a file at dest_path is not ours
        error_msg = f"Export failed: {exc}"
        LOGGER.error(error_msg)
        return ExportResult(success=False, error_message=error_msg, duration_seconds=time.time() - start_time)

    except Exception as exc:
        error_msg = f"Export failed: {exc}"
        LOGGER.exception(error_msg)
        if dest_path.exists():
            try:
                dest_path.unlink()
            except Exception:
                pass
        return ExportResult(success=False, error_message=error_msg, duration_seconds=time.time() - start_time)
