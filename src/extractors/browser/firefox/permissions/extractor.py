"""
Firefox Permissions Extractor

Extracts and ingests site permissions from Firefox-based browsers:
- Firefox, Firefox ESR, Tor Browser and the Firefox forks

Features:
- permissions.sqlite parsing (moz_perms table)
- content-prefs.sqlite parsing (site zoom, autoplay, etc.)
- Schema version detection (v11+ with origin, legacy with host)
- Permission type normalization
- StatisticsCollector integration for run tracking
- Multi-partition support via file_list discovery
- Schema warning support for unknown tables/columns
- Modular architecture with _schemas.py and _parsers.py

Data Format:
- permissions.sqlite: SQLite database with moz_perms table
  - Permission values: 1=allow, 2=block
  - Timestamps: moz_perms in milliseconds, content-prefs in seconds since 1970
- content-prefs.sqlite: SQLite database with groups/settings/prefs tables
  - Stores site-specific settings (zoom, autoplay, etc.)
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ...._shared.sqlite_companions import companion_stored_paths, copy_sqlite_companions
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
    require_file_list,
    FileListDiscoveryResult,
    abort_on_discovery_error,
)
from ...._shared.listed_file_read import listed_row, read_listed_file
from .._patterns import (
    FIREFOX_BROWSERS,
)
from .._profile_search import ProfileSearch, find_profiles
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector
from core.database import (
    insert_permissions,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from extractors._shared.extraction_warnings import ExtractionWarningCollector

from ._schemas import (
    FIREFOX_PERMISSION_VALUES,
    FIREFOX_PERMISSION_TYPE_MAP,
)
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import PartNotRead, UnreadParts
from ._parsers import (
    parse_permissions_file,
    parse_content_prefs_file,
)
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.firefox.permissions")


class FirefoxPermissionsExtractor(BaseExtractor):
    """
    Extract site permissions from Firefox's permissions.sqlite database.

    Firefox stores site permission decisions in a SQLite database, typically
    located at: AppData/Roaming/Mozilla/Firefox/Profiles/<profile>/permissions.sqlite

    Features:
    - Multi-partition support: Discovers files across all partitions via file_list
    - Schema warnings: Tracks unknown tables/columns for schema evolution
    - Content-prefs: Also extracts site-specific preferences from content-prefs.sqlite
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("site_permissions", "browser_cache_inventory", "extraction_warnings")
    # Earlier versions had the names of the end types 1 and 2 the wrong way
    # round and other names for the values 8 and 10 (#233)
    ingestion_not_compared = {"site_permissions": ("permission_value", "expires_type")}

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    # Export mappings for tests (backward compatibility)
    FIREFOX_PERMISSION_VALUES = FIREFOX_PERMISSION_VALUES
    FIREFOX_PERMISSION_TYPE_MAP = FIREFOX_PERMISSION_TYPE_MAP

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="firefox_permissions",
            display_name="Firefox Site Permissions",
            description="Extract site permissions from permissions.sqlite and content-prefs.sqlite of Firefox, Tor Browser and Firefox forks",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        if evidence_fs is None:
            return False, "No evidence filesystem mounted. Please mount E01 image first."
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """Check if ingestion can run (manifest exists)."""
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found - run extraction first"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        """Check if output directory has existing extraction output."""
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No options: a run searches every supported browser (#162)."""
        return None

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "firefox_permissions"

    # =========================================================================
    # Extraction
    # =========================================================================

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Firefox permissions.sqlite and content-prefs.sqlite files from evidence.

        Supports multi-partition extraction via file_list discovery.
        """
        callbacks.on_step("Initializing Firefox permissions extraction")

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        LOGGER.info("Starting Firefox permissions extraction (run_id=%s)", run_id)

        # Start statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Every browser of the family: a run has no options (#162)
        browsers = list(self.SUPPORTED_BROWSERS)

        callbacks.on_log(f"Browsers searched: {browsers}", "info")

        # Ensure output directory exists
        output_dir.mkdir(parents=True, exist_ok=True)

        # Initialize manifest
        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "multi_partition_extraction": True,
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "browsers": browsers,
            "files": [],
            "status": "ok",
            "notes": [],
        }

        # Discover permission files
        callbacks.on_step("Scanning for Firefox permissions files")

        # The file list is the only source (all partitions)
        try:
            profiles = find_profiles(
                evidence_fs, evidence_conn, evidence_id, browsers, callbacks, manifest_data
            )
            files_by_partition = self._discover_files_multi_partition(
                evidence_fs, evidence_conn, evidence_id, browsers, callbacks,
                profiles=profiles,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "permissions databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        # Flatten for counting
        all_permission_files = []
        for files_list in files_by_partition.values():
            all_permission_files.extend(files_list)

        # Update manifest with partition info
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        manifest_data["partitions_with_artifacts"] = sorted(
            p for p, files in files_by_partition.items() if files
        )

        # Report discovered files
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=len(all_permission_files))

        callbacks.on_log(
            f"Found {len(all_permission_files)} permission file(s) across "
            f"{len(files_by_partition)} partition(s)"
        )

        if not all_permission_files:
            LOGGER.info("No Firefox permissions files found")
            manifest_data["notes"].append("No Firefox permissions files found")
        else:
            callbacks.on_progress(0, len(all_permission_files), "Extracting permission files")

            file_index = 0
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90).
            cancelled = False
            for partition_index in sorted(files_by_partition.keys()):
                partition_files = files_by_partition[partition_index]
                if not partition_files:
                    continue
                if callbacks.is_cancelled():
                    cancelled = True
                    break

                try:
                    with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                        for file_info in partition_files:
                            if callbacks.is_cancelled():
                                cancelled = True
                                break

                            try:
                                callbacks.on_progress(
                                    file_index + 1, len(all_permission_files),
                                    f"Extracting {file_info['browser']} {file_info['file_type']} (partition {partition_index})"
                                )

                                callbacks.on_log(
                                    f"Copying {file_info['logical_path']} (partition {partition_index})",
                                    "info",
                                )
                                extracted = self._extract_single_file(
                                    fs_to_use, file_info, output_dir, partition_index,
                                    output_names=output_names,
                                    manifest_data=manifest_data,
                                    callbacks=callbacks,
                                    evidence_conn=evidence_conn,
                                    evidence_id=evidence_id,
                                )
                                manifest_data["files"].append(extracted)
                                file_index += 1
                                if extracted.get("copy_status") == "error":
                                    record_failed_copy(
                                        manifest_data, callbacks, file_info["logical_path"],
                                        partition_index, extracted.get("error_message"),
                                    )
                                    if stats:
                                        stats.report_failed(evidence_id, self.metadata.name, files=1)

                            except Exception as e:
                                error_msg = f"Failed to extract {file_info['logical_path']}: {e}"
                                LOGGER.error(error_msg, exc_info=True)
                                manifest_data["notes"].append(error_msg)
                                manifest_data["status"] = "partial"
                                callbacks.on_error(error_msg, str(e))
                                if stats:
                                    stats.report_failed(evidence_id, self.metadata.name, files=1)
                                file_index += 1
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [f["logical_path"] for f in partition_files],
                        exc.reason, "permission file",
                    )
                    file_index += len(partition_files)
                if cancelled:
                    break

            if cancelled:
                manifest_data["status"] = "cancelled"
                manifest_data["notes"].append("Extraction cancelled by user")

        # Finish statistics
        if stats:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        # Write manifest
        callbacks.on_step("Writing manifest")
        (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2, default=str))

        # Record extracted files to audit table
        from extractors._shared.extracted_files_audit import record_browser_files
        record_browser_files(
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            manifest_data=manifest_data,
            callbacks=callbacks,
        )

        LOGGER.info(
            "Firefox permissions extraction complete: %d files from %d partition(s), status=%s",
            len(manifest_data["files"]),
            len(manifest_data["partitions_with_artifacts"]),
            manifest_data["status"],
        )

        return manifest_data["status"] != "error"

    # =========================================================================
    # Ingestion
    # =========================================================================

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, Any]:
        """
        Parse extracted permissions and insert into database.

        Features:
        - Schema warning collection for unknown tables/columns
        - Tracks statistics for UI display
        """
        callbacks.on_step("Starting Firefox permissions ingestion")

        manifest_path = output_dir / "manifest.json"
        if not manifest_path.exists():
            callbacks.on_error("No manifest.json found", "Run extraction first")
            return {"records": 0, "permissions": 0}

        manifest = json.loads(manifest_path.read_text())
        run_id = manifest.get("run_id") or run_id_for(config)
        files = manifest.get("files", [])
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            [
                *(f.get("extracted_path") for f in files if f.get("copy_status") != "error"),
                *companion_stored_paths(files),
            ],
            output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"records": 0, "permissions": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Continue statistics tracking with same run_id from extraction
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No files to ingest", "info")
            # Flush any warnings (none expected but good practice)
            warning_collector.flush_to_database(evidence_conn)
            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, records=0, permissions=0)
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"records": 0, "permissions": 0}

        total_permissions = 0
        failed_files = 0

        for i, file_entry in enumerate(files, 1):
            if callbacks.is_cancelled():
                break

            callbacks.on_progress(i, len(files), f"Parsing {file_entry.get('browser', 'unknown')}")

            # Skip files that failed extraction
            if file_entry.get("copy_status") == "error":
                callbacks.on_log(
                    f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}",
                    "warning"
                )
                continue

            if not file_entry.get("extracted_path"):
                callbacks.on_log("Skipping an entry without a file", "warn")
                continue
            # The stored path is relative to the output folder; one of an
            # earlier version is absolute and is mapped to it (#174)
            extracted_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

            inventory_id = None
            try:
                file_type = file_entry.get("file_type", "permissions_sqlite")
                artifact_type = "content_prefs" if file_type == "content_prefs_sqlite" else "permissions"
                logical_path = file_entry.get("logical_path", "")

                # Register in browser_inventory
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id,
                    file_entry.get("browser", "firefox"),
                    artifact_type,
                    run_id,
                    inventory_path(extracted_path, output_dir),
                    "ok",  # extraction_status
                    manifest.get("extraction_timestamp_utc", datetime.now(timezone.utc).isoformat()),
                    logical_path,
                    # Optional kwargs
                    profile=file_entry.get("profile"),
                    partition_index=file_entry.get("partition_index"),
                    fs_type=file_entry.get("fs_type"),
                    file_size_bytes=file_entry.get("file_size_bytes", 0),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                    forensic_path=file_entry.get("forensic_path"),
                    extraction_tool=manifest.get("extraction_tool"),
                )

                # Build discovered_by string
                discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

                # Parse permissions based on file type using modular parsers
                parse, what = (
                    (parse_content_prefs_file, "Firefox Site Settings") if file_type == "content_prefs_sqlite"
                    else (parse_permissions_file, "Firefox Permissions")
                )
                unread = UnreadParts(what, logical_path, extracted_path)
                records = parse(
                    extracted_path,
                    file_entry,
                    run_id,
                    discovered_by,
                    warning_collector=warning_collector,
                    unread=unread,
                    callbacks=callbacks,
                )
                try:
                    unread.raise_if_nothing(records)
                except PartNotRead as e:
                    warning_collector.add_file_corrupt(
                        filename=logical_path,
                        error=str(e),
                        artifact_type=artifact_type,
                    )
                    raise
                unread.report(callbacks, LOGGER)

                # Insert records; an error takes back the rows of the file
                count = 0
                with file_unit(evidence_conn) as unit_conn:
                    if records:
                        count = insert_permissions(unit_conn, evidence_id, records)
                    # A file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        unit_conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        records_parsed=count,
                        notes=unread.note,
                    )
                if count:
                    callbacks.on_log(
                        f"Parsed {count} permissions from {file_entry.get('browser', 'firefox')} "
                        f"partition {file_entry.get('partition_index', 0)}",
                        "info"
                    )

                total_permissions += count
                if unread:
                    failed_files += 1

            except Exception as e:
                error_msg = (
                    f"Failed to ingest {file_entry.get('logical_path', '')} "
                    f"(copy {file_entry.get('extracted_path')}): {e}"
                )
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                failed_files += 1

                if inventory_id is not None:
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=str(e),
                    )

        # Flush schema warnings to database; warnings that cannot be written
        # are reported and none of them is kept
        try:
            with file_unit(evidence_conn) as unit_conn:
                warning_count = warning_collector.flush_to_database(unit_conn)
            if warning_count > 0:
                callbacks.on_log(f"Recorded {warning_count} schema warnings", "info")
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Could not write the extraction warnings", str(e))

        evidence_conn.commit()

        # Report ingested counts and finish statistics tracking
        if stats:
            stats.report_ingested(evidence_id, self.metadata.name, records=total_permissions, permissions=total_permissions)
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        return {
            "records": total_permissions,
            "permissions": total_permissions,
            # The ingestion frame ends a run with failed files "partial"
            "failed_files": failed_files,
        }

    # =========================================================================
    # Helper Methods
    # =========================================================================

    def _get_e01_context(self, evidence_fs) -> dict:
        """Extract E01 context from evidence filesystem."""
        try:
            source_path = evidence_fs.source_path if hasattr(evidence_fs, 'source_path') else None
            if source_path is not None and not isinstance(source_path, (str, Path)):
                source_path = None

            fs_type = getattr(evidence_fs, 'fs_type', "unknown")
            if not isinstance(fs_type, str):
                fs_type = "unknown"

            return {
                "image_path": str(source_path) if source_path else None,
                "fs_type": fs_type,
            }
        except Exception:
            return {"image_path": None, "fs_type": "unknown"}

    def _get_extraction_tool_version(self) -> str:
        """Build extraction tool version string."""
        versions = []

        try:
            import pytsk3
            versions.append(f"pytsk3:{pytsk3.TSK_VERSION_STR}")
        except ImportError:
            versions.append("pytsk3:not_installed")

        try:
            import pyewf
            versions.append(f"pyewf:{pyewf.get_version()}")
        except ImportError:
            versions.append("pyewf:not_installed")

        return ";".join(versions)

    # =========================================================================
    # File Discovery
    # =========================================================================

    def _discover_files_multi_partition(
        self,
        evidence_fs,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        profiles: Optional[ProfileSearch] = None,
    ) -> Dict[int, List[Dict]]:
        """
        Discover Firefox permission files across ALL partitions using file_list.

        The file list is the only source: no filesystem is searched.

        Args:
            evidence_fs: Evidence filesystem (not searched)
            evidence_conn: Evidence database connection, or None
            evidence_id: Evidence ID for file_list lookup
            browsers: List of browser keys to search
            callbacks: Progress/log callbacks

        Returns:
            Dict mapping partition_index -> list of file info dicts; empty if
            the file list has no match

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file list query fails
        """
        count = require_file_list(evidence_conn, evidence_id)

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

        # Build filename patterns for permissions files
        filename_patterns = ["permissions.sqlite", "content-prefs.sqlite"]

        # Path patterns from the profile roots of the browsers searched,
        # every browser of the family (#136, #162)
        profiles = profiles or ProfileSearch(browsers)
        path_patterns = profiles.like_patterns()
        if not path_patterns:
            # Never reached with the browsers of the family; an empty list
            # would mean no path filter at all
            return {}

        # Query file_list table
        result: FileListDiscoveryResult = discover_from_file_list(
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            filename_patterns=filename_patterns,
            path_patterns=path_patterns,
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        callbacks.on_log(f"Multi-partition discovery: {result.get_partition_summary()}")

        # Group by partition with full file info
        files_by_partition: Dict[int, List[Dict]] = {}

        for match in result.get_all_matches():
            path_str = match.file_path
            path_lower = path_str.lower()

            # Determine file type
            if "permissions.sqlite" in path_lower:
                file_type = "permissions_sqlite"
            elif "content-prefs.sqlite" in path_lower:
                file_type = "content_prefs_sqlite"
            else:
                continue

            partition_index = match.partition_index
            if partition_index not in files_by_partition:
                files_by_partition[partition_index] = []

            # Detect browser from path
            browser = profiles.browser_of(path_str, match.partition_index)
            if browser not in browsers:
                # Skip if browser not in requested list
                continue

            profile = profiles.profile_of(path_str, match.partition_index)
            display_name = FIREFOX_BROWSERS.get(browser, {}).get("display_name", browser)

            files_by_partition[partition_index].append({
                "logical_path": path_str,
                "browser": browser,
                "profile": profile,
                "file_type": file_type,
                "partition_index": partition_index,
                "fs_type": getattr(evidence_fs, "fs_type", "unknown"),
                "forensic_path": getattr(match, "forensic_path", None),
                "inode": match.inode,
                "display_name": display_name,
                **listed_row(match),
            })

            callbacks.on_log(
                f"Found {browser} {file_type} on partition {partition_index}: {path_str}",
                "info"
            )

        return files_by_partition

    # =========================================================================
    # File Extraction
    # =========================================================================

    def _extract_single_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        partition_index: int,
        output_names: Optional[OutputNames] = None,
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        callbacks: Optional[ExtractorCallbacks] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
    ) -> Dict:
        """
        Extract a single permissions or content-prefs SQLite file.

        Filename includes partition index and content hash. Two files with
        the same profile name and content (under two users) get numbered
        copies (``output_names`` holds the names given in this run), so
        that each keeps its own ``-wal``, ``-journal`` and ``-shm`` files
        (#151); one that the file list has and that cannot be copied is
        recorded in ``manifest_data``.
        """
        logical_path = file_info["logical_path"]
        browser = file_info["browser"]
        profile = file_info.get("profile", "default")
        file_type = file_info.get("file_type", "permissions_sqlite")

        # Create output path with safe filename including partition and hash
        safe_profile = profile.replace(' ', '_').replace('/', '_').replace('.', '_')

        try:
            # With the file list row of the file (#227)
            read = read_listed_file(evidence_fs, logical_path, file_info)
            content = read.content

            # Compute hashes
            md5 = hashlib.md5(content).hexdigest()
            sha256 = hashlib.sha256(content).hexdigest()

            # Include partition and short hash in filename to prevent collisions
            # e.g., firefox_abc123_p1_a1b2c3d4_permissions.sqlite
            short_hash = md5[:8]

            if file_type == "content_prefs_sqlite":
                local_name = f"{browser}_{safe_profile}_p{partition_index}_{short_hash}_content-prefs.sqlite"
            else:
                local_name = f"{browser}_{safe_profile}_p{partition_index}_{short_hash}_permissions.sqlite"

            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            output_path = output_names.unique(safe_name(local_name, 200), logical_path)
            output_path.write_bytes(content)

            # The journal files of the database, beside its copy (#151)
            companion_files = copy_sqlite_companions(
                evidence_fs, logical_path, output_path, output_dir,
                output_names=output_names, partition_index=partition_index,
                manifest_data=manifest_data, callbacks=callbacks,
                evidence_conn=evidence_conn, evidence_id=evidence_id,
            )

            return {
                "copy_status": "ok",
                "file_size_bytes": len(content),
                "md5": md5,
                "sha256": sha256,
                "extracted_path": stored_path(output_path, output_dir),
                "browser": browser,
                "profile": profile,
                "file_type": file_type,
                "logical_path": logical_path,
                "partition_index": partition_index,
                "fs_type": file_info.get("fs_type"),
                "forensic_path": file_info.get("forensic_path"),
                "inode": file_info.get("inode"),
                "companion_files": companion_files,
                **read.record(),
            }

        except Exception as e:
            LOGGER.error("Failed to extract %s: %s", logical_path, e)
            return {
                "copy_status": "error",
                "file_size_bytes": 0,
                "md5": None,
                "sha256": None,
                "extracted_path": None,
                "browser": browser,
                "profile": profile,
                "file_type": file_type,
                "logical_path": logical_path,
                "partition_index": partition_index,
                "fs_type": file_info.get("fs_type"),
                "forensic_path": file_info.get("forensic_path"),
                "error_message": str(e),
            }


# Backward compatibility alias
PermissionsExtractor = FirefoxPermissionsExtractor
