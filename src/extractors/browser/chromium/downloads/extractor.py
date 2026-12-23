"""
Chromium Downloads Extractor

Extracts browser download history from all Chromium-based browsers (Chrome, Edge, Brave, Opera).
Uses shared patterns and parsers from the chromium family module.

Features:
- Chromium-only (Firefox/Safari excluded - use FirefoxDownloadsExtractor)
- Download state and danger type mapping
- URL chain extraction (redirect history)
- StatisticsCollector integration for run tracking

Download Schema:
- target_path, received_bytes, total_bytes
- start_time, end_time, last_access_time (WebKit timestamps)
- state (in_progress, complete, cancelled, interrupted)
- danger_type (not_dangerous, dangerous_file, dangerous_url, etc.)
- url_chain (list of URLs for redirect forensics)
- referrer, tab_url, mime_type

Note:
    Downloads are stored in the History database, not a separate file.
    This extractor reuses the History file but parses the downloads table.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List
from urllib.parse import urlparse

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.sqlite_helpers import safe_sqlite_connect, SQLiteReadError
from ...._shared.sqlite_companions import companion_stored_paths, copy_sqlite_companions
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.extraction_warnings import (
    ExtractionWarningCollector,
    discover_unknown_tables,
    track_unknown_values,
)
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ...._shared.file_list_discovery import (
    abort_on_discovery_error,
    discover_from_file_list,
    require_file_list,
    glob_to_sql_like,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_discovery_notes,
    record_skipped_partition,
)
from .._patterns import (
    CHROMIUM_BROWSERS,
    get_artifact_patterns,
    get_browser_display_name,
    get_all_browsers,
)
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import PartNotRead, UnreadParts
from .._parsers import (
    parse_downloads,
    get_download_stats,
    extract_profile_from_path,
    detect_browser_from_path,
)
from .._embedded_discovery import (
    discover_artifacts_with_embedded_roots,
    EmbeddedRootPathIndex,
)
from ._schemas import (
    KNOWN_DOWNLOADS_TABLES,
    DOWNLOADS_TABLE_PATTERNS,
    DOWNLOAD_STATE_MAP,
    DANGER_TYPE_MAP,
)
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import insert_browser_inventory, update_inventory_ingestion_status
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.chromium.downloads")


class ChromiumDownloadsExtractor(BaseExtractor):
    """
    Extract download history from Chromium-based browsers.

    Supports Chrome, Edge, Brave, Opera. All use identical SQLite schema.
    Firefox and Safari are handled by separate family extractors.

    Dual-phase workflow:
    - Extraction: Finds the files through the file list, copies History files to workspace
    - Ingestion: Parses SQLite databases (downloads table), inserts with forensic fields

    Features:
    - Download state and danger type classification
    - URL chain for redirect analysis (all URLs cross-posted to urls table)
    - WebKit timestamp conversion to ISO 8601
    - Multi-partition extraction support
    - Schema warning support for unknown tables/values
    - StatisticsCollector integration for run tracking

    Added multi-partition extraction support
    Added schema warning support, removed URL deduplication
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "browser_downloads",
        "urls",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="chromium_downloads",
            display_name="Chromium Downloads",
            description="Extract browser download history from Chrome, Edge, Brave, Opera",
            category="browser",
            requires_tools=[],  # Pure Python, no external tools
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        if evidence_fs is None:
            return False, "No evidence filesystem mounted"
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

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None
    ) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "chromium_downloads"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Chromium History files (for downloads) from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for Chromium History files (all partitions via file_list)
            3. Copy matching files to output_dir/
            4. Calculate hashes, collect E01 context
            5. Write manifest.json

        Multi-partition support:
            Uses file_list discovery to
            find History files across ALL partitions, not just the main partition.
            This captures browser artifacts from dual-boot systems, portable apps,
            and old OS installations.

        Note:
            Downloads are stored in the History database, so we extract
            the same file as the history extractor but parse different tables.
        """
        callbacks.on_step("Initializing Chromium downloads extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting Chromium downloads extraction (run_id=%s)", run_id)

        # Create output directory
        output_dir.mkdir(parents=True, exist_ok=True)

        # Get configuration
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        # Start statistics tracking
        collector = self._get_statistics_collector()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Initialize manifest
        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.1.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "multi_partition_extraction": True,
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "files": [],
            "status": "ok",
            "notes": [],
        }

        # Every browser of the family: a run has no options (#162)
        browsers = get_all_browsers()

        # Find the History files through the file list, the only source (#91)
        callbacks.on_step("Scanning for Chromium History databases")

        discovery_notes: List[str] = []
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, browsers, callbacks,
                discovery_notes=discovery_notes,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "download history databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )
        # Embedded roots the search left out make the run partial (#109)
        record_discovery_notes(manifest_data, callbacks, discovery_notes)

        # Flatten for counting
        all_history_files = []
        for files_list in files_by_partition.values():
            all_history_files.extend(files_list)

        # Update manifest with partition info
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        manifest_data["partitions_with_artifacts"] = sorted(
            p for p, files in files_by_partition.items() if files
        )

        # Report discovered files
        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=len(all_history_files))

        callbacks.on_log(f"Found {len(all_history_files)} History database(s) across {len(files_by_partition)} partition(s)")

        if not all_history_files:
            LOGGER.info("No History files found")
        else:
            callbacks.on_progress(0, len(all_history_files), "Extracting History databases")

            file_index = 0
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            # Every file is read from the partition the file list gives for
            # it; a partition that cannot be read is skipped (#79, #90, #111)
            for partition_index in sorted(files_by_partition.keys()):
                partition_files = files_by_partition[partition_index]

                try:
                    with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                        for file_info in partition_files:
                            if callbacks.is_cancelled():
                                manifest_data["status"] = "cancelled"
                                manifest_data["notes"].append("Extraction cancelled by user")
                                break

                            try:
                                callbacks.on_progress(
                                    file_index + 1, len(all_history_files),
                                    f"Copying {file_info['browser']} History (partition {partition_index})"
                                )

                                extracted = self._extract_file_from_info(
                                    fs_to_use, file_info, output_dir, run_id,
                                    output_names=output_names,
                                    manifest_data=manifest_data,
                                    callbacks=callbacks,
                                    evidence_conn=evidence_conn,
                                    evidence_id=evidence_id,
                                )
                                extracted["partition_index"] = partition_index
                                manifest_data["files"].append(extracted)
                                file_index += 1

                            except Exception as e:
                                LOGGER.error("Failed to extract %s: %s", file_info["logical_path"], e, exc_info=True)
                                record_failed_copy(
                                    manifest_data, callbacks, file_info["logical_path"],
                                    partition_index, e,
                                )
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                                file_index += 1
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [file_info["logical_path"] for file_info in partition_files],
                        exc.reason, "History database",
                    )
                    file_index += len(partition_files)
                    continue

                if callbacks.is_cancelled():
                    break

        # Finish statistics
        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        # Write manifest
        callbacks.on_step("Writing manifest")
        manifest_path = output_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest_data, indent=2))

        # Record extracted files to audit table
        from extractors._shared.extracted_files_audit import record_browser_files
        record_browser_files(
            evidence_conn=config.get("evidence_conn"),
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            manifest_data=manifest_data,
            callbacks=callbacks,
        )

        LOGGER.info(
            "Chromium downloads extraction complete: %d files from %d partition(s), status=%s",
            len(manifest_data["files"]),
            len(manifest_data["partitions_with_artifacts"]),
            manifest_data["status"],
        )

        callbacks.on_step("Extraction complete")
        return manifest_data["status"] in ("ok", "partial")

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, Any]:
        """
        Ingest extracted History files (downloads table) into evidence database.

        Workflow:
            1. Load manifest.json
            2. For each extracted file:
               - Parse SQLite database (downloads table)
               - Detect unknown tables and enum values
               - Insert downloads with forensic context
               - Cross-post all URLs to unified urls table
            3. Flush schema warnings
            4. Return summary statistics
        """
        callbacks.on_step("Loading manifest")

        manifest_path = output_dir / "manifest.json"
        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id", "unknown")
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        files = manifest_data.get("files", [])
        missing = missing_files(
            [*(f.get("local_filename") for f in files), *companion_stored_paths(files)], output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"downloads": 0, "complete": 0, "dangerous": 0, "urls_crossposted": 0, "failed_files": 0, "schema_warnings": 0}

        # Continue statistics tracking
        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        total_downloads = 0
        total_complete = 0
        total_dangerous = 0
        total_urls = 0
        failed_files = 0

        files = manifest_data.get("files", [])
        for i, file_info in enumerate(files):
            if callbacks.is_cancelled():
                break

            # The stored name is relative to the output folder (#174)
            local_filename = file_info.get("local_filename")
            if not local_filename:
                callbacks.on_log("File not found: the manifest names no local file", level="warning")
                failed_files += 1
                continue
            local_path = resolve_stored_path(local_filename, output_dir)
            if not local_path.exists():
                callbacks.on_log(f"File not found: {local_path}", level="warning")
                failed_files += 1
                continue

            callbacks.on_progress(i + 1, len(files), f"Parsing {local_path.name}")

            source_path = file_info.get("source_path", "")
            inventory_id = None
            try:
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=file_info.get("browser", "unknown"),
                    artifact_type="downloads",
                    run_id=run_id,
                    extracted_path=inventory_path(local_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                    logical_path=source_path,
                    profile=file_info.get("profile"),
                    partition_index=file_info.get("partition_index"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                    file_size_bytes=file_info.get("size_bytes"),
                    file_md5=file_info.get("md5"),
                    file_sha256=file_info.get("sha256"),
                )

                # A file that fails leaves no row
                unread = UnreadParts("Chromium Downloads", source_path, local_path)
                with file_unit(evidence_conn) as conn:
                    counts = self._ingest_file(
                        local_path, conn, evidence_id, file_info, run_id, callbacks,
                        warning_collector=warning_collector,
                        unread=unread,
                    )
                    # A file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        urls_parsed=counts["urls_table"],
                        records_parsed=counts["total"],
                        notes=unread.note,
                    )
                total_downloads += counts["total"]
                total_complete += counts["complete"]
                total_dangerous += counts["dangerous"]
                total_urls += counts["urls_table"]
                if unread:
                    failed_files += 1
            except Exception as e:
                error_msg = f"Failed to ingest {source_path} (copy {local_path}): {e}"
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

        # Flush schema warnings to database
        warning_count = warning_collector.flush_to_database(evidence_conn)
        if warning_count > 0:
            LOGGER.info("Recorded %d extraction warnings", warning_count)
            callbacks.on_log(f"Schema discovery: {warning_count} warnings recorded", level="info")

        # Report ingestion stats
        if collector:
            collector.report_ingested(
                evidence_id, self.metadata.name,
                records=total_downloads,
                downloads=total_downloads,
            )
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Ingestion complete")

        return {
            "downloads": total_downloads,
            "complete": total_complete,
            "dangerous": total_dangerous,
            "urls_crossposted": total_urls,
            "failed_files": failed_files,
            "schema_warnings": warning_count,
        }

    # =========================================================================
    # Private helpers
    # =========================================================================

    def _get_tool_version(self) -> str:
        """Get tool version string."""
        return f"{self.metadata.name} v{self.metadata.version}"

    def _get_e01_context(self, evidence_fs) -> Dict[str, Any]:
        """Extract E01 image context if available."""
        context = {"type": "unknown"}

        try:
            if hasattr(evidence_fs, "ewf_handle"):
                context["type"] = "ewf"
                try:
                    handle = evidence_fs.ewf_handle
                    if hasattr(handle, "get_media_size"):
                        media_size = handle.get_media_size()
                        if isinstance(media_size, int):
                            context["media_size"] = media_size
                except Exception:
                    pass
            elif hasattr(evidence_fs, "mount_point"):
                mount_point = getattr(evidence_fs, "mount_point", None)
                if isinstance(mount_point, (str, Path)):
                    context["type"] = "mounted"
                    context["mount_point"] = str(mount_point)
        except Exception:
            pass

        return context

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance if available."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except ImportError:
            return None

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        discovery_notes: Optional[List[str]] = None,
    ) -> Dict[int, List[Dict]]:
        """
        Discover Chromium History files across ALL partitions using file_list.

        This method queries the pre-populated file_list table to find History
        files across all partitions, not just the auto-selected main partition.
        The file list is the only source: no filesystem is searched.

        Args:
            evidence_conn: Evidence database connection, or None
            evidence_id: Evidence ID for file_list lookup
            browsers: List of browser keys to search
            callbacks: Progress/log callbacks

        Returns:
            Dict mapping partition_index -> list of file info dicts; empty if
            the file list has no match

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file_list query failed
        """
        count = require_file_list(evidence_conn, evidence_id)

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

        path_patterns = set()
        for browser in browsers:
            if browser not in CHROMIUM_BROWSERS:
                continue
            patterns = get_artifact_patterns(browser, "downloads")
            for pattern in patterns:
                path_patterns.add(glob_to_sql_like(pattern))

        result, embedded_roots = discover_artifacts_with_embedded_roots(
            evidence_conn,
            evidence_id,
            artifact="downloads",
            callbacks=callbacks,
            filename_patterns=["History"],
            path_patterns=sorted(path_patterns) if path_patterns else None,
        )
        if discovery_notes is not None:
            # Embedded roots left out of the search (#109)
            discovery_notes.extend(result.notes)

        if result.is_empty:
            callbacks.on_log("No History files found in file_list", "info")
            return {}

        if result.is_multi_partition:
            callbacks.on_log(
                f"Found History files on {len(result.partitions_with_matches)} partitions: {result.partitions_with_matches}",
                "info"
            )

        # Convert FileListMatch objects to extractor's expected format
        files_by_partition: Dict[int, List[Dict]] = {}

        # Root paths per partition, normalised once (#130)
        root_paths = EmbeddedRootPathIndex(embedded_roots)
        for partition_index, matches in result.matches_by_partition.items():
            files_list = []
            embedded_paths = root_paths.for_partition(partition_index)
            for match in matches:
                # Detect browser from path
                browser = detect_browser_from_path(match.file_path, embedded_roots=embedded_paths)
                if browser and browser not in browsers and browser != "chromium_embedded":
                    continue  # Skip if browser not in selection

                profile = extract_profile_from_path(match.file_path) or "Default"
                display_name = (
                    get_browser_display_name(browser)
                    if browser in CHROMIUM_BROWSERS
                    else "Embedded Chromium"
                )

                files_list.append({
                    "logical_path": match.file_path,
                    "browser": browser or "chromium",
                    "profile": profile,
                    "artifact_type": "downloads",
                    "display_name": display_name,
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })

                callbacks.on_log(
                    f"Found {browser or 'chromium'} History on partition {partition_index}: {match.file_path}",
                    "info"
                )

            if files_list:
                files_by_partition[partition_index] = files_list

        return files_by_partition

    def _extract_file_from_info(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        run_id: str,
        output_names: Optional[OutputNames] = None,
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        callbacks: Optional[ExtractorCallbacks] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Extract a single History file from evidence (dict-based API for multi-partition).

        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy. The ``-wal``, ``-journal`` and
        ``-shm`` files go beside the copy (#151); one that the file list has
        and that cannot be copied is recorded in ``manifest_data``.

        Args:
            evidence_fs: Evidence filesystem handle
            file_info: Dict with logical_path, browser, profile, etc.
            output_dir: Output directory for extracted file
            run_id: Run ID for provenance

        Returns:
            File info dict for manifest
        """
        source_path = file_info["logical_path"]
        browser = file_info["browser"]
        profile = file_info.get("profile") or "Unknown"

        # Create output filename with partition suffix and mini-hash to prevent collision
        # Mini-hash: first 8 chars of SHA256 of source path, ensures uniqueness for
        # same browser/profile in different locations (e.g., different OS users, portable installs)
        # Format: {browser}_{profile}_p{partition}_{mini_hash}_History
        safe_profile = profile.replace(" ", "_").replace("/", "_")
        partition_index = file_info.get("partition_index", 0)
        path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
        filename = f"{browser}_{safe_profile}_p{partition_index}_{path_hash}_History"
        # The hash is short: two paths with the same hash get numbered copies
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(filename, 200), source_path)
        filename = dest_path.name

        # Read and write file, by the metadata address of its row (#227)
        read = read_listed_file(evidence_fs, source_path, file_info)
        file_content = read.content
        dest_path.write_bytes(file_content)

        # Calculate hashes
        md5_hash = hashlib.md5(file_content).hexdigest()
        sha256_hash = hashlib.sha256(file_content).hexdigest()
        size = len(file_content)

        # The journal files of the database, beside its copy (#151)
        companion_files = copy_sqlite_companions(
            evidence_fs, source_path, dest_path, output_dir,
            output_names=output_names, partition_index=partition_index,
            manifest_data=manifest_data, callbacks=callbacks,
            evidence_conn=evidence_conn, evidence_id=evidence_id,
        )

        return {
            "copy_status": "ok",
            "source_path": source_path,
            "local_filename": filename,
            "extracted_path": stored_path(dest_path, output_dir),
            "browser": browser,
            "profile": profile,
            "logical_path": source_path,
            "artifact_type": "downloads",
            "md5": md5_hash,
            "sha256": sha256_hash,
            "size_bytes": size,
            "companion_files": companion_files,
            "extracted_at": datetime.now(timezone.utc).isoformat(),
            **read.record(),
        }

    def _extract_file(
        self,
        evidence_fs,
        source_path: str,
        output_dir: Path,
        browser: str,
        run_id: str
    ) -> Dict[str, Any]:
        """
        Extract a single History file from evidence (legacy tuple-based API).

        Returns:
            File info dict for manifest
        """
        # Generate safe local filename
        safe_name = source_path.replace("/", "_").replace("\\", "_")
        local_filename = f"{browser}_{safe_name}"
        local_path = output_dir / local_filename

        # Copy file from evidence; this API has no file list row, so the
        # file is read by its path (#227)
        read = read_listed_file(evidence_fs, source_path)
        file_content = read.content
        local_path.write_bytes(file_content)

        # Copy companion files (WAL, journal, shm) for SQLite recovery: a
        # path built here, without a row, read by its path (#227)
        for suffix in ["-wal", "-journal", "-shm"]:
            companion_path = source_path + suffix
            try:
                companion_content = read_listed_file(evidence_fs, companion_path).content
                companion_dest = Path(str(local_path) + suffix)
                companion_dest.write_bytes(companion_content)
            except Exception:
                pass  # Companion doesn't exist

        # Calculate hash
        md5_hash = hashlib.md5(file_content).hexdigest()
        sha256_hash = hashlib.sha256(file_content).hexdigest()

        # Get profile from path
        profile = extract_profile_from_path(source_path)

        return {
            "source_path": source_path,
            "local_filename": local_filename,
            "browser": browser,
            "profile": profile,
            "md5": md5_hash,
            "sha256": sha256_hash,
            "size_bytes": local_path.stat().st_size,
            "extracted_at": datetime.now(timezone.utc).isoformat(),
            **read.record(),
        }

    @staticmethod
    def _domain_and_scheme(url: str) -> tuple[Optional[str], Optional[str]]:
        """Domain and scheme of a URL; (None, None) for one that is malformed
        ("http://[x"): the URL is stored all the same."""
        try:
            parsed = urlparse(url)
        except ValueError:
            return None, None
        return parsed.netloc or None, parsed.scheme or None

    def _ingest_file(
        self,
        local_path: Path,
        evidence_conn,
        evidence_id: int,
        file_info: Dict[str, Any],
        run_id: str,
        callbacks: ExtractorCallbacks,
        *,
        warning_collector: Optional[ExtractionWarningCollector] = None,
        unread: UnreadParts,
    ) -> Dict[str, int]:
        """
        Ingest downloads from a single History database.

        What cannot be read is added to ``unread`` and reported; the rest is
        stored. Raises ``PartNotRead`` when the file has downloads and none
        could be read (#233).

        Args:
            local_path: Path to extracted History database
            evidence_conn: Evidence database connection
            evidence_id: Evidence ID
            file_info: File metadata from manifest
            run_id: Run ID for provenance
            callbacks: Extractor callbacks
            warning_collector: Optional collector for schema warnings
            unread: Takes what of the file could not be read

        Returns:
            Dict with counts: total, complete, dangerous, urls_table
        """
        from core.database import insert_browser_download_row, insert_urls

        browser = file_info.get("browser", "unknown")
        profile = file_info.get("profile", "Default")
        source_path = file_info.get("source_path", "")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        counts = {"total": 0, "complete": 0, "dangerous": 0, "urls_table": 0}
        url_records = []  # Collect ALL URLs for unified urls table (no deduplication)
        found_states = set()  # Track state values for schema warnings
        found_danger_types = set()  # Track danger_type values for schema warnings

        with safe_sqlite_connect(local_path, callbacks=callbacks) as conn:
            # Discover unknown tables (schema warnings)
            if warning_collector:
                try:
                    unknown_tables = discover_unknown_tables(
                        conn, KNOWN_DOWNLOADS_TABLES, DOWNLOADS_TABLE_PATTERNS
                    )
                    for table_info in unknown_tables:
                        warning_collector.add_unknown_table(
                            table_name=table_info["name"],
                            columns=table_info["columns"],
                            source_file=source_path,
                            artifact_type="downloads",
                        )
                except Exception as e:
                    LOGGER.debug("Failed to discover unknown tables: %s", e)

            downloads = []
            try:
                for download in parse_downloads(conn, unread=unread):
                    downloads.append(download)
            except PartNotRead as error:
                # What was read before the error is stored
                unread.add("downloads", error)
        unread.raise_if_nothing(downloads)
        unread.report(callbacks, LOGGER)

        for download in downloads:
            # Track state and danger_type for schema warnings
            # Note: parse_downloads returns string values, we need raw int from _parsers
            # For now, track the mapped string values
            found_states.add(download.state)
            found_danger_types.add(download.danger_type)

            # Extract filename from target_path
            target_path = download.target_path
            filename = target_path.split("/")[-1].split("\\")[-1] if target_path else ""

            # Get primary URL from chain (last URL is the final destination)
            # If no chain, or not all of it could be read, leave as empty string
            url = download.url_chain[-1] if download.url_chain and download.url_chain_complete else ""

            insert_browser_download_row(
                evidence_conn,
                evidence_id,
                browser,
                url,
                profile=profile,
                target_path=target_path,
                filename=filename,
                start_time_utc=download.start_time_iso,
                end_time_utc=download.end_time_iso,
                received_bytes=download.received_bytes,
                total_bytes=download.total_bytes,
                state=download.state,
                danger_type=download.danger_type,
                opened=1 if download.opened else 0,
                referrer=download.referrer,
                mime_type=download.mime_type,
                source_path=source_path,
                discovered_by=discovered_by,
                run_id=run_id,
                partition_index=file_info.get("partition_index"),
                notes=None if download.url_chain_complete else "URL chain not read in full",
            )
            counts["total"] += 1
            if download.state == "complete":
                counts["complete"] += 1
            if download.danger_type != "not_dangerous":
                counts["dangerous"] += 1

            # Collect ALL URLs for unified urls table (no deduplication here)
            # The urls table/UI handles deduplication - we want forensic completeness
            contexts = [(chain_url, "download") for chain_url in download.url_chain]
            # Also backfill referrer URL if present
            contexts.append((download.referrer, "download_referrer"))
            for found_url, context in contexts:
                if not found_url or found_url.startswith(("javascript:", "data:")):
                    continue
                domain, scheme = self._domain_and_scheme(found_url)
                url_records.append({
                    "url": found_url,
                    "domain": domain,
                    "scheme": scheme,
                    "discovered_by": discovered_by,
                    "run_id": run_id,
                    "source_path": source_path,
                    "context": f"{context}:{browser}:{profile}",
                    "first_seen_utc": download.start_time_iso,
                })

        # Report unknown state/danger_type values (those with "unknown_" prefix)
        if warning_collector:
            for state in found_states:
                if state.startswith("unknown_"):
                    warning_collector.add_unknown_token_type(
                        token_type=state,
                        source_file=source_path,
                        artifact_type="downloads",
                    )
            for danger_type in found_danger_types:
                if danger_type.startswith("unknown_"):
                    warning_collector.add_unknown_token_type(
                        token_type=danger_type,
                        source_file=source_path,
                        artifact_type="downloads",
                    )

        # Cross-post URLs to unified urls table for analysis
        if url_records:
            insert_urls(evidence_conn, evidence_id, url_records)
            counts["urls_table"] = len(url_records)
            LOGGER.debug("Cross-posted %d download URLs to urls table", len(url_records))

        return counts
