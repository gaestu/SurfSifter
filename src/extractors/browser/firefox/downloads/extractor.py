"""
Firefox Downloads Extractor

Extracts browser download history from all Firefox-based browsers.
Uses shared patterns and parsers from the firefox family module.

Features:
- Modern annotation-based downloads (Firefox v26+)
- Legacy moz_downloads table (Firefox < v26)
- PRTime timestamp conversion to ISO 8601
- StatisticsCollector integration
- WAL/journal file copying for SQLite recovery
- Forensic provenance (run_id, source_path, partition context)
- Multi-partition extraction support
- Schema warning support for unknown tables/values

Added multi-partition support, schema warnings, delete-by-run cleanup
Initial implementation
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
    require_file_list,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
    abort_on_discovery_error,
)
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.extraction_warnings import ExtractionWarningCollector
from .._patterns import (
    get_browser_display_name,
    get_all_browsers,
)
from .._profile_search import ProfileSearch, find_profiles
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import PartNotRead, UnreadParts, read_all
from extractors._shared.urls import domain_and_scheme
from ._parsers import parse_downloads
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_browser_download_row,
    insert_browser_inventory,
    insert_urls,
    update_inventory_ingestion_status,
)
from core.database.helpers.sql_utils import bindable_record
from ...._shared.run_id import run_id_for


LOGGER = get_logger("extractors.browser.firefox.downloads")


class FirefoxDownloadsExtractor(BaseExtractor):
    """
    Extract browser downloads from Firefox-based browsers.

    Supports: Firefox, Firefox ESR, Tor Browser and the Firefox forks

    Dual-phase workflow:
    - Extraction: Finds places.sqlite files through the file list, copies them to workspace
    - Ingestion: Parses SQLite databases, inserts with forensic fields

    Features:
    - Modern annotation-based downloads (moz_annos, Firefox v26+)
    - Legacy moz_downloads table (Firefox < v26)
    - PRTime timestamp conversion to ISO 8601
    - StatisticsCollector integration for run tracking
    - WAL/journal file copying for SQLite recovery
    - Multi-partition extraction support
    - Schema warning support for unknown tables/values

    Note: Firefox stores downloads in places.sqlite (same file as history).
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "browser_downloads",
        "urls",
        "browser_cache_inventory",
        "extraction_warnings",
    )
    # Earlier versions gave the states 5, 6 and 7 the names of others (#233)
    ingestion_not_compared = {"browser_downloads": ("state",)}

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="firefox_downloads",
            display_name="Firefox Downloads",
            description="Extract browser downloads from Firefox, Firefox ESR, Tor Browser and Firefox forks",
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
        return case_root / "evidences" / evidence_label / "firefox_downloads"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Firefox downloads databases from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for Firefox places.sqlite files (all partitions via file_list)
            3. Copy matching files to output_dir/
            4. Calculate hashes, collect E01 context
            5. Write manifest.json

        Multi-partition support:
            Uses file_list discovery to
            find places.sqlite files across ALL partitions, not just the main partition.
            This captures browser artifacts from dual-boot systems, portable apps,
            and old OS installations.
        """
        callbacks.on_step("Initializing Firefox downloads extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting Firefox downloads extraction (run_id=%s)", run_id)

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
            "schema_version": "2.0.0",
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

        # Find the downloads files (places.sqlite) through the file list (all partitions)
        callbacks.on_step("Scanning for Firefox downloads databases")

        try:
            profiles = find_profiles(
                evidence_fs, evidence_conn, evidence_id, browsers, callbacks, manifest_data
            )
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, browsers, callbacks,
                profiles=profiles,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "downloads databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        # Flatten for counting
        all_downloads_files = []
        for files_list in files_by_partition.values():
            all_downloads_files.extend(files_list)

        # Update manifest with partition info
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        manifest_data["partitions_with_artifacts"] = sorted(
            p for p, files in files_by_partition.items() if files
        )

        # Report discovered files
        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=len(all_downloads_files))

        callbacks.on_log(f"Found {len(all_downloads_files)} places.sqlite database(s) across {len(files_by_partition)} partition(s)")

        if not all_downloads_files:
            # "partial" stays: a profiles.ini could not be read, so profiles may be missing
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Firefox downloads files found")
            LOGGER.info("No downloads files found")
        else:
            callbacks.on_progress(0, len(all_downloads_files), "Extracting downloads databases")

            file_index = 0
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90, #111).
            for partition_index in sorted(files_by_partition.keys()):
                partition_files = files_by_partition[partition_index]
                if not partition_files:
                    continue

                try:
                    with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                        for file_info in partition_files:
                            if callbacks.is_cancelled():
                                manifest_data["status"] = "cancelled"
                                manifest_data["notes"].append("Extraction cancelled by user")
                                if collector:
                                    collector.finish_run(evidence_id, self.metadata.name, status="cancelled")
                                break

                            try:
                                callbacks.on_progress(
                                    file_index + 1, len(all_downloads_files),
                                    f"Copying {file_info['browser']} downloads (partition {partition_index})"
                                )

                                extracted = self._extract_file(
                                    fs_to_use, file_info, output_dir, run_id, callbacks,
                                    output_names=output_names,
                                    manifest_data=manifest_data,
                                    evidence_conn=evidence_conn,
                                    evidence_id=evidence_id,
                                )
                                extracted["partition_index"] = partition_index
                                manifest_data["files"].append(extracted)
                                file_index += 1

                            except Exception as e:
                                LOGGER.error("Failed to copy %s", file_info["logical_path"], exc_info=True)
                                record_failed_copy(
                                    manifest_data, callbacks, file_info["logical_path"], partition_index, e
                                )
                                manifest_data["files"].append({
                                    "copy_status": "error",
                                    "file_size_bytes": 0,
                                    "md5": None,
                                    "sha256": None,
                                    "extracted_path": None,
                                    "browser": file_info["browser"],
                                    "profile": file_info["profile"],
                                    "logical_path": file_info["logical_path"],
                                    "artifact_type": "browser_downloads",
                                    "partition_index": partition_index,
                                    "error_message": str(e),
                                })
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                                file_index += 1
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [f["logical_path"] for f in partition_files],
                        exc.reason, "downloads database",
                    )
                    file_index += len(partition_files)

                if callbacks.is_cancelled():
                    break

        # Write manifest
        callbacks.on_step("Writing manifest")
        (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))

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

        # Finish statistics tracking
        if collector and manifest_data["status"] not in ("cancelled",):
            status = "success" if manifest_data["status"] in ("ok", "skipped") else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        LOGGER.info(
            "Firefox downloads extraction complete: %d files from %d partition(s), status=%s",
            len(manifest_data["files"]),
            len(manifest_data["partitions_with_artifacts"]),
            manifest_data["status"],
        )

        return manifest_data["status"] != "error"

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, Any]:
        """
        Parse extracted downloads databases and ingest into database.

        Workflow:
            1. Read manifest.json
            2. Create schema warning collector
            3. Register files in browser_cache_inventory
            4. For each downloads database:
               - Parse SQLite moz_annos or moz_downloads
               - Detect unknown tables and enum values
               - Insert into browser_downloads table
               - Cross-post URLs to unified urls table
            5. Flush schema warnings
            6. Return summary statistics
        """
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"downloads": 0, "records": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])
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
            return {"downloads": 0, "records": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Continue statistics tracking for ingestion phase
        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No files to ingest", "warning")
            if collector:
                collector.report_ingested(evidence_id, self.metadata.name, records=0, downloads=0)
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"downloads": 0, "records": 0}

        total_records = 0
        total_complete = 0
        total_dangerous = 0
        total_urls = 0
        failed_files = 0

        callbacks.on_progress(0, len(files), "Parsing downloads databases")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            if file_entry.get("copy_status") == "error":
                callbacks.on_log(f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}", "warning")
                continue

            callbacks.on_progress(
                i + 1, len(files),
                f"Parsing {file_entry.get('browser', 'unknown')} downloads"
            )

            inventory_id = None
            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                db_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                # Register in inventory
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=file_entry.get("browser", "unknown"),
                    artifact_type="browser_downloads",
                    run_id=run_id,
                    extracted_path=inventory_path(db_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data["extraction_timestamp_utc"],
                    logical_path=file_entry.get("logical_path", ""),
                    profile=file_entry.get("profile"),
                    partition_index=file_entry.get("partition_index"),
                    fs_type=file_entry.get("fs_type"),
                    forensic_path=file_entry.get("forensic_path"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                    file_size_bytes=file_entry.get("file_size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )

                # Parse and insert records; an error takes back the rows of the file
                unread = UnreadParts("Firefox Downloads", file_entry.get("logical_path", ""), db_path)
                with file_unit(evidence_conn) as unit_conn:
                    counts = self._parse_and_insert(
                        db_path,
                        file_entry,
                        run_id,
                        evidence_id,
                        unit_conn,
                        callbacks,
                        warning_collector=warning_collector,
                        unread=unread,
                    )

                    # A file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        unit_conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        urls_parsed=counts["total"],
                        records_parsed=counts["total"],
                        notes=unread.note,
                    )

                total_records += counts["total"]
                total_complete += counts["complete"]
                total_dangerous += counts["dangerous"]
                total_urls += counts["urls_crossposted"]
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
        warning_count = 0
        try:
            with file_unit(evidence_conn) as unit_conn:
                warning_count = warning_collector.flush_to_database(unit_conn)
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Could not write the extraction warnings", str(e))
        if warning_count > 0:
            LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)
            callbacks.on_log(f"Schema discovery: {warning_count} warnings recorded", level="info")

        evidence_conn.commit()

        # Report final statistics
        if collector:
            collector.report_ingested(evidence_id, self.metadata.name, records=total_records, downloads=total_records)
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        return {
            "downloads": total_records,
            "complete": total_complete,
            "dangerous": total_dangerous,
            "urls_crossposted": total_urls,
            "failed_files": failed_files,
            "schema_warnings": warning_count,
        }

    # =========================================================================
    # Private Helper Methods
    # =========================================================================

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance (may be None in tests)."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except Exception:
            return None

    def _get_e01_context(self, evidence_fs) -> dict:
        """Extract E01 context from evidence filesystem."""
        try:
            source_path = getattr(evidence_fs, "source_path", None)
            if source_path is not None and not isinstance(source_path, (str, Path)):
                source_path = None

            fs_type = getattr(evidence_fs, "fs_type", "unknown")
            if not isinstance(fs_type, str):
                fs_type = "unknown"

            return {
                "image_path": str(source_path) if source_path else None,
                "fs_type": fs_type,
            }
        except Exception:
            return {"image_path": None, "fs_type": "unknown"}

    def _get_tool_version(self) -> str:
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

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        profiles: Optional[ProfileSearch] = None,
    ) -> Dict[int, List[Dict]]:
        """
        Discover Firefox downloads files across multiple partitions via file_list.

        Uses the file_list table populated by the file_list extractor to find
        places.sqlite files on ALL partitions without needing to mount each one.
        The file list is the only source: no filesystem is searched.

        Args:
            evidence_conn: Database connection for file_list queries, or None
            evidence_id: Evidence ID for queries
            browsers: List of browser keys to search
            callbacks: Progress/log interface

        Returns:
            Dict mapping partition_index -> list of file info dicts; empty if
            the file list has no match

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file list query fails
        """
        files_by_partition: Dict[int, List[Dict]] = {}

        require_file_list(evidence_conn, evidence_id)

        # Path patterns from the profile roots of the browsers searched,
        # every browser of the family (#136, #162), and the folders a
        # profiles.ini names (#6). A places.sqlite anywhere else (a copy in a
        # folder named "Firefox backup") is not searched, as in the other
        # Firefox extractors.
        profiles = profiles or ProfileSearch(browsers)
        path_patterns = profiles.like_patterns()
        if not path_patterns:
            # Never reached with the browsers of the family; an empty list
            # would mean no path filter at all
            return {}

        # Query file_list for places.sqlite files
        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=["places.sqlite"],
            path_patterns=path_patterns,
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        if result.is_empty:
            callbacks.on_log("No places.sqlite files found in file_list", "info")
            return {}

        if result.is_multi_partition:
            callbacks.on_log(
                f"Found places.sqlite files on {len(result.partitions_with_matches)} partitions: "
                f"{result.partitions_with_matches}",
                "info"
            )

        # Convert FileListMatch objects to extractor's expected format
        for partition_index, matches in result.matches_by_partition.items():
            files_list = []
            for match in matches:
                # Skip WAL/journal files (shouldn't be returned with filename_patterns=["places.sqlite"])
                if match.file_path.endswith(("-wal", "-shm", "-journal")):
                    continue

                # Detect browser from path
                detected_browser = profiles.browser_of(match.file_path, match.partition_index)
                if detected_browser and detected_browser not in browsers:
                    continue  # Skip if browser not in selection

                profile = profiles.profile_of(match.file_path, match.partition_index)

                file_info = {
                    "logical_path": match.file_path,
                    "browser": detected_browser or "firefox",
                    "profile": profile,
                    "artifact_type": "browser_downloads",
                    "display_name": get_browser_display_name(detected_browser or "firefox"),
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                }
                files_list.append(file_info)

                callbacks.on_log(
                    f"Found {detected_browser or 'firefox'} downloads on partition {partition_index}: "
                    f"{match.file_path}",
                    "info"
                )

            if files_list:
                files_by_partition[partition_index] = files_list

        return files_by_partition

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        run_id: str,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
    ) -> Dict:
        """
        Copy file from evidence to workspace with metadata.

        Filename includes partition index to prevent collisions when same
        browser/profile exists on multiple partitions.
        ``output_names`` holds the names given in this run: a second file
        that would get the same name (the hash is short) gets a numbered copy.
        """
        source_path = file_info["logical_path"]
        browser = file_info["browser"]
        profile = file_info["profile"]
        partition_index = file_info.get("partition_index", 0)

        # Create output filename with partition index and path hash to prevent collisions
        # Path hash ensures uniqueness when same browser/profile exists under different OS users
        safe_profile = profile.replace(" ", "_").replace("/", "_").replace(".", "_")
        path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
        filename = f"{browser}_{safe_profile}_p{partition_index}_{path_hash}_places_downloads.sqlite"
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(filename, 200), source_path)
        filename = dest_path.name

        callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")

        # Read and write file
        read = read_listed_file(evidence_fs, source_path, file_info)
        file_content = read.content
        dest_path.write_bytes(file_content)

        # Calculate hashes
        md5 = hashlib.md5(file_content).hexdigest()
        sha256 = hashlib.sha256(file_content).hexdigest()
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
            "file_size_bytes": size,
            "md5": md5,
            "sha256": sha256,
            "extracted_path": stored_path(dest_path, output_dir),
            "local_filename": filename,
            "browser": browser,
            "profile": profile,
            "logical_path": source_path,
            "artifact_type": "browser_downloads",
            "partition_index": partition_index,
            "fs_type": file_info.get("fs_type"),
            "forensic_path": file_info.get("forensic_path"),
            "companion_files": companion_files,
            **read.record(),
        }

    def _parse_and_insert(
        self,
        db_path: Path,
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        callbacks: ExtractorCallbacks,
        *,
        warning_collector: Optional[ExtractionWarningCollector] = None,
        unread: UnreadParts,
    ) -> Dict[str, int]:
        """
        Parse downloads database and insert records.

        Also cross-posts URLs to unified urls table for analysis. What cannot
        be read is added to ``unread`` and reported; the rest is stored.
        Raises ``PartNotRead`` when no download could be read of a file of
        which something was not read (#233).

        Args:
            db_path: Path to extracted places.sqlite
            file_entry: File metadata from manifest
            run_id: Current run ID
            evidence_id: Evidence ID
            evidence_conn: Database connection
            callbacks: Progress/log interface
            warning_collector: Optional collector for schema warnings
            unread: Takes what of the file could not be read

        Returns:
            Dict with counts: total, complete, dangerous, urls_crossposted
        """
        if not db_path.exists():
            raise FileNotFoundError(f"Downloads database not found: {db_path}")

        browser = file_entry.get("browser", "firefox")
        profile = file_entry.get("profile", "unknown")  # Firefox profiles aren't "Default"
        source_path = file_entry.get("logical_path", "")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        count = 0
        complete_count = 0
        dangerous_count = 0
        url_records = []  # Collect URLs for unified urls table

        downloads = read_all(
            parse_downloads(
                db_path,
                source_file=source_path,
                warning_collector=warning_collector,
                unread=unread,
                callbacks=callbacks,
            ),
            "downloads", unread,
        )
        try:
            unread.raise_if_nothing(downloads)
        except PartNotRead as e:
            if warning_collector:
                warning_collector.add_warning(
                    warning_type="file_corrupt",
                    category="database",
                    severity="error",
                    artifact_type="downloads",
                    source_file=source_path,
                    item_name=str(db_path.name),
                    item_value=str(e),
                )
            # The file is reported by the caller
            raise
        unread.report(callbacks, LOGGER)

        for download in downloads:
            # Build notes with Firefox-specific metadata
            notes_parts = []
            if download.deleted:
                notes_parts.append("deleted=true")
            notes = "; ".join(notes_parts) if notes_parts else None

            insert_browser_download_row(
                evidence_conn,
                evidence_id=evidence_id,
                browser=browser,
                profile=profile,
                run_id=run_id,
                source_path=source_path,
                discovered_by=discovered_by,
                partition_index=file_entry.get("partition_index"),
                fs_type=file_entry.get("fs_type"),
                logical_path=file_entry.get("logical_path"),
                forensic_path=file_entry.get("forensic_path"),
                notes=notes,
                opened=None,  # Firefox doesn't track opened status
                # A JSON text can hold characters SQLite cannot store
                **bindable_record({
                    "url": download.url,
                    "target_path": download.target_path,
                    "filename": download.filename,
                    "start_time_utc": download.start_time_utc,
                    "end_time_utc": download.end_time_utc,
                    "total_bytes": download.total_bytes,
                    "received_bytes": download.received_bytes,
                    "mime_type": download.mime_type,
                    "referrer": download.referrer,
                    "state": download.state,
                    "danger_type": download.danger_type,  # From metaData.reputationCheckVerdict
                }),
            )
            count += 1

            # Track statistics
            if download.state == "complete":
                complete_count += 1
            if download.danger_type:
                dangerous_count += 1

            # Collect URL for unified urls table
            if download.url:
                domain, scheme = domain_and_scheme(download.url)
                url_records.append({
                    "url": download.url,
                    "domain": domain,
                    "scheme": scheme,
                    "discovered_by": discovered_by,
                    "run_id": run_id,
                    "source_path": source_path,
                    "context": f"download:{browser}:{profile}",
                    "first_seen_utc": download.start_time_utc,
                    "content_type": download.mime_type,
                })

            # Also backfill referrer URL if present
            if download.referrer and not download.referrer.startswith(("javascript:", "data:")):
                domain, scheme = domain_and_scheme(download.referrer)
                url_records.append({
                    "url": download.referrer,
                    "domain": domain,
                    "scheme": scheme,
                    "discovered_by": discovered_by,
                    "run_id": run_id,
                    "source_path": source_path,
                    "context": f"download_referrer:{browser}:{profile}",
                    "first_seen_utc": download.start_time_utc,
                })

        # Cross-post URLs to unified urls table for analysis
        urls_crossposted = 0
        if url_records:
            insert_urls(evidence_conn, evidence_id, url_records)
            urls_crossposted = len(url_records)
            LOGGER.debug("Cross-posted %d download URLs to urls table", urls_crossposted)

        if count:
            callbacks.on_log(f"Inserted {count} downloads from {browser} ({complete_count} complete)", "info")

        return {
            "total": count,
            "complete": complete_count,
            "dangerous": dangerous_count,
            "urls_crossposted": urls_crossposted,
        }
