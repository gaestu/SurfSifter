"""
Firefox History Extractor

Extracts browser history from all Firefox-based browsers (Firefox, Firefox ESR, Tor Browser, Firefox forks).
Uses shared patterns from the firefox family module and local parsers.

Features:
- Per-visit record extraction (moz_historyvisits + moz_places)
- PRTime timestamp conversion to ISO 8601
- Multi-partition discovery via file_list
- Schema warning support for unknown tables/columns/visit types
- StatisticsCollector integration
- WAL/journal file copying for SQLite recovery
- Forensic provenance (run_id, source_path, partition context)
- Collision-safe filenames with partition index and path hash

 Changes:
- Added multi-partition support matching Chromium history extractor
- Added schema warning collection via ExtractionWarningCollector
- Fixed file overwrite risk with partition + hash in filenames
- Removed URL deduplication - all visit URLs now inserted
- Moved history parsing to local _parsers.py
- Added _schemas.py for known tables/columns/visit types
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
from ...._shared.sqlite_companions import companion_stored_paths, copy_sqlite_companions
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    open_listed_partition,
    PartitionUnavailable,
    record_skipped_partition,
    abort_on_discovery_error,
)
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.extraction_warnings import ExtractionWarningCollector
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from .._patterns import (
    get_browser_display_name,
    get_all_browsers,
)
from .._profile_search import ProfileSearch, find_profiles
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import PartNotRead, UnreadParts
from ._parsers import (
    parse_history_visits,
    parse_search_queries,
    get_history_stats,
)
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_browser_history_row,
    insert_browser_history_rows,
    insert_browser_inventory,
    insert_urls,
    update_inventory_ingestion_status,
)
from core.database.helpers.browser_search_terms import insert_search_terms
from ...._shared.run_id import run_id_for


LOGGER = get_logger("extractors.browser.firefox.history")


class FirefoxHistoryExtractor(BaseExtractor):
    """
    Extract browser history from Firefox-based browsers.

    Supports: Firefox, Firefox ESR, Tor Browser and the Firefox forks

    Dual-phase workflow:
    - Extraction: Finds places.sqlite files through the file list, copies them to workspace
    - Ingestion: Parses SQLite databases, inserts with forensic fields

    Features:
    - Per-visit record extraction (moz_historyvisits + moz_places)
    - PRTime timestamp conversion to ISO 8601
    - Multi-partition discovery via file_list table
    - Schema warning support for unknown tables/columns
    - StatisticsCollector integration for run tracking
    - WAL/journal file copying for SQLite recovery
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "browser_history",
        "browser_search_terms",
        "urls",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="firefox_history",
            display_name="Firefox History",
            description="Extract browser history from Firefox, Firefox ESR, Tor Browser and Firefox forks",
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
        return case_root / "evidences" / evidence_label / "firefox_history"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Firefox history databases from evidence.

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
        callbacks.on_step("Initializing Firefox history extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting Firefox history extraction (run_id=%s)", run_id)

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
            "schema_version": "2.0.0",  # Bumped for multi-partition support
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

        # Find the history files through the file list (all partitions)
        callbacks.on_step("Scanning for Firefox history databases")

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
                exc, "history databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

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

        callbacks.on_log(f"Found {len(all_history_files)} history file(s) across {len(files_by_partition)} partition(s)")

        if not all_history_files:
            # "partial" stays: a profiles.ini could not be read, so profiles may be missing
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Firefox history files found")
            LOGGER.info("No history files found")
        else:
            callbacks.on_progress(0, len(all_history_files), "Extracting history databases")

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
                                break

                            try:
                                callbacks.on_progress(
                                    file_index + 1, len(all_history_files),
                                    f"Copying {file_info['browser']} history (partition {partition_index})"
                                )

                                extracted = self._extract_file(
                                    fs_to_use, file_info, output_dir, callbacks,
                                    output_names=output_names,
                                    manifest_data=manifest_data,
                                    evidence_conn=evidence_conn,
                                    evidence_id=evidence_id,
                                )
                                extracted["partition_index"] = partition_index
                                manifest_data["files"].append(extracted)
                                file_index += 1

                            except Exception as e:
                                error_msg = f"Failed to extract {file_info['logical_path']}: {e}"
                                LOGGER.error(error_msg, exc_info=True)
                                manifest_data["notes"].append(error_msg)
                                manifest_data["status"] = "partial"
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                                file_index += 1
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [f["logical_path"] for f in partition_files],
                        exc.reason, "history database",
                    )
                    file_index += len(partition_files)

                if callbacks.is_cancelled():
                    break

        # Finish statistics
        if collector:
            status = "success" if manifest_data["status"] in ("ok", "skipped") else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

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

        LOGGER.info(
            "Firefox history extraction complete: %d files from %d partition(s), status=%s",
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
    ) -> Dict[str, int]:
        """
        Parse extracted history databases and ingest into database.

        Workflow:
            1. Read manifest.json
            2. Create warning collector for schema discovery
            3. Register files in browser_cache_inventory
            4. For each history database:
               - Parse SQLite visits table
               - Parse search queries (moz_places_metadata_search_queries, Firefox 75+)
               - Detect unknown tables/columns/visit types
               - Insert into browser_history table
               - Insert all URLs to urls table (no deduplication)
               - Insert search terms to browser_search_terms table
            5. Update inventory status
            6. Flush warnings to database
            7. Return counts
        """
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"urls": 0, "records": 0, "search_terms": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            [*(f.get("extracted_path") for f in files), *companion_stored_paths(files)], output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"urls": 0, "records": 0, "search_terms": 0}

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
                collector.report_ingested(evidence_id, self.metadata.name, records=0, urls=0)
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"urls": 0, "records": 0, "search_terms": 0}

        total_records = 0
        total_urls = 0
        total_search_terms = 0
        failed_files = 0

        callbacks.on_progress(0, len(files), "Parsing history databases")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            callbacks.on_progress(
                i + 1, len(files),
                f"Parsing {file_entry.get('browser', 'unknown')} history"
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
                    artifact_type="history",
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
                unread = UnreadParts(
                    "Firefox History", file_entry.get("logical_path", ""), db_path
                )
                with file_unit(evidence_conn) as unit_conn:
                    records, urls, search_count = self._parse_and_insert(
                        db_path,
                        file_entry,
                        run_id,
                        evidence_id,
                        unit_conn,
                        callbacks,
                        warning_collector=warning_collector,
                        unread=unread,
                    )

                    # Update inventory; a file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        unit_conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        urls_parsed=urls,
                        records_parsed=records,
                        notes=unread.note,
                    )

                total_records += records
                total_urls += urls
                total_search_terms += search_count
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

        # Flush schema warnings to database
        warning_count = warning_collector.flush_to_database(evidence_conn)
        if warning_count > 0:
            callbacks.on_log(f"Recorded {warning_count} schema warnings", "info")

        evidence_conn.commit()

        # Report final statistics
        if collector:
            collector.report_ingested(evidence_id, self.metadata.name, records=total_records, urls=total_urls)
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        if total_search_terms > 0:
            callbacks.on_log(f"Total: {total_search_terms} search terms extracted", "info")

        return {
            "urls": total_urls,
            "records": total_records,
            "search_terms": total_search_terms,
            # The ingestion frame ends a run with failed files "partial"
            "failed_files": failed_files,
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
        Discover Firefox history files across ALL partitions using file_list.

        This method queries the pre-populated file_list table to find places.sqlite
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
            FileListQueryError: If a file list query fails
        """
        count = require_file_list(evidence_conn, evidence_id)

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

        # Firefox stores history in places.sqlite, below the profile roots
        # of the browsers searched, every browser of the family (#136, #162)
        profiles = profiles or ProfileSearch(browsers)
        path_patterns = profiles.like_patterns()
        if not path_patterns:
            # Never reached with the browsers of the family; an empty list
            # would mean no path filter at all
            return {}

        # Query file_list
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
                f"Found places.sqlite files on {len(result.partitions_with_matches)} partitions: {result.partitions_with_matches}",
                "info"
            )

        # Convert FileListMatch objects to extractor's expected format
        files_by_partition: Dict[int, List[Dict]] = {}

        for partition_index, matches in result.matches_by_partition.items():
            files_list = []
            for match in matches:
                # Detect browser from path
                browser = profiles.browser_of(match.file_path, match.partition_index)
                if browser and browser not in browsers:
                    continue  # Skip if browser not in selection

                profile = profiles.profile_of(match.file_path, match.partition_index)

                files_list.append({
                    "logical_path": match.file_path,
                    "browser": browser or "firefox",
                    "profile": profile,
                    "artifact_type": "history",
                    "display_name": get_browser_display_name(browser) if browser else "Mozilla Firefox",
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })

                callbacks.on_log(
                    f"Found {browser or 'firefox'} history on partition {partition_index}: {match.file_path}",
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
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
    ) -> Dict:
        """Copy file from evidence to workspace with metadata.

        ``output_names`` holds the names given in this run: a second file
        that would get the same name (the hash is short) gets a numbered copy.
        The ``-wal``, ``-journal`` and ``-shm`` files of a database go beside
        its copy (#151); one that the file list has and that cannot be copied
        is recorded in ``manifest_data``.
        """
        source_path = file_info["logical_path"]
        browser = file_info["browser"]
        profile = file_info.get("profile") or "Unknown"
        partition_index = file_info.get("partition_index", 0)

        # Create output filename with partition suffix and mini-hash to prevent collision
        # Mini-hash: first 8 chars of SHA256 of source path, ensures uniqueness for
        # same browser/profile in different locations (e.g., dual-boot, portable installs)
        # Format: {browser}_{profile}_p{partition}_{mini_hash}_places.sqlite
        safe_profile = profile.replace(" ", "_").replace("/", "_").replace(".", "_")
        path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
        filename = f"{browser}_{safe_profile}_p{partition_index}_{path_hash}_places.sqlite"
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(filename, 200), source_path)

        callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")

        # Read and write file
        read = read_listed_file(evidence_fs, source_path, file_info)
        file_content = read.content
        dest_path.write_bytes(file_content)

        # Calculate hashes
        md5 = hashlib.md5(file_content).hexdigest()
        sha256 = hashlib.sha256(file_content).hexdigest()
        size = len(file_content)

        # Get filesystem type
        fs_type = getattr(evidence_fs, "fs_type", "unknown")
        if not isinstance(fs_type, str):
            fs_type = "unknown"

        # The journal files of the database, beside its copy (#151)
        companion_files = copy_sqlite_companions(
            evidence_fs, source_path, dest_path, output_dir,
            output_names=output_names, partition_index=partition_index,
            manifest_data=manifest_data, callbacks=callbacks,
            evidence_conn=evidence_conn, evidence_id=evidence_id,
        )

        return {
            "copy_status": "ok",
            "size_bytes": size,
            "file_size_bytes": size,
            "md5": md5,
            "sha256": sha256,
            "extracted_path": stored_path(dest_path, output_dir),
            "browser": browser,
            "profile": profile,
            "logical_path": source_path,
            "artifact_type": "history",
            "partition_index": partition_index,
            "fs_type": fs_type,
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
    ) -> tuple[int, int, int]:
        """
        Parse history database and insert records.

        The visits, the typed input and the search queries are parts of the
        file that are read independently (#233). What cannot be read is added
        to ``unread`` and reported; the rest is stored. When neither a visit
        nor a search query was read, ``PartNotRead`` is raised with all
        reasons.

        Returns:
            Tuple of (records_count, urls_count, search_terms_count)
        """
        if not db_path.exists():
            raise FileNotFoundError(f"History database not found: {db_path}")

        browser = file_entry.get("browser", "firefox")
        profile = file_entry.get("profile", "Unknown")
        source_path = file_entry.get("logical_path", "")
        partition_index = file_entry.get("partition_index")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        records = []
        url_records = []
        search_term_records = []

        try:
            for visit in parse_history_visits(
                db_path, warning_collector=warning_collector, unread=unread
            ):
                # Build enhanced notes with all forensic metadata
                notes_data = {
                    "prtime_raw": visit.visit_date_raw,
                    "visit_type": visit.visit_type,
                    "visit_type_label": visit.visit_type_label,
                    "frecency": visit.frecency,
                    "hidden": visit.hidden,
                }
                if visit.typed_input:
                    notes_data["typed_input"] = visit.typed_input
                if visit.from_visit:
                    notes_data["from_visit"] = visit.from_visit

                records.append({
                    "browser": browser,
                    "url": visit.url,
                    "title": visit.title,
                    "visit_time_utc": visit.visit_time_utc,
                    "visit_count": visit.visit_count,
                    "typed_count": visit.typed,
                    "profile": profile,
                    "run_id": run_id,
                    "evidence_id": evidence_id,
                    "source_path": source_path,
                    "discovered_by": discovered_by,
                    "partition_index": partition_index,
                    "notes": json.dumps(notes_data),
                })

                # Build URL record for each visit (no deduplication)
                # Extract domain and scheme from URL
                domain = None
                scheme = None
                try:
                    from urllib.parse import urlparse
                    parsed = urlparse(visit.url)
                    scheme = parsed.scheme or None
                    domain = parsed.netloc or None
                except Exception:
                    pass

                url_records.append({
                    "url": visit.url,
                    "domain": domain,
                    "scheme": scheme,
                    "discovered_by": discovered_by,
                    "first_seen_utc": visit.visit_time_utc,
                    "last_seen_utc": visit.visit_time_utc,
                    "source_path": source_path,
                    "run_id": run_id,
                    "notes": json.dumps({
                        "browser": browser,
                        "profile": profile,
                        "title": visit.title,
                        "visit_type": visit.visit_type_label,
                    }),
                })

        except PartNotRead as error:
            unread.add("visits", error)

        # Parse search terms (Firefox 75+ metadata tables)
        try:
            for query in parse_search_queries(
                db_path, warning_collector=warning_collector, unread=unread
            ):
                search_term_records.append({
                    "evidence_id": evidence_id,
                    "term": query.term,
                    "normalized_term": query.normalized_term,
                    "url": query.url,
                    "browser": browser,
                    "profile": profile,
                    "search_engine": None,  # Firefox doesn't track which engine
                    "search_time_utc": query.search_time_utc,
                    "source_path": source_path,
                    "discovered_by": discovered_by,
                    "run_id": run_id,
                    "partition_index": partition_index,
                    "logical_path": source_path,
                    "notes": json.dumps({
                        "title": query.title,
                        "total_view_time_ms": query.total_view_time_ms,
                        "typing_time_ms": query.typing_time_ms,
                        "key_presses": query.key_presses,
                        "search_query_id": query.search_query_id,
                    }),
                })
        except PartNotRead as error:
            unread.add("search queries", error)

        unread.raise_if_nothing(records, search_term_records)
        unread.report(callbacks, LOGGER)

        # Batch insert to browser_history table (per-visit records)
        if records:
            insert_browser_history_rows(evidence_conn, evidence_id, records)
            callbacks.on_log(f"Inserted {len(records)} history records from {browser}", "info")

        # Insert all URLs to urls table (no deduplication - one per visit)
        if url_records:
            insert_urls(evidence_conn, evidence_id, url_records)
            callbacks.on_log(f"Inserted {len(url_records)} URLs to urls table", "info")

        # Batch insert search terms
        if search_term_records:
            insert_search_terms(evidence_conn, evidence_id, search_term_records)
            callbacks.on_log(f"Inserted {len(search_term_records)} search terms from {browser}", "info")

        return len(records), len(url_records), len(search_term_records)
