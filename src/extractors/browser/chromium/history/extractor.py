"""
Chromium History Extractor

Extracts browser history from all Chromium-based browsers (Chrome, Edge, Brave, Opera).
Uses shared patterns and parsers from the chromium family module.

Features:
- Per-visit record extraction (visits table, not just URLs)
- Keyword search terms extraction (keyword_search_terms table, )
- WebKit timestamp conversion to ISO 8601
- Transition type decoding (raw + human-readable, )
- StatisticsCollector integration
- WAL/journal file copying for SQLite recovery
- Forensic provenance (run_id, source_path, partition context)
- Multi-partition discovery - scans all partitions via file_list
- Schema warning support - detects unknown tables/columns/transitions
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List, Set

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.timestamps import webkit_to_iso
from ...._shared.sqlite_helpers import safe_sqlite_connect, SQLiteReadError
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
    FileListDiscoveryResult,
    glob_to_sql_like,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_discovery_notes,
    record_skipped_partition,
)
from ...._shared.sqlite_companions import companion_stored_paths, copy_sqlite_companions
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.extraction_warnings import (
    ExtractionWarningCollector,
    discover_unknown_tables,
    discover_unknown_columns,
    track_unknown_values,
)
from .._patterns import (
    CHROMIUM_BROWSERS,
    get_artifact_patterns,
    get_browser_display_name,
    get_all_browsers,
)
from .._embedded_discovery import (
    discover_artifacts_with_embedded_roots,
    EmbeddedRootPathIndex,
)
from extractors._shared.file_unit import file_unit
from .._parsers import (
    parse_history_visits,
    parse_keyword_search_terms,
    extract_profile_from_path,
    detect_browser_from_path,
    get_history_stats,
)
from ._parser import HistoryTableNotRead
from ._schemas import (
    KNOWN_HISTORY_TABLES,
    HISTORY_TABLE_PATTERNS,
    KNOWN_VISITS_COLUMNS,
    TRANSITION_CORE_TYPES,
    decode_page_end_reason,
    decode_transition_type,
    get_transition_core_name,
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


LOGGER = get_logger("extractors.browser.chromium.history")


class ChromiumHistoryExtractor(BaseExtractor):
    """
    Extract browser history from Chromium-based browsers.

    Supports: Chrome, Edge, Brave, Opera

    Dual-phase workflow:
    - Extraction: Finds the files through the file list, copies History files to workspace
    - Ingestion: Parses SQLite databases, inserts with forensic fields

    Features:
    - Per-visit record extraction (not just URL aggregates)
    - Keyword search terms extraction (omnibox queries)
    - WebKit timestamp conversion to ISO 8601
    - Transition type decoding (raw + human-readable)
    - StatisticsCollector integration for run tracking
    - WAL/journal file copying for SQLite recovery
    - Schema warning support for unknown tables/columns/transitions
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
            name="chromium_history",
            display_name="Chromium History",
            description="Extract browser history and search terms from Chrome, Edge, Brave, Opera",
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
        return case_root / "evidences" / evidence_label / "chromium_history"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Chromium history databases from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for Chromium history files (all partitions via file_list)
            3. Copy matching files to output_dir/
            4. Calculate hashes, collect E01 context
            5. Write manifest.json

        Multi-partition support:
            Uses file_list discovery to
            find History files across ALL partitions, not just the main partition.
            This captures browser artifacts from dual-boot systems, portable apps,
            and old OS installations.
        """
        callbacks.on_step("Initializing Chromium history extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting Chromium history extraction (run_id=%s)", run_id)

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

        # Find the history files through the file list, the only source (#91)
        callbacks.on_step("Scanning for Chromium history databases")

        discovery_notes: List[str] = []
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, browsers, callbacks,
                discovery_notes=discovery_notes,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "history databases", manifest_data, output_dir, callbacks,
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

        callbacks.on_log(f"Found {len(all_history_files)} history file(s) across {len(files_by_partition)} partition(s)")

        if not all_history_files:
            LOGGER.info("No history files found")
        else:
            callbacks.on_progress(0, len(all_history_files), "Extracting history databases")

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
                        exc.reason, "history database",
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
            "Chromium history extraction complete: %d files from %d partition(s), status=%s",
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
               - Parse keyword_search_terms table
               - Insert into browser_history and browser_search_terms tables
               - Detect unknown tables/columns/transitions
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
                collector.report_ingested(
                    evidence_id, self.metadata.name,
                    records=0,
                    urls=0,
                )
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"urls": 0, "records": 0, "search_terms": 0}

        total_records = 0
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

                # Parse and insert records; a file that fails leaves no row
                not_read: List[str] = []
                with file_unit(evidence_conn) as conn:
                    records, search_count = self._parse_and_insert(
                        db_path,
                        file_entry,
                        run_id,
                        evidence_id,
                        conn,
                        callbacks,
                        warning_collector=warning_collector,
                        not_read=not_read,
                    )

                    # Update inventory; a file read in part is not "ok" (#208)
                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status="partial" if not_read else "ok",
                        urls_parsed=records,
                        records_parsed=records,
                        notes="; ".join(not_read) or None,
                    )

                total_records += records
                total_search_terms += search_count
                if not_read:
                    # Counted once as failed, so that the run is not a plain success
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
            collector.report_ingested(
                evidence_id, self.metadata.name,
                records=total_records,
                urls=total_records,
            )
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        return {
            "urls": total_records,
            "records": total_records,
            "search_terms": total_search_terms,
            # The ingestion frame ends a run with failed files "partial" (#208)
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
        discovery_notes: Optional[List[str]] = None,
    ) -> Dict[int, List[Dict]]:
        """
        Discover Chromium history files across ALL partitions using file_list.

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

        # Build path patterns for file_list query from canonical browser patterns.
        path_patterns = set()
        for browser in browsers:
            if browser not in CHROMIUM_BROWSERS:
                continue
            patterns = get_artifact_patterns(browser, "history")
            for pattern in patterns:
                path_patterns.add(glob_to_sql_like(pattern))

        result, embedded_roots = discover_artifacts_with_embedded_roots(
            evidence_conn,
            evidence_id,
            artifact="history",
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
                    "artifact_type": "history",
                    "display_name": display_name,
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })

                callbacks.on_log(
                    f"Found {browser or 'chromium'} history on partition {partition_index}: {match.file_path}",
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

        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy. The ``-wal``, ``-journal`` and
        ``-shm`` files go beside the copy (#151); one that the file list has
        and that cannot be copied is recorded in ``manifest_data``.
        """
        source_path = file_info["logical_path"]
        browser = file_info["browser"]
        profile = file_info.get("profile") or "Unknown"
        partition_index = file_info.get("partition_index", 0)

        # Create output filename with partition suffix and mini-hash to prevent collision
        # Mini-hash: first 8 chars of SHA256 of source path, ensures uniqueness for
        # same browser/profile in different locations (e.g., dual-boot, portable installs)
        # Format: {browser}_{profile}_p{partition}_{mini_hash}_History
        safe_profile = profile.replace(" ", "_").replace("/", "_")
        path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
        filename = f"{browser}_{safe_profile}_p{partition_index}_{path_hash}_History"
        # The hash is short: two paths with the same hash get numbered copies
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(filename, 200), source_path)

        callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")

        # Read and write file, by the metadata address of its row (#227)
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
            "size_bytes": size,
            "file_size_bytes": size,
            "md5": md5,
            "sha256": sha256,
            "extracted_path": stored_path(dest_path, output_dir),
            "browser": browser,
            "profile": profile,
            "logical_path": source_path,
            "artifact_type": "history",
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
        not_read: Optional[List[str]] = None,
    ) -> tuple[int, int]:
        """
        Parse history database and insert records.

        The visits and the search terms are two parts of the file (#208).
        A part that cannot be read (``HistoryTableNotRead``) keeps none of
        its rows; the other part is stored. When one of the two parts is
        not read, ``processing.log`` and the log of the run get a warning
        that names the file in the evidence and its copy, and
        "<part> not read: <reason>" is added to ``not_read``. When neither
        part could be read, ``SQLiteReadError`` is raised with both reasons
        and nothing is stored.

        Returns:
            Tuple of (history_record_count, search_term_count)
        """
        if not db_path.exists():
            raise FileNotFoundError(f"History database not found: {db_path}")

        browser = file_entry.get("browser", "unknown")
        profile = file_entry.get("profile", "Default")
        source_path = file_entry.get("logical_path", "")
        partition_index = file_entry.get("partition_index")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        records = []
        search_term_records = []
        found_transitions: Set[int] = set()
        # The parts of the file that could not be read: (part, reason)
        unread: List[tuple[str, str]] = []

        try:
            with safe_sqlite_connect(db_path, callbacks=callbacks) as conn:
                # Discover unknown tables (schema warnings)
                if warning_collector:
                    unknown_tables = discover_unknown_tables(
                        conn, KNOWN_HISTORY_TABLES, HISTORY_TABLE_PATTERNS
                    )
                    for table_info in unknown_tables:
                        warning_collector.add_unknown_table(
                            table_name=table_info["name"],
                            columns=table_info["columns"],
                            source_file=source_path,
                            artifact_type="history",
                        )

                # Parse history visits. A part of the file that cannot be
                # read keeps none of its rows; the other part is stored (#208)
                visit_records = []
                try:
                    for visit in parse_history_visits(conn):
                        # Decode transition type
                        transition_name = decode_transition_type(visit.transition)
                        found_transitions.add(visit.transition)

                        visit_records.append({
                            "browser": browser,
                            "url": visit.url,
                            "title": visit.title,
                            "visit_time_utc": visit.visit_time_iso,
                            "visit_count": visit.visit_count,
                            "typed_count": visit.typed_count,
                            "profile": profile,
                            "run_id": run_id,
                            "source_path": source_path,
                            "discovered_by": discovered_by,
                            "partition_index": partition_index,
                            # Forensic visit metadata
                            "transition_type": visit.transition,
                            "transition_type_name": transition_name,  #
                            "from_visit": visit.from_visit,
                            "visit_duration_ms": visit.visit_duration_ms,
                            "hidden": 1 if visit.hidden else 0,
                            "chromium_visit_id": visit.visit_id,
                            "chromium_url_id": visit.url_id,
                            # context_annotations of the visit (#9)
                            "foreground_duration_ms": visit.foreground_duration_ms,
                            "page_end_reason": visit.page_end_reason,
                            "page_end_reason_name": decode_page_end_reason(visit.page_end_reason),
                        })
                except HistoryTableNotRead as exc:
                    unread.append(("visits", str(exc)))
                    found_transitions.clear()
                else:
                    records = visit_records

                # Parse keyword search terms
                term_records = []
                try:
                    for term in parse_keyword_search_terms(conn):
                        term_records.append({
                            "term": term.term,
                            "normalized_term": term.normalized_term,
                            "url": term.url,
                            "browser": browser,
                            "profile": profile,
                            "search_time_utc": term.search_time_iso,
                            "source_path": source_path,
                            "discovered_by": discovered_by,
                            "run_id": run_id,
                            "partition_index": partition_index,
                            "chromium_keyword_id": term.keyword_id,
                            "chromium_url_id": term.url_id,
                        })
                except HistoryTableNotRead as exc:
                    unread.append(("search terms", str(exc)))
                else:
                    search_term_records = term_records

                # Track unknown transition types
                if warning_collector and found_transitions:
                    unknown_transitions = track_unknown_values(
                        known_mapping=TRANSITION_CORE_TYPES,
                        found_values={t & 0xFF for t in found_transitions},  # Core type only
                    )
                    for unknown_type in unknown_transitions:
                        warning_collector.add_unknown_enum_value(
                            enum_name="transition_type",
                            value=unknown_type,
                            source_file=source_path,
                            artifact_type="history",
                        )

        except SQLiteReadError as e:
            # Reported by the caller as a file that could not be ingested
            raise SQLiteReadError(f"Failed to read history database {db_path.name}: {e}") from e

        reasons = [f"{part} not read: {reason}" for part, reason in unread]
        if len(unread) == 2:
            # Neither part could be read: the caller reports the file as one
            # that could not be ingested
            raise SQLiteReadError("; ".join(reasons))
        for reason in reasons:
            message = f"Chromium History {source_path} (copy {db_path}): {reason}"
            LOGGER.warning("%s", message)
            callbacks.on_log(message, "warning")
        if not_read is not None:
            not_read.extend(reasons)

        # Batch insert to browser_history table (per-visit records)
        if records:
            insert_browser_history_rows(evidence_conn, evidence_id, records)
            callbacks.on_log(f"Inserted {len(records)} history records from {browser}", "info")

            # Also insert each visit to urls table as distinct forensic event
            # No longer aggregating - each visit preserves its timestamp
            # for timeline reconstruction. Aggregation done at query/report time.
            url_records = []
            for record in records:
                url = record["url"]
                visit_time = record.get("visit_time_utc")

                # Extract domain and scheme from URL
                domain = None
                scheme = None
                try:
                    from urllib.parse import urlparse
                    parsed = urlparse(url)
                    scheme = parsed.scheme or None
                    domain = parsed.netloc or None
                except Exception:
                    pass

                url_records.append({
                    "url": url,
                    "domain": domain,
                    "scheme": scheme,
                    "discovered_by": discovered_by,
                    "first_seen_utc": visit_time,
                    "source_path": source_path,
                    "run_id": run_id,
                    "notes": json.dumps({
                        "browser": browser,
                        "profile": profile,
                        "title": record.get("title"),
                    }),
                })

            if url_records:
                insert_urls(evidence_conn, evidence_id, url_records)
                callbacks.on_log(f"Inserted {len(url_records)} URL events to urls table", "info")

        # Insert search terms
        if search_term_records:
            insert_search_terms(evidence_conn, evidence_id, search_term_records)
            callbacks.on_log(f"Inserted {len(search_term_records)} search terms from {browser}", "info")

        return len(records), len(search_term_records)
