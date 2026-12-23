"""
Chromium Bookmarks Extractor

Extracts browser bookmarks from all Chromium-based browsers (Chrome, Edge, Brave, Opera).
Uses local parser with schema discovery support.

Features:
- Chromium-only (Firefox/Safari excluded - use FirefoxBookmarksExtractor)
- JSON format parsing with recursive folder traversal
- Folder hierarchy path reconstruction
- Schema warning support for unknown JSON keys/types
- StatisticsCollector integration for run tracking

Bookmark Schema:
- id, name, url (None for folders)
- date_added, date_modified, date_last_used (WebKit timestamps)
- bookmark_type (url or folder)
- folder_path (e.g., "Bookmarks Bar/Tech/Dev")
- guid (unique identifier)

Added schema warning support for unknown keys detection
Initial release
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
from ...._shared.extraction_warnings import ExtractionWarningCollector
from ...._shared.listed_file_read import read_listed_file
from .._patterns import (
    CHROMIUM_BROWSERS,
    get_patterns,
    get_artifact_patterns,
    get_browser_display_name,
    get_all_browsers,
)
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_json import load_json_object
from extractors._shared.unread_parts import UnreadParts
from .._parsers import (
    extract_profile_from_path,
    detect_browser_from_path,
)
from .._embedded_discovery import (
    discover_artifacts_with_embedded_roots,
    EmbeddedRootPathIndex,
)
# Local parser with schema warning support
from ._parser import parse_bookmarks_json, get_bookmark_stats

from core.database import (
    insert_bookmark_row,
    insert_browser_inventory,
    insert_urls,
    update_inventory_ingestion_status,
)
from core.database.helpers.sql_utils import bindable_record
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector
from ...._shared.run_id import run_id_for
from ...._shared.urls import domain_and_scheme

LOGGER = get_logger("extractors.browser.chromium.bookmarks")


class ChromiumBookmarksExtractor(BaseExtractor):
    """
    Extract bookmark files from Chromium-based browsers.

    Supports Chrome, Edge, Brave, Opera. All use identical JSON format.
    Firefox and Safari are handled by separate family extractors.

    Dual-phase workflow:
    - Extraction: Finds the files through the file list, copies Bookmarks JSON files to workspace
    - Ingestion: Parses JSON files, inserts with forensic fields

    Features:
    - Recursive folder structure parsing
    - Folder path reconstruction
    - WebKit timestamp conversion to ISO 8601
    - StatisticsCollector integration for run tracking
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("bookmarks", "urls", "browser_cache_inventory", "extraction_warnings")

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="chromium_bookmarks",
            display_name="Chromium Bookmarks",
            description="Extract browser bookmarks from Chrome, Edge, Brave, Opera",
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
        return case_root / "evidences" / evidence_label / "chromium_bookmarks"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Chromium bookmark files from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for Chromium bookmark files
            3. Copy matching files to output_dir/
            4. Calculate hashes, collect E01 context
            5. Write manifest.json
        """
        callbacks.on_step("Initializing Chromium bookmarks extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting Chromium bookmarks extraction (run_id=%s)", run_id)

        # Create output directory
        output_dir.mkdir(parents=True, exist_ok=True)

        # Get configuration
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")

        # Start statistics tracking
        stats_collector = StatisticsCollector.instance()
        if stats_collector:
            stats_collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Initialize manifest
        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "status": "ok",
            "notes": [],
        }

        # Every browser of the family: a run has no options (#162)
        browsers = get_all_browsers()
        evidence_conn = config.get("evidence_conn")

        # Find the bookmark files through the file list, the only source (#91)
        callbacks.on_step("Scanning for Chromium bookmark files")
        discovery_notes: List[str] = []
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, browsers, callbacks,
                discovery_notes=discovery_notes,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "bookmark files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats_collector,
            )
        # Embedded roots the search left out make the run partial (#109)
        record_discovery_notes(manifest_data, callbacks, discovery_notes)

        bookmark_files: List[tuple] = []
        for partition_files in files_by_partition.values():
            bookmark_files.extend(partition_files)

        # Report discovered files
        if stats_collector:
            stats_collector.report_discovered(evidence_id, self.metadata.name, files=len(bookmark_files))

        callbacks.on_log(f"Found {len(bookmark_files)} bookmark file(s)")

        # Extract each file
        file_index = 0
        # Every file is read from the partition the file list gives for it;
        # a partition that cannot be read is skipped (#79, #90, #111)
        # The names of the copies of this run: two files never share one
        output_names = OutputNames(output_dir, own_names=["manifest.json"])
        for partition_index, partition_files in files_by_partition.items():
            try:
                with open_listed_partition(evidence_fs, partition_index) as partition_fs:
                    for source_path, browser, row in partition_files:
                        if callbacks.is_cancelled():
                            manifest_data["status"] = "cancelled"
                            manifest_data["notes"].append("Extraction cancelled by user")
                            break

                        file_index += 1
                        callbacks.on_progress(file_index, len(bookmark_files), f"Extracting {source_path}")

                        try:
                            file_info = self._extract_file(
                                partition_fs,
                                source_path,
                                output_dir,
                                browser,
                                run_id,
                                partition_index=partition_index,
                                output_names=output_names,
                                row=row,
                            )
                            manifest_data["files"].append(file_info)
                        except Exception as e:
                            record_failed_copy(
                                manifest_data, callbacks, source_path, partition_index, e,
                            )
                            if stats_collector:
                                stats_collector.report_failed(evidence_id, self.metadata.name, files=1)
            except PartitionUnavailable as exc:
                record_skipped_partition(
                    manifest_data, callbacks, partition_index,
                    [source_path for source_path, _browser, _row in partition_files],
                    exc.reason, "bookmark file",
                )
                file_index += len(partition_files)

        # Finish statistics
        if stats_collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            stats_collector.finish_run(evidence_id, self.metadata.name, status=status)

        # Write manifest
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
        Ingest extracted bookmark files into evidence database.

        Workflow:
            1. Load manifest.json
            2. Create warning collector for schema discovery
            3. For each extracted file:
               - Parse JSON file with warning collector
               - Insert bookmarks with forensic context
            4. Flush warnings to database
            5. Return summary statistics
        """
        callbacks.on_step("Loading manifest")

        manifest_path = output_dir / "manifest.json"
        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id", "unknown")
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            (f.get("local_filename") for f in manifest_data.get("files", [])), output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"bookmarks": 0, "urls": 0, "folders": 0, "failed_files": 0, "warnings": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Continue statistics tracking
        stats_collector = StatisticsCollector.instance()
        if stats_collector:
            stats_collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        total_bookmarks = 0
        total_urls = 0
        total_folders = 0
        failed_files = 0

        files = manifest_data.get("files", [])

        try:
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
                        artifact_type="bookmarks",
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
                    unread = UnreadParts("Chromium Bookmarks", source_path, local_path)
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
                            records_parsed=counts["total"],
                            notes=unread.note,
                        )
                    total_bookmarks += counts["total"]
                    total_urls += counts["urls"]
                    total_folders += counts["folders"]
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
        finally:
            # Always flush warnings to database, even on error
            warning_count = warning_collector.flush_to_database(evidence_conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)

        # Report ingestion stats
        if stats_collector:
            stats_collector.report_ingested(
                evidence_id, self.metadata.name,
                records=total_bookmarks,
                bookmarks=total_urls,
            )
            if failed_files:
                stats_collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            stats_collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Ingestion complete")

        return {
            "bookmarks": total_bookmarks,
            "urls": total_urls,
            "folders": total_folders,
            "failed_files": failed_files,
            "warnings": warning_count,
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

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        discovery_notes: Optional[List[str]] = None,
    ) -> Dict[Optional[int], List[tuple]]:
        """
        Discover bookmark files across all partitions via file_list.

        The file list is the only source: no filesystem is searched.

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file_list query failed
        """
        count = require_file_list(evidence_conn, evidence_id)

        path_patterns = set()
        for browser in browsers:
            if browser not in CHROMIUM_BROWSERS:
                continue
            for pattern in get_artifact_patterns(browser, "bookmarks"):
                path_patterns.add(glob_to_sql_like(pattern))

        if not path_patterns:
            return {}

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")
        result, embedded_roots = discover_artifacts_with_embedded_roots(
            evidence_conn,
            evidence_id,
            artifact="bookmarks",
            callbacks=callbacks,
            filename_patterns=["Bookmarks"],
            path_patterns=sorted(path_patterns),
        )
        if discovery_notes is not None:
            # Embedded roots left out of the search (#109)
            discovery_notes.extend(result.notes)

        files_by_partition: Dict[Optional[int], List[tuple]] = {}
        # Root paths per partition, normalised once (#130)
        root_paths = EmbeddedRootPathIndex(embedded_roots)
        for partition_index, matches in result.matches_by_partition.items():
            files_by_partition.setdefault(partition_index, [])
            embedded_paths = root_paths.for_partition(partition_index)

            for match in matches:
                browser = detect_browser_from_path(match.file_path, embedded_roots=embedded_paths)
                if browser and browser not in browsers and browser != "chromium_embedded":
                    continue
                # The match goes with the path: the file is read by the
                # metadata address of its row (#227)
                files_by_partition[partition_index].append((match.file_path, browser or "chromium", match))

        return files_by_partition

    def _extract_file(
        self,
        evidence_fs,
        source_path: str,
        output_dir: Path,
        browser: str,
        run_id: str,
        partition_index: Optional[int] = None,
        output_names: Optional[OutputNames] = None,
        row: Any = None,
    ) -> Dict[str, Any]:
        """
        Extract a single bookmark file from evidence.

        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy. ``row`` is the file list match of
        the file (see ``listed_file_read``); without it the file is read by
        its path.

        Returns:
            File info dict for manifest
        """
        # Generate safe local filename
        flat_path = source_path.replace("/", "_").replace("\\", "_")
        partition_prefix = f"p{partition_index}_" if partition_index is not None else ""
        # One usable file name (a long path is cut and gets a hash of the
        # whole name). Two paths that give the same name ("a/b_c", "a_b/c")
        # get numbered copies.
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        local_path = output_names.unique(
            safe_name(f"{partition_prefix}{browser}_{flat_path}", 200), source_path,
        )
        local_filename = local_path.name

        # Copy file from evidence, by the metadata address of its row (#227)
        read = read_listed_file(evidence_fs, source_path, row)
        content = read.content
        local_path.write_bytes(content)

        # Calculate hash
        md5_hash = hashlib.md5(content).hexdigest()
        sha256_hash = hashlib.sha256(content).hexdigest()

        # Get profile from path
        profile = extract_profile_from_path(source_path) or "Default"

        return {
            "source_path": source_path,
            "local_filename": local_filename,
            "browser": browser,
            "profile": profile,
            "md5": md5_hash,
            "sha256": sha256_hash,
            "size_bytes": len(content),
            "extracted_at": datetime.now(timezone.utc).isoformat(),
            "partition_index": partition_index,
            **read.record(),
        }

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
        Ingest a single bookmark JSON file.

        What cannot be read is added to ``unread`` and reported; the rest is
        stored. Raises ``PartNotRead`` when no bookmark could be read of a
        file of which something was not read (#233).

        Args:
            local_path: Path to extracted Bookmarks JSON file
            evidence_conn: Database connection
            evidence_id: Evidence ID
            file_info: File metadata from manifest
            run_id: Extraction run ID
            callbacks: Extractor callbacks
            warning_collector: Optional warning collector for schema discovery
            unread: Takes what of the file could not be read

        Returns:
            Dict with counts: total, urls, folders, urls_table
        """
        browser = file_info.get("browser", "unknown")
        profile = file_info.get("profile", "Default")
        source_path = file_info.get("source_path", "")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        # Parse JSON with error handling for warnings
        try:
            data = load_json_object(local_path, errors="strict")
        except json.JSONDecodeError as e:
            # Report JSON parse error to warning collector
            if warning_collector:
                warning_collector.add_json_parse_error(
                    filename=source_path or local_path.name,
                    error=str(e),
                )
            raise  # Re-raise to be handled by caller

        counts = {"total": 0, "urls": 0, "folders": 0, "urls_table": 0}
        url_records = []  # Collect URLs for unified urls table

        # Parse bookmarks with schema discovery. Each one is stored when it is
        # read: every folder has its whole path as a text of its own, and all
        # of them together can be a thousand times the size of the file
        for bookmark in parse_bookmarks_json(
            data, warning_collector=warning_collector, source_file=source_path, unread=unread
        ):
            insert_bookmark_row(
                evidence_conn,
                evidence_id=evidence_id,
                browser=browser,
                profile=profile,
                source_path=source_path,
                discovered_by=discovered_by,
                run_id=run_id,
                # A JSON text can hold characters SQLite cannot store
                **bindable_record({
                    "url": bookmark.url or "",  # Folders have no URL, use empty string
                    "title": bookmark.name,
                    "date_added_utc": bookmark.date_added_iso,
                    "date_modified_utc": bookmark.date_modified_iso,
                    "bookmark_type": bookmark.bookmark_type,
                    "folder_path": bookmark.folder_path,
                    "guid": bookmark.guid,
                }),
            )
            counts["total"] += 1
            if bookmark.bookmark_type == "folder":
                counts["folders"] += 1
                continue
            if bookmark.bookmark_type == "url":
                counts["urls"] += 1
            # Collect URL for unified urls table
            if bookmark.url and not bookmark.url.startswith(("javascript:", "data:")):
                domain, scheme = domain_and_scheme(bookmark.url)
                url_records.append(bindable_record({
                    "url": bookmark.url,
                    "domain": domain,
                    "scheme": scheme,
                    "discovered_by": discovered_by,
                    "run_id": run_id,
                    "source_path": source_path,
                    "context": f"bookmark:{browser}:{profile}",
                    "first_seen_utc": bookmark.date_added_iso,
                }))

        unread.raise_if_nothing(counts["total"])
        unread.report(callbacks, LOGGER)

        # Cross-post URLs to unified urls table for analysis
        if url_records:
            insert_urls(evidence_conn, evidence_id, url_records)
            counts["urls_table"] = len(url_records)
            LOGGER.debug("Cross-posted %d bookmark URLs to urls table", len(url_records))

        return counts
