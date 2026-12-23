"""Firefox Extensions Extractor

Extracts and analyzes browser extensions from Firefox-based browsers
with permission risk classification and known extension matching.

Supported Browsers:
- Firefox (standard release)
- Firefox ESR (Extended Support Release)
- Tor Browser
- The Firefox forks of FIREFOX_BROWSERS in _patterns.py (Waterfox, LibreWolf, ...)

Features:
- Extension metadata extraction from extensions.json (primary source)
- Additional metadata from addons.json (AMO metadata, icons, etc.)
- XPI extension archive extraction for code analysis
- Multi-partition support for forensic completeness
- Disabled/staged add-on detection
- Permission risk classification (low/medium/high/critical)
- Known extension reference list matching
- Addon signing state tracking
- Schema warning support for unknown JSON fields
- StatisticsCollector integration (with None guards for headless/test mode)
- ELT pattern: Files are copied to workspace before parsing
- One row per extension and profile folder: the same extension in two folders
  or on two partitions gives two rows, whatever the profiles are named (#246)

Data Sources:
- extensions.json (primary - contains all installed extensions)
- addons.json (supplementary - AMO metadata, update URLs, icons)
- *.xpi files (extension archives for code analysis)

Architecture (ELT Pattern):
- Extract: Copy extensions.json, addons.json, and XPI files to output_dir
- Transform: Parse JSON files from disk during ingestion
- Load: Insert parsed extension metadata into database

Module Structure:
- _schemas.py: Known JSON keys, addon types, signed states
- _parsers.py: JSON parsing with schema warning support
- extractor.py: Main orchestrator (this file)
"""

from __future__ import annotations

import hashlib
import json
import posixpath
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List, Tuple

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
from .._patterns import (
    FIREFOX_BROWSERS,
)
from .._profile_search import ProfileSearch, find_profiles
from core.database.helpers.sql_utils import bindable_record, bindable_value
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector

# Import shared utilities
from ...._shared.risk_classifier import calculate_risk_level
from ...._shared.known_extensions import load_known_extensions, match_known_extension
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
    abort_on_discovery_error,
)
from ...._shared.file_unit import file_unit
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.unread_parts import UnreadParts

# Import local modules
from ._schemas import (
    MAX_SAFE_PROFILE_LENGTH,
    is_unsigned_or_broken,
)
from ._parsers import (
    parse_extensions_json,
    parse_addons_json,
)

# Import warning support
from extractors._shared.extraction_warnings import WARNINGS_PER_FILE, ExtractionWarningCollector
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.firefox.extensions")


class FirefoxExtensionsExtractor(BaseExtractor):
    """
    Extract Firefox browser extension inventory from evidence images.

    Supports: Firefox, Firefox ESR, Tor Browser and the Firefox forks.
    (Browsers defined in FIREFOX_BROWSERS from _patterns.py)

    Features:
    - Extension metadata from extensions.json (primary source)
    - Additional metadata from addons.json (AMO info, icons, etc.)
    - XPI archive extraction for code analysis
    - Multi-partition support
    - Addon signing state tracking (signedState field)
    - Permission risk classification
    - Known extension reference list matching
    - Schema warning support for forensic completeness
    - One record per partition, profile folder and extension_id (#246)
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("browser_extensions", "browser_cache_inventory", "extraction_warnings")
    # Earlier versions stored values of another type than Firefox writes as
    # text, and 0 for a state that could not be read (#233)
    ingestion_not_compared = {
        "browser_extensions": (
            "name", "version", "description", "author", "homepage_url", "enabled", "permissions", "risk_factors",
            "install_time", "update_time",
        ),
    }

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="firefox_extensions",
            display_name="Firefox Extensions",
            description="Extract browser extensions from Firefox-based browsers",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        if evidence_fs is None:
            return False, "No evidence filesystem mounted"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """Check if ingestion can run."""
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
        """Return output directory."""
        return case_root / "evidences" / evidence_label / "firefox_extensions"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract browser extension files from evidence.

        ELT Pattern:
        - Discovers extensions.json and addons.json files
        - Discovers XPI extension archives
        - Copies files to output_dir for forensic preservation
        - Records file metadata in manifest.json
        - Ingestion phase will parse these files
        """
        callbacks.on_step("Initializing Firefox extension extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting Firefox extensions extraction (run_id=%s)", run_id)

        # Start statistics tracking (may be None in tests/headless mode)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        stats = self._get_statistics_collector()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.1.0",  # Updated for XPI support
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "xpi_files": [],
            "status": "ok",
            "notes": [],
        }

        browsers_to_search = self.SUPPORTED_BROWSERS
        evidence_conn = config.get("evidence_conn")

        callbacks.on_step("Scanning for Firefox extension files")

        # Find the files through the file list (all partitions)
        try:
            profiles = find_profiles(
                evidence_fs, evidence_conn, evidence_id, browsers_to_search, callbacks, manifest_data
            )
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, browsers_to_search, callbacks,
                profiles=profiles,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "extension files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        # Count total files across all partitions
        total_json_files = sum(
            len(pdata.get("json_files", [])) for pdata in files_by_partition.values()
        )
        total_xpi_files = sum(
            len(pdata.get("xpi_files", [])) for pdata in files_by_partition.values()
        )
        total_files = total_json_files + total_xpi_files

        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        manifest_data["partitions_with_artifacts"] = [
            p for p, f in files_by_partition.items() if f.get("json_files") or f.get("xpi_files")
        ]

        # Report discovered files
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=total_files)

        if total_files == 0:
            # "partial" stays: a profiles.ini could not be read, so profiles may be missing
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Firefox extension files found")
            LOGGER.info("No Firefox extension files found")
        else:
            callbacks.on_log(
                f"Found {total_files} file(s) on {len(manifest_data['partitions_with_artifacts'])} partition(s)"
            )

            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90, #111).
            progress = 0
            callbacks.on_progress(0, total_files, "Extracting extension files")
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            for partition_index in sorted(files_by_partition.keys()):
                partition_data = files_by_partition[partition_index]
                json_files = partition_data.get("json_files", [])
                xpi_files = partition_data.get("xpi_files", [])

                if not json_files and not xpi_files:
                    continue

                callbacks.on_log(
                    f"Processing partition {partition_index}: {len(json_files)} JSON, {len(xpi_files)} XPI"
                )

                try:
                    with open_listed_partition(evidence_fs, partition_index) as fs:
                        progress = self._extract_partition_files(
                            fs, json_files, xpi_files, output_dir, callbacks,
                            manifest_data, progress, total_files,
                            stats=stats, evidence_id=evidence_id,
                            output_names=output_names,
                        )
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [f["logical_path"] for f in json_files + xpi_files],
                        exc.reason, "extension file",
                    )
                    progress += len(json_files) + len(xpi_files)
                except Exception as e:
                    error_msg = f"Failed to process partition {partition_index}: {e}"
                    LOGGER.error(error_msg, exc_info=True)
                    callbacks.on_error(error_msg, "")
                    manifest_data["notes"].append(error_msg)
                    manifest_data["status"] = "partial"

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
            "Firefox extensions extraction complete: %d JSON files, %d XPI files, status=%s",
            len(manifest_data["files"]),
            len(manifest_data["xpi_files"]),
            manifest_data["status"],
        )

        # Complete statistics tracking
        final_status = "cancelled" if manifest_data["status"] == "cancelled" else "success" if manifest_data["status"] in ("ok", "skipped") else "partial"
        if stats:
            stats.finish_run(evidence_id, self.metadata.name, status=final_status)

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
        Parse extracted extension files and ingest into database.

        ELT Pattern:
        - Reads manifest.json from output_dir
        - Parses extensions.json/addons.json files from disk
        - Inserts extension metadata into database
        - Writes one row per partition, profile folder and extension_id (#246)
        """
        from core.database import (
            insert_browser_inventory,
            insert_extensions,
            update_inventory_ingestion_status,
        )

        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"records": 0, "extensions": 0, "xpi_files": 0}

        manifest_data = json.loads(manifest_path.read_text())

        # Validate manifest is from this extractor
        if manifest_data.get("extractor") != self.metadata.name:
            callbacks.on_error(
                "Invalid manifest",
                f"Manifest is for {manifest_data.get('extractor')}, not {self.metadata.name}"
            )
            return {"records": 0, "extensions": 0, "xpi_files": 0}

        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])
        xpi_files = manifest_data.get("xpi_files", [])
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            (
                f.get("extracted_path")
                for f in files
                if f.get("copy_status") != "error"
            ),
            output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"records": 0, "extensions": 0, "xpi_files": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
            limit_per_file=WARNINGS_PER_FILE,
        )

        # Continue statistics tracking with same run_id from extraction (may be None in tests)
        stats = self._get_statistics_collector()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No extension files to ingest", "warning")
            # Report ingested counts even when 0
            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, records=0, extensions=0)
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"records": 0, "extensions": 0, "xpi_files": len(xpi_files)}

        # Load known extensions reference list
        known_extensions = load_known_extensions()

        # The files of one profile folder belong together: addons.json is
        # merged with the extensions.json beside it only (#246)
        file_groups = self._group_files_by_folder(files)
        inserted = 0
        failed_files = 0

        callbacks.on_progress(0, len(file_groups), "Processing extension files")

        for i, group_files in enumerate(file_groups.values()):
            if callbacks.is_cancelled():
                break

            # Both come from the path of the file: the same for a whole folder
            browser = group_files[0].get("browser", "unknown")
            profile = group_files[0].get("profile", "unknown")
            callbacks.on_progress(i + 1, len(file_groups), f"Processing {browser}/{profile}")

            # addons.json first: it adds to the extensions of extensions.json.
            # An error of one does not cost the other (#233)
            listing_urls: Dict[str, str] = {}
            for file_entry in sorted(group_files, key=lambda entry: not self._is_addons_json(entry)):
                if file_entry.get("copy_status") == "error":
                    callbacks.on_log(
                        f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}", "warning"
                    )
                    continue

                path = resolve_stored_path(file_entry["extracted_path"], output_dir)
                logical_path = file_entry.get("logical_path") or ""
                unread = UnreadParts("Firefox Extensions", logical_path, path)
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=browser,
                    artifact_type="extensions",
                    run_id=run_id,
                    extracted_path=inventory_path(path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data["extraction_timestamp_utc"],
                    logical_path=logical_path,
                    profile=profile,
                    partition_index=file_entry.get("partition_index"),
                    fs_type=file_entry.get("fs_type"),
                    forensic_path=file_entry.get("forensic_path"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                    file_size_bytes=file_entry.get("file_size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )
                try:
                    records: List[Dict[str, Any]] = []
                    if self._is_addons_json(file_entry):
                        listing_urls = parse_addons_json(
                            path,
                            warning_collector=warning_collector,
                            source_file=logical_path,
                            unread=unread,
                        )
                    else:
                        extensions = parse_extensions_json(
                            path,
                            browser,
                            profile,
                            file_entry,
                            listing_urls,
                            warning_collector=warning_collector,
                            unread=unread,
                        )
                        records = [
                            self._create_db_record(ext, run_id, known_extensions)
                            for ext in self._first_of_each_id(extensions, callbacks)
                        ]
                    unread.report(callbacks, LOGGER)

                    # An error takes back the rows of the file
                    with file_unit(evidence_conn) as unit_conn:
                        count = insert_extensions(unit_conn, evidence_id, records)
                        # A file read in part is not "ok" (#233)
                        update_inventory_ingestion_status(
                            unit_conn,
                            inventory_id=inventory_id,
                            status=unread.status,
                            records_parsed=len(listing_urls) if self._is_addons_json(file_entry) else count,
                            notes=unread.note,
                        )
                    inserted += count
                    if unread:
                        failed_files += 1

                except Exception as e:
                    failed_files += 1
                    warning_collector.add_file_corrupt(
                        filename=logical_path, error=str(e), artifact_type="extensions",
                    )
                    error_msg = f"Failed to ingest {logical_path} (copy {file_entry['extracted_path']}): {e}"
                    LOGGER.error(error_msg, exc_info=True)
                    callbacks.on_error(error_msg, "")
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=bindable_value(str(e)),
                    )

        # Flush warnings to database
        warning_count = warning_collector.flush_to_database(evidence_conn)
        if warning_count > 0:
            LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)

        evidence_conn.commit()

        # Report ingested counts and finish statistics tracking
        if stats:
            stats.report_ingested(evidence_id, self.metadata.name, records=inserted, extensions=inserted)
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            stats.finish_run(evidence_id, self.metadata.name, status="partial" if failed_files else "success")

        return {
            "records": inserted,
            "extensions": inserted,
            "xpi_files": len(xpi_files),
            # The ingestion frame ends a run with failed files "partial"
            "failed_files": failed_files,
        }

    @staticmethod
    def _is_addons_json(file_entry: Dict[str, Any]) -> bool:
        return (file_entry.get("filename") or "").lower().endswith("addons.json")

    @staticmethod
    def _first_of_each_id(extensions: List[Dict[str, Any]], callbacks: ExtractorCallbacks) -> List[Dict[str, Any]]:
        """The extensions of a file, without an entry whose id came before."""
        first: Dict[str, Dict[str, Any]] = {}
        for ext in extensions:
            callbacks.on_log(f"Found extension: {ext['name']}", "info")
            if first.setdefault(ext["extension_id"], ext) is not ext:
                callbacks.on_log(f"Skipping duplicate: {ext['name']} ({ext['extension_id']})", "info")
        return list(first.values())

    # =========================================================================
    # Helper Methods
    # =========================================================================

    def _normalize_text_field(self, value):
        """Normalize a value for insertion into a TEXT column."""
        if value is None:
            return None
        if isinstance(value, str):
            return value
        if isinstance(value, (dict, list)):
            return json.dumps(value, ensure_ascii=False, sort_keys=True)
        return str(value)

    def _get_e01_context(self, evidence_fs) -> dict:
        """Extract E01 context."""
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
        try:
            import pytsk3
            pytsk_version = pytsk3.TSK_VERSION_STR
        except ImportError:
            pytsk_version = "unknown"
        return f"pytsk3:{pytsk_version}"

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance (may be None in tests/headless mode)."""
        try:
            return StatisticsCollector.instance()
        except Exception:
            return None

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        profiles: Optional[ProfileSearch] = None,
    ) -> Dict[int, Dict[str, List[Dict]]]:
        """
        Discover Firefox extension files across all partitions via file_list.

        The file list is the only source: no filesystem is searched.

        Args:
            evidence_conn: Evidence database connection, or None
            evidence_id: Evidence ID for file_list lookup
            browsers: List of browser keys to search
            callbacks: Progress/log callbacks

        Returns:
            Dict mapping partition_index -> {"json_files": [...], "xpi_files": [...]};
            empty if the file list has no match

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file list query fails
        """
        count = require_file_list(evidence_conn, evidence_id)

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

        # Path patterns from the profile roots of the browsers searched,
        # every browser of the family (#136, #162)
        profiles = profiles or ProfileSearch(browsers)
        path_patterns = profiles.like_patterns()
        if not path_patterns:
            # Never reached with the browsers of the family; an empty list
            # would mean no path filter at all
            return {}

        # Query file_list for extension JSON files
        json_result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=["extensions.json", "addons.json"],
            path_patterns=path_patterns,
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        # Query file_list for XPI files
        xpi_result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            path_patterns=path_patterns,
            extension_filter=[".xpi"],
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        if json_result.is_empty and xpi_result.is_empty:
            callbacks.on_log("No Firefox extension files found in file_list", "info")
            return {}

        # Collect all partitions
        all_partitions = set(json_result.matches_by_partition.keys()) | set(xpi_result.matches_by_partition.keys())

        if len(all_partitions) > 1:
            callbacks.on_log(
                f"Found extension files on {len(all_partitions)} partitions: {sorted(all_partitions)}",
                "info"
            )

        # Convert FileListMatch objects to extractor's expected format
        files_by_partition: Dict[int, Dict[str, List[Dict]]] = {}

        for partition_index in all_partitions:
            json_files = []
            xpi_files = []

            # Process JSON files
            for match in json_result.matches_by_partition.get(partition_index, []):
                # Detect browser from path
                browser = profiles.browser_of(match.file_path, match.partition_index)
                if browser and browser not in browsers:
                    continue

                profile = profiles.profile_of(match.file_path, match.partition_index)

                json_files.append({
                    "logical_path": match.file_path,
                    "browser": browser or "firefox",
                    "profile": profile,
                    "filename": match.file_name,
                    "artifact_type": "extensions",
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    "fs_type": None,
                    **listed_row(match),
                })

                callbacks.on_log(
                    f"Found {browser or 'firefox'} {match.file_name} on partition {partition_index}: {match.file_path}",
                    "info"
                )

            # Process XPI files
            for match in xpi_result.matches_by_partition.get(partition_index, []):
                browser = profiles.browser_of(match.file_path, match.partition_index)
                if browser and browser not in browsers:
                    continue

                profile = profiles.profile_of(match.file_path, match.partition_index)
                ext_id = match.file_name.rsplit('.', 1)[0]

                xpi_files.append({
                    "logical_path": match.file_path,
                    "browser": browser or "firefox",
                    "profile": profile,
                    "filename": match.file_name,
                    "artifact_type": "xpi",
                    "extension_id": ext_id,
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    "fs_type": None,
                    **listed_row(match),
                    "staged": "/staged/" in match.file_path,
                })

                callbacks.on_log(
                    f"Found {browser or 'firefox'} XPI on partition {partition_index}: {match.file_name}",
                    "info"
                )

            if json_files or xpi_files:
                files_by_partition[partition_index] = {
                    "json_files": json_files,
                    "xpi_files": xpi_files,
                }

        return files_by_partition

    def _extract_partition_files(
        self,
        evidence_fs,
        json_files: List[Dict],
        xpi_files: List[Dict],
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        manifest_data: Dict,
        progress: int,
        total_files: int,
        *,
        stats=None,
        evidence_id: Optional[int] = None,
        output_names: Optional[OutputNames] = None,
    ) -> int:
        """
        Extract files from a single partition.

        A file that cannot be copied keeps its manifest entry
        (``copy_status: error``) and makes the run ``partial`` (#90).

        Args:
            evidence_fs: Filesystem for this partition
            json_files: List of JSON file info dicts
            xpi_files: List of XPI file info dicts
            output_dir: Output directory
            callbacks: Extractor callbacks
            manifest_data: Manifest dict to update
            progress: Current progress count
            total_files: Total file count
            output_names: The names given in this run (all partitions)

        Returns:
            Updated progress count
        """
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

        # Extract JSON files
        for file_info in json_files:
            if callbacks.is_cancelled():
                manifest_data["status"] = "cancelled"
                return progress

            progress += 1
            callbacks.on_progress(progress, total_files, f"Copying {file_info.get('filename', 'unknown')}")

            try:
                extracted = self._extract_file(
                    evidence_fs, file_info, output_dir, callbacks, output_names=output_names,
                )
                manifest_data["files"].append(extracted)
                if extracted.get("copy_status") == "error":
                    record_failed_copy(
                        manifest_data, callbacks, file_info["logical_path"],
                        file_info.get("partition_index"), extracted.get("error_message"),
                    )
                    if stats:
                        stats.report_failed(evidence_id, self.metadata.name, files=1)
            except Exception as e:
                error_msg = f"Failed to extract {file_info['logical_path']}: {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                manifest_data["notes"].append(error_msg)
                manifest_data["status"] = "partial"
                if stats:
                    stats.report_failed(evidence_id, self.metadata.name, files=1)

        # Extract XPI files
        for file_info in xpi_files:
            if callbacks.is_cancelled():
                manifest_data["status"] = "cancelled"
                return progress

            progress += 1
            callbacks.on_progress(progress, total_files, f"Copying {file_info.get('filename', 'unknown')}")

            try:
                extracted = self._extract_file(
                    evidence_fs, file_info, output_dir, callbacks, output_names=output_names,
                )
                manifest_data["xpi_files"].append(extracted)
                if extracted.get("copy_status") == "error":
                    record_failed_copy(
                        manifest_data, callbacks, file_info["logical_path"],
                        file_info.get("partition_index"), extracted.get("error_message"),
                    )
                    if stats:
                        stats.report_failed(evidence_id, self.metadata.name, files=1)
            except Exception as e:
                error_msg = f"Failed to extract {file_info['logical_path']}: {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                manifest_data["notes"].append(error_msg)
                manifest_data["status"] = "partial"
                if stats:
                    stats.report_failed(evidence_id, self.metadata.name, files=1)

        return progress

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
    ) -> Dict:
        """Copy extension file from evidence to workspace with metadata.

        ``output_names`` holds the names given in this run: a second file
        that would get the same name (the hash is short) gets a numbered copy.
        """
        try:
            source_path = file_info["logical_path"]
            browser = file_info["browser"]
            profile = file_info["profile"]
            filename = file_info["filename"]
            partition_index = file_info.get("partition_index", 0) or 0

            # Create safe output filename with partition index and path hash
            # Path hash prevents collisions when same profile exists under different OS users
            safe_profile = re.sub(r'[^a-zA-Z0-9_-]', '_', profile)[:MAX_SAFE_PROFILE_LENGTH]
            path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
            output_filename = f"{browser}_{safe_profile}_p{partition_index}_{path_hash}_{filename}"
            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            dest_path = output_names.unique(safe_name(output_filename, 200), source_path)

            callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")

            # Read and write file
            read = read_listed_file(evidence_fs, source_path, file_info)
            file_content = read.content
            dest_path.write_bytes(file_content)

            # Calculate hashes
            md5 = hashlib.md5(file_content).hexdigest()
            sha256 = hashlib.sha256(file_content).hexdigest()
            size = len(file_content)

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
                "filename": filename,
                "artifact_type": file_info.get("artifact_type", "extensions"),
                "partition_index": partition_index,
                "fs_type": file_info.get("fs_type"),
                **read.record(),
            }

        except Exception as e:
            error_msg = f"Failed to extract {file_info.get('logical_path', 'unknown')}: {e}"
            LOGGER.error(error_msg, exc_info=True)
            callbacks.on_log(error_msg, "error")

            return {
                "copy_status": "error",
                "size_bytes": 0,
                "file_size_bytes": 0,
                "md5": None,
                "sha256": None,
                "extracted_path": None,
                "browser": file_info.get("browser"),
                "profile": file_info.get("profile"),
                "logical_path": file_info.get("logical_path"),
                "filename": file_info.get("filename"),
                "artifact_type": file_info.get("artifact_type", "extensions"),
                "partition_index": file_info.get("partition_index"),
                "fs_type": file_info.get("fs_type"),
                "error_message": str(e),
            }

    def _group_files_by_folder(
        self,
        files: List[Dict],
    ) -> Dict[Tuple[Optional[int], str], List[Dict]]:
        """
        Group extracted files by partition and folder in the evidence.

        Not by profile name: two profiles can have the same name, in a copied
        home folder, on two partitions or in two portable copies (#246).
        """
        groups: Dict[Tuple[Optional[int], str], List[Dict]] = {}
        for file_entry in files:
            folder = posixpath.dirname(file_entry.get("logical_path") or "")
            groups.setdefault((file_entry.get("partition_index"), folder), []).append(file_entry)
        return groups

    def _create_db_record(
        self,
        ext: Dict,
        run_id: str,
        known_extensions: Dict
    ) -> Dict:
        """Create a database record from parsed extension info."""
        # Calculate permission risk from the names; the list is stored whole
        stored_permissions = ext.get("permissions", [])
        permissions = [name for name in stored_permissions if isinstance(name, str)]
        host_permissions = ext.get("host_permissions", [])
        risk_level = calculate_risk_level(permissions, host_permissions)

        # Convert risk level to numeric score
        risk_score_map = {"critical": 90, "high": 70, "medium": 40, "low": 10}
        risk_score = risk_score_map.get(risk_level, 0)

        # Build risk factors list
        risk_factors = []
        if risk_level == "critical":
            risk_factors.append(f"Critical risk: {risk_level}")
        elif risk_level == "high":
            risk_factors.append("High risk permissions detected")
        if "<all_urls>" in permissions:
            risk_factors.append("Has access to all URLs")

        # Firefox-specific: Check signing state
        signed_state = ext.get("signed_state")
        if signed_state is not None and is_unsigned_or_broken(signed_state):
            risk_factors.append("Extension is unsigned or signature invalid")

        # Check against known extensions
        known_match = match_known_extension(
            ext.get("extension_id", ""),
            ext.get("name", ""),
            known_extensions
        )

        # The texts come from the evidence: characters SQLite cannot store
        return bindable_record({
            "browser": ext.get("browser"),
            "profile": ext.get("profile"),
            "extension_id": ext.get("extension_id"),
            "name": ext.get("name", "Unknown"),
            "version": ext.get("version"),
            "description": self._normalize_text_field(ext.get("description")),
            "author": self._normalize_text_field(ext.get("author")),
            "homepage_url": self._normalize_text_field(ext.get("homepage_url")),
            "enabled": ext.get("enabled"),
            "manifest_version": ext.get("manifest_version"),
            "permissions": json.dumps(stored_permissions) if stored_permissions else None,
            "host_permissions": json.dumps(host_permissions) if host_permissions else None,
            "content_scripts": None,  # Not available in extensions.json
            "install_time": ext.get("install_time_utc") or ext.get("install_time"),
            "update_time": ext.get("update_time_utc") or ext.get("update_time"),
            "risk_score": risk_score,
            "risk_factors": json.dumps(risk_factors) if risk_factors else None,
            "known_category": known_match.get("category") if known_match else None,
            "run_id": run_id,
            "source_path": ext.get("source_path"),
            "partition_index": ext.get("partition_index"),
            "fs_type": ext.get("fs_type"),
            "logical_path": ext.get("logical_path"),
            "forensic_path": ext.get("forensic_path"),
            "notes": self._normalize_text_field(known_match.get("notes") if known_match else None),
        })
