"""
Firefox Transport Security Extractor

Extracts HSTS (HTTP Strict Transport Security) entries from Firefox browsers.
Firefox stores domain names in cleartext - HIGH FORENSIC VALUE!

Features:
- SiteSecurityServiceState.txt parsing
- Cleartext domain extraction (unlike Chromium)
- URL table integration
- HSTS entries table with full metadata
- Discovery through the file list only, on all partitions (no filesystem scan)
- Schema warning support for unknown entry types/state values
- File collision prevention with unique naming

Data Format:
- Firefox stores HSTS in SiteSecurityServiceState.txt (tab-separated)
- Format: host[^origin attributes]:HSTS<tab>score<tab>last_access<tab>data
- Data field: expiry_ms,state,include_subdomains

Forensic Value:
- Contains CLEARTEXT domain names (HIGH VALUE)
- Entries persist after "Clear History"
- Reveals secure connections even when browsing history deleted

Changes:
- Multi-partition discovery via file_list
- Schema warnings for unknown entry types and state values
- File collision prevention with partition/user/profile naming
- Refactored to use _schemas.py and _parsers.py modules
- Fixed regex for host:type parsing (IPv6 compatible)
- Fixed delete pattern to use exact run_id match
- Origin-attribute suffix split from the host; kept in the notes and in
  hashed_host (#114)
"""

from __future__ import annotations

import hashlib
import json
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List, TYPE_CHECKING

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
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    record_failed_copy,
    open_partition_for_extraction,
    get_ewf_paths_from_evidence_fs,
    NO_EWF_PATHS_REASON,
    FileListError,
    abort_extraction,
    abort_on_file_list_error,
    abort_on_discovery_error,
)
from ...._shared.listed_file_read import listed_row, open_listed_file, stat_listed_file
from ...._shared.extraction_warnings import WARNINGS_PER_FILE, ExtractionWarningCollector
from ...._shared.unread_parts import UnreadParts
from .._patterns import (
    FIREFOX_BROWSERS,
    get_browser_display_name,
)
from .._profile_search import ProfileSearch, find_profiles
from extractors._shared.file_unit import file_unit
from ._schemas import (
    KNOWN_ENTRY_TYPES,
    KNOWN_STATE_VALUES,
    STATE_TO_MODE,
    WARNING_CATEGORY,
    WARNING_ARTIFACT_TYPE,
)
from ._parsers import (
    format_origin_attributes,
    parse_transport_security_file,
    days_since_epoch_to_iso8601,
    ms_to_unix_seconds,
    unix_to_iso8601,
)
from core.logging import get_logger
from core.statistics_collector import StatisticsCollector
from core.database.helpers.sql_utils import bindable_value
from core.database import (
    insert_urls,
    insert_hsts_entries,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for

if TYPE_CHECKING:
    from core.evidence_fs import EvidenceFS

LOGGER = get_logger("extractors.browser.firefox.transport_security")

HSTS_FILENAME = "SiteSecurityServiceState.txt"

# Real files hold a few thousand short lines. The limit only keeps a planted or
# corrupt file of that name from being read into memory and copied.
MAX_HSTS_FILE_BYTES = 16 * 1024 * 1024

# Longest user or profile name used in the name of a copied file
MAX_NAME_COMPONENT_CHARS = 50


class FirefoxTransportSecurityExtractor(BaseExtractor):
    """
    Extract HSTS/Transport Security entries from Firefox browsers.

    Parses SiteSecurityServiceState.txt containing cleartext domain names.
    Supports the browsers of FIREFOX_BROWSERS.

    HIGH FORENSIC VALUE: Unlike Chromium, Firefox stores domain names
    in cleartext, providing direct evidence of visited secure sites.

    Multi-partition support, schema warnings, collision prevention.
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "hsts_entries",
        "urls",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="firefox_transport_security",
            display_name="Firefox HSTS",
            description="Extract HSTS entries from Firefox (cleartext domains - HIGH VALUE)",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True
        )

    def can_run_extraction(self, evidence_fs: "EvidenceFS") -> tuple[bool, str]:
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
        """Check if output directory has existing extraction output.

        Whether that output is reused (not after a run that ended with error
        or cancelled) is decided by the callers (extractors._shared.output_reuse).
        """
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No options: a run searches every supported browser (#162)."""
        return None

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "firefox_transport_security"

    # ─────────────────────────────────────────────────────────────────
    # Extraction
    # ─────────────────────────────────────────────────────────────────

    def run_extraction(
        self,
        evidence_fs: "EvidenceFS",
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """Extract Firefox SiteSecurityServiceState.txt files from evidence.

        Files are found through the file list only, on all partitions. The
        filesystem is never scanned: a scan would cover the open partition
        alone. Without a file list the run ends with an error.
        """
        callbacks.on_step("Initializing Firefox transport security extraction")

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        # Start statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        LOGGER.info("Starting Firefox transport security extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.2.0",  # skipped_files; per file: listed_partition_index, local_filename, inode
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "skipped_files": [],
            "status": "ok",
            "notes": [],
            "multi_partition": True,
        }

        callbacks.on_step("Looking up SiteSecurityServiceState.txt in the file list")

        browsers_to_search = list(self.SUPPORTED_BROWSERS)

        # The file list is the only source for discovery.
        try:
            file_count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            # No file list, a database error (which is not reported as a
            # missing file list), or another error (#153)
            return abort_on_discovery_error(
                exc, f"{HSTS_FILENAME} files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        callbacks.on_log(f"Using file list for discovery ({file_count:,} files indexed)", "info")

        open_partition = getattr(evidence_fs, "partition_index", 0)
        if not isinstance(open_partition, int):
            open_partition = 0

        try:
            profiles = find_profiles(
                evidence_fs, evidence_conn, evidence_id, browsers_to_search, callbacks, manifest_data
            )
            files_by_partition, rows_without_partition = self._discover_files(
                evidence_conn,
                evidence_id,
                browsers_to_search,
                open_partition,
                callbacks,
                profiles=profiles,
            )
        except FileListError as exc:
            return abort_on_file_list_error(
                exc, f"{HSTS_FILENAME} files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )
        except Exception as e:
            LOGGER.error("File list discovery failed: %s", e, exc_info=True)
            return abort_extraction(
                manifest_data,
                output_dir,
                callbacks,
                extractor_name=self.metadata.name,
                evidence_id=evidence_id,
                error="File list discovery failed",
                message=f"File list discovery for {HSTS_FILENAME} failed: {e}",
                collector=stats,
            )

        total_files = sum(len(files) for files in files_by_partition.values())

        if rows_without_partition:
            note = (
                f"{rows_without_partition} file list row(s) for {HSTS_FILENAME} have no partition "
                f"number. Their paths were looked up on the open filesystem only "
                f"(partition {open_partition})."
            )
            callbacks.on_log(note, "warning")
            manifest_data["notes"].append(note)

        # Report discovered files (even if 0)
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=total_files)

        if total_files == 0:
            note = f"No {HSTS_FILENAME} files found in the file list"
            # "partial" stays: a profiles.ini could not be read, so profiles may be missing
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append(note)
            callbacks.on_log(note, "info")
            LOGGER.info("No Firefox SiteSecurityServiceState.txt files found")
        else:
            self._extract_partitions(
                evidence_fs,
                open_partition,
                files_by_partition,
                total_files,
                output_dir,
                manifest_data,
                callbacks,
                evidence_id=evidence_id,
                stats=stats,
            )

            if manifest_data["status"] == "cancelled":
                note = (
                    f"Extraction cancelled after {len(manifest_data['files'])} of "
                    f"{total_files} file(s)"
                )
                callbacks.on_log(note, "warning")
                manifest_data["notes"].append(note)

        callbacks.on_step("Writing manifest")
        manifest_path = output_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest_data, indent=2))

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

        # Finish stats tracking
        if stats:
            status = {"cancelled": "cancelled", "ok": "success", "skipped": "success"}.get(
                manifest_data["status"], "partial"
            )
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        LOGGER.info(
            "Firefox transport security extraction complete: %d files, status=%s",
            len(manifest_data["files"]),
            manifest_data["status"],
        )

        return manifest_data["status"] != "error"

    # ─────────────────────────────────────────────────────────────────
    # Ingestion
    # ─────────────────────────────────────────────────────────────────

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """Parse extracted SiteSecurityServiceState.txt and ingest into database.

        Inserts records into both urls table (backward compatibility) and
        hsts_entries table (full metadata). Uses ExtractionWarningCollector
        for schema warnings about unknown entry types and state values.
        """
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"urls": 0, "hsts_entries": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])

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
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return {"urls": 0, "hsts_entries": 0}

        # Continue statistics tracking with manifest's run_id
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No files to ingest", "warning")
            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, records=0, hsts_entries=0)
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"urls": 0, "hsts_entries": 0}

        # Initialize warning collector for schema warnings
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
            limit_per_file=WARNINGS_PER_FILE,
        )

        total_urls = 0
        total_hsts = 0
        failed_files = 0

        callbacks.on_progress(0, len(files), "Parsing SiteSecurityServiceState files")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            if file_entry.get("copy_status") == "error":
                callbacks.on_log(
                    f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}",
                    "warning"
                )
                continue

            partition_idx = file_entry.get("partition_index", 0)
            callbacks.on_progress(
                i + 1,
                len(files),
                f"Parsing {file_entry['browser']} HSTS data (partition {partition_idx})"
            )

            inventory_id = None
            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                db_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=file_entry["browser"],
                    artifact_type="transport_security",
                    run_id=run_id,
                    extracted_path=inventory_path(db_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data["extraction_timestamp_utc"],
                    logical_path=file_entry["logical_path"],
                    profile=file_entry.get("profile"),
                    partition_index=file_entry.get("partition_index"),
                    fs_type=file_entry.get("fs_type"),
                    forensic_path=file_entry.get("forensic_path"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                    file_size_bytes=file_entry.get("file_size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )

                # Parse file with warning collection; what cannot be read is
                # left out and reported (#233)
                unread = UnreadParts("Firefox HSTS", file_entry["logical_path"], db_path)
                entries = self._parse_file_with_warnings(
                    db_path,
                    file_entry,
                    warning_collector,
                    unread,
                )
                unread.report(callbacks, LOGGER)

                # An error takes back the rows of the file
                with file_unit(evidence_conn) as unit_conn:
                    # Insert into urls table (for backward compatibility)
                    url_count = self._insert_urls(
                        entries,
                        file_entry,
                        run_id,
                        evidence_id,
                        unit_conn,
                    )

                    # Insert into dedicated hsts_entries table with full metadata
                    hsts_count = self._insert_hsts_entries(
                        entries,
                        file_entry,
                        run_id,
                        evidence_id,
                        unit_conn,
                        warning_collector,
                    )

                    # A file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        unit_conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        records_parsed=url_count + hsts_count,
                        notes=unread.note,
                    )

                total_urls += url_count
                total_hsts += hsts_count
                if unread:
                    failed_files += 1

            except Exception as e:
                failed_files += 1
                error_msg = (
                    f"Failed to ingest {file_entry['logical_path']} "
                    f"(copy {file_entry['extracted_path']}): {e}"
                )
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")

                if inventory_id is not None:
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=bindable_value(str(e)),
                    )

        # Flush collected warnings to database
        try:
            with file_unit(evidence_conn) as unit_conn:
                warning_count = warning_collector.flush_to_database(unit_conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)
                callbacks.on_log(f"Schema warnings: {warning_count} items detected")
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Could not write the extraction warnings", str(e))

        evidence_conn.commit()

        # Report ingestion statistics
        if stats:
            stats.report_ingested(
                evidence_id,
                self.metadata.name,
                records=total_urls + total_hsts,
                hsts_entries=total_hsts
            )
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            stats.finish_run(evidence_id, self.metadata.name, status="partial" if failed_files else "success")

        callbacks.on_log(
            f"Inserted {total_urls} URLs and {total_hsts} HSTS entries (cleartext domains)",
            "info"
        )

        # The ingestion frame ends a run with failed files "partial"
        return {"urls": total_urls, "hsts_entries": total_hsts, "failed_files": failed_files}

    # ─────────────────────────────────────────────────────────────────
    # Discovery Methods
    # ─────────────────────────────────────────────────────────────────

    def _discover_files(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        open_partition: int,
        callbacks: ExtractorCallbacks,
        profiles: Optional[ProfileSearch] = None,
    ) -> tuple[Dict[int, List[Dict]], int]:
        """Find SiteSecurityServiceState.txt on all partitions through the file list.

        The partition of a file info dict is the partition the file is read
        from. A file list row without a partition number (-1, or 0 for a row
        without a value) cannot name a partition to open: its path is looked
        up on the open filesystem and gets that filesystem's partition index.
        ``listed_partition_index`` keeps the value from the file list.

        Returns:
            Tuple of (dict mapping partition_index -> list of file info dicts,
            both in ascending order; number of files from rows without a
            partition number).

        Raises:
            FileListQueryError: If the file list query failed. An empty dict
                means the query ran and matched nothing.
        """
        # The file at any depth below the profile roots of every browser of
        # the family, the root at the start of a folder name (#195), and of
        # the folders a profiles.ini names (#6)
        profiles = profiles or ProfileSearch(FIREFOX_BROWSERS)
        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=[HSTS_FILENAME],
            path_patterns=profiles.like_patterns(),
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        files_by_partition: Dict[int, List[Dict]] = {}
        seen: set[tuple[int, str]] = set()
        rows_without_partition = 0

        def has_partition_number(listed_partition: int) -> bool:
            return listed_partition > 0 or listed_partition == open_partition

        # Numbered rows first: if a file is also listed without a number, the
        # numbered row is the one that is kept.
        listed_partitions = sorted(
            result.matches_by_partition,
            key=lambda listed: (not has_partition_number(listed), listed),
        )

        for listed_partition in listed_partitions:
            has_number = has_partition_number(listed_partition)
            partition_index = listed_partition if has_number else open_partition
            matches = sorted(result.matches_by_partition[listed_partition], key=lambda m: m.file_path)

            for match in matches:
                # ESR and regular Firefox share their profile roots, so the
                # browser comes from the path, not from the pattern.
                browser = profiles.browser_of(match.file_path, match.partition_index)
                if browser not in browsers:
                    continue

                # The same file can be listed with and without a partition number
                key = (partition_index, match.file_path.lstrip("/"))
                if key in seen:
                    continue
                seen.add(key)

                if not has_number:
                    rows_without_partition += 1

                user = self._extract_user_from_path(match.file_path)
                profile = profiles.profile_of(match.file_path, match.partition_index)

                files_by_partition.setdefault(partition_index, []).append({
                    "logical_path": match.file_path,
                    "browser": browser,
                    "user": user,
                    "profile": profile,
                    "file_type": "firefox",
                    "artifact_type": "transport_security",
                    "display_name": get_browser_display_name(browser),
                    "partition_index": partition_index,
                    # Differs from partition_index for a row without a number
                    "listed_partition_index": listed_partition,
                    # The inode of a row without a number may belong to a
                    # file on another partition
                    "inode": match.inode if has_number else None,
                    # The row for the read (#227); without a number the file
                    # is read by its path, for the reason above
                    **(listed_row(match) if has_number else {}),
                })

                callbacks.on_log(
                    f"Found {browser} {HSTS_FILENAME}: "
                    f"partition {partition_index}, {match.file_path}",
                    "info"
                )

        for partition_files in files_by_partition.values():
            partition_files.sort(key=lambda f: f["logical_path"])

        return files_by_partition, rows_without_partition

    def _extract_user_from_path(self, path: str) -> str:
        """The user folder in a path, "unknown" if it has none."""
        import re

        user = "unknown"

        # Windows and macOS: Users/<user>/..., Linux: home/<user>/...
        # File list paths come with or without a leading slash.
        user_match = re.search(r'(?:^|/)(?:Users|home)/([^/]+)/', path, re.IGNORECASE)
        if user_match:
            user = user_match.group(1)

        return user

    # ─────────────────────────────────────────────────────────────────
    # File Extraction
    # ─────────────────────────────────────────────────────────────────

    def _extract_partitions(
        self,
        evidence_fs: "EvidenceFS",
        open_partition: int,
        files_by_partition: Dict[int, List[Dict]],
        total_files: int,
        output_dir: Path,
        manifest_data: Dict[str, Any],
        callbacks: ExtractorCallbacks,
        *,
        evidence_id: int,
        stats: Optional[StatisticsCollector],
    ) -> None:
        """Copy the discovered files, each from the partition given for it.

        A partition that cannot be opened is skipped with a note. Its paths are
        never read from the open filesystem: the copy would be recorded for a
        partition it was not read from.
        """
        ewf_paths = get_ewf_paths_from_evidence_fs(evidence_fs)
        used_names: set[str] = set()

        callbacks.on_progress(0, total_files, "Copying SiteSecurityServiceState files")
        file_index = 0

        for partition_index in sorted(files_by_partition):
            if callbacks.is_cancelled():
                manifest_data["status"] = "cancelled"
                break

            partition_files = files_by_partition[partition_index]

            if partition_index == open_partition:
                fs_ctx = open_partition_for_extraction(evidence_fs, None)
            elif ewf_paths is None:
                self._skip_partition(
                    partition_index,
                    partition_files,
                    NO_EWF_PATHS_REASON,
                    manifest_data,
                    callbacks,
                )
                file_index += len(partition_files)
                continue
            else:
                fs_ctx = open_partition_for_extraction(ewf_paths, partition_index)

            with ExitStack() as stack:
                try:
                    partition_fs = stack.enter_context(fs_ctx)
                except Exception as e:
                    LOGGER.error("Failed to open partition %d: %s", partition_index, e, exc_info=True)
                    self._skip_partition(
                        partition_index,
                        partition_files,
                        f"the partition could not be opened: {e}",
                        manifest_data,
                        callbacks,
                    )
                    file_index += len(partition_files)
                    continue

                # The filesystem that was opened must be the partition that was asked for
                opened_index = getattr(partition_fs, "partition_index", partition_index)
                if (
                    partition_index != open_partition
                    and isinstance(opened_index, int)
                    and opened_index != partition_index
                ):
                    self._skip_partition(
                        partition_index,
                        partition_files,
                        f"the filesystem that was opened reports partition {opened_index}",
                        manifest_data,
                        callbacks,
                    )
                    file_index += len(partition_files)
                    continue

                for file_info in partition_files:
                    if callbacks.is_cancelled():
                        manifest_data["status"] = "cancelled"
                        break

                    file_index += 1
                    callbacks.on_progress(
                        file_index,
                        total_files,
                        f"Copying {file_info['browser']} HSTS data (partition {partition_index})"
                    )

                    extracted_file = self._extract_file(
                        partition_fs,
                        file_info,
                        output_dir,
                        used_names,
                        callbacks,
                    )
                    manifest_data["files"].append(extracted_file)

                    if extracted_file["copy_status"] == "error":
                        record_failed_copy(
                            manifest_data, callbacks, file_info["logical_path"],
                            partition_index, extracted_file["error_message"],
                        )
                        if stats:
                            stats.report_failed(evidence_id, self.metadata.name, files=1)

    def _skip_partition(
        self,
        partition_index: int,
        partition_files: List[Dict],
        reason: str,
        manifest_data: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> None:
        """Record in the evidence log and the manifest that a partition's files were not copied."""
        note = (
            f"Skipped {len(partition_files)} {HSTS_FILENAME} file(s) on partition "
            f"{partition_index}: {reason}"
        )
        callbacks.on_log(note, "warning")
        LOGGER.warning(note)
        manifest_data["notes"].append(note)
        manifest_data["status"] = "partial"

        for file_info in partition_files:
            manifest_data["skipped_files"].append({
                "logical_path": file_info["logical_path"],
                "partition_index": partition_index,
                "listed_partition_index": file_info.get("listed_partition_index", partition_index),
                "inode": file_info.get("inode"),
                "browser": file_info["browser"],
                "reason": reason,
            })

    def _extract_file(
        self,
        partition_fs: "EvidenceFS",
        file_info: Dict,
        output_dir: Path,
        used_names: set[str],
        callbacks: ExtractorCallbacks,
    ) -> Dict:
        """Copy one file from the given partition's filesystem to the workspace.

        Filename format:
        p{partition}_{browser}_{user}_{profile}_{path hash}_SiteSecurityServiceState.txt
        A name that was already used in this run gets a counter before the
        file name part (_2, _3, ...), so that no copy overwrites another.
        """
        source_path = file_info["logical_path"]
        partition_idx = file_info.get("partition_index", 0)
        forensic_path = f"p{partition_idx}:{source_path}"
        filename = None

        try:
            browser = file_info["browser"]
            user = file_info.get("user", "unknown")
            profile = file_info.get("profile", "Default")

            # Sanitize components for filename
            safe_user = self._sanitize_filename_component(user)
            safe_profile = self._sanitize_filename_component(profile)

            # Partition prefix and path hash keep files with the same user and profile apart
            path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
            filename = self._unique_filename(
                f"p{partition_idx}_{browser}_{safe_user}_{safe_profile}_{path_hash}",
                used_names,
            )
            dest_path = output_dir / filename

            callbacks.on_log(f"Copying {source_path} to {filename}", "info")

            declared_size = stat_listed_file(partition_fs, source_path, file_info).size_bytes
            if declared_size > MAX_HSTS_FILE_BYTES:
                raise ValueError(
                    f"file has {declared_size} bytes, above the {MAX_HSTS_FILE_BYTES} byte safety limit"
                )

            # Bounded read, in case the size above was not the real one,
            # with the file list row of the file (#227)
            listed = open_listed_file(partition_fs, source_path, file_info)
            content = bytearray()
            for chunk in listed.chunks:
                content += chunk
                if len(content) > MAX_HSTS_FILE_BYTES:
                    break
            file_content = bytes(content[:MAX_HSTS_FILE_BYTES + 1])
            if len(file_content) > MAX_HSTS_FILE_BYTES:
                raise ValueError(f"file is above the {MAX_HSTS_FILE_BYTES} byte safety limit")

            dest_path.write_bytes(file_content)

            md5 = hashlib.md5(file_content).hexdigest()
            sha256 = hashlib.sha256(file_content).hexdigest()
            size = len(file_content)

            # Provenance of the filesystem the file was read from
            fs_type = getattr(partition_fs, "fs_type", None)
            if not isinstance(fs_type, str):
                fs_type = None

            return {
                "copy_status": "ok",
                "size_bytes": size,
                "file_size_bytes": size,
                "md5": md5,
                "sha256": sha256,
                "extracted_path": stored_path(dest_path, output_dir),
                "local_filename": filename,
                "browser": browser,
                "user": user,
                "profile": profile,
                "file_type": "firefox",
                "logical_path": source_path,
                "artifact_type": "transport_security",
                "partition_index": partition_idx,
                "listed_partition_index": file_info.get("listed_partition_index", partition_idx),
                "inode": file_info.get("inode"),
                "fs_type": fs_type,
                "forensic_path": forensic_path,
                **listed.record(),
            }

        except Exception as e:
            callbacks.on_log(f"Failed to extract {source_path}: {e}", "error")
            return {
                "copy_status": "error",
                "size_bytes": 0,
                "file_size_bytes": 0,
                "md5": None,
                "sha256": None,
                "extracted_path": None,
                "local_filename": filename,
                "browser": file_info.get("browser"),
                "user": file_info.get("user"),
                "profile": file_info.get("profile"),
                "file_type": file_info.get("file_type"),
                "logical_path": source_path,
                "artifact_type": "transport_security",
                "partition_index": partition_idx,
                "listed_partition_index": file_info.get("listed_partition_index", partition_idx),
                "inode": file_info.get("inode"),
                "forensic_path": forensic_path,
                "error_message": str(e),
                "error": str(e),
            }

    @staticmethod
    def _unique_filename(prefix: str, used_names: set[str]) -> str:
        """Return a file name for the prefix that was not used in this run.

        Names are compared without letter case, because the case workspace can
        be on a case-insensitive filesystem.
        """
        candidate = f"{prefix}_{HSTS_FILENAME}"
        counter = 1
        while candidate.lower() in used_names:
            counter += 1
            candidate = f"{prefix}_{counter}_{HSTS_FILENAME}"
        used_names.add(candidate.lower())
        return candidate

    def _sanitize_filename_component(self, component: str) -> str:
        """Sanitize a string for use in filename."""
        import re
        # Replace unsafe characters with underscore. ASCII only: a character is
        # then one byte for the file name limit, and names that differ only in
        # Unicode form or case cannot be the same file in the workspace.
        safe = re.sub(r'[^\w\-.]', '_', component, flags=re.ASCII)
        # Collapse multiple underscores
        safe = re.sub(r'_+', '_', safe)
        # Remove leading/trailing underscores
        safe = safe.strip('_')
        # A very long name would exceed the file name limit of the workspace
        safe = safe[:MAX_NAME_COMPONENT_CHARS]
        return safe or "unknown"

    # ─────────────────────────────────────────────────────────────────
    # Parsing and Ingestion
    # ─────────────────────────────────────────────────────────────────

    def _parse_file_with_warnings(
        self,
        file_path: Path,
        file_entry: Dict,
        warning_collector: ExtractionWarningCollector,
        unread: UnreadParts,
    ) -> List[Dict]:
        """Parse SiteSecurityServiceState.txt with warning collection.

        What cannot be read is added to ``unread``; raises ``PartNotRead``
        when the file has lines and none could be read.
        """
        if file_path.stat().st_size > MAX_HSTS_FILE_BYTES:
            raise ValueError(f"Copied file exceeds the {MAX_HSTS_FILE_BYTES} byte safety limit")

        return parse_transport_security_file(
            content=file_path.read_text(encoding='utf-8', errors='replace'),
            source_file=file_entry.get("logical_path", str(file_path)),
            warning_collector=warning_collector,
            unread=unread,
        )

    def _insert_urls(
        self,
        entries: List[Dict],
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
    ) -> int:
        """Insert parsed entries into urls table.

        NO deduplication - inserts all entries. The URL is built from the host
        without its origin-attribute suffix; the suffix is named in the notes.
        """
        browser = file_entry["browser"]
        profile = file_entry.get("profile", "Default")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        records = []

        for entry in entries:
            domain = entry.get("host", "")
            if not domain:
                continue

            # Convert to URL
            url = f"https://{domain}/"

            # Use last_access for last_seen (more forensically accurate)
            last_access_iso = entry.get("last_access_iso")
            expiry_iso = unix_to_iso8601(entry.get("expiry_seconds")) if entry.get("expiry_seconds") else None

            # Build detailed notes with HSTS metadata
            notes_parts = [f"HSTS entry from Firefox SiteSecurityServiceState.txt (profile: {profile})"]
            origin_attributes = format_origin_attributes(entry.get("origin_attributes", ""))
            if origin_attributes:
                notes_parts.append(f"origin attributes: {origin_attributes}")
            if entry.get("mode"):
                notes_parts.append(f"mode: {entry['mode']}")
            if entry.get("include_subdomains"):
                notes_parts.append("includeSubdomains: true")
            if expiry_iso:
                notes_parts.append(f"expiry: {expiry_iso}")
            # The urls table has no partition column
            if file_entry.get("partition_index") is not None:
                notes_parts.append(f"partition: {file_entry['partition_index']}")

            record = {
                "url": url,
                "domain": domain,
                "scheme": "https",
                "discovered_by": discovered_by,
                "first_seen_utc": None,  # Not available from HSTS
                "last_seen_utc": last_access_iso,
                "source_path": file_entry["logical_path"],
                "notes": "; ".join(notes_parts),
                "run_id": run_id,
            }
            records.append(record)

        if records:
            insert_urls(evidence_conn, evidence_id, records)

        return len(records)

    def _insert_hsts_entries(
        self,
        entries: List[Dict],
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        warning_collector: Optional[ExtractionWarningCollector] = None,
    ) -> int:
        """Insert parsed entries into hsts_entries table.

        Firefox stores cleartext domains, so decoded_host is the actual domain
        (without the origin-attribute suffix). hashed_host holds Firefox's key
        without the type, ``firefox_cleartext:<host><suffix>``, since Firefox
        doesn't hash.

        One row per host, origin-attribute suffix and entry type (``HSTS``,
        ``HPKP``): Firefox keys its store by ``host^suffix:TYPE`` and, when it
        reads the file, keeps the first line of a repeated key. The same line
        is kept here; each further line is recorded as an extraction warning.
        Returns the number of rows written.
        """
        browser = file_entry["browser"]
        profile = file_entry.get("profile", "Default")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"
        source_path = file_entry["logical_path"]

        records_by_key: Dict[tuple, Dict] = {}
        repeated = 0

        for entry in entries:
            domain = entry.get("host", "")
            if not domain:
                continue

            suffix = entry.get("origin_attributes", "")
            entry_type = entry.get("entry_type")
            key = (domain, suffix, entry_type)
            if key in records_by_key:
                repeated += 1
                if warning_collector:
                    warning_collector.add_warning(
                        warning_type="duplicate_entry",
                        category=WARNING_CATEGORY,
                        severity="warning",
                        artifact_type=WARNING_ARTIFACT_TYPE,
                        source_file=source_path,
                        item_name=f"{domain}{suffix}:{entry_type}",
                        item_value="repeated_key_not_ingested",
                        context_json={
                            "expiry_ms": entry.get("expiry_ms"),
                            "state": entry.get("state"),
                            "include_subdomains": entry.get("include_subdomains"),
                            "last_access_days": entry.get("last_access_days"),
                        },
                    )
                continue

            notes = f"last_access_days={entry.get('last_access_days')}, state={entry.get('state')}"
            origin_attributes = format_origin_attributes(suffix)
            if origin_attributes:
                notes += f", origin_attributes={origin_attributes}"
            if entry.get("expiry_ms") and entry.get("expiry_seconds") is None:
                # Not a time that can be shown as a date
                notes += f", expiry_ms={entry['expiry_ms']}"

            records_by_key[key] = {
                "browser": browser,
                "profile": profile,
                # Firefox stores cleartext - use marker plus Firefox's key
                # (host and origin-attribute suffix) for hashed_host
                "hashed_host": f"firefox_cleartext:{domain}{suffix}",
                "decoded_host": domain,
                "decode_method": "cleartext",  # Firefox stores cleartext natively
                "sts_observed": entry.get("expiry_seconds"),  # Unix seconds
                "expiry": entry.get("expiry_seconds"),  # Unix seconds
                "mode": entry.get("mode", "force-https"),
                # None: the value could not be read
                "include_subdomains": entry.get("include_subdomains"),
                "entry_type": entry_type,
                "run_id": run_id,
                "source_path": source_path,
                "discovered_by": discovered_by,
                "partition_index": file_entry.get("partition_index"),
                "fs_type": file_entry.get("fs_type"),
                "logical_path": file_entry.get("logical_path"),
                "forensic_path": file_entry.get("forensic_path"),
                "notes": notes,
            }

        if repeated:
            LOGGER.info(
                "Kept the first of repeated host and type lines; %d line(s) not ingested in %r",
                repeated, source_path,
            )

        records = list(records_by_key.values())
        if not records:
            return 0
        return insert_hsts_entries(evidence_conn, evidence_id, records)

    # ─────────────────────────────────────────────────────────────────
    # Helper Methods
    # ─────────────────────────────────────────────────────────────────

    def _get_e01_context(self, evidence_fs: "EvidenceFS") -> dict:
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
        try:
            import pytsk3
            pytsk_version = pytsk3.TSK_VERSION_STR
        except ImportError:
            pytsk_version = "unknown"

        return f"pytsk3:{pytsk_version}"
