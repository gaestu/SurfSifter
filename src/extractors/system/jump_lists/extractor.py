"""
System Jump Lists & Recent Items Extractor

Windows Jump Lists and Related Shortcuts extraction with multi-partition support.

Jump Lists contain "Recent" and "Frequent" items from taskbar applications:
- For browsers: visited URLs that may survive history clearing
- For other apps: recently opened files (Word docs, media files, etc.)

Extracted artifact types:
- AutomaticDestinations-ms: OLE compound files (recent/frequent items)
- CustomDestinations-ms: Concatenated LNK files (pinned items)
- Recent Items: Standalone .lnk files created when files are opened
- Desktop Shortcuts: User-created or installed shortcuts on desktop
- Taskbar Pinned: User-pinned applications to taskbar (shows intent)
- Start Menu Pinned: User-pinned applications to Start Menu
- Quick Launch: Legacy quick launch items

Multi-partition support: the files are found through the file list, on every
partition of the image, and each is read from its own partition. The file list
is required: without one the run ends with an error, and no filesystem is
searched in its place (#91, #110).

Location patterns:
  %APPDATA%/Microsoft/Windows/Recent/AutomaticDestinations/
  %APPDATA%/Microsoft/Windows/Recent/CustomDestinations/
  %APPDATA%/Microsoft/Windows/Recent/*.lnk
  %USERPROFILE%/Desktop/*.lnk
  %APPDATA%/Microsoft/Internet Explorer/Quick Launch/User Pinned/TaskBar/*.lnk
  %APPDATA%/Microsoft/Internet Explorer/Quick Launch/User Pinned/StartMenu/*.lnk
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from PySide6.QtWidgets import QWidget

from ...base import BaseExtractor, ExtractorMetadata
from ...callbacks import ExtractorCallbacks
from ..._shared.extracted_paths import (
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path
)
from core.statistics_collector import StatisticsCollector
from core.database import insert_urls
from core.output_paths import OutputNames, safe_name

from .appid_registry import load_browser_appids, is_browser_jumplist, get_app_name
from .ole_parser import parse_jumplist_file
from .lnk_parser import extract_url_from_lnk, parse_lnk_data

# Multi-partition discovery support
from extractors._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    abort_on_discovery_error,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
)
from core.logging import get_logger

LOGGER = get_logger(__name__)


# Source types for forensic categorization (used in pin_status)
SOURCE_TYPE_JUMPLIST_AUTO = "jump_list_automatic"
SOURCE_TYPE_JUMPLIST_CUSTOM = "jump_list_custom"
SOURCE_TYPE_RECENT_ITEM = "recent_item"
SOURCE_TYPE_DESKTOP = "desktop"
SOURCE_TYPE_TASKBAR_PINNED = "taskbar_pinned"
SOURCE_TYPE_START_MENU_PINNED = "start_menu_pinned"
SOURCE_TYPE_QUICK_LAUNCH = "quick_launch"


# File list searches for Jump List, Recent Item, and other forensically valuable LNK files.
# Each entry: (source_type, path_pattern, filename_pattern), one file list search.
#
# path_pattern is an SQL LIKE pattern for the path; filename_pattern is a glob
# (``*``, ``?``) or an exact name: discover_from_file_list compares any other
# file name pattern as an exact name (#110). The path patterns are broad;
# _matches_source_type decides the source type of each match.
#
# AutomaticDestinations = recent/frequent items (MRU/MFU)
# CustomDestinations = user-pinned items (Tasks section)
# Standalone .lnk = shortcuts created when files are opened or user-pinned items
#
# Locations (Windows Vista and later; Windows XP under Documents and Settings):
#   Users/*/AppData/Roaming/Microsoft/Windows/Recent/AutomaticDestinations/
#   Users/*/AppData/Roaming/Microsoft/Windows/Recent/CustomDestinations/
#   Users/*/AppData/Roaming/Microsoft/Windows/Recent/*.lnk
#   Documents and Settings/*/Recent/*.lnk
#   Users/*/Desktop/*.lnk, Users/Public/Desktop/*.lnk
#   Users/*/AppData/Roaming/Microsoft/Internet Explorer/Quick Launch/User Pinned/{TaskBar,StartMenu}/*.lnk
#   Users/*/AppData/Roaming/Microsoft/Internet Explorer/Quick Launch/*.lnk
JUMPLIST_PATTERNS = [
    # === Jump Lists (OLE containers) ===
    # AutomaticDestinations (recent/frequent)
    (
        SOURCE_TYPE_JUMPLIST_AUTO,
        "%/Recent/AutomaticDestinations/%",
        "*.automaticDestinations-ms",
    ),
    # CustomDestinations (pinned tasks)
    (
        SOURCE_TYPE_JUMPLIST_CUSTOM,
        "%/Recent/CustomDestinations/%",
        "*.customDestinations-ms",
    ),

    # === Recent Items (standalone LNK files) ===
    # These are created when user opens any file
    (
        SOURCE_TYPE_RECENT_ITEM,
        "%/Recent/%.lnk",
        "*.lnk",
    ),

    # === Desktop Shortcuts ===
    # User-created or installed shortcuts on desktop (shows intent)
    (
        SOURCE_TYPE_DESKTOP,
        "%/Desktop/%.lnk",
        "*.lnk",
    ),

    # === Taskbar Pinned Items ===
    # User-pinned applications to taskbar (shows intent)
    (
        SOURCE_TYPE_TASKBAR_PINNED,
        "%/User Pinned/TaskBar/%.lnk",
        "*.lnk",
    ),

    # === Start Menu Pinned Items ===
    # User-pinned applications to Start Menu (shows intent)
    (
        SOURCE_TYPE_START_MENU_PINNED,
        "%/User Pinned/StartMenu/%.lnk",
        "*.lnk",
    ),

    # === Quick Launch Items ===
    # Direct Quick Launch items (not in User Pinned subfolders)
    (
        SOURCE_TYPE_QUICK_LAUNCH,
        "%/Quick Launch/%.lnk",
        "*.lnk",
    ),
]


class SystemJumpListsExtractor(BaseExtractor):
    """
    Windows Jump Lists extractor with statistics tracking.

    Extracts browser URLs from Windows Jump Lists (AutomaticDestinations-ms files).
    These are OS-level artifacts maintained by Windows that persist independently
    of browser data and can reveal browsing activity after history is cleared.

    Features:
        - AutomaticDestinations-ms file discovery
        - CustomDestinations-ms file discovery
        - Standalone .lnk Recent Items discovery
        - OLE compound file parsing
        - LNK shortcut parsing within Jump Lists
        - Browser AppID recognition (Chrome, Edge, Firefox, Opera, Brave)
        - URL extraction from browser Jump Lists
        - Statistics tracking via StatisticsCollector
    """

    def __init__(self) -> None:
        """Initialize extractor."""
        super().__init__()

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="system_jump_lists",
            display_name="Windows Jump Lists & Recent Items",
            description="Extract browser URLs and file paths from Windows Jump Lists",
            category="system",
            requires_tools=["olefile"],
            can_extract=True,
            can_ingest=True,
        )

    def _check_olefile_available(self) -> tuple[bool, str]:
        """Check if olefile library is available for OLE parsing."""
        try:
            import olefile  # noqa: F401
            return True, ""
        except ImportError:
            return False, (
                "olefile library not installed. "
                "Install with: pip install olefile"
            )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        # Check olefile dependency first
        available, msg = self._check_olefile_available()
        if not available:
            return False, msg
        if evidence_fs is None:
            return False, "No evidence filesystem mounted."
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """Check if ingestion can run."""
        # Check olefile dependency first (needed for parsing during ingestion)
        available, msg = self._check_olefile_available()
        if not available:
            return False, msg
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found - run extraction first"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        """Check if output has existing extraction."""
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: Optional[QWidget] = None) -> QWidget:
        """No configuration needed."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None
    ) -> Path:
        """Return output directory."""
        return case_root / "evidences" / evidence_label / "jump_lists"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Jump List files from evidence with statistics tracking.

        Args:
            evidence_fs: Evidence filesystem interface.
            output_dir: Directory for extracted files.
            config: Extraction configuration.
            callbacks: Progress and logging callbacks.

        Returns:
            True if extraction succeeded, False otherwise.
        """
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        run_id = self._generate_run_id()
        stats = StatisticsCollector.instance()

        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)
        start_time = datetime.now(timezone.utc)

        callbacks.on_step("Initializing Jump Lists extraction")
        LOGGER.info("Starting Jump Lists extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "files": [],
            "status": "ok",
            "notes": [],
        }

        success = False
        status = "failed"
        file_count = 0
        # Set when the discovery failed (no file list, a file_list query
        # failed, or another error): the run is then ended by
        # abort_on_discovery_error, not by the finally block below
        file_list_failed = False

        try:
            callbacks.on_step("Finding Jump List files in the file list")
            
            # Get evidence_conn for file_list discovery (multi-partition support)
            evidence_conn = config.get("evidence_conn")
            
            try:
                jumplist_files = self._discover_jumplist_files(
                    callbacks,
                    evidence_conn=evidence_conn,
                    evidence_id=evidence_id,
                )
            except Exception as exc:
                # No file list, a file list query failed, or another error
                # of the discovery: no filesystem search in its place (#91,
                # #97, #153)
                file_list_failed = True
                return abort_on_discovery_error(
                    exc, "Jump List files", manifest_data, output_dir, callbacks,
                    extractor_name=self.metadata.name, evidence_id=evidence_id,
                    collector=stats,
                )

            if not jumplist_files:
                manifest_data["status"] = "skipped"
                manifest_data["notes"].append("No Jump List files found (non-Windows image?)")
                LOGGER.info("No Jump List files found")
                status = "success"  # Not finding files is not an error
            else:
                LOGGER.info(
                    "Starting Jump Lists file extraction: %d files to copy",
                    len(jumplist_files),
                )
                callbacks.on_progress(0, len(jumplist_files), "Copying Jump List files")
                
                # Pre-load browser AppIDs once (avoid reloading for every file)
                browser_appids = load_browser_appids()
                
                # Group files by partition: each file is read from the
                # partition the file list gives for it (#90)
                files_by_partition: Dict[int, List[Dict]] = {}
                for file_info in jumplist_files:
                    part_idx = file_info.get("partition_index")
                    files_by_partition.setdefault(part_idx, []).append(file_info)

                file_idx = 0
                cancelled = False
                # The names of the copies of this run: two files never share one
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
                for partition_idx in sorted(files_by_partition):
                    partition_files = files_by_partition[partition_idx]
                    if callbacks.is_cancelled():
                        cancelled = True
                        break

                    try:
                        # Files of the open partition are read from the open
                        # filesystem, the others from their own partition.
                        with open_listed_partition(evidence_fs, partition_idx) as fs:
                            for file_info in partition_files:
                                if callbacks.is_cancelled():
                                    cancelled = True
                                    break

                                try:
                                    file_idx += 1
                                    LOGGER.info(
                                        "Extracting file %d/%d: %s (partition %s)",
                                        file_idx, len(jumplist_files),
                                        file_info['logical_path'], partition_idx,
                                    )
                                    callbacks.on_progress(
                                        file_idx, len(jumplist_files), f"Copying {file_info['filename']}"
                                    )

                                    extracted_file = self._extract_file(
                                        fs,
                                        file_info,
                                        output_dir,
                                        callbacks,
                                        browser_appids=browser_appids,
                                        output_names=output_names,
                                    )
                                    manifest_data["files"].append(extracted_file)
                                    if extracted_file.get("copy_status") == "error":
                                        record_failed_copy(
                                            manifest_data, callbacks,
                                            file_info["logical_path"], partition_idx,
                                            extracted_file.get("error_message"),
                                        )
                                        if stats:
                                            stats.report_failed(evidence_id, self.metadata.name, files=1)

                                except Exception as e:
                                    error_msg = f"Failed to extract {file_info['logical_path']}: {e}"
                                    LOGGER.error(error_msg, exc_info=True)
                                    manifest_data["notes"].append(error_msg)
                                    manifest_data["status"] = "partial"
                    except PartitionUnavailable as exc:
                        # Partition cannot be opened, or a numbered row on
                        # evidence without EWF paths (#79): its files are not
                        # copied, and the run is partial
                        record_skipped_partition(
                            manifest_data, callbacks, partition_idx,
                            [file_info["logical_path"] for file_info in partition_files],
                            exc.reason, "Jump List file",
                        )
                        file_idx += len(partition_files)

                    if cancelled:
                        break

                if cancelled:
                    manifest_data["status"] = "cancelled"
                    status = "cancelled"

                if manifest_data["status"] != "cancelled":
                    status = "success" if manifest_data["status"] == "ok" else "partial"

            file_count = len(manifest_data["files"])
            success = manifest_data["status"] != "error"

            LOGGER.info(
                "Jump Lists extraction complete: %d files, status=%s, duration=%.2fs",
                file_count,
                manifest_data["status"],
                (datetime.now(timezone.utc) - start_time).total_seconds(),
            )

            return success

        except Exception as e:
            status = "failed"
            manifest_data["status"] = "error"
            manifest_data["notes"].append(f"Extraction failed: {e}")
            LOGGER.error("Jump Lists extraction failed: %s", e, exc_info=True)
            raise

        finally:
            # After a failed discovery the manifest is written and the
            # statistics run is finished already (abort_on_discovery_error)
            if not file_list_failed:
                # Always write manifest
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

                if stats:
                    stats.report_discovered(evidence_id, self.metadata.name, files=file_count)
                    stats.finish_run(evidence_id, self.metadata.name, status)

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """
        Parse Jump List files and ingest browser URLs with statistics tracking.

        Args:
            output_dir: Directory with extraction output.
            evidence_conn: Evidence database connection.
            evidence_id: Evidence identifier.
            config: Ingestion configuration.
            callbacks: Progress and logging callbacks.

        Returns:
            Dictionary with record counts by type.
        """
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.instance()

        # Read run_id from manifest to correlate with extraction stats
        manifest_path = output_dir / "manifest.json"
        run_id = config.get("run_id", "")
        if not run_id and manifest_path.exists():
            try:
                manifest = json.loads(manifest_path.read_text())
                run_id = manifest.get("run_id", "")
            except (json.JSONDecodeError, IOError):
                pass
        if not run_id:
            run_id = self._generate_run_id()

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        if manifest_path.exists():
            try:
                listed = json.loads(manifest_path.read_text()).get("files", [])
            except (json.JSONDecodeError, IOError):
                listed = []
            missing = missing_files(
                (
                    entry.get("extracted_path", entry.get("filename"))
                    for entry in listed
                    if entry.get("copy_status") != "error"
                ),
                output_dir,
            )
            if missing:
                report_missing_files(
                    callbacks, missing,
                    extractor_name=self.metadata.name, evidence_id=evidence_id,
                    evidence_label=evidence_label, run_id=run_id,
                )
                return {"jump_list_entries": 0, "urls": 0}

        # Continue statistics tracking from extraction phase (same extractor name)
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)
        start_time = datetime.now(timezone.utc)

        result: Dict[str, int] = {"jump_list_entries": 0, "urls": 0}
        status = "failed"

        try:
            callbacks.on_step("Reading manifest")

            if not manifest_path.exists():
                callbacks.on_error("Manifest not found", str(manifest_path))
                return result

            manifest_data = json.loads(manifest_path.read_text())
            files = manifest_data.get("files", [])

            if not files:
                callbacks.on_log("No Jump List files to ingest", "warning")
                status = "success"
                return result

            total_entries = 0
            total_urls = 0

            # Clear previous run data
            self._clear_previous_run(evidence_conn, evidence_id, run_id)

            # Load browser AppIDs
            browser_appids = load_browser_appids()

            callbacks.on_progress(0, len(files), "Parsing Jump List files")

            for i, file_entry in enumerate(files):
                if callbacks.is_cancelled():
                    status = "cancelled"
                    break

                if file_entry.get("copy_status") == "error":
                    continue

                callbacks.on_progress(i + 1, len(files), f"Parsing {file_entry['filename']}")

                try:
                    # The stored path is relative to the output folder; one of an
                    # earlier version is absolute and is mapped to it (#174)
                    extracted_path = file_entry.get("extracted_path", file_entry.get("filename", ""))
                    file_path = resolve_stored_path(extracted_path, output_dir)

                    # Check if this is a browser Jump List
                    appid = file_entry.get("appid", "")
                    is_browser, browser_name = is_browser_jumplist(appid, browser_appids)
                    app_name = get_app_name(appid)

                    # Log what we're processing
                    filename = file_entry['filename']
                    is_standalone_lnk = filename.lower().endswith('.lnk')
                    source_type = file_entry.get("source_type", "")
                    
                    # Determine source description for logging
                    source_desc_map = {
                        SOURCE_TYPE_JUMPLIST_AUTO: f"{app_name} Jump List (Recent)",
                        SOURCE_TYPE_JUMPLIST_CUSTOM: f"{app_name} Jump List (Pinned)",
                        SOURCE_TYPE_RECENT_ITEM: "Recent Item",
                        SOURCE_TYPE_DESKTOP: "Desktop Shortcut",
                        SOURCE_TYPE_TASKBAR_PINNED: "Taskbar Pinned",
                        SOURCE_TYPE_START_MENU_PINNED: "Start Menu Pinned",
                        SOURCE_TYPE_QUICK_LAUNCH: "Quick Launch",
                    }
                    source_desc = source_desc_map.get(source_type, "LNK File")

                    if is_standalone_lnk:
                        callbacks.on_log(f"Processing {source_desc}: {filename}", "info")
                    else:
                        callbacks.on_log(f"Processing {app_name} Jump List", "info")

                    # Parse based on file type
                    if is_standalone_lnk:
                        # Standalone LNK file - parse directly
                        lnk_data = parse_lnk_data(file_path.read_bytes())
                        if lnk_data:
                            # Wrap in list with pin_status for consistency
                            lnk_data["pin_status"] = "recent_item"
                            entries = [lnk_data]
                        else:
                            entries = []
                    else:
                        # Jump List container (auto-detects OLE vs Custom format)
                        entries = parse_jumplist_file(file_path)

                    if not entries:
                        continue

                    # Process entries
                    discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

                    jl_records = []
                    url_records = []

                    for entry in entries:
                        # Try to extract URL from LNK (primarily useful for browsers)
                        url = entry.get("url")
                        if not url:
                            url = extract_url_from_lnk(entry)

                        # Extract title
                        # For standalone LNK: use the .lnk filename (e.g., "Faronics_DFS.lnk" -> "Faronics_DFS")
                        # For Jump List entries: use target filename
                        title = entry.get("title")
                        if not title:
                            if is_standalone_lnk:
                                # Use LNK filename without extension as title
                                title = filename.rsplit('.', 1)[0] if '.' in filename else filename
                            else:
                                target_path = entry.get("target_path", "")
                                if target_path:
                                    # Use filename as title (e.g., "report.docx")
                                    title = target_path.replace("\\", "/").split("/")[-1]

                        jl_record = {
                            "appid": appid if not is_standalone_lnk else "",
                            "browser": browser_name if is_browser else "",
                            "jumplist_path": file_entry["logical_path"],
                            "entry_id": entry.get("entry_id"),
                            "target_path": entry.get("target_path"),
                            "arguments": entry.get("arguments"),
                            "working_directory": entry.get("working_directory"),
                            "url": url,
                            "title": title,
                            "lnk_creation_time": entry.get("creation_time"),
                            "lnk_modification_time": entry.get("modification_time"),
                            # Prefer DestList access_time (Windows-level "last used")
                            # when available; fall back to LNK header access_time
                            "lnk_access_time": (
                                entry.get("destlist_access_time")
                                or entry.get("access_time")
                            ),
                            "access_count": entry.get("access_count"),
                            # pin_status: use source_type for LNK files, or entry pin_status for Jump Lists
                            "pin_status": source_type if is_standalone_lnk else entry.get("pin_status", "recent"),
                            "run_id": run_id,
                            "source_path": file_entry["logical_path"],
                            "discovered_by": discovered_by,
                            "partition_index": file_entry.get("partition_index"),
                        }
                        jl_records.append(jl_record)

                        # Add any valid URLs to the urls table (forensically valuable from any app)
                        if url:
                            domain = self._extract_domain(url)
                            url_records.append({
                                "url": url,
                                "domain": domain,
                                "scheme": url.split("://")[0] if "://" in url else None,
                                "discovered_by": discovered_by,
                                "source_path": file_entry["logical_path"],
                                "notes": f"From {source_desc}",
                                "run_id": run_id,
                            })

                    # Insert records
                    if jl_records:
                        count = self._insert_jumplist_entries(
                            evidence_conn, evidence_id, jl_records
                        )
                        total_entries += count

                    if url_records:
                        insert_urls(evidence_conn, evidence_id, url_records)
                        total_urls += len(url_records)

                    callbacks.on_log(
                        f"Extracted {len(jl_records)} entries" +
                        (f", {len(url_records)} URLs" if url_records else ""),
                        "info"
                    )

                except Exception as e:
                    LOGGER.error("Failed to ingest %s: %s", file_entry['filename'], e, exc_info=True)
                    callbacks.on_error(f"Ingestion failed: {file_entry['filename']}", str(e))

            evidence_conn.commit()

            result = {"jump_list_entries": total_entries, "urls": total_urls}
            status = "success"

            LOGGER.info(
                "Jump Lists ingestion completed: entries=%d, urls=%d, duration=%.2fs",
                total_entries,
                total_urls,
                (datetime.now(timezone.utc) - start_time).total_seconds(),
            )

            return result

        except Exception as e:
            status = "failed"
            LOGGER.error("Jump Lists ingestion failed: %s", e, exc_info=True)
            raise

        finally:
            if stats:
                entries = result.get("jump_list_entries", 0)
                urls = result.get("urls", 0)
                stats.report_ingested(evidence_id, self.metadata.name, entries=entries, urls=urls)
                stats.finish_run(evidence_id, self.metadata.name, status)

    # Helper Methods

    def _generate_run_id(self) -> str:
        """Generate unique run ID: timestamp + UUID4 prefix."""
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        uid = uuid.uuid4().hex[:8]
        return f"{ts}_{uid}"

    def _discover_jumplist_files(
        self,
        callbacks: ExtractorCallbacks,
        evidence_conn=None,
        evidence_id: int = 1,
    ) -> List[Dict]:
        """
        Find the Jump List files of every partition through the file list.

        The file list is the only source: no filesystem is searched, also
        when the file list has no match (#91, #110).

        Args:
            callbacks: Progress callbacks
            evidence_conn: Evidence database connection (for file_list query)
            evidence_id: Evidence ID (for file_list query)

        Returns:
            List of file info dicts with logical_path, filename, appid, user,
            source_type, partition_index and inode. Empty if the file list
            has no match.

        Raises:
            FileListMissingError: If the evidence has no file list.
            FileListQueryError: If a file_list query fails (database error).
        """
        count = require_file_list(evidence_conn, evidence_id)
        callbacks.on_log(f"Using file_list for discovery ({count} files indexed)", "info")

        jumplist_files = []
        # The same path on two partitions is two files
        seen: set[tuple[Optional[int], str]] = set()

        for source_type, path_pattern, filename_pattern in JUMPLIST_PATTERNS:
            result = discover_from_file_list(
                evidence_conn,
                evidence_id,
                filename_patterns=[filename_pattern],
                path_patterns=[path_pattern],
            )

            for match in result.get_all_matches():
                path_str = match.file_path

                # The path patterns are broad SQL LIKE patterns; the source
                # type is decided here
                if not self._matches_source_type(path_str, source_type):
                    continue

                key = (match.partition_index, path_str)
                if key in seen:
                    continue
                seen.add(key)

                filename = match.file_name
                appid = filename.split('.')[0] if not filename.lower().endswith('.lnk') else ""
                user = self._extract_user_from_path(path_str)

                jumplist_files.append({
                    "logical_path": path_str,
                    "filename": filename,
                    "appid": appid,
                    "user": user,
                    "source_type": source_type,
                    "partition_index": match.partition_index,
                    "inode": match.inode,
                })

                callbacks.on_log(
                    f"Found {source_type} on partition {match.partition_index}: {filename}",
                    "debug",
                )

        partitions = sorted({f["partition_index"] for f in jumplist_files})
        callbacks.on_log(
            f"Total: {len(jumplist_files)} Jump List files found"
            + (f" on partition(s) {', '.join(str(p) for p in partitions)}" if partitions else ""),
            "info",
        )
        return jumplist_files

    def _matches_source_type(self, path: str, source_type: str) -> bool:
        """
        Verify a path matches the expected source type.
        
        Used to filter file_list results more precisely since SQL LIKE
        patterns can be overly broad.
        """
        path_lower = path.lower()
        
        if source_type == SOURCE_TYPE_JUMPLIST_AUTO:
            return "/automaticdestinations/" in path_lower and path_lower.endswith(".automaticdestinations-ms")
        elif source_type == SOURCE_TYPE_JUMPLIST_CUSTOM:
            return "/customdestinations/" in path_lower and path_lower.endswith(".customdestinations-ms")
        elif source_type == SOURCE_TYPE_RECENT_ITEM:
            # Recent Items: in Recent folder but NOT in AutomaticDestinations or CustomDestinations
            return (
                "/recent/" in path_lower and 
                path_lower.endswith(".lnk") and
                "/automaticdestinations/" not in path_lower and
                "/customdestinations/" not in path_lower
            )
        elif source_type == SOURCE_TYPE_DESKTOP:
            return "/desktop/" in path_lower and path_lower.endswith(".lnk")
        elif source_type == SOURCE_TYPE_TASKBAR_PINNED:
            return "/user pinned/taskbar/" in path_lower and path_lower.endswith(".lnk")
        elif source_type == SOURCE_TYPE_START_MENU_PINNED:
            return "/user pinned/startmenu/" in path_lower and path_lower.endswith(".lnk")
        elif source_type == SOURCE_TYPE_QUICK_LAUNCH:
            # Quick Launch but NOT in User Pinned subfolders
            return (
                "/quick launch/" in path_lower and
                path_lower.endswith(".lnk") and
                "/user pinned/" not in path_lower
            )
        return True

    def _extract_user_from_path(self, path: str) -> str:
        """Extract Windows username from path."""
        parts = path.split('/')
        try:
            idx = parts.index("Users")
            return parts[idx + 1] if idx + 1 < len(parts) else "unknown"
        except ValueError:
            try:
                idx = parts.index("Documents and Settings")
                return parts[idx + 1] if idx + 1 < len(parts) else "unknown"
            except ValueError:
                return "unknown"

    @staticmethod
    def _output_name(file_info: Dict) -> str:
        """
        Name of the copy in the output folder.

        The same file name occurs on several partitions (dual boot, cloned
        system) and for several users (a Jump List is named after the AppID),
        so the name holds the partition, the user and a hash of the source
        path: ``p{partition}_{user}_{sha256(path)[:8]}_{file name}``, as in
        the IE / Edge Legacy extractors. Path separators and parent-directory
        names cannot leave the output folder.
        """
        source_path = file_info["logical_path"]
        partition_index = file_info.get("partition_index")
        user = str(file_info.get("user") or "unknown")
        safe_user = user.replace(" ", "_").replace("/", "_").replace("\\", "_")
        original_name = str(file_info.get("filename") or "").replace("/", "_").replace("\\", "_")
        path_hash = hashlib.sha256(source_path.encode("utf-8", "surrogatepass")).hexdigest()[:8]
        return f"p{partition_index}_{safe_user}_{path_hash}_{original_name}"

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        browser_appids: Optional[Dict[str, str]] = None,
        output_names: Optional[OutputNames] = None,
    ) -> Dict:
        """Copy Jump List file to workspace.

        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy.
        """
        dest_name = self._output_name(file_info)
        try:
            source_path = file_info["logical_path"]
            filename = file_info["filename"]

            callbacks.on_log(f"Copying {source_path}", "info")
            LOGGER.info("Reading %s from evidence", source_path)

            file_content = evidence_fs.read_file(source_path)
            LOGGER.info(
                "Read %d bytes from %s, writing to workspace",
                len(file_content), source_path,
            )
            # The hash is short: two paths with the same hash get numbered copies
            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            dest_path = output_names.unique(safe_name(dest_name, 200), source_path)
            dest_path.write_bytes(file_content)

            md5 = hashlib.md5(file_content).hexdigest()
            sha256 = hashlib.sha256(file_content).hexdigest()

            # Check if browser Jump List (use pre-loaded appids if available)
            if browser_appids is None:
                browser_appids = load_browser_appids()
            is_browser, browser = is_browser_jumplist(file_info["appid"], browser_appids)

            return {
                "copy_status": "ok",
                "size_bytes": len(file_content),
                "md5": md5,
                "sha256": sha256,
                # Relative to the output folder: the case folder can be moved (#174)
                "extracted_path": stored_path(dest_path, output_dir),
                "filename": filename,
                "appid": file_info["appid"],
                "user": file_info["user"],
                "logical_path": source_path,
                "is_browser": is_browser,
                "browser": browser,
                "source_type": file_info.get("source_type", ""),
                "partition_index": file_info.get("partition_index"),
                "inode": file_info.get("inode"),
            }

        except Exception as e:
            LOGGER.error("Failed to extract %s: %s", file_info.get('logical_path'), e)
            callbacks.on_log(f"Failed to extract {file_info['logical_path']}: {e}", "error")
            return {
                "copy_status": "error",
                "error_message": str(e),
                # For the extracted_files audit: its error text, and the name
                # the copy would have had, which keeps the failures of the
                # same path on two partitions apart (no file is written)
                "error": str(e),
                "local_filename": dest_name,
                "filename": file_info.get("filename"),
                "appid": file_info.get("appid"),
                "logical_path": file_info.get("logical_path"),
                "source_type": file_info.get("source_type", ""),
                "partition_index": file_info.get("partition_index"),
                "inode": file_info.get("inode"),
            }

    def _clear_previous_run(self, evidence_conn, evidence_id: int, run_id: str) -> None:
        """Clear data from previous runs before ingestion.

        Clears ALL Jump List entries for this evidence, not just the current run_id,
        to avoid UNIQUE constraint violations when re-ingesting.
        """
        try:
            # Clear all Jump List entries for this evidence (re-ingestion scenario)
            cursor = evidence_conn.execute(
                "DELETE FROM jump_list_entries WHERE evidence_id = ?",
                (evidence_id,)
            )
            deleted = cursor.rowcount

            # Clear associated URLs (discovered_by starts with system_jump_lists)
            cursor = evidence_conn.execute(
                "DELETE FROM urls WHERE evidence_id = ? AND discovered_by LIKE 'system_jump_lists:%'",
                (evidence_id,)
            )

            if deleted > 0:
                LOGGER.info("Cleared %d Jump List entries from previous ingestion", deleted)
        except Exception as e:
            LOGGER.warning("Failed to clear previous run: %s", e)

    def _insert_jumplist_entries(
        self,
        evidence_conn,
        evidence_id: int,
        records: List[Dict]
    ) -> int:
        """Insert Jump List entries into database."""
        from core.database import insert_jump_list_entries
        return insert_jump_list_entries(evidence_conn, evidence_id, records)

    def _extract_domain(self, url: str) -> Optional[str]:
        """Extract domain from URL."""
        try:
            from urllib.parse import urlparse
            parsed = urlparse(url)
            return parsed.netloc.lower() if parsed.netloc else None
        except Exception:
            return None
