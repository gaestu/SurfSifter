"""
Internet Explorer WebCache Extractor

Extracts the WebCacheV01.dat ESE database from evidence images.
This is the core extractor that copies the raw WebCache database and its
log files for subsequent parsing by artifact-specific extractors.

The WebCache database contains:
- History: Browsing history entries
- Cookies: Cookie data
- iedownload: Download history
- Content: Cached content metadata
- DOMStore: DOM storage

Features:
- Multi-partition discovery via file_list
- ESE journal/log file copying for database recovery
- Forensic provenance tracking
- StatisticsCollector integration
"""

from __future__ import annotations

import hashlib
import json
import posixpath
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List, Tuple

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.extracted_paths import (
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    abort_on_discovery_error,
    get_ewf_paths_from_evidence_fs,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_failed_copies,
    record_skipped_partition,
    same_listed_partition,
)
from ...._shared.listed_file_copy import remove_partial_output
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from ...._shared.transaction_state import ESE_DATABASE, record_copy_state
from .._patterns import (
    detect_browser_from_path,
    extract_user_from_path,
)
from .._ese_reader import check_ese_available
from core.logging import get_logger
from core.wof import WofError
from core.output_paths import OutputNames, safe_name
from ...._shared.run_id import run_id_for


LOGGER = get_logger("extractors.browser.ie_legacy.webcache")

# The ESE log and journal files beside a WebCacheV01.dat, as file name
# patterns of the file list query (#163). "V01*.log" holds V01.log,
# V01tmp.log and the numbered logs (V0100001.log, ...).
LOG_NAME_PATTERNS = ("V01*.log", "V01.chk", "WebCacheV01.jfm", "V01res*.jrs")
# Copied first, in this order; then the numbered logs, then the reserved
# journal files, each by name
FIXED_LOG_NAMES = ("v01.log", "v01.chk", "v01tmp.log", "webcachev01.jfm")


def _log_artifact_type(file_name: str) -> Optional[str]:
    """
    ``artifact_type`` of the manifest entry of a log or journal file of a
    WebCache database, or None for a name that is none of them. Names are
    compared without regard to case, as the file list query compares them.
    """
    name = file_name.lower()
    if name in FIXED_LOG_NAMES:
        return "webcache_log"
    if name.startswith("v01res") and name.endswith(".jrs"):
        return "webcache_reserved_log"
    if name.startswith("v01") and name.endswith(".log"):
        return "webcache_log"
    return None


def _log_order(file_name: str) -> Tuple[int, str]:
    name = file_name.lower()
    if name in FIXED_LOG_NAMES:
        return FIXED_LOG_NAMES.index(name), ""
    if name.endswith(".jrs"):
        return len(FIXED_LOG_NAMES) + 1, name
    return len(FIXED_LOG_NAMES), name


class IEWebCacheExtractor(BaseExtractor):
    """
    Extract WebCacheV01.dat ESE database from IE/Legacy Edge.

    This extractor handles the raw extraction phase - copying the WebCache
    database and its associated log files from the evidence image to the
    case workspace.

    The ingestion phase is handled by artifact-specific extractors:
    - IEHistoryExtractor: Parse history entries
    - IECookiesExtractor: Parse cookie entries
    - IEDownloadsExtractor: Parse download entries

    WebCache Location:
        %LOCALAPPDATA%\\Microsoft\\Windows\\WebCache\\WebCacheV01.dat

    Associated Files (looked up in the file list, in the folder of the
    database and on its partition, #163):
        - V01.log, V01.chk: Transaction logs
        - V01*.log: Additional logs
        - V01res*.jrs: Reserved logs
        - WebCacheV01.jfm: Flush map
    """

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="ie_webcache",
            display_name="IE/Edge WebCache",
            description="Extract WebCacheV01.dat database (History, Cookies, Downloads)",
            category="browser",
            requires_tools=[],  # ESE library checked at runtime
            can_extract=True,
            can_ingest=False,  # Ingestion handled by artifact-specific extractors
        )

    @property
    def downstream_extractors(self) -> List[str]:
        """IE WebCache extraction triggers downstream IE artifact ingesters."""
        return ["ie_history", "ie_cookies", "ie_downloads", "ie_cache_metadata"]

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        if evidence_fs is None:
            return False, "No evidence filesystem mounted"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """
        WebCache extractor doesn't do ingestion.

        Use IEHistoryExtractor, IECookiesExtractor, etc. for ingestion.
        """
        return False, "Use artifact-specific extractors for ingestion (IEHistoryExtractor, etc.)"

    def has_existing_output(self, output_dir: Path) -> bool:
        """Check if output directory has existing extraction output."""
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No configuration options."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None
    ) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "ie_webcache"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract WebCache database and log files from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for WebCacheV01.dat files (all partitions via file_list)
            3. Copy WebCache files and associated logs to output_dir/
            4. Calculate hashes, collect E01 context
            5. Write manifest.json
        """
        callbacks.on_step("Initializing IE/Edge WebCache extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting IE/Edge WebCache extraction (run_id=%s)", run_id)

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
            "schema_version": "1.0.0",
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

        # Scan for WebCache files
        callbacks.on_step("Scanning for WebCache databases")

        try:
            count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "WebCache files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, callbacks
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "WebCache files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        # The log and journal files of the databases, from the file list (#163)
        try:
            log_count = self._discover_log_files(
                evidence_conn, evidence_id, files_by_partition,
                directory_evidence=get_ewf_paths_from_evidence_fs(evidence_fs) is None,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "WebCache log files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        # Flatten for counting
        all_files = []
        for files_list in files_by_partition.values():
            all_files.extend(files_list)

        # Update manifest with partition info
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        manifest_data["partitions_with_artifacts"] = sorted(
            p for p, files in files_by_partition.items() if files
        )

        # Report discovered files
        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=len(all_files))
            if log_count:
                collector.report_discovered(evidence_id, self.metadata.name, log_files=log_count)

        callbacks.on_log(f"Found {len(all_files)} WebCache file(s) across {len(files_by_partition)} partition(s)")

        if not all_files:
            LOGGER.info("No WebCache files found")
            manifest_data["notes"].append("No WebCacheV01.dat files found in evidence")
        else:
            callbacks.on_progress(0, len(all_files), "Extracting WebCache databases")

            file_index = 0
            # The names of the copies of this run: two databases never share
            # one, and the logs of a database are named after the name it got
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            # Process each partition
            for partition_index in sorted(files_by_partition.keys()):
                if manifest_data["status"] == "cancelled":
                    break
                partition_files = files_by_partition[partition_index]

                # Every file is read from the partition the file list gives
                # for it. A partition that cannot be read is skipped (#79, #90, #111).
                try:
                    with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                        for file_info in partition_files:
                            if callbacks.is_cancelled():
                                # The copy is incomplete: not reused, not ingested (#96)
                                manifest_data["status"] = "cancelled"
                                manifest_data["notes"].append(
                                    f"Extraction cancelled after {file_index} of {len(all_files)} file(s)"
                                )
                                break

                            file_index += 1
                            callbacks.on_progress(
                                file_index, len(all_files),
                                f"Extracting {file_info.get('user', 'unknown')} WebCache"
                            )

                            database_copied = False
                            try:
                                # Copy main WebCache file
                                result = self._extract_file(
                                    fs_to_use, file_info, output_dir, callbacks,
                                    output_names=output_names,
                                )
                                result["partition_index"] = partition_index
                                result["user"] = file_info.get("user", "unknown")
                                result["browser"] = file_info.get("browser", "ie")
                                manifest_data["files"].append(result)
                                database_copied = True
                                # A database that was not shut down
                                # cleanly: the log files are copied but
                                # cannot be applied (#176)
                                record_copy_state(
                                    result,
                                    resolve_stored_path(result["extracted_path"], output_dir),
                                    ESE_DATABASE,
                                    source_path=file_info["logical_path"],
                                    partition_index=partition_index,
                                    manifest_data=manifest_data, callbacks=callbacks,
                                )

                                # Copy the log files the file list has for it
                                log_files, logs_cancelled = self._extract_log_files(
                                    fs_to_use, file_info, output_dir, callbacks,
                                    output_names=output_names,
                                    database_name=Path(result["extracted_path"]).name,
                                    manifest_data=manifest_data,
                                    partition_index=partition_index,
                                )
                                for log_file in log_files:
                                    log_file["partition_index"] = partition_index
                                    log_file["file_type"] = "log"
                                    manifest_data["files"].append(log_file)
                                failed_logs = sum(
                                    1 for log_file in log_files
                                    if log_file["copy_status"] == "error"
                                )
                                if failed_logs and collector:
                                    collector.report_failed(
                                        evidence_id, self.metadata.name, log_files=failed_logs,
                                    )
                                if logs_cancelled:
                                    # The copy is incomplete: not reused, not ingested (#96)
                                    manifest_data["status"] = "cancelled"
                                    manifest_data["notes"].append(
                                        "Extraction cancelled while copying the log files of "
                                        f"{file_info['logical_path']}"
                                    )
                                    break

                            except Exception as e:
                                error_msg = f"Failed to extract {file_info.get('logical_path')}: {e}"
                                LOGGER.error(error_msg, exc_info=True)
                                callbacks.on_error(error_msg, "")
                                record_failed_copy(
                                    manifest_data, callbacks, file_info.get("logical_path"),
                                    partition_index, e,
                                )
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                                if not database_copied:
                                    # Its logs are not copied: they are named
                                    # after the copy of the database and belong
                                    # to it. They are named as failed (#163).
                                    log_paths = [
                                        log["logical_path"]
                                        for log in file_info.get("log_files") or []
                                    ]
                                    if log_paths:
                                        record_failed_copies(
                                            manifest_data, callbacks, partition_index, log_paths,
                                            "the database they belong to could not be copied",
                                            artifact="WebCache log or journal file",
                                        )
                                        if collector:
                                            collector.report_failed(
                                                evidence_id, self.metadata.name,
                                                log_files=len(log_paths),
                                            )
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [file_info["logical_path"] for file_info in partition_files],
                        exc.reason, "WebCache database",
                    )
                    # The log and journal files of these databases are not
                    # read either (#163)
                    log_paths = [
                        log["logical_path"]
                        for file_info in partition_files
                        for log in file_info.get("log_files") or []
                    ]
                    if log_paths:
                        record_skipped_partition(
                            manifest_data, callbacks, partition_index, log_paths,
                            exc.reason, "WebCache log or journal file",
                        )
                    file_index += len(partition_files)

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
            "IE/Edge WebCache extraction complete: %d files from %d partition(s), status=%s",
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
        Ingestion is handled by artifact-specific extractors.

        Only checks that the files the manifest names are in the output
        folder: a missing one is reported as an error (#174).
        """
        manifest_path = output_dir / "manifest.json"
        if manifest_path.exists():
            try:
                manifest_data = json.loads(manifest_path.read_text())
            except (OSError, ValueError) as exc:
                callbacks.on_error("Could not read the manifest", str(exc))
                return {}
            missing = missing_files(
                (
                    entry.get("extracted_path")
                    for entry in manifest_data.get("files", [])
                    if entry.get("copy_status") != "error"
                ),
                output_dir,
            )
            if missing:
                report_missing_files(
                    callbacks, missing,
                    extractor_name=self.metadata.name, evidence_id=evidence_id,
                    evidence_label=config.get("evidence_label", ""),
                    run_id=manifest_data.get("run_id", ""),
                )
                return {}
        callbacks.on_log(
            "WebCache extractor only handles extraction. "
            "Use IEHistoryExtractor for history ingestion.",
            "info"
        )
        return {}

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

        # ESE library
        ese_ok, ese_info = check_ese_available()
        if ese_ok:
            versions.append(f"ese:{ese_info}")
        else:
            versions.append("ese:not_installed")

        # pytsk3/pyewf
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
        callbacks: ExtractorCallbacks,
    ) -> Dict[int, List[Dict]]:
        """
        Discover WebCache files across ALL partitions using file_list.
        """
        # Query file_list for WebCache files
        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=["WebCacheV01.dat"],
            path_patterns=["%WebCache%"],
        )

        if result.is_empty:
            callbacks.on_log(
                "No WebCache files found in file_list",
                "info"
            )
            return {}

        if result.is_multi_partition:
            callbacks.on_log(
                f"Found WebCache files on {len(result.partitions_with_matches)} partitions: "
                f"{result.partitions_with_matches}",
                "info"
            )

        # Convert to extractor format
        files_by_partition: Dict[int, List[Dict]] = {}

        for partition_index, matches in result.matches_by_partition.items():
            files_list = []
            for match in matches:
                # Skip non-WebCache files
                if not match.file_name.lower() == "webcachev01.dat":
                    continue

                browser = detect_browser_from_path(match.file_path)
                user = extract_user_from_path(match.file_path)

                files_list.append({
                    "logical_path": match.file_path,
                    "browser": browser,
                    "user": user,
                    "artifact_type": "webcache",
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })

                callbacks.on_log(
                    f"Found WebCache on partition {partition_index}: {match.file_path}",
                    "info"
                )

            if files_list:
                files_by_partition[partition_index] = files_list

        return files_by_partition

    def _discover_log_files(
        self,
        evidence_conn,
        evidence_id: int,
        files_by_partition: Dict[int, List[Dict]],
        *,
        directory_evidence: bool,
    ) -> int:
        """
        Look up the log and journal files of each database in the file list (#163).

        One query by file name (``LOG_NAME_PATTERNS``, without regard to
        case; deleted entries left out, as for the databases). A file
        belongs to a database if the file list has it in the same folder (its
        path without the file name is the one of the database, character for
        character) and on the same partition by ``same_listed_partition``: on
        a folder evidence (``directory_evidence``, no EWF paths) the rows
        without a partition number (0, -1 or no value) are the one file
        system. Files in other folders, also below the folder of the
        database, are not taken.

        Each database dict gets ``log_files``: one dict per file
        (``logical_path`` as the file list gives it, ``artifact_type``,
        ``inode``, ``size_bytes`` and the keys of ``listed_row`` of its own
        row, for its read), in the order they are copied. A path
        that the file list has more than once is taken once.

        Returns:
            The number of log and journal files found for the databases (a
            file in the folder of two databases counts twice)

        Raises:
            FileListQueryError: If the query fails
        """
        if not files_by_partition:
            return 0
        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=list(LOG_NAME_PATTERNS),
        )
        # Folder -> (partition of the row, log) for each row
        by_folder: Dict[str, List[Tuple[int, Dict]]] = {}
        for match in result.get_all_matches():
            artifact_type = _log_artifact_type(posixpath.basename(match.file_path))
            if artifact_type is None:
                continue
            by_folder.setdefault(posixpath.dirname(match.file_path), []).append((
                match.partition_index,
                {
                    "logical_path": match.file_path,
                    "artifact_type": artifact_type,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    # The row of the log for its read (#227)
                    **listed_row(match),
                },
            ))

        found = 0
        for partition_index, files_list in files_by_partition.items():
            for file_info in files_list:
                listed: Dict[str, Dict] = {}
                for row_partition, log in by_folder.get(
                    posixpath.dirname(file_info["logical_path"]), []
                ):
                    if same_listed_partition(row_partition, partition_index, directory_evidence):
                        # A path that the file list has twice is copied once
                        listed.setdefault(log["logical_path"], dict(log))
                file_info["log_files"] = sorted(
                    listed.values(),
                    key=lambda log: (
                        _log_order(posixpath.basename(log["logical_path"])),
                        log["logical_path"],
                    ),
                )
                found += len(file_info["log_files"])
        return found

    @staticmethod
    def _output_prefix(file_info: Dict) -> str:
        """
        Output file name prefix of one WebCache database and its log files.

        Partition, user and a hash of the database path: the files of two
        WebCache folders never share a name, also for the same user name on
        two partitions or in two folders of one partition (#113).
        """
        user = file_info.get("user", "unknown")
        safe_user = user.replace(" ", "_").replace("/", "_").replace("\\", "_")
        partition_index = file_info.get("partition_index", 0)
        path_hash = hashlib.sha256(file_info["logical_path"].encode()).hexdigest()[:8]
        return f"p{partition_index}_{safe_user}_{path_hash}_"

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
    ) -> Dict:
        """Copy WebCache file from evidence to workspace with metadata.

        ``output_names`` holds the names given in this run: two databases of
        the evidence never get the same copy (the hash in the name is short;
        a second database with the same name gets a numbered one).
        """
        source_path = file_info["logical_path"]

        # Read and write file, with the file list row of the database (#227)
        read = read_listed_file(evidence_fs, source_path, file_info)
        file_content = read.content
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(
            safe_name(f"{self._output_prefix(file_info)}WebCacheV01.dat", 200), source_path,
        )
        callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")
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
            "logical_path": source_path,
            "artifact_type": "webcache",
            "file_type": "database",
            **read.record(),
        }

    def _extract_log_files(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
        database_name: Optional[str] = None,
        *,
        manifest_data: Dict[str, Any],
        partition_index: Optional[int],
    ) -> Tuple[List[Dict], bool]:
        """
        Copy the WebCache log/journal files that the file list has for a database.

        These files are needed to properly open the ESE database if it
        wasn't cleanly closed. ESE uses transaction logs and reserved
        journal files for crash recovery.

        Files copied: those of ``file_info["log_files"]`` (see
        ``_discover_log_files``), each read with its own file list row
        (``listed_file_read``, #227): by its metadata address where the entry
        there is proven to be the listed file, else by the path the file list
        gives:
            - V01.log: Current transaction log
            - V01.chk: Checkpoint file
            - V01tmp.log: Temporary transaction log
            - WebCacheV01.jfm: Flush map file
            - V01*.log: Numbered transaction log files (V0100001.log, etc.)
            - V01res*.jrs: Reserved journal files for emergency recovery

        A file that cannot be read or written is a failed copy (#163): an
        entry with ``copy_status: error``, a note that names it and status
        ``partial`` (``record_failed_copy``); the other files are still
        copied. An error other than an ``OSError`` is also written to the
        application log with its traceback. A database that was copied and
        has no such files in the file list gets a note that says so.

        The files are named like the database they belong to (#113):
        ``database_name`` is the name its copy got. A database that kept the
        name ``{prefix}WebCacheV01.dat`` has logs ``{prefix}V01.log``; one
        that got a numbered name (``{prefix}WebCacheV01_2.dat``) has logs
        ``{prefix}WebCacheV01_2_V01.log``. ``output_names`` holds the names
        given in this run: a log never gets the file of another source.

        Returns:
            ``(entries, cancelled)``: one entry per file that was copied or
            failed; ``cancelled`` is True if the run was cancelled before
            all files were handled.
        """
        source_path = file_info["logical_path"]
        user = file_info.get("user", "unknown")
        # Named like the database they belong to (#113)
        prefix = self._output_prefix(file_info)
        if database_name is not None and database_name != f"{prefix}WebCacheV01.dat":
            prefix = f"{database_name.removesuffix('.dat')}_"
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

        listed = file_info.get("log_files") or []
        if not listed:
            note = (
                f"No log or journal files of {source_path} (partition {partition_index}) "
                "are listed in the file list"
            )
            manifest_data.setdefault("notes", []).append(note)
            callbacks.on_log(note, "info")
            return [], False

        log_files: List[Dict] = []
        for log in listed:
            if callbacks.is_cancelled():
                return log_files, True
            log_files.append(self._copy_log_file(
                evidence_fs, log, user, prefix, output_dir, callbacks, output_names,
                manifest_data=manifest_data, partition_index=partition_index,
            ))
        return log_files, False

    @staticmethod
    def _copy_log_file(
        evidence_fs,
        log: Dict,
        user: str,
        prefix: str,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: OutputNames,
        *,
        manifest_data: Dict[str, Any],
        partition_index: Optional[int],
    ) -> Dict:
        """Copy one log or journal file; a failure is recorded as a failed copy."""
        # Its path in the evidence, as the file list gives it
        source_path = log["logical_path"]
        name = posixpath.basename(source_path)
        entry: Dict[str, Any] = {
            "logical_path": source_path,
            "artifact_type": log["artifact_type"],
            "user": user,
        }
        dest_path: Optional[Path] = None
        try:
            read = read_listed_file(evidence_fs, source_path, log)
            log_content = read.content
            dest_path = output_names.unique(safe_name(f"{prefix}{name}", 200), source_path)
            dest_path.write_bytes(log_content)
        except Exception as exc:  # noqa: BLE001 - every failure is a failed copy
            if not isinstance(exc, (OSError, WofError)):
                LOGGER.error(
                    "Unexpected error while copying the WebCache log file %s",
                    log_safe(source_path, EVIDENCE_TEXT_LIMIT),
                    exc_info=True,
                )
            # Remove what the failed copy wrote; if it is gone, its name is free again
            if dest_path is not None and remove_partial_output(dest_path):
                output_names.release(dest_path)
            entry.update(copy_status="error", error=str(exc))
            record_failed_copy(manifest_data, callbacks, source_path, partition_index, exc)
            return entry

        entry.update(
            copy_status="ok",
            size_bytes=len(log_content),
            md5=hashlib.md5(log_content).hexdigest(),
            sha256=hashlib.sha256(log_content).hexdigest(),
            extracted_path=stored_path(dest_path, output_dir),
            **read.record(),
        )
        callbacks.on_log(f"Copied log file: {source_path}", "info")
        return entry
