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
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.extracted_paths import (
    missing_files,
    report_missing_files,
    stored_path,
)
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    FileListError,
    abort_on_file_list_error,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
)
from .._patterns import (
    detect_browser_from_path,
    extract_user_from_path,
)
from .._ese_reader import check_ese_available
from core.evidence_fs import escape_glob
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name


LOGGER = get_logger("extractors.browser.ie_legacy.webcache")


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

    Associated Files:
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
        run_id = self._generate_run_id()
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
        except FileListError as exc:
            return abort_on_file_list_error(
                exc, "WebCache files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, callbacks
            )
        except FileListError as exc:
            return abort_on_file_list_error(
                exc, "WebCache files", manifest_data, output_dir, callbacks,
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

                                # Copy associated log files
                                log_files = self._extract_log_files(
                                    fs_to_use, file_info, output_dir, callbacks,
                                    output_names=output_names,
                                    database_name=Path(result["extracted_path"]).name,
                                )
                                for log_file in log_files:
                                    log_file["partition_index"] = partition_index
                                    log_file["file_type"] = "log"
                                    manifest_data["files"].append(log_file)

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
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [file_info["logical_path"] for file_info in partition_files],
                        exc.reason, "WebCache database",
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

    def _generate_run_id(self) -> str:
        """Generate run ID: {timestamp}_{uuid4}."""
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        unique_id = str(uuid.uuid4())[:8]
        return f"{timestamp}_{unique_id}"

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
                })

                callbacks.on_log(
                    f"Found WebCache on partition {partition_index}: {match.file_path}",
                    "info"
                )

            if files_list:
                files_by_partition[partition_index] = files_list

        return files_by_partition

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

        # Read and write file
        file_content = evidence_fs.read_file(source_path)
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
        }

    def _extract_log_files(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
        database_name: Optional[str] = None,
    ) -> List[Dict]:
        """
        Copy WebCache log/journal files for ESE database recovery.

        These files are needed to properly open the ESE database if it
        wasn't cleanly closed. ESE uses transaction logs and reserved
        journal files for crash recovery.

        Files copied:
            - V01.log: Current transaction log
            - V01.chk: Checkpoint file
            - V01tmp.log: Temporary transaction log
            - WebCacheV01.jfm: Flush map file
            - V01*.log: Numbered transaction log files (V0100001.log, etc.)
            - V01res*.jrs: Reserved journal files for emergency recovery

        The files are named like the database they belong to (#113):
        ``database_name`` is the name its copy got. A database that kept the
        name ``{prefix}WebCacheV01.dat`` has logs ``{prefix}V01.log``; one
        that got a numbered name (``{prefix}WebCacheV01_2.dat``) has logs
        ``{prefix}WebCacheV01_2_V01.log``. ``output_names`` holds the names
        given in this run: a log never gets the file of another source.
        """
        source_path = file_info["logical_path"]
        source_dir = str(Path(source_path).parent)
        user = file_info.get("user", "unknown")
        # Named like the database they belong to (#113)
        prefix = self._output_prefix(file_info)
        if database_name is not None and database_name != f"{prefix}WebCacheV01.dat":
            prefix = f"{database_name.removesuffix('.dat')}_"
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

        log_files = []

        # Static log file patterns to look for
        log_patterns = [
            "V01.log",
            "V01.chk",
            "V01tmp.log",
            "WebCacheV01.jfm",
        ]

        # Extract static log files
        for pattern in log_patterns:
            try:
                log_path = f"{source_dir}/{pattern}"
                log_content = evidence_fs.read_file(log_path)

                dest_filename = f"{prefix}{pattern}"
                dest_path = output_names.unique(safe_name(dest_filename, 200), log_path)
                dest_path.write_bytes(log_content)

                log_files.append({
                    "copy_status": "ok",
                    "size_bytes": len(log_content),
                    "md5": hashlib.md5(log_content).hexdigest(),
                    "sha256": hashlib.sha256(log_content).hexdigest(),
                    "extracted_path": stored_path(dest_path, output_dir),
                    "logical_path": log_path,
                    "artifact_type": "webcache_log",
                    "user": user,
                })

                callbacks.on_log(f"Copied log file: {pattern}", "info")

            except Exception:
                # Log file doesn't exist or can't be read
                pass

        # Extract numbered transaction log files (V0100001.log, V0100002.log, etc.)
        try:
            for entry in evidence_fs.iter_paths(f"{escape_glob(source_dir)}/V01*.log"):
                if entry == source_path:
                    continue
                filename = Path(entry).name
                # Skip already-extracted static files
                if filename in log_patterns:
                    continue
                if filename.startswith("V01") and filename.endswith(".log"):
                    try:
                        log_content = evidence_fs.read_file(entry)
                        dest_filename = f"{prefix}{filename}"
                        dest_path = output_names.unique(safe_name(dest_filename, 200), entry)
                        dest_path.write_bytes(log_content)

                        log_files.append({
                            "copy_status": "ok",
                            "size_bytes": len(log_content),
                            "md5": hashlib.md5(log_content).hexdigest(),
                            "sha256": hashlib.sha256(log_content).hexdigest(),
                            "extracted_path": stored_path(dest_path, output_dir),
                            "logical_path": entry,
                            "artifact_type": "webcache_log",
                            "user": user,
                        })

                        callbacks.on_log(f"Copied numbered log: {filename}", "info")
                    except Exception:
                        pass
        except Exception:
            pass

        # Extract reserved journal files (V01res00001.jrs, V01res00002.jrs, etc.)
        # These are critical for ESE database recovery after crashes
        try:
            for entry in evidence_fs.iter_paths(f"{escape_glob(source_dir)}/V01res*.jrs"):
                filename = Path(entry).name
                if filename.startswith("V01res") and filename.endswith(".jrs"):
                    try:
                        log_content = evidence_fs.read_file(entry)
                        dest_filename = f"{prefix}{filename}"
                        dest_path = output_names.unique(safe_name(dest_filename, 200), entry)
                        dest_path.write_bytes(log_content)

                        log_files.append({
                            "copy_status": "ok",
                            "size_bytes": len(log_content),
                            "md5": hashlib.md5(log_content).hexdigest(),
                            "sha256": hashlib.sha256(log_content).hexdigest(),
                            "extracted_path": stored_path(dest_path, output_dir),
                            "logical_path": entry,
                            "artifact_type": "webcache_reserved_log",
                            "user": user,
                        })

                        callbacks.on_log(f"Copied reserved journal: {filename}", "info")
                    except Exception:
                        pass
        except Exception:
            pass

        return log_files
