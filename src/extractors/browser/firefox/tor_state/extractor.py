"""
Firefox Tor State Extractor

Extracts Tor Browser config/state files from the Tor data directory.

Features:
- Multi-partition discovery via file_list table
- Collision-safe filenames with partition index + path hash
- Schema warning support for unknown torrc directives
- torrc parsing with database storage (browser_config table)
- state file parsing with timestamps and guard info (tor_state table)
- cached-* file analysis

Artifacts extracted:
- torrc, torrc-defaults: Tor configuration
- state: Runtime state with guards, timestamps
- cached-*: Relay/circuit cache
- control_auth_cookie, geoip, pt_state/, keys/

 Changes:
- Added multi-partition support via discover_from_file_list
- Fixed file overwrite risk with partition + hash in filenames
- Added schema warning collection via ExtractionWarningCollector
- Moved patterns to _patterns.py
- Added torrc/state parsing to _parsers.py
- Added database storage for parsed config (browser_config, tor_state tables)
- Added _clear_previous_run method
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
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
    FileListError,
    FILE_LIST_ERROR_TITLE,
    abort_extraction,
    abort_on_file_list_error,
)
from ...._shared.extraction_warnings import WARNINGS_PER_FILE, ExtractionWarningCollector
from ...._shared.unread_parts import UnreadParts
from ._patterns import (
    TOR_ARTIFACT_PATTERNS,
    get_all_tor_patterns,
    get_tor_data_like_patterns,
    in_tor_data_folder,
    classify_tor_file,
)
from extractors._shared.file_unit import file_unit
from ._parsers import parse_torrc, parse_state_file, parse_cached_file
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector
from core.database import (
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from core.database.helpers.sql_utils import bindable_value
from core.database.helpers.browser_config import (
    insert_browser_configs,
    insert_tor_states,
)
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.firefox.tor_state")


class FirefoxTorStateExtractor(BaseExtractor):
    """
    Extract Tor Browser config/state files from evidence images.

    Captures Tor-specific artifacts under TorBrowser/Data/Tor/:
    - Configuration files (torrc, torrc-defaults)
    - State files with guards and timestamps
    - Cache files with relay/circuit info
    - Authentication cookies and crypto keys

    Supports multi-partition discovery for finding Tor Browser
    installed across different partitions (dual-boot, portable installs).
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "browser_config",
        "tor_state",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    SUPPORTED_BROWSERS = ["tor"]

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="tor_state",
            display_name="Tor State",
            description="Extract Tor Browser config/state files (torrc, state, cached-*, pt_state)",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        if evidence_fs is None:
            return False, "No evidence filesystem mounted. Please mount E01 image first."
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found - run extraction first"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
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
        return case_root / "evidences" / evidence_label / "tor_state"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Tor Browser state files from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for Tor files (all partitions via file_list)
            3. Copy matching files to output_dir with collision-safe names
            4. Calculate hashes, collect E01 context
            5. Write manifest.json
        """
        callbacks.on_step("Initializing Tor state extraction")

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        LOGGER.info("Starting Tor state extraction (run_id=%s)", run_id)

        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "multi_partition_extraction": True,
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "files": [],
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Scanning for Tor Browser state files")

        # Find the files through the file list (all partitions)
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, callbacks
            )
        except FileListError as exc:
            return abort_on_file_list_error(
                exc, "Tor state files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )
        except Exception as exc:
            # Which files exist is unknown: the run must not end as
            # "nothing found", and no filesystem is searched instead
            LOGGER.error("File list discovery failed: %s", exc, exc_info=True)
            return abort_extraction(
                manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                error=FILE_LIST_ERROR_TITLE,
                message=f"File list discovery for Tor state files failed: {exc}",
                collector=stats,
            )

        # Flatten for processing
        all_tor_files = []
        for partition_idx, files in files_by_partition.items():
            manifest_data["partitions_scanned"].append(partition_idx)
            if files:
                manifest_data["partitions_with_artifacts"].append(partition_idx)
                all_tor_files.extend(files)

        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=len(all_tor_files))

        if not all_tor_files:
            manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Tor Browser state files found")
            LOGGER.info("No Tor Browser state files found")
        else:
            callbacks.on_progress(0, len(all_tor_files), "Copying Tor state files")

            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90).
            file_index = 0
            cancelled = False
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
            for partition_idx in sorted(files_by_partition):
                files = files_by_partition[partition_idx]
                if not files:
                    continue
                if callbacks.is_cancelled():
                    cancelled = True
                    break
                try:
                    with open_listed_partition(evidence_fs, partition_idx) as partition_fs:
                        for file_info in files:
                            if callbacks.is_cancelled():
                                cancelled = True
                                break

                            file_index += 1
                            try:
                                callbacks.on_progress(
                                    file_index, len(all_tor_files),
                                    f"Copying {file_info['file_type']} (partition {partition_idx})",
                                )
                                extracted_file = self._extract_file(
                                    partition_fs, file_info, output_dir, callbacks,
                                    output_names=output_names,
                                )
                                manifest_data["files"].append(extracted_file)
                                if extracted_file.get("copy_status") == "error":
                                    record_failed_copy(
                                        manifest_data, callbacks, file_info["logical_path"],
                                        partition_idx, extracted_file.get("error_message"),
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
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_idx,
                        [f["logical_path"] for f in files],
                        exc.reason, "Tor state file",
                    )
                    file_index += len(files)
                if cancelled:
                    break

            if cancelled:
                manifest_data["status"] = "cancelled"
                manifest_data["notes"].append("Extraction cancelled by user")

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

        if stats:
            status = "cancelled" if manifest_data["status"] == "cancelled" else "success" if manifest_data["status"] in ("ok", "skipped") else "partial"
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        LOGGER.info(
            "Tor state extraction complete: %d files from %d partitions, status=%s",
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
        Parse extracted Tor files and ingest into database.

        Parses:
        - torrc: Configuration directives -> browser_config table
        - state: Runtime state -> tor_state table
        - cached-*: Basic analysis (counts) -> inventory notes
        """
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"files": 0, "config_records": 0, "state_records": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])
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
            return {"files": 0, "config_records": 0, "state_records": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
            limit_per_file=WARNINGS_PER_FILE,
        )

        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No files to ingest", "warning")
            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, records=0, files=0)
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"files": 0, "config_records": 0, "state_records": 0}

        total_files = 0
        total_config_records = 0
        total_state_records = 0
        failed_files = 0

        callbacks.on_progress(0, len(files), "Parsing Tor state files")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            if file_entry.get("copy_status") == "error":
                callbacks.on_log(
                    f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}",
                    "warning",
                )
                continue

            callbacks.on_progress(i + 1, len(files), f"Parsing {file_entry.get('file_type')}")

            inventory_id = None
            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                file_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser="tor",
                    artifact_type="tor_state",
                    run_id=run_id,
                    extracted_path=inventory_path(file_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data["extraction_timestamp_utc"],
                    logical_path=file_entry.get("logical_path", ""),
                    profile=file_entry.get("profile"),
                    partition_index=file_entry.get("partition_index"),
                    fs_type=file_entry.get("fs_type"),
                    forensic_path=file_entry.get("forensic_path"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                    extraction_notes=f"type={file_entry.get('file_type')}",
                    file_size_bytes=file_entry.get("file_size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )

                config_records = state_records = 0
                summary: Dict[str, Any] = {}
                file_type = file_entry.get("file_type")
                source_path = file_entry.get("logical_path", "")
                unread = UnreadParts("Tor State", source_path, file_path)

                # Parse based on file type; an error takes back the rows of the file
                with file_unit(evidence_conn) as unit_conn:
                    if file_type == "torrc":
                        config_records, summary = self._ingest_torrc(
                            file_path, source_path, file_entry, run_id, evidence_id, unit_conn,
                            warning_collector=warning_collector, unread=unread,
                        )
                    elif file_type == "state":
                        state_records, summary = self._ingest_state_file(
                            file_path, source_path, file_entry, run_id, evidence_id, unit_conn,
                            warning_collector=warning_collector, unread=unread,
                        )
                    elif file_type == "cached":
                        # Basic cached file analysis
                        summary = parse_cached_file(
                            file_path, source_path, file_type,
                            warning_collector=warning_collector,
                        )["summary"]
                    unread.report(callbacks, LOGGER)

                    # A file read in part is not "ok" (#233)
                    notes = [unread.note, json.dumps(summary, sort_keys=True) if summary else None]
                    update_inventory_ingestion_status(
                        unit_conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        records_parsed=config_records + state_records,
                        notes="; ".join(filter(None, notes)) or None,
                    )

                total_config_records += config_records
                total_state_records += state_records
                total_files += 1
                if unread:
                    failed_files += 1

            except Exception as e:
                failed_files += 1
                error_msg = (
                    f"Failed to ingest {file_entry.get('logical_path')} "
                    f"(copy {file_entry.get('extracted_path')}): {e}"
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

        # Flush warnings to database
        warning_count = warning_collector.flush_to_database(evidence_conn)
        if warning_count > 0:
            LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)

        evidence_conn.commit()

        total_records = total_config_records + total_state_records
        if stats:
            stats.report_ingested(evidence_id, self.metadata.name, records=total_records, files=total_files)
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            stats.finish_run(evidence_id, self.metadata.name, status="partial" if failed_files else "success")

        return {
            "files": total_files,
            "config_records": total_config_records,
            "state_records": total_state_records,
            # The ingestion frame ends a run with failed files "partial"
            "failed_files": failed_files,
        }

    # -------------------------------------------------------------------------
    # Helper Methods
    # -------------------------------------------------------------------------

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

    def _get_extraction_tool_version(self) -> str:
        """Build extraction tool version string."""
        try:
            import pytsk3
            pytsk_version = pytsk3.TSK_VERSION_STR
        except ImportError:
            pytsk_version = "unknown"
        return f"pytsk3:{pytsk_version}"

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        callbacks: ExtractorCallbacks,
    ) -> Dict[int, List[Dict]]:
        """
        Discover Tor files across all partitions using file_list table.

        The file list is the only source: no filesystem is searched.

        Returns:
            Dict mapping partition_index -> list of file info dicts; empty if
            the file list has no match

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file list query fails
        """
        files_by_partition: Dict[int, List[Dict]] = {}

        require_file_list(evidence_conn, evidence_id)

        # Use file_list discovery
        # Build filename and path patterns from artifact patterns.
        # For nested patterns like "pt_state/*" and "keys/*", we must NOT
        # extract the glob "*" as a standalone filename pattern (it would
        # match everything). Instead, add dedicated path patterns that
        # constrain matches to the correct subdirectories.
        filename_patterns = []
        nested_subdirs = []
        for artifact in TOR_ARTIFACT_PATTERNS:
            if "/" in artifact:
                # Nested pattern like "pt_state/*" or "keys/*": path-based
                # matching below each root
                nested_subdirs.append(artifact.split("/")[0])  # "pt_state" or "keys"
            elif "*" in artifact:
                # Glob pattern like "cached-*"
                filename_patterns.append(artifact)
            else:
                # Exact filename like "torrc", "state", "geoip"
                filename_patterns.append(artifact)

        # The Tor data folders, wherever the bundle lies (#170). The LIKE
        # patterns find more than these folders; in_tor_data_folder() keeps
        # the paths in which a root starts the path or follows a "/".

        # For nested patterns, we do a separate discovery call with
        # only path constraints (no filename patterns)
        all_nested_results = []
        if nested_subdirs:
            nested_result = discover_from_file_list(
                evidence_conn,
                evidence_id,
                path_patterns=[
                    pattern for subdir in nested_subdirs for pattern in get_tor_data_like_patterns(subdir)
                ],
                path_patterns_are_like=True,
            )
            for partition_idx, matches in nested_result.matches_by_partition.items():
                all_nested_results.extend(
                    (partition_idx, m) for m in matches
                    if any(in_tor_data_folder(m.file_path, subdir) for subdir in nested_subdirs)
                )

        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=filename_patterns,
            path_patterns=get_tor_data_like_patterns(),
            path_patterns_are_like=True,
        )

        matches_by_partition = {
            partition_idx: [m for m in matches if in_tor_data_folder(m.file_path)]
            for partition_idx, matches in result.matches_by_partition.items()
        }

        # The matches of the file name query that are taken, in the form of
        # get_partition_summary(); the keys/pt_state files are logged one by
        # one below
        kept = {idx: found for idx, found in sorted(matches_by_partition.items()) if found}
        kept_total = sum(len(found) for found in kept.values())
        summary = (
            f"{kept_total} matches ({', '.join(f'partition {idx}: {len(found)}' for idx, found in kept.items())})"
            if kept_total else "No matches found"
        )
        LOGGER.info("discover_from_file_list: %s", summary)

        if not any(matches_by_partition.values()) and not all_nested_results:
            callbacks.on_log("No Tor files found via file_list discovery", "info")
            return files_by_partition

        # Process matches by partition
        seen_paths = set()
        for partition_idx, matches in matches_by_partition.items():
            partition_files = []
            for match in matches:
                # The same path on another partition is another file (#90)
                seen_key = (partition_idx, match.file_path)
                if seen_key in seen_paths:
                    continue
                seen_paths.add(seen_key)
                file_type = classify_tor_file(match.file_path)
                partition_files.append({
                    "logical_path": match.file_path,
                    "browser": "tor",
                    "profile": "tor_data",
                    "file_type": file_type,
                    "artifact_type": "tor_state",
                    "partition_index": partition_idx,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })
                callbacks.on_log(
                    f"Found Tor file (partition {partition_idx}): {match.file_path}",
                    "info"
                )

            if partition_files:
                files_by_partition[partition_idx] = partition_files

        # Merge nested path results (pt_state/*, keys/*)
        for partition_idx, match in all_nested_results:
            seen_key = (partition_idx, match.file_path)
            if seen_key in seen_paths:
                continue
            seen_paths.add(seen_key)
            file_type = classify_tor_file(match.file_path)
            file_info = {
                "logical_path": match.file_path,
                "browser": "tor",
                "profile": "tor_data",
                "file_type": file_type,
                "artifact_type": "tor_state",
                "partition_index": partition_idx,
                "inode": match.inode,
                "size_bytes": match.size_bytes,
                **listed_row(match),
            }
            if partition_idx not in files_by_partition:
                files_by_partition[partition_idx] = []
            files_by_partition[partition_idx].append(file_info)
            callbacks.on_log(
                f"Found Tor nested file (partition {partition_idx}): {match.file_path}",
                "info"
            )

        return files_by_partition

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict[str, Any],
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
    ) -> Dict[str, Any]:
        """
        Copy file from evidence to workspace with collision-safe naming.

        Filename format: tor_{type}_p{partition}_{hash}_{name}
        The mini-hash keeps same-named files in different locations apart;
        ``output_names`` holds the names given in this run: a second file
        that would get the same name (the hash is short) gets a numbered copy.
        """
        try:
            source_path = file_info["logical_path"]
            file_type = file_info["file_type"]
            partition_index = file_info.get("partition_index", 0)

            # Create collision-safe filename
            safe_type = file_type.replace("/", "_")
            original_name = Path(source_path).name
            path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
            filename = f"tor_{safe_type}_p{partition_index}_{path_hash}_{original_name}"
            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            dest_path = output_names.unique(safe_name(filename, 200), source_path)

            callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")

            read = read_listed_file(evidence_fs, source_path, file_info)
            file_content = read.content
            dest_path.write_bytes(file_content)

            md5 = hashlib.md5(file_content).hexdigest()
            sha256 = hashlib.sha256(file_content).hexdigest()
            size = len(file_content)

            # Get filesystem type
            fs_type = getattr(evidence_fs, "fs_type", "unknown")
            if not isinstance(fs_type, str):
                fs_type = "unknown"

            return {
                "copy_status": "ok",
                "size_bytes": size,
                "file_size_bytes": size,
                "md5": md5,
                "sha256": sha256,
                "extracted_path": stored_path(dest_path, output_dir),
                "logical_path": source_path,
                "browser": "tor",
                "profile": "tor_data",
                "file_type": file_type,
                "artifact_type": "tor_state",
                "partition_index": partition_index,
                "fs_type": fs_type,
                **read.record(),
            }

        except Exception as e:
            callbacks.on_log(f"Failed to extract {file_info['logical_path']}: {e}", "error")
            return {
                "copy_status": "error",
                "size_bytes": 0,
                "file_size_bytes": 0,
                "md5": None,
                "sha256": None,
                "extracted_path": None,
                "logical_path": file_info.get("logical_path"),
                "browser": "tor",
                "profile": "tor_data",
                "file_type": file_info.get("file_type"),
                "artifact_type": "tor_state",
                "partition_index": file_info.get("partition_index", 0),
                "error_message": str(e),
            }

    def _ingest_torrc(
        self,
        file_path: Path,
        source_path: str,
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        *,
        warning_collector: Optional[ExtractionWarningCollector] = None,
        unread: UnreadParts,
    ) -> tuple[int, Dict]:
        """
        Parse torrc and insert into browser_config table.

        Returns:
            Tuple of (record_count, summary_dict)
        """
        parsed = parse_torrc(file_path, source_path, warning_collector=warning_collector, unread=unread)

        if not parsed["records"]:
            return 0, parsed["summary"]

        # Build records for database
        records = []
        for rec in parsed["records"]:
            records.append({
                "run_id": run_id,
                "browser": "tor",
                "profile": file_entry.get("profile", "tor_data"),
                "config_type": "torrc",
                "config_key": rec["config_key"],
                "config_value": rec["config_value"],
                "value_count": rec["value_count"],
                "source_path": source_path,
                "partition_index": file_entry.get("partition_index"),
                "fs_type": file_entry.get("fs_type"),
                "logical_path": source_path,
            })

        count = insert_browser_configs(evidence_conn, evidence_id, records)
        return count, parsed["summary"]

    def _ingest_state_file(
        self,
        file_path: Path,
        source_path: str,
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        *,
        warning_collector: Optional[ExtractionWarningCollector] = None,
        unread: UnreadParts,
    ) -> tuple[int, Dict]:
        """
        Parse Tor state file and insert into tor_state table.

        Returns:
            Tuple of (record_count, summary_dict)
        """
        parsed = parse_state_file(file_path, source_path, warning_collector=warning_collector, unread=unread)

        if not parsed["records"]:
            return 0, parsed["summary"]

        # Build records for database
        records = []
        for rec in parsed["records"]:
            records.append({
                "run_id": run_id,
                "profile": file_entry.get("profile", "tor_data"),
                "state_key": rec["state_key"],
                "state_value": rec["state_value"],
                "timestamp_utc": rec.get("timestamp_utc"),
                "source_path": source_path,
                "partition_index": file_entry.get("partition_index"),
                "fs_type": file_entry.get("fs_type"),
                "logical_path": source_path,
            })

        count = insert_tor_states(evidence_conn, evidence_id, records)
        return count, parsed["summary"]
