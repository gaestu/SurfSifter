"""
Chromium Transport Security Extractor

Extracts HSTS (HTTP Strict Transport Security) entries from Chromium browsers.
These artifacts persist after history clearing, providing forensic evidence
of visited domains.

Features:
- TransportSecurity JSON parsing
- SHA256+Base64 hashed domain storage
- Multi-partition support via file_list discovery
- StatisticsCollector integration for run tracking
- Extraction warning support for unknown JSON keys

Data Format:
- Chromium stores HSTS in TransportSecurity JSON file
- Domains are SHA256 hashed (cannot be directly decoded)
- Contains sts_observed and expiry timestamps

Forensic Value:
- Entries persist after "Clear History"
- Hashed domains can be decoded via external rainbow tables or cross-referencing
- Reveals secure connections to specific domains

Multi-partition support, file overwrite fix, cleanup
Initial release with statistics tracking
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ....widgets import BrowserConfigWidget
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ...._shared.file_list_discovery import (
    FileListDiscoveryResult,
    abort_on_discovery_error,
    discover_from_file_list,
    glob_to_sql_like,
    open_listed_partition,
    PartitionUnavailable,
    require_file_list,
    record_failed_copy,
    record_discovery_notes,
    record_skipped_partition,
)
from extractors._shared.file_unit import file_unit
from .._parsers import detect_browser_from_path, extract_profile_from_path
from .._patterns import CHROMIUM_BROWSERS, get_artifact_patterns
from .._embedded_discovery import (
    discover_artifacts_with_embedded_roots,
    EmbeddedRootPathIndex,
)
from core.database import (
    insert_browser_inventory,
    insert_hsts_entries,
    update_inventory_ingestion_status,
)
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector

LOGGER = get_logger("extractors.browser.chromium.transport_security")

# ============================================================================
# Known JSON keys for schema warning support
# ============================================================================

# Known top-level keys in TransportSecurity JSON
KNOWN_TOP_LEVEL_KEYS: Set[str] = {"sts", "pkp", "expect_ct", "version"}

# Known keys in STS entry dicts
KNOWN_STS_ENTRY_KEYS: Set[str] = {
    "host",
    "sts_observed",
    "expiry",
    "mode",
    "sts_include_subdomains",
}


def _parse_timestamp(value: Any) -> Optional[float]:
    """Parse timestamp value (may be float or string)."""
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


class ChromiumTransportSecurityExtractor(BaseExtractor):
    """
    Extract HSTS/Transport Security entries from Chromium browsers.

    Parses TransportSecurity JSON files containing SHA256-hashed domain entries.
    Supports Chrome, Edge, Brave, Opera with multi-partition discovery.
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("hsts_entries", "browser_cache_inventory", "extraction_warnings")

    SUPPORTED_BROWSERS = list(CHROMIUM_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="chromium_transport_security",
            display_name="Chromium HSTS",
            description="Extract HSTS entries from Chrome/Edge/Opera/Brave (persist after history clearing)",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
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
        """Check if output directory has existing extraction output."""
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """Return configuration widget (browser selection)."""
        return BrowserConfigWidget(
            parent,
            supported_browsers=self.SUPPORTED_BROWSERS,
        )

    def get_output_dir(
        self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None
    ) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "chromium_transport_security"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        """Extract Chromium TransportSecurity files from evidence."""
        callbacks.on_step("Initializing Chromium transport security extraction")

        run_id = self._generate_run_id()
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        # Start statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        LOGGER.info("Starting Chromium transport security extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.1.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Scanning for Chromium TransportSecurity files")

        browsers_to_search = config.get("browsers") or config.get(
            "selected_browsers", self.SUPPORTED_BROWSERS
        )
        browsers_to_search = [b for b in browsers_to_search if b in self.SUPPORTED_BROWSERS]

        # Find the files through the file list, the only source (#91). Without
        # a file list, or after a database error, the run ends with an error
        # and a manifest that says so.
        discovery_notes: List[str] = []
        try:
            file_count = require_file_list(evidence_conn, evidence_id)
            callbacks.on_log(f"Using file_list discovery ({file_count} files indexed)", "info")
            ts_files = self._discover_files_multi_partition(
                evidence_fs, evidence_conn, evidence_id, browsers_to_search, callbacks,
                discovery_notes=discovery_notes,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "TransportSecurity files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )
        # Embedded roots the search left out make the run partial (#109)
        record_discovery_notes(manifest_data, callbacks, discovery_notes)

        # Report discovered files (always, even if 0)
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=len(ts_files))

        callbacks.on_log(f"Found {len(ts_files)} TransportSecurity file(s)")

        if not ts_files:
            LOGGER.info("No Chromium TransportSecurity files found")
        else:
            callbacks.on_progress(0, len(ts_files), "Copying TransportSecurity files")

            # Every file is read from the partition the file list gives for
            # it; the files of a partition that cannot be read are skipped,
            # with one record per partition (#79, #90, #111)
            skipped_by_partition: Dict[Optional[int], List[str]] = {}
            skip_reasons: Dict[Optional[int], str] = {}
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            for i, file_info in enumerate(ts_files):
                if callbacks.is_cancelled():
                    manifest_data["status"] = "cancelled"
                    manifest_data["notes"].append("Extraction cancelled by user")
                    break

                partition_idx = file_info.get("partition_index")
                if partition_idx in skip_reasons:
                    skipped_by_partition[partition_idx].append(file_info["logical_path"])
                    continue

                callbacks.on_progress(
                    i + 1, len(ts_files), f"Copying {file_info['browser']} HSTS data"
                )

                try:
                    with open_listed_partition(evidence_fs, partition_idx) as fs:
                        try:
                            extracted_file = self._extract_file(
                                fs, file_info, output_dir, callbacks, output_names=output_names,
                            )
                        except Exception as e:
                            LOGGER.error("Failed to extract %s: %s", file_info["logical_path"], e, exc_info=True)
                            record_failed_copy(
                                manifest_data, callbacks, file_info["logical_path"],
                                partition_idx, e,
                            )
                            if stats:
                                stats.report_failed(evidence_id, self.metadata.name, files=1)
                            continue
                except PartitionUnavailable as exc:
                    skip_reasons[partition_idx] = exc.reason
                    skipped_by_partition[partition_idx] = [file_info["logical_path"]]
                    continue

                manifest_data["files"].append(extracted_file)
                if extracted_file.get("copy_status") == "error":
                    record_failed_copy(
                        manifest_data, callbacks, file_info["logical_path"],
                        partition_idx, extracted_file.get("error_message"),
                    )
                    if stats:
                        stats.report_failed(evidence_id, self.metadata.name, files=1)

            for skipped_partition, skipped_paths in skipped_by_partition.items():
                record_skipped_partition(
                    manifest_data, callbacks, skipped_partition, skipped_paths,
                    skip_reasons[skipped_partition], "TransportSecurity file",
                )

        # Finish statistics (once, at the end)
        if stats:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            stats.finish_run(evidence_id, self.metadata.name, status=status)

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

        LOGGER.info(
            "Chromium transport security extraction complete: %d files, status=%s",
            len(manifest_data["files"]),
            manifest_data["status"],
        )

        return manifest_data["status"] != "error"

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, int]:
        """Parse extracted TransportSecurity files and ingest into database."""
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"hsts_entries": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            (f.get("extracted_path") for f in files if f.get("copy_status") != "error"), output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return {"hsts_entries": 0}

        # Continue statistics tracking (same run_id from manifest)
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No files to ingest", "warning")
            if stats:
                stats.report_ingested(
                    evidence_id,
                    self.metadata.name,
                    records=0,
                    hsts_entries=0,
                )
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"hsts_entries": 0}

        # Create warning collector for schema discovery
        from extractors._shared.extraction_warnings import ExtractionWarningCollector

        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        total_hsts = 0

        callbacks.on_progress(0, len(files), "Parsing TransportSecurity files")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            if file_entry.get("copy_status") == "error":
                callbacks.on_log(
                    f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}",
                    "warning",
                )
                continue

            callbacks.on_progress(i + 1, len(files), f"Parsing {file_entry['browser']} HSTS data")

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

                # A file that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    hsts_count = self._parse_and_insert_hsts(
                        db_path,
                        file_entry,
                        run_id,
                        evidence_id,
                        conn,
                        callbacks,
                        warning_collector=warning_collector,
                    )
                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status="ok",
                        records_parsed=hsts_count,
                    )

                total_hsts += hsts_count

            except Exception as e:
                error_msg = f"Failed to ingest {file_entry['extracted_path']}: {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")

                if inventory_id is not None:
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=str(e),
                    )

        evidence_conn.commit()

        # Flush schema warnings to database; warnings that cannot be
        # written are reported and none of them is kept
        try:
            with file_unit(evidence_conn) as conn:
                warning_count = warning_collector.flush_to_database(conn)
            if warning_count > 0:
                callbacks.on_log(f"Recorded {warning_count} extraction warnings", "info")
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Failed to write the extraction warnings", str(e))

        # Report ingested counts and finish
        if stats:
            stats.report_ingested(
                evidence_id,
                self.metadata.name,
                records=total_hsts,
                hsts_entries=total_hsts,
            )
            stats.finish_run(evidence_id, self.metadata.name, status="success")

        return {"hsts_entries": total_hsts}

    # ─────────────────────────────────────────────────────────────────
    # Helper Methods
    # ─────────────────────────────────────────────────────────────────

    def _generate_run_id(self) -> str:
        """Generate run ID: ts_chromium_{timestamp}_{uuid4}."""
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        unique_id = str(uuid.uuid4())[:8]
        return f"ts_chromium_{timestamp}_{unique_id}"

    def _get_e01_context(self, evidence_fs) -> dict:
        """Extract E01 context from evidence filesystem."""
        try:
            source_path = evidence_fs.source_path if hasattr(evidence_fs, "source_path") else None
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

    # ─────────────────────────────────────────────────────────────────
    # File Discovery Methods
    # ─────────────────────────────────────────────────────────────────

    def _discover_files_multi_partition(
        self,
        evidence_fs,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        discovery_notes: Optional[List[str]] = None,
    ) -> List[Dict]:
        """
        Discover TransportSecurity files across ALL partitions using file_list.

        This provides comprehensive coverage for multi-partition disk images.
        The caller has checked that the evidence has a file list
        (``require_file_list``); no filesystem is searched.
        """
        # Build filename pattern for TransportSecurity
        filename_patterns = ["TransportSecurity"]

        path_patterns = set()
        for browser_key in browsers:
            if browser_key not in CHROMIUM_BROWSERS:
                continue
            for pattern in get_artifact_patterns(browser_key, "transport_security"):
                path_patterns.add(glob_to_sql_like(pattern))

        if not path_patterns:
            return []

        result, embedded_roots = discover_artifacts_with_embedded_roots(
            evidence_conn,
            evidence_id,
            artifact="transport_security",
            callbacks=callbacks,
            filename_patterns=filename_patterns,
            path_patterns=sorted(path_patterns),
        )
        if discovery_notes is not None:
            # Embedded roots left out of the search (#109)
            discovery_notes.extend(result.notes)

        callbacks.on_log(
            f"Multi-partition discovery: {result.total_matches} files across "
            f"{len(result.partitions_with_matches)} partition(s)"
        )

        # Convert matches to file info dicts
        ts_files = []
        # Root paths per partition, normalised once (#130)
        root_paths = EmbeddedRootPathIndex(embedded_roots)
        for partition_idx, matches in result.matches_by_partition.items():
            embedded_paths = root_paths.for_partition(partition_idx)
            for match in matches:
                # Detect browser from path
                browser = detect_browser_from_path(match.file_path, embedded_roots=embedded_paths)
                if browser is None:
                    browser = "chromium"
                if browser not in browsers and browser != "chromium_embedded":
                    continue

                profile = extract_profile_from_path(match.file_path) or "Default"
                user = self._extract_user_from_path(match.file_path)
                display_name = CHROMIUM_BROWSERS.get(browser, {}).get("display_name", "Embedded Chromium")

                ts_files.append(
                    {
                        "logical_path": match.file_path,
                        "browser": browser,
                        "profile": profile,
                        "user": user,
                        "file_type": "chromium",
                        "artifact_type": "transport_security",
                        "display_name": display_name,
                        "partition_index": partition_idx,
                        "inode": match.inode,
                        "size_bytes": match.size_bytes,
                    }
                )

                callbacks.on_log(
                    f"Found {browser} TransportSecurity (partition {partition_idx}): {match.file_path}",
                    "info",
                )

        return ts_files

    def _extract_user_from_path(self, path: str) -> Optional[str]:
        """
        Extract OS username from a file path.

        Handles Windows (Users/USERNAME) and Linux/macOS (home/USERNAME) patterns.
        """
        parts = path.replace("\\", "/").split("/")

        # Windows: Users/USERNAME/...
        if "Users" in parts:
            try:
                idx = parts.index("Users")
                if idx + 1 < len(parts):
                    user = parts[idx + 1]
                    # Skip common non-user directories
                    if user.lower() not in ("public", "default", "all users"):
                        return user
            except (ValueError, IndexError):
                pass

        # Linux/macOS: home/USERNAME/...
        if "home" in parts:
            try:
                idx = parts.index("home")
                if idx + 1 < len(parts):
                    return parts[idx + 1]
            except (ValueError, IndexError):
                pass

        return None

    # ─────────────────────────────────────────────────────────────────
    # File Extraction Methods
    # ─────────────────────────────────────────────────────────────────

    def _extract_file(
        self, evidence_fs, file_info: Dict, output_dir: Path, callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
    ) -> Dict:
        """
        Copy file from evidence to workspace with unique filename.

        Filename includes partition, browser, user, and profile to prevent overwrites.
        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy.
        """
        try:
            source_path = file_info["logical_path"]
            browser = file_info["browser"]
            profile = file_info["profile"]
            partition_idx = file_info.get("partition_index")
            user = file_info.get("user")

            # Build unique filename to prevent overwrites
            safe_profile = profile.replace(" ", "_").replace("/", "_")
            safe_user = (user or "unknown").replace(" ", "_").replace("/", "_")

            # Include partition, user, and path hash for uniqueness
            # Path hash prevents collisions when same user+profile exists in different locations
            partition_prefix = f"p{partition_idx}_" if partition_idx is not None else ""
            path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
            filename = f"{partition_prefix}{browser}_{safe_user}_{safe_profile}_{path_hash}_TransportSecurity"
            # The hash is short: two paths with the same hash get numbered copies
            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            dest_path = output_names.unique(safe_name(filename, 200), source_path)

            callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")

            file_content = evidence_fs.read_file(source_path)
            dest_path.write_bytes(file_content)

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
                "user": user,
                "file_type": "chromium",
                "logical_path": source_path,
                "artifact_type": "transport_security",
                "partition_index": partition_idx,
                "fs_type": file_info.get("fs_type"),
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
                "browser": file_info.get("browser"),
                "profile": file_info.get("profile"),
                "user": file_info.get("user"),
                "file_type": file_info.get("file_type"),
                "logical_path": file_info.get("logical_path"),
                "partition_index": file_info.get("partition_index"),
                "error_message": str(e),
            }

    # ─────────────────────────────────────────────────────────────────
    # Parsing Methods
    # ─────────────────────────────────────────────────────────────────

    def _parse_and_insert_hsts(
        self,
        file_path: Path,
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        callbacks: ExtractorCallbacks,
        *,
        warning_collector=None,
    ) -> int:
        """Parse TransportSecurity file and insert records."""
        if not file_path.exists():
            raise FileNotFoundError(f"TransportSecurity file not found: {file_path}")

        # Parse JSON
        try:
            content = file_path.read_text(encoding="utf-8", errors="replace")
            data = json.loads(content)
        except json.JSONDecodeError as e:
            LOGGER.warning("Failed to parse TransportSecurity JSON: %s", e)
            if warning_collector:
                warning_collector.add_json_parse_error(
                    filename=file_entry.get("logical_path") or file_path.name,
                    error=str(e),
                )
            # Reported by the caller as a file that could not be ingested
            raise

        # Check for unknown top-level keys
        if warning_collector and isinstance(data, dict):
            unknown_keys = set(data.keys()) - KNOWN_TOP_LEVEL_KEYS
            for key in unknown_keys:
                # Skip dict-valued keys — likely hashed-host entries (mapping format)
                if isinstance(data[key], dict):
                    continue
                warning_collector.add_warning(
                    warning_type="json_unknown_key",
                    category="json",
                    severity="info",
                    artifact_type="transport_security",
                    source_file=file_entry["logical_path"],
                    item_name=key,
                    item_value=str(type(data[key]).__name__),
                )

        browser = file_entry["browser"]
        profile = file_entry.get("profile", "Default")
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        # Parse STS entries
        sts_list = data.get("sts", [])
        records = []

        for item in sts_list:
            if not isinstance(item, dict):
                continue

            hashed_host = item.get("host")
            if not hashed_host:
                continue

            # Check for unknown entry keys
            if warning_collector:
                unknown_entry_keys = set(item.keys()) - KNOWN_STS_ENTRY_KEYS
                for key in unknown_entry_keys:
                    warning_collector.add_warning(
                        warning_type="json_unknown_key",
                        category="json",
                        severity="info",
                        artifact_type="transport_security",
                        source_file=file_entry["logical_path"],
                        item_name=f"sts[].{key}",
                        item_value=str(type(item[key]).__name__),
                    )

            record = {
                "browser": browser,
                "profile": profile,
                "hashed_host": hashed_host,
                "sts_observed": _parse_timestamp(item.get("sts_observed")),
                "expiry": _parse_timestamp(item.get("expiry")),
                "mode": item.get("mode", "force-https"),
                "include_subdomains": 1 if item.get("sts_include_subdomains", False) else 0,
                "entry_type": "HSTS",  # only the sts entries are read
                "decoded_host": None,
                "decode_method": None,
                "run_id": run_id,
                "source_path": file_entry["logical_path"],
                "discovered_by": discovered_by,
                "partition_index": file_entry.get("partition_index"),
                "fs_type": file_entry.get("fs_type"),
                "logical_path": file_entry["logical_path"],
                "forensic_path": file_entry.get("forensic_path"),
            }
            records.append(record)

        # Fallback: hashed-host mapping format (Chromium uses this layout too)
        # Top-level keys that are not in KNOWN_TOP_LEVEL_KEYS and whose values
        # are dicts are treated as hashed-host → STS-entry mappings.
        if not records and isinstance(data, dict):
            for key, value in data.items():
                if key in KNOWN_TOP_LEVEL_KEYS:
                    continue
                if not isinstance(value, dict):
                    continue

                # Check for unknown entry keys (consistent with sts-list path)
                if warning_collector:
                    unknown_entry_keys = set(value.keys()) - KNOWN_STS_ENTRY_KEYS
                    for ukey in unknown_entry_keys:
                        warning_collector.add_warning(
                            warning_type="json_unknown_key",
                            category="json",
                            severity="info",
                            artifact_type="transport_security",
                            source_file=file_entry["logical_path"],
                            item_name=f"mapping[].{ukey}",
                            item_value=str(type(value[ukey]).__name__),
                        )

                # key is the hashed host, value is the STS entry
                record = {
                    "browser": browser,
                    "profile": profile,
                    "hashed_host": key,
                    "sts_observed": _parse_timestamp(value.get("sts_observed")),
                    "expiry": _parse_timestamp(value.get("expiry")),
                    "mode": value.get("mode", "force-https"),
                    "include_subdomains": 1 if value.get("sts_include_subdomains", False) else 0,
                    "entry_type": "HSTS",  # only the sts entries are read
                    "decoded_host": None,
                    "decode_method": None,
                    "run_id": run_id,
                    "source_path": file_entry["logical_path"],
                    "discovered_by": discovered_by,
                    "partition_index": file_entry.get("partition_index"),
                    "fs_type": file_entry.get("fs_type"),
                    "logical_path": file_entry["logical_path"],
                    "forensic_path": file_entry.get("forensic_path"),
                }
                records.append(record)

            if records:
                LOGGER.info(
                    "Parsed %d HSTS entries from hashed-host mapping format in %s",
                    len(records), file_entry["logical_path"],
                )

        # Deduplicate within file (keep last occurrence per hashed_host)
        if records:
            seen: dict = {}
            for rec in records:
                seen[rec["hashed_host"]] = rec
            deduped = list(seen.values())
            if len(deduped) < len(records):
                LOGGER.info(
                    "Deduplicated %d → %d HSTS records for %s",
                    len(records), len(deduped), file_entry["logical_path"],
                )
            count = insert_hsts_entries(evidence_conn, evidence_id, deduped)
            callbacks.on_log(f"Inserted {count} Chromium HSTS entries (hashed domains)", "info")
            return count

        return 0
