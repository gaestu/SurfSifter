"""
Chromium Cookies Extractor

Extracts browser cookies from all Chromium-based browsers (Chrome, Edge, Brave, Opera).
Uses local parsers and schemas for cookie-specific handling.

Features:
- Chromium-only (Firefox/Safari excluded - use FirefoxCookiesExtractor)
- Encrypted cookie detection (DPAPI on Windows, Keychain on macOS)
- SameSite attribute parsing with raw value preservation
- Schema warning support for unknown columns and enum values
- StatisticsCollector integration for run tracking

Cookie Schema:
- host_key, name, value, path
- creation_utc, expires_utc, last_access_utc (WebKit timestamps)
- is_secure, is_httponly, samesite, is_persistent
- encrypted_value (raw bytes for forensic preservation)

 Changes:
- Added schema warning support for unknown columns and samesite values
- Split into _schemas.py and _parsers.py for better modularity
- Fixed: Pass samesite_raw to database helper
- Fixed: Delete previous run data before ingestion
- Fixed: Browser detection in multi-partition discovery
- Fixed: Removed unused shutil import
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
from ...._shared.sqlite_helpers import safe_sqlite_connect, SQLiteReadError
from ...._shared.sqlite_companions import companion_stored_paths, copy_sqlite_companions
from ...._shared.listed_file_read import read_listed_file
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
from .._patterns import (
    CHROMIUM_BROWSERS,
    get_artifact_patterns,
    get_browser_display_name,
    get_all_browsers,
)
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import UnreadParts, read_all
from .._parsers import (
    extract_profile_from_path,
    detect_browser_from_path,
)
from .._embedded_discovery import (
    discover_artifacts_with_embedded_roots,
    EmbeddedRootPathIndex,
)
# Use local parsers for cookie-specific handling with schema warnings
from ._parsers import parse_cookies, get_cookie_stats
from ._schemas import KNOWN_COOKIES_TABLES, COOKIES_TABLE_PATTERNS
from extractors._shared.extraction_warnings import (
    ExtractionWarningCollector,
    discover_unknown_tables,
)
from core.database import insert_browser_inventory, update_inventory_ingestion_status
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.chromium.cookies")


class ChromiumCookiesExtractor(BaseExtractor):
    """
    Extract cookie databases from Chromium-based browsers.

    Supports Chrome, Edge, Brave, Opera. All use identical SQLite schema.
    Firefox and Safari are handled by separate family extractors.

    Dual-phase workflow:
    - Extraction: Finds the files through the file list, copies Cookies files to workspace
    - Ingestion: Parses SQLite databases, inserts with forensic fields

    Features:
    - Per-cookie extraction with all metadata
    - Encrypted cookie detection and preservation
    - WebKit timestamp conversion to ISO 8601
    - Schema warning support for unknown columns
    - StatisticsCollector integration for run tracking
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("cookies", "browser_cache_inventory", "extraction_warnings")

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="chromium_cookies",
            display_name="Chromium Cookies",
            description="Extract browser cookies from Chrome, Edge, Brave, Opera",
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
        return case_root / "evidences" / evidence_label / "chromium_cookies"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Chromium cookie databases from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for Chromium cookie files
            3. Copy matching files to output_dir/
            4. Calculate hashes, collect E01 context
            5. Write manifest.json
        """
        callbacks.on_step("Initializing Chromium cookies extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting Chromium cookies extraction (run_id=%s)", run_id)

        # Create output directory
        output_dir.mkdir(parents=True, exist_ok=True)

        # Get configuration
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")

        # Start statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Initialize manifest
        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.0.0",  # Multi-partition support
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "multi_partition": True,
            "files": [],
            "status": "ok",
            "notes": [],
        }

        # Every browser of the family: a run has no options (#162)
        browsers = get_all_browsers()

        evidence_conn = config.get("evidence_conn")

        # Find the cookie files through the file list, the only source (#91)
        callbacks.on_step("Scanning for Chromium cookie databases")

        discovery_notes: List[str] = []
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, browsers, callbacks,
                discovery_notes=discovery_notes,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "cookie databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )
        # Embedded roots the search left out make the run partial (#109)
        record_discovery_notes(manifest_data, callbacks, discovery_notes)

        # Count total files
        total_files = sum(len(files) for files in files_by_partition.values())

        # Report discovered files
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=total_files)

        callbacks.on_log(f"Found {total_files} cookie database(s)")

        # Every file is read from the partition the file list gives for it;
        # a partition that cannot be read is skipped (#79, #90, #111)
        file_index = 0
        # The names of the copies of this run: two files never share one
        output_names = OutputNames(output_dir, own_names=["manifest.json"])
        for partition_index, files in files_by_partition.items():
            try:
                with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                    for source_path, browser, row in files:
                        if callbacks.is_cancelled():
                            manifest_data["status"] = "cancelled"
                            manifest_data["notes"].append("Extraction cancelled by user")
                            break

                        file_index += 1
                        callbacks.on_progress(file_index, total_files, f"Extracting {source_path}")

                        try:
                            file_info = self._extract_file(
                                fs_to_use, source_path, output_dir, browser, run_id,
                                partition_index=partition_index,
                                output_names=output_names,
                                row=row,
                                manifest_data=manifest_data,
                                callbacks=callbacks,
                                evidence_conn=evidence_conn,
                                evidence_id=evidence_id,
                            )
                            manifest_data["files"].append(file_info)
                        except Exception as e:
                            record_failed_copy(
                                manifest_data, callbacks, source_path, partition_index, e,
                            )
                            if stats:
                                stats.report_failed(evidence_id, self.metadata.name, files=1)
            except PartitionUnavailable as exc:
                record_skipped_partition(
                    manifest_data, callbacks, partition_index,
                    [source_path for source_path, _browser, _row in files],
                    exc.reason, "cookie database",
                )
                file_index += len(files)

            if callbacks.is_cancelled():
                break

        # Finish statistics
        if stats:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            stats.finish_run(evidence_id, self.metadata.name, status=status)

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
        Ingest extracted cookie databases into evidence database.

        Workflow:
            1. Load manifest.json
            2. Create warning collector for schema discovery
            3. For each extracted file:
               - Parse SQLite database with schema warnings
               - Insert cookies with forensic context
            4. Flush warnings and return summary statistics
        """
        callbacks.on_step("Loading manifest")

        manifest_path = output_dir / "manifest.json"
        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id", "unknown")
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        files = manifest_data.get("files", [])
        missing = missing_files(
            [*(f.get("local_filename") for f in files), *companion_stored_paths(files)], output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"cookies": 0, "encrypted": 0, "failed_files": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Continue statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        total_cookies = 0
        total_encrypted = 0
        failed_files = 0

        files = manifest_data.get("files", [])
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
                    artifact_type="cookies",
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
                unread = UnreadParts("Chromium Cookies", source_path, local_path)
                with file_unit(evidence_conn) as conn:
                    count, encrypted = self._ingest_file(
                        local_path, conn, evidence_id, file_info, run_id, callbacks,
                        warning_collector=warning_collector,
                        unread=unread,
                    )
                    # A file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        records_parsed=count,
                        notes=unread.note,
                    )
                total_cookies += count
                total_encrypted += encrypted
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
                # Record file corruption in warnings
                warning_collector.add_file_corrupt(
                    filename=inventory_path(local_path, output_dir),
                    error=str(e),
                    artifact_type="cookies",
                )

        # Flush warnings to database; warnings that cannot be written are
        # reported and none of them is kept
        try:
            with file_unit(evidence_conn) as conn:
                warning_count = warning_collector.flush_to_database(conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d extraction warnings for cookies", warning_count)
                callbacks.on_log(f"Schema warnings: {warning_count} items detected")
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Failed to write the extraction warnings", str(e))

        # Report ingestion stats
        if stats:
            stats.report_ingested(
                evidence_id, self.metadata.name,
                records=total_cookies,
                cookies=total_cookies,
            )
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Ingestion complete")

        return {
            "cookies": total_cookies,
            "encrypted": total_encrypted,
            "failed_files": failed_files,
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
        Discover cookie files across all partitions using file_list table.

        The file list is the only source: no filesystem is searched.

        Returns:
            Dict mapping partition_index -> list of (source_path, browser,
            match) tuples; the file list match goes with the path to the read
            (#227).

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file_list query failed
        """
        count = require_file_list(evidence_conn, evidence_id)

        path_patterns = set()

        for browser in browsers:
            if browser not in CHROMIUM_BROWSERS:
                continue
            patterns = get_artifact_patterns(browser, "cookies")
            for pattern in patterns:
                path_patterns.add(glob_to_sql_like(pattern))

        if not path_patterns:
            return {}

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

        result, embedded_roots = discover_artifacts_with_embedded_roots(
            evidence_conn,
            evidence_id=evidence_id,
            artifact="cookies",
            callbacks=callbacks,
            filename_patterns=["Cookies"],
            path_patterns=sorted(path_patterns),
        )
        if discovery_notes is not None:
            # Embedded roots left out of the search (#109)
            discovery_notes.extend(result.notes)

        callbacks.on_log(
            f"Multi-partition discovery: {result.total_matches} files across "
            f"{len(result.partitions_with_matches)} partition(s)",
            "info",
        )

        # Group by partition with browser info
        files_by_partition: Dict[Optional[int], List[tuple]] = {}

        # Root paths per partition, normalised once (#130)
        root_paths = EmbeddedRootPathIndex(embedded_roots)
        for partition, matches in result.matches_by_partition.items():
            files_by_partition.setdefault(partition, [])
            embedded_paths = root_paths.for_partition(partition)

            for match in matches:
                browser = detect_browser_from_path(match.file_path, embedded_roots=embedded_paths)
                if browser and browser not in browsers and browser != "chromium_embedded":
                    continue
                files_by_partition[partition].append((match.file_path, browser or "chromium", match))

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
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        callbacks: Optional[ExtractorCallbacks] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
        row: Any = None,
    ) -> Dict[str, Any]:
        """
        Extract a single cookie file from evidence.

        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy. The ``-wal``, ``-journal`` and
        ``-shm`` files go beside the copy (#151); one that the file list has
        and that cannot be copied is recorded in ``manifest_data``. ``row``
        is the file list match of the file (see ``listed_file_read``); without
        it the file is read by its path.

        Returns:
            File info dict for manifest
        """
        # Generate safe local filename (include partition for uniqueness)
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
        file_content = read.content
        local_path.write_bytes(file_content)

        # The journal files of the database, beside its copy (#151)
        companion_files = copy_sqlite_companions(
            evidence_fs, source_path, local_path, output_dir,
            output_names=output_names, partition_index=partition_index,
            manifest_data=manifest_data, callbacks=callbacks,
            evidence_conn=evidence_conn, evidence_id=evidence_id,
        )

        # Calculate hash
        md5_hash = hashlib.md5(file_content).hexdigest()
        sha256_hash = hashlib.sha256(file_content).hexdigest()

        # Get profile from path
        profile = extract_profile_from_path(source_path) or "Default"

        result = {
            "source_path": source_path,
            "local_filename": local_filename,
            "browser": browser,
            "profile": profile,
            "md5": md5_hash,
            "sha256": sha256_hash,
            "size_bytes": local_path.stat().st_size,
            "extracted_at": datetime.now(timezone.utc).isoformat(),
            "companion_files": companion_files,
            **read.record(),
        }

        if partition_index is not None:
            result["partition_index"] = partition_index

        return result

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
    ) -> tuple:
        """
        Ingest a single cookie database.

        What cannot be read is added to ``unread`` and reported; the rest is
        stored. Raises ``PartNotRead`` when no cookie could be read of a file
        of which something was not read (#233).

        Args:
            local_path: Path to extracted cookie database
            evidence_conn: Evidence database connection
            evidence_id: Evidence ID
            file_info: File metadata from manifest
            run_id: Extraction run ID
            callbacks: Extractor callbacks
            warning_collector: Optional collector for schema warnings
            unread: Takes what of the file could not be read

        Returns:
            (cookie_count, encrypted_count)
        """
        from core.database import insert_cookie_row

        browser = file_info.get("browser", "unknown")
        profile = file_info.get("profile", "Default")
        source_path = file_info.get("source_path", "")

        count = 0
        encrypted = 0

        with safe_sqlite_connect(local_path, callbacks=callbacks) as conn:
            # Discover unknown tables for schema warnings
            if warning_collector:
                try:
                    unknown_tables = discover_unknown_tables(
                        conn, KNOWN_COOKIES_TABLES, COOKIES_TABLE_PATTERNS
                    )
                    for table_info in unknown_tables:
                        warning_collector.add_unknown_table(
                            table_name=table_info["name"],
                            columns=table_info["columns"],
                            source_file=source_path,
                            artifact_type="cookies",
                        )
                except Exception as e:
                    LOGGER.debug("Failed to discover unknown tables: %s", e)

            cookies = read_all(
                parse_cookies(
                    conn, warning_collector=warning_collector, source_file=source_path, unread=unread
                ),
                "cookies", unread,
            )
        unread.raise_if_nothing(cookies)
        unread.report(callbacks, LOGGER)

        for cookie in cookies:
            insert_cookie_row(
                evidence_conn,
                evidence_id=evidence_id,
                browser=browser,
                name=cookie.name,
                domain=cookie.host_key,  # Chromium uses host_key for domain
                profile=profile,
                value=cookie.value,
                path=cookie.path,
                creation_utc=cookie.creation_utc_iso,
                expires_utc=cookie.expires_utc_iso,
                last_access_utc=cookie.last_access_utc_iso,
                # NULL when the flag could not be read
                is_secure=None if cookie.is_secure is None else int(cookie.is_secure),
                is_httponly=None if cookie.is_httponly is None else int(cookie.is_httponly),
                samesite=cookie.samesite,
                samesite_raw=cookie.samesite_raw,  # Pass raw value
                encrypted=1 if cookie.is_encrypted else 0,
                encrypted_value=cookie.encrypted_value,
                source_path=source_path,
                discovered_by=f"{self.metadata.name}:{self.metadata.version}:{run_id}",
                run_id=run_id,
                # Partition the database was read from. DPAPI Decrypt
                # uses only the keys of this partition (#93).
                partition_index=file_info.get("partition_index"),
            )
            count += 1
            if cookie.is_encrypted:
                encrypted += 1

        return count, encrypted
