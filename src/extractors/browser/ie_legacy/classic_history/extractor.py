"""
Internet Explorer Classic History.IE5 Extractor.

Extracts and performs basic parsing of classic IE History.IE5 database files
(container.dat and index.dat). These are pre-IE10 history storage files that
may still be present (live or deleted) on modern Windows systems.

History.IE5 File Locations:
- Users/*/AppData/Local/Microsoft/Windows/History/History.IE5/container.dat
- Users/*/AppData/Local/Microsoft/Windows/History/History.IE5/index.dat
- Users/*/AppData/Local/Microsoft/Windows/History/History.IE5/*/container.dat
- Users/*/AppData/Local/Microsoft/Windows/History/History.IE5/*/index.dat
- Users/*/AppData/Local/Microsoft/Windows/History/Low/History.IE5/...
- Users/*/AppData/Local/Microsoft/Windows/Temporary Internet Files/Content.IE5/...

Forensic Value:
- Pre-IE10 browsing history not stored in WebCacheV01.dat
- Deleted History.IE5 files may contain URLs not found elsewhere
- Low-integrity zone artifacts (Protected Mode browsing)
- Subdirectories represent time-bucketed history containers

Dependencies:
- None (pure Python — binary regex URL extraction)
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List
from urllib.parse import urlparse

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
    one_row_per_path,
    record_discovery_notes,
    require_file_list,
    abort_on_discovery_error,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
)
from .._patterns import (
    get_all_patterns,
    extract_user_from_path,
    detect_browser_from_path,
)
from core.logging import get_logger
from core.wof import WofError
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_urls,
    insert_browser_history_rows,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for


LOGGER = get_logger("extractors.browser.ie_legacy.classic_history")

# Regex for extracting URLs from binary data (ASCII)
URL_PATTERN = re.compile(rb'https?://[^\x00\x01-\x1f\x7f-\x9f]+', re.IGNORECASE)


class IEClassicHistoryExtractor(BaseExtractor):
    """
    Extract and parse classic IE History.IE5 database files.

    History.IE5 directories contain container.dat and index.dat files that
    store browsing history in a proprietary binary format used by IE versions
    prior to IE10. These files may persist on modern Windows systems and are
    especially valuable when found as deleted artifacts.

    This extractor handles both extraction AND ingestion:
    - Extraction: discovers and copies History.IE5 files to workspace
    - Ingestion: performs regex-based URL extraction from binary content
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("browser_history", "urls", "browser_cache_inventory")

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="ie_classic_history",
            display_name="IE Classic History (History.IE5)",
            description="Extract classic IE History.IE5 container.dat/index.dat files",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        if evidence_fs is None:
            return False, "No evidence filesystem mounted"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found - run extraction first"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No configuration options."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None,
    ) -> Path:
        return case_root / "evidences" / evidence_label / "ie_classic_history"

    # =========================================================================
    # Extraction
    # =========================================================================

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        """Extract History.IE5 container.dat/index.dat files from evidence."""
        callbacks.on_step("Initializing IE Classic History extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting IE Classic History extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        collector = self._get_statistics_collector()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "multi_partition_extraction": True,
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "files": [],
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Scanning for History.IE5 files")

        try:
            count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "History.IE5 files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

        # include_deleted defaults to True for classic history (high-value deleted artifacts)
        include_deleted = config.get("include_deleted", True)
        discovery_notes: List[str] = []
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, callbacks,
                include_deleted=include_deleted,
                discovery_notes=discovery_notes,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "History.IE5 files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )
        record_discovery_notes(manifest_data, callbacks, discovery_notes)

        all_files = []
        for files_list in files_by_partition.values():
            all_files.extend(files_list)

        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        manifest_data["partitions_with_artifacts"] = sorted(
            p for p, files in files_by_partition.items() if files
        )

        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=len(all_files))

        callbacks.on_log(f"Found {len(all_files)} History.IE5 file(s)")

        if not all_files:
            LOGGER.info("No History.IE5 files found")
            manifest_data["notes"].append("No History.IE5 files found")
        else:
            callbacks.on_progress(0, len(all_files), "Extracting History.IE5 files")

            file_index = 0
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90, #111).
            for partition_index in sorted(files_by_partition.keys()):
                partition_files = files_by_partition[partition_index]

                try:
                    with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                        for file_info in partition_files:
                            if callbacks.is_cancelled():
                                manifest_data["status"] = "cancelled"
                                break

                            file_index += 1
                            callbacks.on_progress(
                                file_index, len(all_files),
                                f"Copying {Path(file_info.get('logical_path', '')).name}",
                            )

                            try:
                                result = self._extract_file(
                                    fs_to_use, file_info, output_dir, callbacks,
                                    partition_index=partition_index,
                                    output_names=output_names,
                                )
                                result["partition_index"] = partition_index
                                manifest_data["files"].append(result)
                                if result.get("copy_status") != "ok":
                                    record_failed_copy(
                                        manifest_data, callbacks, file_info["logical_path"],
                                        partition_index, result.get("error"),
                                    )
                                    if collector:
                                        collector.report_failed(evidence_id, self.metadata.name, files=1)
                            except Exception as e:
                                LOGGER.error(
                                    "Failed to extract %s: %s", file_info.get("logical_path"), e,
                                    exc_info=True,
                                )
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
                        exc.reason, "History.IE5 file",
                    )
                    file_index += len(partition_files)

                if manifest_data["status"] == "cancelled":
                    break

        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Writing manifest")
        (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))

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
            "IE Classic History extraction complete: %d files, status=%s",
            len(manifest_data["files"]),
            manifest_data["status"],
        )

        return manifest_data["status"] != "error"

    # =========================================================================
    # Ingestion
    # =========================================================================

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, int]:
        """
        Parse extracted History.IE5 files and ingest URLs.

        Performs binary regex URL extraction from container.dat/index.dat files.
        Full IE5 header/record parsing is not yet implemented.
        """
        callbacks.on_step("Reading classic history manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"urls": 0, "history_records": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id") or run_id_for(config)
        evidence_label = config.get("evidence_label", "")
        files = manifest_data.get("files", [])

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
        missing = missing_files(
            (
                f.get("extracted_path")
                for f in files
                if f.get("copy_status") in (None, "ok")
            ),
            output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"urls": 0, "history_records": 0}

        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No files to ingest", "warning")
            if collector:
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"urls": 0, "history_records": 0}

        total_urls = 0
        total_history = 0
        failed_files = 0
        all_url_records: List[Dict] = []
        all_history_records: List[Dict] = []

        callbacks.on_progress(0, len(files), "Parsing History.IE5 files")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            if file_entry.get("copy_status") not in (None, "ok"):
                callbacks.on_log(
                    f"Skipping {file_entry.get('logical_path', '?')} "
                    f"(copy_status={file_entry.get('copy_status')})",
                    "info",
                )
                continue

            callbacks.on_progress(
                i + 1, len(files),
                f"Parsing {Path(file_entry.get('extracted_path', '')).name}",
            )

            inventory_id = None
            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                dat_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                if not dat_path.exists():
                    callbacks.on_log(f"File not found: {dat_path}", "warning")
                    failed_files += 1
                    continue

                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=file_entry.get("browser", "ie"),
                    artifact_type="classic_history",
                    run_id=run_id,
                    extracted_path=inventory_path(dat_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                    logical_path=file_entry.get("logical_path", ""),
                    profile=file_entry.get("user"),
                    partition_index=file_entry.get("partition_index"),
                    file_size_bytes=file_entry.get("file_size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )

                history_records, url_records = self._parse_history_file(
                    dat_path, file_entry, run_id, callbacks
                )

                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status="ok",
                    records_parsed=len(history_records),
                    urls_parsed=len(url_records),
                )

                all_history_records.extend(history_records)
                all_url_records.extend(url_records)
                total_history += len(history_records)
                total_urls += len(url_records)

            except Exception as e:
                error_msg = f"Failed to parse {file_entry.get('extracted_path')}: {e}"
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

        if all_history_records:
            insert_browser_history_rows(evidence_conn, evidence_id, all_history_records)

        if all_url_records:
            insert_urls(evidence_conn, evidence_id, all_url_records)

        evidence_conn.commit()

        if collector:
            collector.report_ingested(
                evidence_id, self.metadata.name,
                records=total_history,
                urls=total_urls,
            )
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_log(
            f"Ingested {total_history} history records, {total_urls} unique URLs "
            f"from History.IE5 files (regex extraction)",
            "info",
        )

        LOGGER.warning(
            "Full History.IE5 header/record parsing is not yet implemented. "
            "URLs were extracted via binary regex scan only."
        )

        return {"urls": total_urls, "history_records": total_history, "failed_files": failed_files}

    # =========================================================================
    # Private Helpers
    # =========================================================================

    def _get_statistics_collector(self):
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except Exception:
            return None

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        callbacks: ExtractorCallbacks,
        include_deleted: bool = True,
        discovery_notes: Optional[List[str]] = None,
    ) -> Dict[int, List[Dict]]:
        """Discover History.IE5 files across all partitions using file_list.

        ``discovery_notes`` gets a note for each deleted row left out because
        its path has another row (``one_row_per_path``, #159).
        """
        # Use patterns from _patterns.py for discovery
        all_patterns = get_all_patterns("history")

        # Convert glob patterns to SQL LIKE patterns for file_list discovery
        path_patterns = []
        for pattern in all_patterns:
            # Convert glob * to SQL %, remove leading path separator
            sql_pattern = pattern.replace("*", "%")
            path_patterns.append(f"%{sql_pattern}")

        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=["container.dat", "index.dat"],
            path_patterns=["%History.IE5%", "%Content.IE5%"],
            exclude_deleted=not include_deleted,
        )
        # One row per path: a deleted row is read by its path, and for a path
        # that has a live row that would give the live file again (#159)
        result = one_row_per_path(result)
        if discovery_notes is not None:
            discovery_notes.extend(result.notes)

        if result.is_empty:
            callbacks.on_log("No History.IE5 files found in file_list", "info")
            return {}

        files_by_partition: Dict[int, List[Dict]] = {}

        for partition_index, matches in result.matches_by_partition.items():
            files_list = []
            for match in matches:
                name_lower = match.file_name.lower()
                if name_lower not in ("container.dat", "index.dat"):
                    continue
                path_lower = match.file_path.lower()
                if "history.ie5" not in path_lower and "content.ie5" not in path_lower:
                    continue

                user = extract_user_from_path(match.file_path)
                browser = detect_browser_from_path(match.file_path)

                files_list.append({
                    "logical_path": match.file_path,
                    "user": user,
                    "browser": browser,
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })

            if files_list:
                files_by_partition[partition_index] = files_list

        return files_by_partition

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        partition_index: int = 0,
        output_names: Optional[OutputNames] = None,
    ) -> Dict:
        """Copy a History.IE5 file from evidence to workspace.

        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy.
        """
        source_path = file_info["logical_path"]
        user = file_info.get("user", "unknown")
        original_name = Path(source_path).name

        safe_user = user.replace(" ", "_").replace("/", "_").replace("\\", "_")
        path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
        filename = f"p{partition_index}_{safe_user}_{path_hash}_{original_name}"

        try:
            read = read_listed_file(evidence_fs, source_path, file_info)
            file_content = read.content
        except (OSError, WofError) as e:
            LOGGER.warning(
                "Cannot read %s (file metadata exists but data is unreadable, "
                "common for deleted/stub NTFS entries): %s",
                source_path, e,
            )
            return {
                "copy_status": "read_error",
                "file_size_bytes": 0,
                "md5": None,
                "sha256": None,
                "extracted_path": None,
                "logical_path": source_path,
                "user": user,
                "browser": file_info.get("browser", "ie"),
                "error": str(e),
            }
        # The hash is short: two paths with the same hash get numbered copies
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(filename, 200), source_path)
        dest_path.write_bytes(file_content)

        md5 = hashlib.md5(file_content).hexdigest()
        sha256 = hashlib.sha256(file_content).hexdigest()

        return {
            "copy_status": "ok",
            "file_size_bytes": len(file_content),
            "md5": md5,
            "sha256": sha256,
            "extracted_path": stored_path(dest_path, output_dir),
            "logical_path": source_path,
            "user": user,
            "browser": file_info.get("browser", "ie"),
            **read.record(),
        }

    def _parse_history_file(
        self,
        dat_path: Path,
        file_entry: Dict,
        run_id: str,
        callbacks: ExtractorCallbacks,
    ) -> tuple[List[Dict], List[Dict]]:
        """
        Parse a History.IE5 file to extract URLs via binary regex scan.

        Full IE5 header/record parsing is deferred. Currently extracts URLs
        found as ASCII or UTF-16LE strings in the binary content.

        Returns:
            Tuple of (history_records, url_records)
        """
        user = file_entry.get("user", "unknown")
        browser = file_entry.get("browser", "ie")
        source_path = file_entry.get("logical_path", "")
        partition_index = file_entry.get("partition_index", 0)
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        history_records: List[Dict] = []
        url_records: List[Dict] = []

        try:
            data = dat_path.read_bytes()
            urls_found = self._extract_urls_from_binary(data)

            callbacks.on_log(
                f"Found {len(urls_found)} URLs in {dat_path.name}",
                "info",
            )

            for url in urls_found:
                domain = None
                scheme = None
                try:
                    parsed = urlparse(url)
                    scheme = parsed.scheme or None
                    domain = parsed.netloc or None
                except Exception:
                    pass

                history_records.append({
                    "url": url,
                    "title": "",
                    "visit_time_utc": None,
                    "visit_count": 1,
                    "browser": browser,
                    "profile": user,
                    "source_path": source_path,
                    "discovered_by": discovered_by,
                    "run_id": run_id,
                    "partition_index": partition_index,
                    "notes": "Recovered from History.IE5 (regex extraction)",
                })

                url_records.append({
                    "url": url,
                    "domain": domain,
                    "scheme": scheme,
                    "source_path": source_path,
                    "discovered_by": discovered_by,
                    "run_id": run_id,
                    "first_seen_utc": None,
                    "last_seen_utc": None,
                    "notes": f"IE classic history (History.IE5), User: {user}",
                })

        except Exception as e:
            LOGGER.warning("Error parsing History.IE5 file %s: %s", dat_path, e)

        return history_records, url_records

    def _extract_urls_from_binary(self, data: bytes) -> List[str]:
        """
        Extract URLs from binary data via ASCII regex.

        History.IE5 files store URLs primarily as ASCII strings.
        """
        urls: List[str] = []
        seen: set[str] = set()

        for match in URL_PATTERN.finditer(data):
            try:
                url_bytes = match.group(0)
                url_str = url_bytes.decode('utf-8', errors='ignore')

                # Clean trailing garbage
                url_str = url_str.split('\x00')[0]
                url_str = url_str.split('\r')[0]
                url_str = url_str.split('\n')[0]

                if 10 < len(url_str) < 4096:
                    parsed = urlparse(url_str)
                    if parsed.scheme in ('http', 'https') and parsed.netloc:
                        netloc = parsed.netloc.split(':')[0]
                        if '.' in netloc:
                            tld = netloc.rsplit('.', 1)[-1]
                            if len(tld) >= 2 and tld.isalpha() and tld.islower():
                                if url_str not in seen:
                                    seen.add(url_str)
                                    urls.append(url_str)
            except Exception:
                continue

        return urls
