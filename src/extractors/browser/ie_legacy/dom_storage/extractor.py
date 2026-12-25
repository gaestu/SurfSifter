"""
IE/Legacy Edge DOM Storage Extractor.

Extracts DOM Storage (localStorage/sessionStorage) data from:
1. WebCache database DOMStore containers (IE)
2. DOMStore files of Internet Explorer and of Legacy Edge (UWP paths)

DOM Storage Format:
- IE stores DOM Storage in WebCache ESE database containers named "DOMStore*"
- The DOMStore files are XML; those of Legacy Edge are in User/Default/DOMStore/

Forensic Value:
- Contains persistent website data that survives cache clears
- May contain authentication tokens, user preferences, PII
- Often overlooked in investigations

Dependencies:
- libesedb-python or dissect.esedb (optional, for WebCache parsing)
"""

from __future__ import annotations

import hashlib
import json
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List
from urllib.parse import urlparse

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.file_unit import file_unit
from ...._shared.unread_parts import UnreadParts
from ...._shared.transaction_state import ESE_DATABASE, report_read_state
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
    get_patterns,
    get_all_patterns,
    extract_user_from_path,
    detect_browser_from_path,
)
from .._ese_reader import (
    WebCacheReader,
    check_ese_available,
)
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_local_storage,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for


LOGGER = get_logger("extractors.browser.ie_legacy.dom_storage")

# Before the address of the website in the DOMStore containers of a WebCache
_DOMSTORE_PREFIX = "domstore:"


def _origin(url: Any) -> str:
    """The origin of an entry of a DOMStore container
    (``DOMStore:https://example.com/``). An address without a host is
    returned as it is. The database says which type the column has, so the
    address can be bytes or a number."""
    if not isinstance(url, str):
        url = url.decode("utf-8", errors="replace") if isinstance(url, bytes) else str(url)
    if url.lower().startswith(_DOMSTORE_PREFIX):
        url = url[len(_DOMSTORE_PREFIX):]
    try:
        parsed = urlparse(url)
    except ValueError:
        return url
    return f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme and parsed.netloc else url


class IEDOMStorageExtractor(BaseExtractor):
    """
    Extract DOM Storage data from IE WebCache and Legacy Edge files.

    This extractor handles two sources:
    1. WebCache DOMStore containers (IE) - via IEWebCacheExtractor output
    2. DOMStore files (XML format)

    Output goes to local_storage table (shared with Chromium/Firefox).
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("local_storage", "browser_cache_inventory", "extraction_warnings")
    # Earlier versions stored the origin "domstore://" for every WebCache entry,
    # and the browser by the kind of file ("ie", "edge_legacy"), not by its
    # path (#273)
    ingestion_not_compared = {"local_storage": ("origin", "browser")}

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="ie_dom_storage",
            display_name="IE/Edge DOM Storage",
            description="Extract localStorage/sessionStorage from WebCache and Edge files",
            category="browser",
            requires_tools=[],  # ESE is optional
            can_extract=True,
            can_ingest=True,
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
        """No configuration options."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None
    ) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "ie_dom_storage"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract the DOMStore files of Internet Explorer and Edge Legacy.

        Note: IE DOM Storage is in WebCache, processed via IEWebCacheExtractor.
        This extractor discovers DOMStore files.
        """
        callbacks.on_step("Initializing DOM Storage extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting DOM Storage extraction (run_id=%s)", run_id)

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
            "extraction_tool": self._get_tool_version(),
            "files": [],
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "status": "ok",
            "notes": [],
        }

        # Get the DOMStore patterns of IE and Edge Legacy
        patterns = get_all_patterns("dom_storage")
        if not patterns:
            manifest_data["notes"].append("No DOMStore patterns")
            callbacks.on_log("No DOMStore patterns defined", "warning")

        callbacks.on_step(f"Searching {len(patterns)} DOM Storage patterns")

        # Discover files via file_list only (fail-fast when unavailable).
        try:
            count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "DOMStore files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        callbacks.on_step(f"Using file_list index for discovery ({count:,} files indexed)")
        include_deleted = config.get("include_deleted", False)
        try:
            result = discover_from_file_list(
                evidence_conn, evidence_id,
                path_patterns=patterns,
                exclude_deleted=not include_deleted,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "DOMStore files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )
        # One row per path: a deleted row is read by its path, and for a path
        # that has a live row that would give the live file again (#159)
        result = one_row_per_path(result)
        record_discovery_notes(manifest_data, callbacks, result.notes)
        # Convert FileListMatch objects to expected dict format
        discovered_files = [
            {
                "logical_path": m.file_path,
                "filename": m.file_name,
                "partition_index": m.partition_index,
                **listed_row(m),
            }
            for m in result.get_all_matches()
        ]

        if not discovered_files:
            manifest_data["notes"].append("No DOMStore files found")
            callbacks.on_log("No DOMStore files found", "info")
            # This is OK - IE uses WebCache instead
            if collector:
                collector.finish_run(evidence_id, self.metadata.name, status="no_artifacts")
            (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))
            return True

        callbacks.on_log(f"Found {len(discovered_files)} DOMStore files", "info")
        callbacks.on_progress(0, len(discovered_files), "Extracting DOMStore files")

        partitions_with_artifacts = set()

        # Group files by partition to avoid reopening partitions repeatedly
        files_by_partition: Dict[int, List[Dict]] = {}
        for file_info in discovered_files:
            partition_index = file_info.get("partition_index", 0)
            files_by_partition.setdefault(partition_index, []).append(file_info)

        total_files = len(discovered_files)
        file_index = 0

        # Every file is read from the partition the file list gives for it.
        # A partition that cannot be read is skipped (#79, #90, #111).
        # The names of the copies of this run: two files with the same name
        # (in two folders of one user) never share one copy
        output_names = OutputNames(output_dir, own_names=["manifest.json"])
        for partition_index in sorted(files_by_partition.keys()):
            try:
                with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                    for file_info in files_by_partition[partition_index]:
                        if callbacks.is_cancelled():
                            manifest_data["status"] = "cancelled"
                            break

                        file_index += 1
                        callbacks.on_progress(
                            file_index, total_files,
                            f"Extracting {file_info.get('filename', 'file')}"
                        )

                        try:
                            logical_path = file_info.get("logical_path", "")
                            user = extract_user_from_path(logical_path)

                            # User and file name come from the evidence path
                            out_path = output_names.unique(
                                f"p{partition_index}/{safe_name(user)}/{safe_name(Path(logical_path).name)}",
                                logical_path,
                            )
                            out_path.parent.mkdir(parents=True, exist_ok=True)

                            read = read_listed_file(fs_to_use, logical_path, file_info)
                            content = read.content
                            out_path.write_bytes(content)

                            md5 = hashlib.md5(content).hexdigest()
                            sha256 = hashlib.sha256(content).hexdigest()

                            manifest_data["files"].append({
                                "logical_path": logical_path,
                                "extracted_path": stored_path(out_path, output_dir),
                                "user": user,
                                "browser": detect_browser_from_path(logical_path),
                                "partition_index": partition_index,
                                "size_bytes": len(content),
                                "md5": md5,
                                "sha256": sha256,
                                "artifact_type": "dom_storage",
                                **read.record(),
                            })
                            partitions_with_artifacts.add(partition_index)

                        except Exception as e:
                            error_msg = f"Failed to extract {file_info.get('logical_path', 'unknown')}: {e}"
                            LOGGER.error(error_msg, exc_info=True)
                            callbacks.on_error(error_msg, "")
                            record_failed_copy(
                                manifest_data, callbacks, file_info.get("logical_path", ""),
                                partition_index, e,
                            )
                            if collector:
                                collector.report_failed(evidence_id, self.metadata.name, files=1)
            except PartitionUnavailable as exc:
                record_skipped_partition(
                    manifest_data, callbacks, partition_index,
                    [
                        file_info.get("logical_path", "")
                        for file_info in files_by_partition[partition_index]
                    ],
                    exc.reason, "DOMStore file",
                )
                file_index += len(files_by_partition[partition_index])

        manifest_data["partitions_with_artifacts"] = sorted(partitions_with_artifacts)

        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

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
            "DOM Storage extraction complete: %d files, status=%s",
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
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """
        Parse DOM Storage from DOMStore files AND WebCache database.
        """
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"local_storage": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id") or run_id_for(config)
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
        missing = missing_files(
            (
                f.get("extracted_path")
                for f in manifest_data.get("files", [])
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
            return {"local_storage": 0}

        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        total_entries = 0
        failed_files = 0

        # Process DOMStore files
        files = manifest_data.get("files", [])
        if files:
            callbacks.on_progress(0, len(files), "Parsing DOMStore files")

            for i, file_entry in enumerate(files):
                if callbacks.is_cancelled():
                    break

                callbacks.on_progress(i + 1, len(files), f"Parsing {file_entry.get('user', 'unknown')} storage")

                inventory_id = None
                try:
                    # The stored path is relative to the output folder; one of
                    # an earlier version is absolute and is mapped to it (#174)
                    extracted_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                    if not extracted_path.exists():
                        callbacks.on_log(f"File not found: {extracted_path}", "warning")
                        failed_files += 1
                        continue

                    inventory_id = insert_browser_inventory(
                        evidence_conn,
                        evidence_id=evidence_id,
                        browser=file_entry.get("browser", "edge_legacy"),
                        artifact_type="dom_storage",
                        run_id=run_id,
                        extracted_path=inventory_path(extracted_path, output_dir),
                        extraction_status="ok",
                        extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                        logical_path=file_entry.get("logical_path", ""),
                        profile=file_entry.get("user"),
                        partition_index=file_entry.get("partition_index"),
                        extraction_tool=manifest_data.get("extraction_tool"),
                        file_size_bytes=file_entry.get("size_bytes"),
                        file_md5=file_entry.get("md5"),
                        file_sha256=file_entry.get("sha256"),
                    )

                    # Parse and insert records; a file that fails leaves no row
                    with file_unit(evidence_conn) as conn:
                        entries = self._parse_edge_domstore_file(
                            extracted_path,
                            file_entry,
                            run_id,
                            evidence_id,
                            conn,
                            callbacks,
                        )

                        update_inventory_ingestion_status(
                            conn,
                            inventory_id=inventory_id,
                            status="ok",
                            records_parsed=entries,
                        )

                    total_entries += entries

                except Exception as e:
                    error_msg = f"Failed to parse {file_entry.get('extracted_path')}: {e}"
                    LOGGER.error(error_msg, exc_info=True)
                    callbacks.on_error(error_msg, "")
                    failed_files += 1
                    if inventory_id:
                        update_inventory_ingestion_status(
                            evidence_conn,
                            inventory_id=inventory_id,
                            status="error",
                            notes=str(e),
                        )

        if callbacks.is_cancelled():
            return {"local_storage": total_entries}

        # Also try to parse WebCache DOMStore containers
        webcache_entries, webcache_failed = self._parse_webcache_domstore(
            output_dir.parent / "ie_webcache",
            run_id,
            evidence_id,
            evidence_conn,
            callbacks,
        )
        total_entries += webcache_entries
        failed_files += webcache_failed

        evidence_conn.commit()

        if collector:
            collector.report_ingested(evidence_id, self.metadata.name, records=total_entries)
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_log(f"Ingested {total_entries} DOM Storage entries", "info")

        return {"local_storage": total_entries, "failed_files": failed_files}

    # =========================================================================
    # Private Helper Methods
    # =========================================================================

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except Exception:
            return None

    def _get_tool_version(self) -> str:
        """Build extraction tool version string."""
        ese_ok, ese_lib = check_ese_available()
        if ese_ok:
            return f"{self.metadata.name}:{self.metadata.version}+{ese_lib}"
        return f"{self.metadata.name}:{self.metadata.version}"

    def _parse_edge_domstore_file(
        self,
        file_path: Path,
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        callbacks: ExtractorCallbacks,
    ) -> int:
        """
        Parse DOMStore XML file of Internet Explorer or Edge Legacy.

        They store the entries in XML.
        """
        user = file_entry.get("user", "unknown")
        browser = file_entry.get("browser", "edge_legacy")
        source_path = file_entry.get("logical_path", "")
        partition_index = file_entry.get("partition_index", 0)
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        content = file_path.read_bytes()

        # Try to decode
        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError:
            text = content.decode("utf-16-le", errors="replace")

        # Attempt XML parse
        entries = 0

        try:
            root = ET.fromstring(text)

            # Look for storage items
            for item in root.iter():
                # Try attributes first (alternative XML formats)
                key = item.get("key") or item.get("name")
                # Fall back to child elements (DOMStore format)
                if not key:
                    key_elem = next(
                        (e for tag in ("Key", "key", "Name", "name")
                         if (e := item.find(tag)) is not None),
                        None,
                    )
                    if key_elem is not None:
                        key = key_elem.text

                if not key:
                    continue

                value = (item.text or "").strip() or item.get("value", "")
                if not value:
                    val_elem = next(
                        (e for tag in ("Value", "value")
                         if (e := item.find(tag)) is not None),
                        None,
                    )
                    if val_elem is not None:
                        value = val_elem.text or ""

                origin = item.get("origin") or item.get("url", "")
                if not origin:
                    origin_elem = next(
                        (e for tag in ("Origin", "origin", "Url", "url")
                         if (e := item.find(tag)) is not None),
                        None,
                    )
                    if origin_elem is not None:
                        origin = origin_elem.text or ""

                if key:
                    insert_local_storage(
                        evidence_conn,
                        evidence_id=evidence_id,
                        browser=browser,
                        profile=user,
                        origin=origin,
                        key=key,
                        value=value,
                        source_path=source_path,
                        discovered_by=discovered_by,
                        run_id=run_id,
                        partition_index=partition_index,
                    )
                    entries += 1

        except ET.ParseError:
            # Not XML - try key-value parsing
            entries = self._parse_keyvalue_format(
                text, browser, user, source_path, discovered_by,
                run_id, evidence_id, evidence_conn, partition_index
            )

        return entries

    def _parse_keyvalue_format(
        self,
        text: str,
        browser: str,
        user: str,
        source_path: str,
        discovered_by: str,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        partition_index: int,
    ) -> int:
        """Parse simple key=value format if not XML."""
        entries = 0

        for line in text.split("\n"):
            if "=" in line:
                key, _, value = line.partition("=")
                key = key.strip()
                value = value.strip()

                if key:
                    insert_local_storage(
                        evidence_conn,
                        evidence_id=evidence_id,
                        browser=browser,
                        profile=user,
                        origin="",
                        key=key,
                        value=value,
                        source_path=source_path,
                        discovered_by=discovered_by,
                        run_id=run_id,
                        partition_index=partition_index,
                    )
                    entries += 1

        return entries

    def _parse_webcache_domstore(
        self,
        webcache_dir: Path,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        callbacks: ExtractorCallbacks,
    ) -> tuple[int, int]:
        """
        Parse DOMStore containers from WebCache database.

        Looks for manifest.json in webcache_dir and parses WebCache files
        for DOMStore containers.

        Returns:
            Number of entries, and of databases that could not be read in
            full (#233)
        """
        ese_ok, _ = check_ese_available()
        if not ese_ok:
            callbacks.on_log("ESE library not available - skipping WebCache DOMStore", "info")
            return 0, 0

        manifest_path = webcache_dir / "manifest.json"
        if not manifest_path.exists():
            callbacks.on_log("No WebCache manifest - skipping WebCache DOMStore", "info")
            return 0, 0

        try:
            manifest_data = json.loads(manifest_path.read_text())
        except Exception as e:
            callbacks.on_error("Failed to read WebCache manifest", f"{manifest_path}: {e}")
            return 0, 0

        webcache_files = [
            f for f in manifest_data.get("files", [])
            if f.get("file_type") == "database" or f.get("artifact_type") == "webcache"
        ]

        if not webcache_files:
            return 0, 0

        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"
        total_entries = 0
        failed_files = 0

        for file_entry in webcache_files:
            if callbacks.is_cancelled():
                break
            if not file_entry.get("extracted_path"):
                continue
            # Relative to the output folder of IE WebCache (#174)
            db_path = resolve_stored_path(file_entry["extracted_path"], webcache_dir)

            if not db_path.exists():
                continue

            # A database that was not shut down cleanly: its records are
            # read without the log files, and the log and the Audit tab
            # say so (#176)
            report_read_state(
                db_path, ESE_DATABASE,
                source_path=file_entry.get("logical_path", ""),
                partition_index=file_entry.get("partition_index"),
                callbacks=callbacks, evidence_conn=evidence_conn,
                evidence_id=evidence_id, run_id=run_id,
                extractor_name=self.metadata.name, artifact_type="webcache",
            )

            file_entries = 0
            failed = False
            unread = UnreadParts("IE DOM Storage", file_entry.get("logical_path", ""), db_path)
            try:
                # A file that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    with WebCacheReader(db_path) as reader:
                        containers = reader.get_containers(unread=unread)

                        # Find DOMStore containers
                        domstore_containers = [
                            c for c in containers
                            if c.get("name") and "domstore" in c.get("name", "").lower()
                        ]

                        if not domstore_containers:
                            continue

                        user = file_entry.get("user", "unknown")
                        browser = file_entry.get("browser", "ie")
                        source_path = file_entry.get("logical_path", "")
                        partition_index = file_entry.get("partition_index", 0)

                        for container in domstore_containers:
                            container_id = container.get("container_id")
                            table_name = f"Container_{container_id}"

                            if table_name not in reader.tables():
                                continue

                            unread_values = unread.rows(
                                f"{table_name} ({container.get('name')})", "value(s)"
                            )
                            for record in reader.read_table(table_name):
                                record.count_unread(("Url", "Key", "Data"), unread_values)
                                url = record.get("Url") or record.get("Key", "")
                                if not url:
                                    continue

                                origin = _origin(url)

                                # Extract key and value
                                key = record.get("Key") or url
                                value = ""

                                # Value might be in ResponseHeaders or Data
                                data = record.get("Data")
                                if data is not None:
                                    if isinstance(data, bytes):
                                        try:
                                            value = data.decode("utf-8", errors="replace")
                                        except Exception:
                                            value = data.hex()[:200]
                                    else:
                                        value = str(data)[:2000]

                                insert_local_storage(
                                    conn,
                                    evidence_id=evidence_id,
                                    browser=browser,
                                    profile=user,
                                    origin=origin,
                                    key=key,
                                    value=value,
                                    source_path=source_path,
                                    discovered_by=discovered_by,
                                    run_id=run_id,
                                    partition_index=partition_index,
                                )
                                file_entries += 1

                total_entries += file_entries

            except Exception as e:
                LOGGER.error("Failed to parse WebCache DOMStore %s: %s", db_path, e)
                callbacks.on_error("Failed to parse WebCache DOMStore", f"{db_path}: {e}")
                failed = True

            finally:
                # What of the file was not read (#233); the rest is stored
                if unread:
                    unread.report(callbacks, LOGGER)
                if unread or failed:
                    failed_files += 1

        if total_entries > 0:
            callbacks.on_log(f"Parsed {total_entries} entries from WebCache DOMStore", "info")

        return total_entries, failed_files
