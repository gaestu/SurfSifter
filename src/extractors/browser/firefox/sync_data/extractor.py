"""
Firefox Sync Data Extractor

Extracts browser sync account information from Firefox signedInUser.json.

Features:
- Multi-partition support with discover_from_file_list utility
- signedInUser.json parsing (Firefox Accounts/Sync)
- Account and device extraction
- Schema warning support for unknown JSON keys
- StatisticsCollector integration for run tracking
- Browser inventory recording for file tracking
- Run-based deletion (preserves extraction history)

Data Format:
- Firefox stores sync data in signedInUser.json
- JSON file with accountData section
- Contains email, uid, displayName, device info

Forensic Value:
- Links Firefox profile to Mozilla/Firefox account
- Identifies sync-enabled devices
- Reveals account verification status

 Changes:
- Multi-partition support using discover_from_file_list (always enabled)
- Schema warning integration for unknown JSON keys
- Split into _schemas.py and _parsers.py for maintainability
- Use database helpers instead of raw SQL
- Partition-aware filenames to prevent overwrites
- Use shared extract_profile_from_path from _patterns.py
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
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ....widgets import BrowserConfigWidget
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    open_listed_partition,
    PartitionUnavailable,
    glob_to_sql_like,
    record_failed_copy,
    record_skipped_partition,
    require_file_list,
    FileListError,
    FILE_LIST_ERROR_TITLE,
    abort_extraction,
    abort_on_file_list_error,
)
from ...._shared.extraction_warnings import ExtractionWarningCollector
from ...._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from .._patterns import (
    FIREFOX_BROWSERS,
    get_artifact_patterns,
    extract_profile_from_path,
    detect_browser_from_path,
)
from ._parsers import parse_firefox_sync
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector
from core.database import (
    delete_browser_inventory_by_run,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from core.database.helpers.extraction_warnings import delete_extraction_warnings_by_run
from core.database.helpers.sql_utils import bindable_record, bindable_value
from core.database.helpers.sync_data import (
    insert_sync_datas,
    insert_synced_devices,
    delete_sync_data_by_run,
    delete_synced_devices_by_run,
)
from core.database.helpers.transactions import write_transaction

LOGGER = get_logger("extractors.browser.firefox.sync_data")


class FirefoxSyncDataExtractor(BaseExtractor):
    """
    Extract browser sync account information from Firefox signedInUser.json.

    Firefox stores sync account data in JSON format, containing account info,
    device registration, and sync configuration.

    Features multi-partition support for disk images with multiple OS installs.
    """

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="firefox_sync_data",
            display_name="Firefox Sync Data",
            description="Extract sync account and device info from Firefox/Tor signedInUser.json",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True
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

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "firefox_sync_data"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """Extract Firefox signedInUser.json files from evidence."""
        callbacks.on_step("Initializing Firefox sync data extraction")

        run_id = self._generate_run_id()
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        # Start statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        LOGGER.info("Starting Firefox sync data extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.1.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "multi_partition": True,  # Always enabled
            "files": [],
            "accounts_found": 0,
            "devices_found": 0,
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Scanning for Firefox signedInUser.json files")

        browsers_to_search = config.get("browsers") or config.get("selected_browsers", self.SUPPORTED_BROWSERS)
        browsers_to_search = [b for b in browsers_to_search if b in self.SUPPORTED_BROWSERS]

        # Find the files through the file list (all partitions)
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, browsers_to_search, callbacks
            )
        except FileListError as exc:
            return abort_on_file_list_error(
                exc, "sync data files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )
        except Exception as exc:
            # Which files exist is unknown: the run must not end with the
            # files found before the error, as if complete (#134)
            LOGGER.error("File list discovery failed: %s", exc, exc_info=True)
            return abort_extraction(
                manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                error=FILE_LIST_ERROR_TITLE,
                message=f"File list discovery for sync data files failed: {exc}",
                collector=stats,
            )

        # Count total files
        total_files = sum(len(files) for files in files_by_partition.values())

        # Report discovered files (even if 0)
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=total_files)

        if total_files == 0:
            manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No signedInUser.json files found")
            LOGGER.info("No Firefox signedInUser.json files found")
        else:
            callbacks.on_progress(0, total_files, "Copying sync data files")

            total_accounts = 0
            total_devices = 0
            file_index = 0
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            for partition_index, files in files_by_partition.items():
                if callbacks.is_cancelled():
                    manifest_data["status"] = "cancelled"
                    manifest_data["notes"].append("Extraction cancelled by user")
                    break

                if not files:
                    continue

                # Every file is read from the partition the file list gives
                # for it. A partition that cannot be read is skipped (#79, #90, #111).
                try:
                    with open_listed_partition(evidence_fs, partition_index) as partition_fs:
                        for file_info in files:
                            if callbacks.is_cancelled():
                                manifest_data["status"] = "cancelled"
                                manifest_data["notes"].append("Extraction cancelled by user")
                                break

                            file_index += 1
                            callbacks.on_progress(
                                file_index, total_files,
                                f"Copying {file_info['browser']} sync data"
                            )

                            try:
                                extracted_file = self._extract_file(
                                    partition_fs,
                                    file_info,
                                    output_dir,
                                    callbacks,
                                    partition_index=partition_index,
                                    output_names=output_names,
                                )
                                manifest_data["files"].append(extracted_file)
                                if extracted_file.get("copy_status") == "error":
                                    record_failed_copy(
                                        manifest_data, callbacks, file_info["logical_path"],
                                        partition_index, extracted_file.get("error_message"),
                                    )
                                    if stats:
                                        stats.report_failed(evidence_id, self.metadata.name, files=1)

                                total_accounts += extracted_file.get("accounts_preview", 0)
                                total_devices += extracted_file.get("devices_preview", 0)

                            except Exception as e:
                                error_msg = f"Failed to extract {file_info['logical_path']}: {e}"
                                LOGGER.error(error_msg, exc_info=True)
                                manifest_data["notes"].append(error_msg)
                                manifest_data["status"] = "partial"
                                if stats:
                                    stats.report_failed(evidence_id, self.metadata.name, files=1)
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [f["logical_path"] for f in files],
                        exc.reason, "sync data file",
                    )
                    file_index += len(files)

            manifest_data["accounts_found"] = total_accounts
            manifest_data["devices_found"] = total_devices

        # Finish statistics tracking
        if stats:
            status = "cancelled" if manifest_data["status"] == "cancelled" else "success" if manifest_data["status"] == "ok" else "partial"
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        # Write manifest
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
            "Firefox sync data extraction complete: %d files, %d accounts, %d devices, status=%s",
            len(manifest_data["files"]),
            manifest_data["accounts_found"],
            manifest_data["devices_found"],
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
        """Parse extracted signedInUser.json and ingest sync data into database.

        Every file is parsed first; then the rows of an earlier ingestion of
        the run are replaced in one transaction (#134). The counts returned
        and reported to the statistics are the rows written.

        A cancel writes nothing, keeps the rows of an earlier ingestion and
        returns zero counts. A failed write is rolled back, so the earlier
        rows stay; it is reported (``on_log`` and ``on_error``), the
        statistics are finished with ``error`` and 0 records, and the error
        is then raised again.
        """
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"accounts": 0, "devices": 0}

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
            return {"accounts": 0, "devices": 0}

        # Continue statistics tracking with manifest's run_id
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No files to ingest", "warning")

        include_raw = config.get("include_raw", False)

        # Create warning collector for schema warnings
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        callbacks.on_progress(0, len(files), "Parsing Firefox sync data")

        # Every file is parsed before anything is written: the earlier rows of
        # the run are replaced in one transaction at the end (#134)
        inventory_entries: List[Dict[str, Any]] = []
        accounts_batch: List[Dict[str, Any]] = []
        devices_batch: List[Dict[str, Any]] = []
        ingestion_cancelled = False

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                ingestion_cancelled = True
                break

            if file_entry.get("copy_status") == "error":
                callbacks.on_log(f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}", "warning")
                continue

            callbacks.on_progress(i + 1, len(files), f"Parsing {file_entry['browser']} sync data")

            # Inventory row of this file; _replace_run_rows writes it
            inventory_entry: Optional[Dict[str, Any]] = None

            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                extracted_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                if not extracted_path.exists():
                    callbacks.on_log(f"Missing file: {extracted_path}", "warning")
                    continue

                # Build the inventory row of this file
                inventory_entry = {
                    "values": dict(
                        browser=file_entry["browser"],
                        artifact_type="sync_data",
                        run_id=run_id,
                        extracted_path=inventory_path(extracted_path, output_dir),
                        extraction_status="ok" if file_entry.get("copy_status") == "ok" else "error",
                        extraction_timestamp_utc=manifest_data["extraction_timestamp_utc"],
                        logical_path=file_entry.get("logical_path"),
                        profile=file_entry.get("profile"),
                        partition_index=file_entry.get("partition_index"),
                        fs_type=file_entry.get("fs_type"),
                        forensic_path=file_entry.get("forensic_path"),
                        extraction_tool=manifest_data.get("extraction_tool"),
                        file_size_bytes=file_entry.get("file_size_bytes"),
                        file_md5=file_entry.get("md5"),
                        file_sha256=file_entry.get("sha256"),
                    ),
                    "status": "pending",
                    "records_parsed": 0,
                    "notes": None,
                }
                # Values that come from the evidence are made storable now:
                # all rows of the run are written in one transaction (#134)
                inventory_entry["values"] = bindable_record(inventory_entry["values"])
                inventory_entries.append(inventory_entry)

                content = extracted_path.read_text(encoding="utf-8", errors="replace")
                data = json.loads(content)

                browser = file_entry.get("browser", "firefox")
                profile = file_entry.get("profile", "Default")
                source_path = file_entry.get("logical_path", "")
                partition_index = file_entry.get("partition_index")

                # Parse Firefox sync data with schema warning support
                parsed = parse_firefox_sync(
                    data,
                    warning_collector=warning_collector,
                    source_file=source_path,
                )

                # Prepare account records for batch insert
                for account in parsed.get("accounts", []):
                    accounts_batch.append(bindable_record({
                        "browser": browser,
                        "profile": profile,
                        "account_id": account.get("account_id", ""),
                        "account_email": account.get("email", ""),  # Helper expects account_email
                        "email": account.get("email", ""),
                        "display_name": account.get("display_name", ""),
                        "gaia_id": account.get("gaia_id", ""),
                        "profile_path": account.get("profile_path", ""),
                        "last_sync_utc": account.get("last_sync_time"),
                        "last_sync_time": account.get("last_sync_time"),
                        "sync_enabled": 1 if account.get("sync_enabled") else 0,
                        "sync_types": json.dumps(account.get("synced_types", [])),
                        "synced_types": json.dumps(account.get("synced_types", [])),
                        "raw_data": json.dumps(account.get("raw_data", {})) if include_raw else None,
                        "source_path": source_path,
                        "partition_index": partition_index,
                        "run_id": run_id,
                    }))

                # Prepare device records for batch insert
                for device in parsed.get("devices", []):
                    devices_batch.append(bindable_record({
                        "browser": browser,
                        "profile": profile,
                        "device_id": device.get("device_id", ""),
                        "device_name": device.get("device_name", ""),
                        "device_type": device.get("device_type", ""),
                        "os_type": device.get("os_type", ""),
                        "chrome_version": device.get("browser_version", ""),  # Schema uses chrome_version
                        "last_updated_utc": device.get("last_updated"),
                        "sync_account_id": device.get("sync_account_id", ""),
                        "raw_data": json.dumps(device.get("raw_data", {})) if include_raw else None,
                        "source_path": source_path,
                        "partition_index": partition_index,
                        "run_id": run_id,
                    }))

                # Inventory status with parsed counts
                inventory_entry["status"] = "ok"
                inventory_entry["records_parsed"] = (
                    len(parsed.get("accounts", [])) + len(parsed.get("devices", []))
                )

            except json.JSONDecodeError as e:
                warning_collector.add_json_parse_error(
                    filename=str(file_entry.get("extracted_path", "unknown")),
                    error=str(e),
                )
                callbacks.on_log(f"JSON parse error: {e}", "error")
                if inventory_entry is not None:
                    inventory_entry["status"] = "error"
                    inventory_entry["notes"] = bindable_value(str(e))
            except Exception as e:
                error_msg = f"Failed to parse {file_entry['extracted_path']}: {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_log(error_msg, "error")
                if inventory_entry is not None:
                    inventory_entry["status"] = "error"
                    inventory_entry["notes"] = bindable_value(str(e))

        if ingestion_cancelled:
            # Nothing was written: the rows of an earlier ingestion stay (#134)
            callbacks.on_log(
                "Ingestion cancelled: nothing was written; the rows of an earlier "
                "ingestion of this run, if there are any, are kept",
                "warning",
            )
            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, records=0, accounts=0)
                stats.finish_run(evidence_id, self.metadata.name, status="cancelled")
            return {"accounts": 0, "devices": 0}

        # The texts of the schema warnings come from the evidence too (#134)
        warning_collector.make_bindable()

        callbacks.on_step("Writing sync data")
        try:
            results = self._replace_run_rows(
                evidence_conn, evidence_id, run_id,
                inventory_entries, accounts_batch, devices_batch, warning_collector,
            )
        except Exception as exc:
            # Rolled back: the rows of an earlier ingestion of the run stay,
            # and no row of this ingestion was written (#134)
            LOGGER.error("Failed to write sync data of run %s: %s", run_id, exc, exc_info=True)
            message = (
                "Writing to the database failed; nothing was written, and the rows of an "
                "earlier ingestion of this run, if there are any, are kept: "
                f"{log_safe(exc, EVIDENCE_TEXT_LIMIT)}"
            )
            try:
                # on_log also reaches the evidence log in Run All, where
                # on_error is not recorded
                callbacks.on_log(f"Sync data ingestion failed: {message}", "error")
                callbacks.on_error("Sync data ingestion failed", message)
            finally:
                # Also when a callback fails: the run must not stay running
                self._finish_failed_ingestion(stats, evidence_conn, evidence_id)
            raise

        # Report the rows written and finish
        if stats:
            stats.report_ingested(
                evidence_id, self.metadata.name,
                records=results["accounts"] + results["devices"],
                accounts=results["accounts"],
            )
            stats.finish_run(evidence_id, self.metadata.name, status="success")

        callbacks.on_step(f"Ingested {results['accounts']} accounts, {results['devices']} devices")

        return results

    # ─────────────────────────────────────────────────────────────────
    # Helper Methods
    # ─────────────────────────────────────────────────────────────────

    def _generate_run_id(self) -> str:
        """Generate run ID: sync_firefox_{timestamp}_{uuid4}."""
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        unique_id = str(uuid.uuid4())[:8]
        return f"sync_firefox_{timestamp}_{unique_id}"

    def _get_e01_context(self, evidence_fs) -> dict:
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

    def _replace_run_rows(
        self,
        evidence_conn,
        evidence_id: int,
        run_id: str,
        inventory_entries: List[Dict[str, Any]],
        accounts_batch: List[Dict[str, Any]],
        devices_batch: List[Dict[str, Any]],
        warning_collector: ExtractionWarningCollector,
    ) -> Dict[str, int]:
        """Replace the rows of the run in one transaction (#134).

        Deletes the rows of an earlier ingestion of the run and writes the
        inventory rows, accounts, devices and schema warnings of this one, in
        one ``write_transaction``. On any error everything is rolled back, so
        the earlier rows stay, and the error is passed on. No statistics are
        written in the transaction: they share the connection and commit it.

        Returns:
            The number of account and device rows written
        """
        with write_transaction(evidence_conn):
            self._clear_previous_run(evidence_conn, evidence_id, run_id)

            for entry in inventory_entries:
                inventory_id = insert_browser_inventory(
                    evidence_conn, evidence_id=evidence_id, commit=False, **entry["values"]
                )
                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status=entry["status"],
                    records_parsed=entry["records_parsed"],
                    notes=entry["notes"],
                    commit=False,
                )

            accounts = insert_sync_datas(evidence_conn, evidence_id, accounts_batch, commit=False)
            devices = insert_synced_devices(evidence_conn, evidence_id, devices_batch, commit=False)

            warning_count = warning_collector.flush_to_database(evidence_conn, commit=False)

        if warning_count > 0:
            LOGGER.info("Recorded %d extraction warnings", warning_count)
        return {"accounts": accounts, "devices": devices}

    def _finish_failed_ingestion(self, stats, evidence_conn, evidence_id: int) -> None:
        """Finish the statistics of a failed ingestion: 0 records, ``error``.

        The statistics are written through the evidence connection of this
        thread and committed. If the rollback failed and the transaction of
        the ingestion is still open, that commit would store its rows: the
        statistics are then left as they are (#134).
        """
        if not stats:
            return
        if evidence_conn.in_transaction:
            LOGGER.error(
                "%s: statistics of the failed ingestion not written, its transaction "
                "is still open after the failed rollback",
                self.metadata.name,
            )
            return
        stats.report_ingested(evidence_id, self.metadata.name, records=0, accounts=0)
        stats.finish_run(evidence_id, self.metadata.name, status="error")

    def _clear_previous_run(self, evidence_conn, evidence_id: int, run_id: str) -> None:
        """Delete the rows of an earlier ingestion of the run.

        Run-based deletion keeps the rows of other runs. Called inside the
        transaction of ``_replace_run_rows``: nothing is committed here, and
        an error is passed on so that the transaction is rolled back (#134).
        """
        inventory_deleted = delete_browser_inventory_by_run(
            evidence_conn, evidence_id, run_id, commit=False
        )
        sync_deleted = delete_sync_data_by_run(evidence_conn, evidence_id, run_id, commit=False)
        devices_deleted = delete_synced_devices_by_run(evidence_conn, evidence_id, run_id, commit=False)
        warnings_deleted = delete_extraction_warnings_by_run(
            evidence_conn, evidence_id, self.metadata.name, run_id, commit=False
        )

        if inventory_deleted or sync_deleted or devices_deleted or warnings_deleted:
            LOGGER.info(
                "Deleting previous rows of evidence %d, run %s: %d inventory, %d sync, "
                "%d devices, %d warnings",
                evidence_id, run_id, inventory_deleted, sync_deleted, devices_deleted,
                warnings_deleted,
            )

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
    ) -> Dict[Optional[int], List[Dict]]:
        """Discover signedInUser.json files across all partitions using discover_from_file_list.

        Uses the shared file_list_discovery utility for consistent multi-partition
        artifact discovery across all extractors. The file list is the only
        source: no filesystem is searched.

        Returns:
            Dictionary mapping partition_index -> list of file info dicts;
            empty if the file list has no match

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file list query fails
            Exception: Any other error is passed on as well: which files
                exist is then unknown, and the run ends with an error (#134)
        """
        require_file_list(evidence_conn, evidence_id)

        files_by_partition: Dict[Optional[int], List[Dict]] = {}

        # Build path patterns from browser definitions using get_artifact_patterns
        path_patterns = []
        browser_pattern_map: Dict[str, List[str]] = {}  # pattern -> browser_key

        for browser_key in browsers:
            if browser_key not in FIREFOX_BROWSERS:
                continue

            # Get patterns using the shared utility (Firefox ESR, a label
            # only, gets the patterns of Firefox, #136)
            patterns = get_artifact_patterns(browser_key, "sync_data")
            # Filter to only signedInUser.json
            patterns = [p for p in patterns if "signedInUser.json" in p]

            for pattern in patterns:
                # Convert glob pattern to SQL LIKE pattern
                sql_pattern = glob_to_sql_like(pattern)
                path_patterns.append(sql_pattern)

                # Track which browser this pattern belongs to
                if sql_pattern not in browser_pattern_map:
                    browser_pattern_map[sql_pattern] = []
                browser_pattern_map[sql_pattern].append(browser_key)

        # Firefox and Firefox ESR give the same patterns
        path_patterns = list(dict.fromkeys(path_patterns))

        if not path_patterns:
            LOGGER.warning("No path patterns built for browsers: %s", browsers)
            return files_by_partition

        # Use discover_from_file_list for consistent discovery
        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=["signedInUser.json"],
            path_patterns=path_patterns,
        )

        if result.is_empty:
            LOGGER.info("No signedInUser.json files found via file_list discovery")
            return files_by_partition

        LOGGER.info("discover_from_file_list: %s", result.get_partition_summary())

        # Convert FileListMatch objects to our file_info dicts
        for partition_index, matches in result.matches_by_partition.items():
            for match in matches:
                # Determine browser from path
                browser_key = detect_browser_from_path(match.file_path)
                if browser_key not in browsers:
                    LOGGER.debug("Browser %s not in search list for: %s", browser_key, match.file_path)
                    continue

                display_name = FIREFOX_BROWSERS[browser_key]["display_name"]
                profile = extract_profile_from_path(match.file_path)

                file_info = {
                    "logical_path": match.file_path,
                    "browser": browser_key,
                    "profile": profile,
                    "artifact_type": "sync_data",
                    "display_name": display_name,
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                }

                if partition_index not in files_by_partition:
                    files_by_partition[partition_index] = []
                files_by_partition[partition_index].append(file_info)

                callbacks.on_log(
                    f"Found {browser_key} signedInUser.json (partition {partition_index}): {match.file_path}",
                    "info"
                )

        return files_by_partition

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        *,
        partition_index: Optional[int] = None,
        output_names: Optional[OutputNames] = None,
    ) -> Dict:
        """Copy file from evidence to workspace and collect metadata.

        Includes partition_index in filename to prevent overwrites from
        multi-partition extractions. ``output_names`` holds the names given
        in this run: a second file that would get the same name (the hash is
        short) gets a numbered copy.
        """
        try:
            source_path = file_info["logical_path"]
            browser = file_info["browser"]
            profile = file_info["profile"]

            safe_profile = profile.replace(' ', '_').replace('/', '_').replace('.', '_')

            # Include partition index and hash suffix in filename to prevent overwrites
            # Hash suffix handles case where same profile name exists in different paths
            path_hash = hashlib.md5(source_path.encode()).hexdigest()[:6]
            if partition_index is not None:
                filename = f"p{partition_index}_{browser}_{safe_profile}_{path_hash}_signedInUser.json"
            else:
                filename = f"{browser}_{safe_profile}_{path_hash}_signedInUser.json"

            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            dest_path = output_names.unique(safe_name(filename, 200), source_path)

            callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")

            file_content = evidence_fs.read_file(source_path)
            dest_path.write_bytes(file_content)

            md5 = hashlib.md5(file_content).hexdigest()
            sha256 = hashlib.sha256(file_content).hexdigest()
            size = len(file_content)

            # Preview parsing for counts
            accounts_preview = 0
            devices_preview = 0
            try:
                data = json.loads(file_content.decode("utf-8", errors="replace"))
                parsed = parse_firefox_sync(data)
                accounts_preview = len(parsed.get("accounts", []))
                devices_preview = len(parsed.get("devices", []))
            except Exception:
                pass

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
                "artifact_type": "sync_data",
                "partition_index": partition_index,
                "accounts_preview": accounts_preview,
                "devices_preview": devices_preview,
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
                "logical_path": file_info.get("logical_path"),
                "partition_index": partition_index,
                "error_message": str(e),
            }
