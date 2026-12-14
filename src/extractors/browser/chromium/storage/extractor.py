"""
Chromium Browser Storage Extractor

Extracts Local Storage, Session Storage, and IndexedDB from Chromium browsers.

Features:
- Local Storage (LevelDB-based)
- Session Storage (LevelDB-based)
- IndexedDB (LevelDB with blob storage)
- IndexedDB blob image extraction
- Value excerpts of a fixed size (EXCERPT_SIZE)
- Deleted record recovery via LevelDB
- StatisticsCollector integration for run tracking
- Multi-partition support via file_list discovery
- Schema warnings for unknown LevelDB patterns

Data Sources:
- Local Storage: {Profile}/Local Storage/leveldb/
- Session Storage: {Profile}/Session Storage/
- IndexedDB: {Profile}/IndexedDB/

Dependencies:
- ccl_chromium_reader (optional, for LevelDB parsing)

Forensic Value:
- Web application data persistence
- User preferences and settings
- Cached authentication tokens
- Stored form data

Path hash to prevent overwrites, use _patterns.py, URL cleanup, flush warnings on early returns
Multi-partition support, schema warnings, file splitting
Initial implementation
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List, TYPE_CHECKING

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.extracted_paths import (
    missing_files,
    report_missing_files,
    resolve_stored_path,
)
from ...._shared.file_list_discovery import (
    abort_on_discovery_error,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_discovery_notes,
    record_skipped_partition,
)
from extractors._shared.file_unit import file_unit
from .._patterns import CHROMIUM_BROWSERS
from ._discovery import (
    STORAGE_TYPES,
    discover_storage_multi_partition,
    extract_storage_directory,
    extract_profile_from_path,
)
from ._parsers import (
    parse_leveldb_storage,
    parse_indexeddb_storage,
)

from core.logging import get_logger
from core.output_paths import OutputNames
from core.statistics_collector import StatisticsCollector
from ...._shared.recorded_options import log_recorded_options
from ...._shared.run_id import is_run_id, run_id_for

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

LOGGER = get_logger("extractors.browser.chromium.storage")

# A run has no options (#162): every storage type (STORAGE_TYPES), value
# excerpts of this size, deleted records and the images of IndexedDB blobs.
# The manifest records the values of the run.
EXCERPT_SIZE = 4096
INCLUDE_DELETED = True
EXTRACT_IMAGES = True


class ChromiumStorageExtractor(BaseExtractor):
    """
    Extract browser web storage from Chromium browsers.

    Uses ccl_chromium_reader for LevelDB parsing when available.
    Supports Chrome, Edge, Brave, Opera with multi-partition discovery.
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "indexeddb_databases",
        "indexeddb_entries",
        "local_storage",
        "session_storage",
        "urls",
        "image_discoveries",
        "extraction_warnings",
    )
    # The names it writes into discovered_by
    ingestion_discovered_by = ("chromium_browser_storage", "browser_storage_indexeddb")

    SUPPORTED_BROWSERS = list(CHROMIUM_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="chromium_browser_storage",
            display_name="Chromium Browser Storage",
            description="Extract Local Storage, Session Storage, IndexedDB from Chrome/Edge/Opera/Brave",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True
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
        """Check if output has existing extraction."""
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No options: a run searches every supported browser and storage type (#162)."""
        return None

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """Return output directory."""
        return case_root / "evidences" / evidence_label / "chromium_browser_storage"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """Extract Chromium storage directories from evidence."""
        callbacks.on_step("Initializing Chromium storage extraction")

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        # Start statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        LOGGER.info("Starting Chromium storage extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "e01_context": self._get_e01_context(evidence_fs),
            "storage_locations": [],
            "partitions_scanned": [],
            "config": {
                **{storage_type: True for storage_type in STORAGE_TYPES},
                "excerpt_size": EXCERPT_SIZE,
                "include_deleted": INCLUDE_DELETED,
                "extract_images": EXTRACT_IMAGES,
            },
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Discovering Chromium storage (multi-partition)")

        browsers_to_search = list(self.SUPPORTED_BROWSERS)

        # Find the storage folders through the file list, the only source (#91)
        discovery_notes: List[str] = []
        try:
            storage_by_partition = discover_storage_multi_partition(
                evidence_conn,
                evidence_id,
                browsers_to_search,
                callbacks,
                discovery_notes=discovery_notes,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "storage directories", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )
        # Embedded roots the search left out make the run partial; each
        # storage type gives the same note, which is recorded once (#109)
        record_discovery_notes(manifest_data, callbacks, discovery_notes)

        # Flatten for counting and manifest
        all_locations = []
        for partition_idx, locations in storage_by_partition.items():
            all_locations.extend(locations)

        manifest_data["partitions_scanned"] = list(storage_by_partition.keys())

        # Report discovered locations
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=len(all_locations))

        callbacks.on_log(f"Found {len(all_locations)} storage location(s) across {len(storage_by_partition)} partition(s)")

        if not all_locations:
            LOGGER.info("No Chromium storage found")
            manifest_data["notes"].append("No Chromium storage locations found")
        else:
            callbacks.on_progress(0, len(all_locations), "Copying storage data")

            location_idx = 0
            cancelled = False
            # The folders of the copies of this run: two locations never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
            # Every location is read from the partition the file list gives
            # for it, also when all locations are on one other partition. A
            # partition that cannot be read is skipped (#79, #90).
            for partition_idx in sorted(storage_by_partition):
                locations = storage_by_partition[partition_idx]
                if not locations:
                    continue
                if callbacks.is_cancelled():
                    cancelled = True
                    break

                try:
                    with open_listed_partition(evidence_fs, partition_idx) as partition_fs:
                        for loc in locations:
                            if callbacks.is_cancelled():
                                cancelled = True
                                break

                            location_idx += 1
                            callbacks.on_progress(
                                location_idx, len(all_locations),
                                f"Copying {loc['browser']} {loc['storage_type']} (partition {partition_idx})"
                            )

                            try:
                                extracted = extract_storage_directory(
                                    partition_fs, loc, output_dir, run_id, callbacks,
                                    output_names=output_names,
                                )
                                manifest_data["storage_locations"].append(extracted)
                                if extracted.get("copy_status") == "cancelled":
                                    # Cancelled inside the folder: only part of it was copied
                                    cancelled = True
                                    break
                                copy_error = self._copy_error(extracted)
                                if copy_error:
                                    record_failed_copy(
                                        manifest_data, callbacks, loc["logical_path"],
                                        partition_idx, copy_error,
                                    )
                                    if stats:
                                        stats.report_failed(evidence_id, self.metadata.name, files=1)
                            except Exception as e:
                                error_msg = f"Failed to extract {loc['storage_type']} from {loc['browser']}: {e}"
                                LOGGER.error(error_msg, exc_info=True)
                                manifest_data["notes"].append(error_msg)
                                manifest_data["status"] = "partial"
                                if stats:
                                    stats.report_failed(evidence_id, self.metadata.name, files=1)
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_idx,
                        [loc["logical_path"] for loc in locations],
                        exc.reason, "storage location",
                    )
                    location_idx += len(locations)
                if cancelled:
                    break

            if cancelled:
                manifest_data["status"] = "cancelled"
                manifest_data["notes"].append("Extraction cancelled by user")

        # Finish statistics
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
            files_key="storage_locations",
        )

        LOGGER.info(
            "Chromium storage extraction complete: %d locations across %d partitions, status=%s",
            len(manifest_data["storage_locations"]),
            len(manifest_data["partitions_scanned"]),
            manifest_data["status"],
        )

        return manifest_data["status"] != "error"

    @staticmethod
    def _copy_error(extracted: Dict[str, Any]) -> Optional[str]:
        """
        Why a storage folder was not, or not completely, copied; None if it was.

        The folder comes from files the file list gives in it, so a folder
        from which no file was copied could not be read (#90).
        """
        copy_status = extracted.get("copy_status")
        if copy_status == "error":
            return extracted.get("error_message") or "the copy failed"
        if copy_status != "ok":
            # Cancelled: the run ends with status cancelled
            return None
        file_count = extracted.get("file_count") or 0
        failed_count = extracted.get("failed_count") or 0
        if file_count == 0:
            return "no file was copied from the folder"
        if failed_count:
            return (
                f"{failed_count} of {file_count + failed_count} files in the folder "
                "could not be copied"
            )
        return None

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """Parse extracted storage and ingest into database."""
        from extractors._shared.leveldb_wrapper import is_leveldb_available
        from extractors._shared.extraction_warnings import ExtractionWarningCollector
        from core.database import (
            insert_local_storages,
            insert_session_storages,
            insert_indexeddb_database, insert_indexeddb_entries,
            insert_image_with_discovery,
            insert_urls,
        )
        from core.database.helpers.transactions import write_transaction
        from extractors._shared.log_text import log_safe
        from ._parsers import indexeddb_origin_to_url

        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"local_storage": 0, "session_storage": 0, "indexeddb": 0, "images": 0, "urls": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id")
        # The run id names the folder of the pictures (#168)
        if not is_run_id(run_id):
            callbacks.on_error("The manifest has no valid run id", str(manifest_path))
            return {"local_storage": 0, "session_storage": 0, "indexeddb": 0, "images": 0, "urls": 0}
        storage_locations = manifest_data.get("storage_locations", [])

        # A folder the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            (loc.get("extracted_path") for loc in storage_locations if loc.get("copy_status") != "error"),
            output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return {"local_storage": 0, "session_storage": 0, "indexeddb": 0, "images": 0, "urls": 0}

        # Create warning collector
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Continue statistics tracking
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Check if LevelDB parsing is available
        if not is_leveldb_available():
            error_msg = (
                "ccl-chromium-reader is not installed. "
                "Install with: poetry install --extras leveldb\n"
                "Or: pip install git+https://github.com/cclgroupltd/ccl_chromium_reader.git"
            )
            callbacks.on_error("Missing dependency", error_msg)
            LOGGER.error("Ingestion failed: %s", error_msg)
            # Flush any collected warnings before early return
            self._flush_warnings(warning_collector, evidence_conn, callbacks)
            if stats:
                stats.report_ingested(
                    evidence_id, self.metadata.name,
                    records=0,
                    local_storage=0,
                    session_storage=0,
                    indexeddb=0,
                )
                stats.finish_run(evidence_id, self.metadata.name, status="error")
            return {"local_storage": 0, "session_storage": 0, "indexeddb": 0, "images": 0, "urls": 0}

        if not storage_locations:
            callbacks.on_log("No storage to ingest", "warning")
            # Flush any collected warnings before early return
            self._flush_warnings(warning_collector, evidence_conn, callbacks)
            if stats:
                stats.report_ingested(
                    evidence_id, self.metadata.name,
                    records=0,
                    local_storage=0,
                    session_storage=0,
                    indexeddb=0,
                )
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"local_storage": 0, "session_storage": 0, "indexeddb": 0, "images": 0, "urls": 0}

        # The fixed options (#162); a manifest of an earlier version may
        # record other values, the ingestion takes these and says so
        excerpt_size = EXCERPT_SIZE
        include_deleted = INCLUDE_DELETED
        extract_images = EXTRACT_IMAGES
        log_recorded_options(callbacks, manifest_data, {
            "excerpt_size": excerpt_size,
            "include_deleted": include_deleted,
            "extract_images": extract_images,
        })

        # Setup image output directory
        images_dir = output_dir / run_id / "indexeddb_images"
        if extract_images:
            images_dir.mkdir(parents=True, exist_ok=True)

        local_count = 0
        session_count = 0
        indexeddb_count = 0
        indexeddb_database_count = 0
        image_count = 0
        # IndexedDB databases and images that could not be written (#139)
        failed_databases = 0
        failed_images = 0
        # Storage folders that could not be read or written
        failed_locations = 0

        # Collect ALL URLs (no deduplication - forensic completeness)
        url_records: List[Dict[str, Any]] = []

        callbacks.on_progress(0, len(storage_locations), "Parsing storage data")

        for i, loc in enumerate(storage_locations):
            if callbacks.is_cancelled():
                break

            storage_type = loc.get("storage_type", "")
            browser = loc.get("browser", "unknown")
            partition_idx = loc.get("partition_index", 0)
            callbacks.on_progress(
                i + 1, len(storage_locations),
                f"Parsing {browser} {storage_type} (p{partition_idx})"
            )

            try:
                # A location that was not copied has no folder of its own;
                # the output folder itself must not be parsed in its place
                if loc.get("copy_status") == "error" or not loc.get("extracted_path"):
                    continue
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                extracted_path = resolve_stored_path(loc["extracted_path"], output_dir)

                if not extracted_path.exists():
                    continue

                if storage_type == "local_storage":
                    records = parse_leveldb_storage(
                        extracted_path, loc, run_id, evidence_id,
                        "local_storage", excerpt_size, include_deleted,
                        warning_collector=warning_collector,
                    )
                    if records:
                        local_count += insert_local_storages(evidence_conn, evidence_id, records)
                        # Collect ALL origins as URLs (no deduplication)
                        for rec in records:
                            origin = rec.get("origin", "")
                            if origin:
                                url_records.append(self._build_url_record(
                                    origin, browser, "local_storage", loc, run_id
                                ))

                elif storage_type == "session_storage":
                    records = parse_leveldb_storage(
                        extracted_path, loc, run_id, evidence_id,
                        "session_storage", excerpt_size, include_deleted,
                        warning_collector=warning_collector,
                    )
                    if records:
                        session_count += insert_session_storages(evidence_conn, evidence_id, records)
                        # Collect ALL origins as URLs (no deduplication)
                        for rec in records:
                            origin = rec.get("origin", "")
                            if origin:
                                url_records.append(self._build_url_record(
                                    origin, browser, "session_storage", loc, run_id
                                ))

                elif storage_type == "indexeddb":
                    db_records = parse_indexeddb_storage(
                        extracted_path, loc, run_id, evidence_id,
                        excerpt_size, include_deleted, extract_images, images_dir,
                        warning_collector=warning_collector,
                    )
                    for db_record, entries, extracted_images in db_records:
                        # A database row and its entries are one unit: both
                        # or neither (#139)
                        try:
                            with write_transaction(evidence_conn):
                                db_id = insert_indexeddb_database(
                                    evidence_conn,
                                    evidence_id,
                                    browser=db_record.get("browser") or browser,
                                    origin=db_record.get("origin") or "",
                                    database_name=db_record.get("database_name") or "",
                                    profile=db_record.get("profile"),
                                    version=db_record.get("database_version"),
                                    object_stores=db_record.get("object_stores"),
                                    total_entries=db_record.get("total_entries", len(entries)),
                                    run_id=run_id,
                                    source_path=db_record.get("source_path") or "",
                                    partition_index=db_record.get("partition_index"),
                                    fs_type=db_record.get("fs_type"),
                                    logical_path=db_record.get("logical_path"),
                                    forensic_path=db_record.get("forensic_path"),
                                    notes=db_record.get("notes"),
                                )
                                for entry in entries:
                                    entry["database_id"] = db_id
                                written = insert_indexeddb_entries(
                                    evidence_conn, evidence_id, entries, commit=False
                                )
                        except Exception as e:
                            # The write transaction has taken the database back
                            LOGGER.error("Failed to insert IndexedDB: %s", e)
                            failed_databases += 1
                            callbacks.on_log(
                                "IndexedDB database not written: "
                                f"{log_safe(db_record.get('origin_identifier') or db_record.get('origin'))} "
                                f"/ {log_safe(db_record.get('database_name'))} "
                                f"({log_safe(db_record.get('source_path'))}, partition "
                                f"{db_record.get('partition_index')}): {log_safe(e)}",
                                "warning",
                            )
                            continue
                        indexeddb_database_count += 1
                        indexeddb_count += written

                        # Collect origin as URL (no deduplication)
                        url = indexeddb_origin_to_url(db_record.get("origin_identifier"))
                        if url:
                            url_records.append(self._build_url_record(
                                url, browser, "indexeddb", loc, run_id,
                                context=f"IndexedDB: {db_record.get('database_name', '')}"
                            ))

                        # Images carved from the values; the image row is
                        # shared by every source (one per SHA-256), the
                        # discovery row says where this one was stored
                        for image_data, discovery_data in extracted_images:
                            discovery_data["extractor_version"] = self.metadata.version
                            try:
                                before = evidence_conn.total_changes
                                # The image row and its discovery: both or neither
                                with file_unit(evidence_conn) as conn:
                                    insert_image_with_discovery(
                                        conn, evidence_id, image_data, discovery_data
                                    )
                                if evidence_conn.total_changes > before:
                                    image_count += 1
                            except Exception as img_err:
                                failed_images += 1
                                LOGGER.warning("Failed to insert image: %s", img_err)
                                callbacks.on_log(
                                    "IndexedDB image not written: "
                                    f"{log_safe(discovery_data.get('cache_key'))}: {log_safe(img_err)}",
                                    "warning",
                                )

            except Exception as e:
                LOGGER.error("Failed to parse storage %s: %s", loc.get("extracted_path"), e)
                callbacks.on_error(f"Failed to parse {storage_type}", f"{loc.get('extracted_path')}: {e}")
                failed_locations += 1

        # Insert ALL collected URLs (no deduplication)
        url_count = 0
        if url_records:
            url_count = insert_urls(evidence_conn, evidence_id, url_records, run_id=run_id)
            callbacks.on_log(f"Inserted {url_count} URLs from storage origins", "info")

        # Flush extraction warnings
        self._flush_warnings(warning_collector, evidence_conn, callbacks)

        evidence_conn.commit()

        # Report ingested counts and finish
        total_records = local_count + session_count + indexeddb_count
        status = "partial" if failed_databases or failed_images else "success"
        if stats:
            stats.report_ingested(
                evidence_id, self.metadata.name,
                records=total_records,
                local_storage=local_count,
                session_storage=session_count,
                indexeddb=indexeddb_count,
                indexeddb_databases=indexeddb_database_count,
                images=image_count,
                urls=url_count,
            )
            if failed_databases or failed_images:
                stats.report_failed(
                    evidence_id, self.metadata.name,
                    indexeddb_databases=failed_databases,
                    images=failed_images,
                )
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        if indexeddb_database_count or indexeddb_count:
            callbacks.on_log(
                f"Ingested {indexeddb_database_count} IndexedDB databases with {indexeddb_count} entries",
                "info",
            )
        if image_count > 0:
            callbacks.on_log(f"Extracted {image_count} images from IndexedDB blobs", "info")
        if failed_databases or failed_images:
            callbacks.on_log(
                f"{failed_databases} IndexedDB databases and {failed_images} images could not be "
                "written (see the warnings above)",
                "warning",
            )

        return {
            "local_storage": local_count,
            "session_storage": session_count,
            "indexeddb": indexeddb_count,
            "images": image_count,
            "urls": url_count,
            # Counted by the ingestion frame: the result is partial
            "failed_files": failed_locations + failed_databases + failed_images,
        }

    def _flush_warnings(self, warning_collector, evidence_conn, callbacks: ExtractorCallbacks) -> None:
        """Write the extraction warnings; ones that cannot be written are reported, none is kept."""
        try:
            with file_unit(evidence_conn) as conn:
                warning_count = warning_collector.flush_to_database(conn)
            if warning_count > 0:
                callbacks.on_log(f"Recorded {warning_count} extraction warnings", "info")
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Failed to write the extraction warnings", str(e))

    # ─────────────────────────────────────────────────────────────────
    # Helper Methods
    # ─────────────────────────────────────────────────────────────────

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

    def _build_url_record(
        self,
        url: str,
        browser: str,
        storage_type: str,
        loc: Dict,
        run_id: str,
        context: str = None
    ) -> Dict[str, Any]:
        """Build a URL record from a storage origin."""
        from urllib.parse import urlparse

        try:
            parsed = urlparse(url)
            domain = parsed.netloc or parsed.path
            scheme = parsed.scheme or "https"
        except Exception:
            domain = url
            scheme = "https"

        return {
            "url": url,
            "domain": domain,
            "scheme": scheme,
            "discovered_by": "chromium_browser_storage",
            "source_path": loc.get("logical_path", ""),
            "partition_index": loc.get("partition_index"),
            "run_id": run_id,
            "context": context or f"{browser} {storage_type}",
            "notes": f"Origin from {browser.title()} {storage_type.replace('_', ' ').title()} (partition {loc.get('partition_index', 0)})",
        }
