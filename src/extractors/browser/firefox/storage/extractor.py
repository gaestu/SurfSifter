"""
Firefox Browser Storage Extractor

Extracts Local Storage and IndexedDB from Firefox browsers.

Features:
- Local Storage (legacy webappsstore.sqlite AND modern data.sqlite)
- IndexedDB (SQLite files per origin with proper metadata parsing)
- Multi-partition discovery via file_list SQL queries (fast!)
- Schema warnings for unknown tables/columns/enums
- Value excerpts of a fixed size (EXCERPT_SIZE)
- StatisticsCollector integration for run tracking
- Deep value analysis (URLs, tokens, emails, identifiers)

Data Sources:
- Local Storage (legacy): {Profile}/webappsstore.sqlite
- Local Storage (modern): {Profile}/storage/default/*/ls/data.sqlite
- IndexedDB: {Profile}/storage/default/*/idb/*.sqlite

Architecture:
- extractor.py: Main extractor class (this file)
- _discovery.py: Multi-partition discovery using file_list
- _parsers.py: SQLite parsing with schema warnings
- _schemas.py: Known tables, columns, and enums
- _snappy.py: Decompression of Local Storage values
- analyzer.py: Deep value analysis for forensic artifacts
- _value_search.py: Runs the analysis over the values of a file and writes the finds

Complete refactor - split into modules, multi-partition discovery,
        schema warnings, removed URL/email deduplication, removed IndexedDB limit
Value analysis for URLs, tokens, emails, identifiers
Modern LocalStorage support, Snappy decompression
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from typing import Dict, Any, Iterator, List, Optional

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.sqlite_companions import companion_stored_paths
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
)
from ...._shared.file_list_discovery import (
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
    abort_on_discovery_error,
)
from .._patterns import FIREFOX_BROWSERS
from .._profile_search import find_profiles
from ._discovery import (
    STORAGE_TYPES,
    discover_storage_multi_partition,
    extract_storage_file,
)
from extractors._shared.file_unit import file_unit
from ._parsers import (
    parse_webappsstore,
    parse_modern_localstorage,
    parse_indexeddb_sqlite,
    read_index_entries,
)
from ._value_search import ValueSearch
from .analyzer import StorageValueAnalyzer

from core.database.helpers.sql_utils import bindable_value
from core.logging import get_logger
from core.output_paths import OutputNames
from core.statistics_collector import StatisticsCollector
from ...._shared.recorded_options import log_recorded_options
from ...._shared.run_id import run_id_for
from ...._shared.unread_parts import PartNotRead, UnreadParts, read_all

LOGGER = get_logger("extractors.browser.firefox.storage")

# A run has no options (#162): both storage types (STORAGE_TYPES), value
# excerpts of this size, and the analysis of the values with all its parts.
# The manifest records the storage types and the excerpt size of the run.
EXCERPT_SIZE = 4096
ANALYZE_VALUES = True
EXTRACT_URLS = True
EXTRACT_EMAILS = True
DETECT_TOKENS = True
EXTRACT_IDENTIFIERS = True

# Rows of Local Storage written at once
ROWS_PER_BATCH = 10_000


class FirefoxStorageExtractor(BaseExtractor):
    """
    Extract browser web storage from Firefox browsers.

    Uses SQLite parsing for webappsstore.sqlite, modern data.sqlite,
    and IndexedDB files. Supports Firefox, Firefox ESR, Tor Browser and the Firefox forks.

    Features multi-partition discovery via file_list SQL queries for
    fast, comprehensive artifact discovery.
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "browser_cache_inventory",
        "emails",
        "indexeddb_databases",
        "indexeddb_entries",
        "local_storage",
        "storage_identifiers",
        "storage_tokens",
        "urls",
        "extraction_warnings",
    )
    # The names it writes into discovered_by
    ingestion_discovered_by = ("firefox_browser_storage", "firefox_storage", "firefox_storage_indexeddb")
    # What versions up to v0.5.1-beta stored otherwise (#233): a compressed
    # value as a placeholder and half a surrogate pair as U+FFFD; the time of a
    # find, any of several; the type, the hash and the claims of a token from its
    # first 4096 characters; the name of a database without one, from its copy.
    # ``is_expired`` changes between two ingestions
    ingestion_not_compared = {
        "local_storage": ("value", "value_type", "value_size", "notes"),
        "urls": ("first_seen_utc", "last_seen_utc"),
        "storage_identifiers": ("first_seen_utc", "last_seen_utc"),
        "storage_tokens": (
            "token_type", "risk_level", "token_hash", "issuer", "subject", "audience", "associated_email",
            "associated_user_id", "issued_at_utc", "expires_at_utc", "is_expired", "notes",
        ),
        "indexeddb_databases": ("database_name",),
    }

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="firefox_browser_storage",
            display_name="Firefox Browser Storage",
            description="Extract Local Storage and IndexedDB from Firefox, Tor Browser and Firefox forks with deep value analysis (URLs, tokens, emails)",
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
        return case_root / "evidences" / evidence_label / "firefox_browser_storage"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """Extract Firefox storage files from evidence."""
        callbacks.on_step("Initializing Firefox storage extraction")

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        # Start statistics tracking
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        LOGGER.info("Starting Firefox storage extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "3.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "storage_locations": [],
            "partitions_scanned": [],
            "config": {
                **{storage_type: True for storage_type in STORAGE_TYPES},
                "excerpt_size": EXCERPT_SIZE,
            },
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Discovering Firefox storage (multi-partition)")

        browsers_to_search = list(self.SUPPORTED_BROWSERS)

        # Multi-partition discovery using file_list SQL queries
        try:
            profiles = find_profiles(
                evidence_fs, evidence_conn, evidence_id, browsers_to_search, callbacks, manifest_data
            )
            files_by_partition = discover_storage_multi_partition(
                evidence_conn=evidence_conn,
                evidence_id=evidence_id,
                browsers=browsers_to_search,
                callbacks=callbacks,
                profiles=profiles,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "storage files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        # Flatten locations for extraction
        all_locations = []
        for partition_idx, locations in files_by_partition.items():
            manifest_data["partitions_scanned"].append(partition_idx)
            all_locations.extend(locations)

        # Report discovery count
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=len(all_locations))

        if not all_locations:
            manifest_data["notes"].append("No Firefox storage found")
            LOGGER.info("No Firefox storage found")
        else:
            callbacks.on_progress(0, len(all_locations), "Copying storage data")

            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90).
            location_index = 0
            cancelled = False
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
            for partition_idx in sorted(files_by_partition):
                locations = files_by_partition[partition_idx]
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

                            location_index += 1
                            try:
                                callbacks.on_progress(
                                    location_index, len(all_locations),
                                    f"Copying {loc['browser']} {loc['storage_type']} (partition {partition_idx})"
                                )

                                extracted = extract_storage_file(
                                    partition_fs, loc, output_dir, callbacks,
                                    output_names=output_names,
                                    manifest_data=manifest_data,
                                    evidence_conn=evidence_conn,
                                    evidence_id=evidence_id,
                                )
                                manifest_data["storage_locations"].append(extracted)
                                if extracted.get("copy_status") == "error":
                                    record_failed_copy(
                                        manifest_data, callbacks, loc["logical_path"],
                                        partition_idx, extracted.get("error_message"),
                                    )
                                    if stats:
                                        stats.report_failed(evidence_id, self.metadata.name, files=1)

                            except Exception as e:
                                error_msg = f"Failed to extract {loc['storage_type']} from {loc['browser']}: {e}"
                                LOGGER.error(error_msg, exc_info=True)
                                manifest_data["notes"].append(error_msg)
                                manifest_data["status"] = "partial"
                                callbacks.on_error(f"Failed to extract {loc['logical_path']}", str(e))
                                if stats:
                                    stats.report_failed(evidence_id, self.metadata.name, files=1)
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_idx,
                        [loc["logical_path"] for loc in locations],
                        exc.reason, "storage file",
                    )
                    location_index += len(locations)
                if cancelled:
                    break

            if cancelled:
                manifest_data["status"] = "cancelled"
                manifest_data["notes"].append("Extraction cancelled by user")

        # Finish statistics tracking
        if stats:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            stats.finish_run(evidence_id, self.metadata.name, status)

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
            "Firefox storage extraction complete: %d locations across %d partitions, status=%s",
            len(manifest_data["storage_locations"]),
            len(manifest_data["partitions_scanned"]),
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
    ) -> Dict[str, Any]:
        """Parse extracted storage and ingest into database."""
        from core.database import (
            insert_local_storages,
            insert_indexeddb_database, insert_indexeddb_entries,
            insert_urls, insert_emails,
            insert_storage_tokens,
            insert_storage_identifiers,
            insert_browser_inventory, update_inventory_ingestion_status,
        )
        from extractors._shared.extraction_warnings import ExtractionWarningCollector

        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"local_storage": 0, "indexeddb": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        storage_locations = manifest_data.get("storage_locations", [])

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            [
                *(
                    loc.get("extracted_path")
                    for loc in storage_locations
                    if loc.get("copy_status") != "error"
                ),
                *companion_stored_paths(storage_locations),
            ],
            output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return {"local_storage": 0, "indexeddb": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Start statistics tracking
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not storage_locations:
            callbacks.on_log("No storage to ingest", "warning")
            if stats:
                stats.report_ingested(
                    evidence_id, self.metadata.name,
                    records=0, local_storage=0, indexeddb=0
                )
                stats.finish_run(evidence_id, self.metadata.name, "success")
            return {"local_storage": 0, "indexeddb": 0}

        # The fixed options (#162); a manifest of an earlier version may
        # record another excerpt size, the ingestion takes EXCERPT_SIZE and
        # says so
        excerpt_size = EXCERPT_SIZE
        log_recorded_options(callbacks, manifest_data, {"excerpt_size": excerpt_size})

        # Create analyzer if analysis enabled
        analyzer = None
        if ANALYZE_VALUES:
            analyzer = StorageValueAnalyzer(
                extract_urls=EXTRACT_URLS,
                extract_emails=EXTRACT_EMAILS,
                detect_tokens=DETECT_TOKENS,
                extract_identifiers=EXTRACT_IDENTIFIERS,
            )
        insert_finds = {
            "urls": insert_urls,
            "emails": insert_emails,
            "storage_tokens": insert_storage_tokens,
            "storage_identifiers": insert_storage_identifiers,
        }

        # Rows written; "index_rows" are those of the indexes (#258)
        counts: Counter = Counter()
        # Files that could not be read or written in full (#233)
        failed_files = 0

        callbacks.on_progress(0, len(storage_locations), "Parsing storage data")

        for i, loc in enumerate(storage_locations):
            if callbacks.is_cancelled():
                break

            if loc.get("copy_status") == "error":
                callbacks.on_log(
                    f"Skipping failed extraction: {loc.get('error_message', 'unknown')}",
                    "warning"
                )
                continue

            storage_type = loc.get("storage_type", "")
            browser = loc.get("browser", "firefox")
            logical_path = loc.get("logical_path", "")

            callbacks.on_progress(i + 1, len(storage_locations), f"Parsing {browser} {storage_type}")

            if not loc.get("extracted_path"):
                callbacks.on_log("Skipping an entry without a file", "warning")
                continue
            # The stored path is relative to the output folder; one of an
            # earlier version is absolute and is mapped to it (#174)
            extracted_path = resolve_stored_path(loc["extracted_path"], output_dir)

            inventory_id = None
            try:
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id,
                    browser,
                    storage_type,
                    run_id,
                    inventory_path(extracted_path, output_dir),
                    "ok",  # extraction_status
                    manifest_data.get("extraction_timestamp_utc", datetime.now(timezone.utc).isoformat()),
                    logical_path,
                    profile=loc.get("profile"),
                    partition_index=loc.get("partition_index"),
                    fs_type=loc.get("fs_type"),
                    file_size_bytes=loc.get("file_size_bytes", 0),
                    file_md5=loc.get("md5"),
                    file_sha256=loc.get("sha256"),
                    forensic_path=loc.get("forensic_path"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                )

                is_indexeddb = storage_type == "indexeddb"
                unread = UnreadParts(
                    "Firefox IndexedDB" if is_indexeddb else "Firefox Local Storage", logical_path, extracted_path
                )
                # The rows of a file, what the search of its values found and
                # its status are one unit: all of them or none
                with file_unit(evidence_conn) as unit_conn:
                    search = None
                    if analyzer:
                        search = ValueSearch(
                            unit_conn, evidence_id, insert_finds, analyzer,
                            loc=loc, copy_path=extracted_path, run_id=run_id, storage_type=storage_type,
                            discovered_by="firefox_storage_indexeddb" if is_indexeddb else "firefox_storage",
                            unread=unread,
                        )
                    if is_indexeddb:
                        written = self._ingest_indexeddb(
                            unit_conn, evidence_id, extracted_path, loc, run_id, excerpt_size, search,
                            insert_database=insert_indexeddb_database, insert_entries=insert_indexeddb_entries,
                            warning_collector=warning_collector, unread=unread, callbacks=callbacks,
                        )
                    else:
                        written = self._ingest_local_storage(
                            unit_conn, evidence_id, extracted_path, loc, run_id, excerpt_size, search,
                            insert_rows=insert_local_storages,
                            warning_collector=warning_collector, unread=unread, callbacks=callbacks,
                        )
                    if search:
                        search.finish()
                        written.update(search.written)
                    # A file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        unit_conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        urls_parsed=written["urls"],
                        records_parsed=written["local_storage"] + written["indexeddb"],
                        notes=unread.note,
                    )
                unread.report(callbacks, LOGGER)
                counts.update(written)
                if unread:
                    failed_files += 1

            except Exception as e:
                if isinstance(e, PartNotRead):
                    warning_collector.add_file_corrupt(
                        filename=logical_path, error=str(e), artifact_type=storage_type,
                    )
                error_msg = f"Failed to ingest {logical_path} (copy {loc['extracted_path']}): {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                failed_files += 1

                if inventory_id is not None:
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=bindable_value(str(e)),
                    )

        # Flush schema warnings to database; warnings that cannot be written
        # are reported and none of them is kept
        try:
            with file_unit(evidence_conn) as unit_conn:
                warning_count = warning_collector.flush_to_database(unit_conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Could not write the extraction warnings", str(e))

        evidence_conn.commit()

        result = {
            "local_storage": counts["local_storage"],
            "indexeddb": counts["indexeddb"],
            "urls": counts["urls"],
            "emails": counts["emails"],
            "tokens": counts["storage_tokens"],
            "identifiers": counts["storage_identifiers"],
        }

        if stats:
            stats.report_ingested(
                evidence_id, self.metadata.name,
                records=counts["local_storage"] + counts["indexeddb"],
                indexeddb_databases=counts["indexeddb_databases"],
                **result,
            )
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            stats.finish_run(evidence_id, self.metadata.name, "partial" if failed_files else "success")

        if counts["indexeddb_databases"]:
            callbacks.on_log(
                f"Ingested {counts['indexeddb_databases']} IndexedDB databases with "
                f"{counts['indexeddb'] - counts['index_rows']} entries and {counts['index_rows']} index rows",
                "info",
            )

        callbacks.on_log(
            f"Analyzed: {result['urls']} URLs, {result['emails']} emails, "
            f"{result['tokens']} tokens, {result['identifiers']} identifiers",
            "info"
        )

        # The ingestion frame ends a run with failed files "partial"
        return {**result, "failed_files": failed_files}

    def _ingest_local_storage(
        self, conn, evidence_id: int, path: Path, loc: Dict[str, Any], run_id: str, excerpt_size: int,
        search: Optional[ValueSearch], *, insert_rows, warning_collector, unread: UnreadParts, callbacks,
    ) -> Counter:
        """Write the rows of one file of Local Storage; the number of them.
        ``PartNotRead`` when something was not read and there is no row."""
        parse = parse_modern_localstorage if loc.get("storage_format") == "modern_ls" else parse_webappsstore
        written: Counter = Counter()

        def rows() -> Iterator[Dict[str, Any]]:
            for record, value in parse(
                path, loc, run_id, excerpt_size,
                warning_collector=warning_collector, unread=unread, callbacks=callbacks,
            ):
                if search:
                    # The whole value, not the part that is stored
                    search.search(record["key"], value, record["origin"])
                yield record

        records = rows()
        while True:
            # (``read_all`` ends early when reading stops: that is in ``unread``)
            batch = read_all(islice(records, ROWS_PER_BATCH), "Local Storage", unread)
            if not batch:
                break
            written["local_storage"] += insert_rows(conn, evidence_id, batch)
        unread.raise_if_nothing(written["local_storage"])
        return written

    def _ingest_indexeddb(
        self, conn, evidence_id: int, path: Path, loc: Dict[str, Any], run_id: str, excerpt_size: int,
        search: Optional[ValueSearch], *, insert_database, insert_entries, warning_collector,
        unread: UnreadParts, callbacks,
    ) -> Counter:
        """Write the database of one file of IndexedDB, its records and the
        rows of its indexes; the number of them. ``PartNotRead`` when
        something was not read and nothing of the file was."""
        database = parse_indexeddb_sqlite(
            path, loc, run_id, excerpt_size,
            warning_collector=warning_collector, unread=unread, callbacks=callbacks,
        )
        values = dict(database.record)
        database_id = insert_database(
            conn, evidence_id,
            browser=values.pop("browser"),
            origin=values.pop("origin"),
            database_name=values.pop("database_name"),
            version=values.pop("database_version"),
            **values,
        )

        def write(entries: List[Dict[str, Any]]) -> int:
            for entry in entries:
                entry["database_id"] = database_id
            return insert_entries(conn, evidence_id, entries, commit=False)

        written: Counter = Counter(indexeddb_databases=1)
        written["indexeddb"] = write(database.entries)
        if search:
            for entry in database.entries:
                search.search(entry["key"], entry["value"], database.record["origin"])
        # The rows of the indexes, after the records. They are not searched:
        # the text of their encoded keys would give false finds
        for batch in read_index_entries(path, run_id, excerpt_size, unread, database.stores):
            written["index_rows"] += write(batch)
        written["indexeddb"] += written["index_rows"]
        unread.raise_if_nothing(database.details, database.stores, written["indexeddb"])
        return written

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

    def _get_extraction_tool_version(self) -> str:
        """Build extraction tool version string."""
        try:
            import pytsk3
            pytsk_version = pytsk3.TSK_VERSION_STR
        except ImportError:
            pytsk_version = "unknown"
        return f"pytsk3:{pytsk_version}"
