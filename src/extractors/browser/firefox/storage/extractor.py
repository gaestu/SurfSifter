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
- analyzer.py: Deep value analysis for forensic artifacts

Complete refactor - split into modules, multi-partition discovery,
        schema warnings, removed URL/email deduplication, removed IndexedDB limit
Value analysis for URLs, tokens, emails, identifiers
Modern LocalStorage support, Snappy decompression
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List, TYPE_CHECKING

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.sqlite_companions import companion_stored_paths
from ...._shared.extracted_paths import (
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

from core.logging import get_logger
from core.output_paths import OutputNames
from core.statistics_collector import StatisticsCollector
from ...._shared.recorded_options import log_recorded_options
from ...._shared.run_id import run_id_for
from ...._shared.unread_parts import UnreadParts

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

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
    ) -> Dict[str, int]:
        """Parse extracted storage and ingest into database."""
        from core.database import (
            insert_local_storages,
            insert_indexeddb_database, insert_indexeddb_entries,
            insert_urls, insert_emails,
            insert_storage_tokens,
            insert_storage_identifiers,
        )
        from core.database.helpers.transactions import write_transaction
        from extractors._shared.log_text import log_safe
        from .analyzer import StorageValueAnalyzer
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

        local_count = 0
        indexeddb_count = 0
        indexeddb_database_count = 0
        # Of indexeddb_count, the rows of the indexes (#258)
        index_row_count = 0
        # IndexedDB databases that could not be written (#139)
        failed_databases = 0

        # Accumulators for analyzed artifacts
        all_urls = []
        all_emails = []
        all_tokens = []
        all_identifiers = []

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
            storage_format = loc.get("storage_format", "")
            browser = loc.get("browser", "firefox")
            profile = loc.get("profile", "")
            origin = loc.get("origin", "")

            callbacks.on_progress(i + 1, len(storage_locations), f"Parsing {browser} {storage_type}")

            try:
                if not loc.get("extracted_path"):
                    continue
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                extracted_path = resolve_stored_path(loc["extracted_path"], output_dir)

                if not extracted_path.exists():
                    continue

                if storage_type == "local_storage":
                    if storage_format == "modern_ls":
                        records = parse_modern_localstorage(
                            extracted_path, loc, run_id, evidence_id, excerpt_size,
                            warning_collector=warning_collector,
                            on_error=callbacks.on_error,
                        )
                    else:
                        records = parse_webappsstore(
                            extracted_path, loc, run_id, evidence_id, excerpt_size,
                            warning_collector=warning_collector,
                            on_error=callbacks.on_error,
                        )

                    if records:
                        # An error takes back the rows of the file
                        with file_unit(evidence_conn) as unit_conn:
                            local_count += insert_local_storages(unit_conn, evidence_id, records)

                        # Analyze values for forensic artifacts
                        if analyzer:
                            self._analyze_storage_records(
                                records, analyzer, loc, run_id, browser, profile,
                                "local_storage", all_urls, all_emails, all_tokens, all_identifiers
                            )

                elif storage_type == "indexeddb":
                    db_results = parse_indexeddb_sqlite(
                        extracted_path, loc, run_id, evidence_id, excerpt_size,
                        warning_collector=warning_collector,
                        on_error=callbacks.on_error,
                    )

                    for db_record, entries in db_results:
                        db_origin = db_record.get("origin") or origin or ""
                        # A database row and its entries are one unit:
                        # both or neither (#139)
                        try:
                            with write_transaction(evidence_conn):
                                db_id = insert_indexeddb_database(
                                    evidence_conn,
                                    evidence_id,
                                    browser=db_record.get("browser") or browser,
                                    origin=db_origin,
                                    database_name=db_record.get("database_name") or "",
                                    profile=db_record.get("profile") or profile,
                                    version=db_record.get("database_version"),
                                    object_stores=db_record.get("object_stores"),
                                    total_entries=db_record.get("total_entries", len(entries)),
                                    run_id=run_id,
                                    source_path=db_record.get("source_path") or "",
                                    partition_index=db_record.get("partition_index"),
                                    user_context_id=db_record.get("user_context_id"),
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
                                # The rows of the indexes, after the records.
                                # They are not analysed below: the text of
                                # their encoded keys would give false finds
                                unread = UnreadParts(
                                    "Firefox IndexedDB indexes", db_record.get("source_path"), extracted_path
                                )
                                index_rows = 0
                                for batch in read_index_entries(
                                    extracted_path, run_id, excerpt_size, unread
                                ):
                                    for entry in batch:
                                        entry["database_id"] = db_id
                                    index_rows += insert_indexeddb_entries(
                                        evidence_conn, evidence_id, batch, commit=False
                                    )
                        except Exception as e:
                            # write_transaction took back the rows of the database
                            LOGGER.error("Failed to insert IndexedDB: %s", e)
                            failed_databases += 1
                            callbacks.on_error(
                                "IndexedDB database not written",
                                f"{log_safe(db_origin)} / {log_safe(db_record.get('database_name'))} "
                                f"({log_safe(db_record.get('source_path'))}, partition "
                                f"{db_record.get('partition_index')}): {log_safe(e)}",
                            )
                            continue
                        indexeddb_database_count += 1
                        indexeddb_count += written + index_rows
                        index_row_count += index_rows
                        for reason in unread.reasons:
                            LOGGER.warning(
                                "%s %s (copy %s): %s",
                                unread.what, unread.source_path, unread.copy_path, reason,
                            )

                        # Analyze IndexedDB values (no limit!)
                        if analyzer and entries:
                            self._analyze_indexeddb_entries(
                                entries, analyzer, loc, run_id, browser, profile,
                                db_origin,
                                all_urls, all_emails, all_tokens, all_identifiers
                            )

            except Exception as e:
                LOGGER.error("Failed to parse storage %s: %s", loc.get("extracted_path"), e)
                callbacks.on_error(f"Failed to ingest {storage_type} {loc.get('extracted_path')}", str(e))

        # Insert analyzed artifacts
        url_count = 0
        email_count = 0
        token_count = 0
        identifier_count = 0

        if all_urls:
            callbacks.on_step(f"Ingesting {len(all_urls)} extracted URLs")
            insert_urls(evidence_conn, evidence_id, all_urls)
            url_count = len(all_urls)

        if all_emails:
            callbacks.on_step(f"Ingesting {len(all_emails)} extracted emails")
            insert_emails(evidence_conn, evidence_id, all_emails)
            email_count = len(all_emails)

        if all_tokens:
            callbacks.on_step(f"Ingesting {len(all_tokens)} detected tokens")
            token_count = insert_storage_tokens(evidence_conn, evidence_id, all_tokens)

        if all_identifiers:
            callbacks.on_step(f"Ingesting {len(all_identifiers)} identifiers")
            identifier_count = insert_storage_identifiers(evidence_conn, evidence_id, all_identifiers)

        # Flush schema warnings to database
        warning_count = warning_collector.flush_to_database(evidence_conn)
        if warning_count > 0:
            LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)

        evidence_conn.commit()

        total = local_count + indexeddb_count

        if stats:
            stats.report_ingested(
                evidence_id, self.metadata.name,
                records=total,
                local_storage=local_count,
                indexeddb=indexeddb_count,
                indexeddb_databases=indexeddb_database_count,
                urls=url_count,
                emails=email_count,
                tokens=token_count,
                identifiers=identifier_count,
            )
            if failed_databases:
                stats.report_failed(
                    evidence_id, self.metadata.name, indexeddb_databases=failed_databases
                )
            stats.finish_run(
                evidence_id, self.metadata.name, "partial" if failed_databases else "success"
            )

        if indexeddb_database_count or indexeddb_count:
            callbacks.on_log(
                f"Ingested {indexeddb_database_count} IndexedDB databases with "
                f"{indexeddb_count - index_row_count} entries and {index_row_count} index rows",
                "info",
            )
        if failed_databases:
            callbacks.on_log(
                f"{failed_databases} IndexedDB databases could not be written (see the errors above)",
                "warning",
            )

        callbacks.on_log(
            f"Analyzed: {url_count} URLs, {email_count} emails, {token_count} tokens, {identifier_count} identifiers",
            "info"
        )

        return {
            "local_storage": local_count,
            "indexeddb": indexeddb_count,
            "urls": url_count,
            "emails": email_count,
            "tokens": token_count,
            "identifiers": identifier_count,
        }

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

    def _analyze_storage_records(
        self,
        records: List[Dict],
        analyzer,
        loc: Dict,
        run_id: str,
        browser: str,
        profile: str,
        storage_type: str,
        all_urls: List,
        all_emails: List,
        all_tokens: List,
        all_identifiers: List,
    ) -> None:
        """Analyze storage records and collect forensic artifacts."""
        for record in records:
            key = record.get("key", "")
            value = record.get("value", "")
            rec_origin = record.get("origin", "")

            result = analyzer.analyze_value(key, value, rec_origin)

            # Collect URLs
            for url in result.urls:
                all_urls.append({
                    "url": url.url,
                    "discovered_by": "firefox_storage",
                    "source_path": loc.get("logical_path"),
                    "first_seen_utc": url.first_seen_utc,
                    "last_seen_utc": url.last_seen_utc,
                    "context": url.context,
                    "run_id": run_id,
                })

            # Collect emails
            for email in result.emails:
                all_emails.append({
                    "email": email.email,
                    "discovered_by": "firefox_storage",
                    "source_path": loc.get("logical_path"),
                    "context": email.context,
                    "run_id": run_id,
                })

            # Collect tokens
            for token in result.tokens:
                all_tokens.append({
                    "run_id": run_id,
                    "browser": browser,
                    "profile": profile,
                    "origin": rec_origin,
                    "storage_type": storage_type,
                    "storage_key": key,
                    "token_type": token.token_type,
                    "token_value": token.token_value,
                    "token_hash": token.token_hash,
                    "issuer": token.issuer,
                    "subject": token.subject,
                    "audience": token.audience,
                    "associated_email": token.associated_email,
                    "associated_user_id": token.associated_user_id,
                    "issued_at_utc": token.issued_at_utc,
                    "expires_at_utc": token.expires_at_utc,
                    "risk_level": token.risk_level,
                    "is_expired": 1 if token.is_expired else 0,
                    "source_path": loc.get("logical_path"),
                    "notes": token.notes,
                })

            # Collect identifiers
            for ident in result.identifiers:
                all_identifiers.append({
                    "run_id": run_id,
                    "browser": browser,
                    "profile": profile,
                    "origin": rec_origin,
                    "storage_type": storage_type,
                    "storage_key": key,
                    "identifier_type": ident.identifier_type,
                    "identifier_name": ident.identifier_name,
                    "identifier_value": ident.identifier_value,
                    "first_seen_utc": ident.first_seen_utc,
                    "last_seen_utc": ident.last_seen_utc,
                    "source_path": loc.get("logical_path"),
                })

    def _analyze_indexeddb_entries(
        self,
        entries: List[Dict],
        analyzer,
        loc: Dict,
        run_id: str,
        browser: str,
        profile: str,
        origin: str,
        all_urls: List,
        all_emails: List,
        all_tokens: List,
        all_identifiers: List,
    ) -> None:
        """Analyze IndexedDB entries and collect forensic artifacts."""
        for entry in entries:
            key = entry.get("key", "")
            value = entry.get("value", "")

            result = analyzer.analyze_value(str(key), value, origin)

            for url in result.urls:
                all_urls.append({
                    "url": url.url,
                    "discovered_by": "firefox_storage_indexeddb",
                    "source_path": loc.get("logical_path"),
                    "first_seen_utc": url.first_seen_utc,
                    "last_seen_utc": url.last_seen_utc,
                    "context": url.context,
                    "run_id": run_id,
                })

            for email in result.emails:
                all_emails.append({
                    "email": email.email,
                    "discovered_by": "firefox_storage_indexeddb",
                    "source_path": loc.get("logical_path"),
                    "context": email.context,
                    "run_id": run_id,
                })

            for token in result.tokens:
                all_tokens.append({
                    "run_id": run_id,
                    "browser": browser,
                    "profile": profile,
                    "origin": origin,
                    "storage_type": "indexeddb",
                    "storage_key": str(key),
                    "token_type": token.token_type,
                    "token_value": token.token_value,
                    "token_hash": token.token_hash,
                    "issuer": token.issuer,
                    "subject": token.subject,
                    "audience": token.audience,
                    "associated_email": token.associated_email,
                    "associated_user_id": token.associated_user_id,
                    "issued_at_utc": token.issued_at_utc,
                    "expires_at_utc": token.expires_at_utc,
                    "risk_level": token.risk_level,
                    "is_expired": 1 if token.is_expired else 0,
                    "source_path": loc.get("logical_path"),
                    "notes": token.notes,
                })

            for ident in result.identifiers:
                all_identifiers.append({
                    "run_id": run_id,
                    "browser": browser,
                    "profile": profile,
                    "origin": origin,
                    "storage_type": "indexeddb",
                    "storage_key": str(key),
                    "identifier_type": ident.identifier_type,
                    "identifier_name": ident.identifier_name,
                    "identifier_value": ident.identifier_value,
                    "first_seen_utc": ident.first_seen_utc,
                    "last_seen_utc": ident.last_seen_utc,
                    "source_path": loc.get("logical_path"),
                })
