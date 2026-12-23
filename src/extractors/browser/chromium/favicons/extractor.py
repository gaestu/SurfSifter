"""
Chromium Favicons & Top Sites Extractor

Extracts favicon icons and top sites from Chrome, Edge, Opera, Brave.

Features:
- Chromium Favicons SQLite parsing (favicon_bitmaps, favicons, icon_mapping)
- Top Sites SQLite parsing (top_sites table)
- Icon deduplication via SHA256 hashing
- Size guardrails (skip icons > 1MB)
- Page URL to icon mapping
- StatisticsCollector integration
- Schema warning support for unknown tables/columns
- Cross-posting favicons and thumbnails to images table

Data Sources:
- Favicons database: favicon_bitmaps, favicons, icon_mapping tables
- Top Sites database: top_sites, thumbnails tables

Split into modules, added schema warnings, removed URL dedup,
        fixed insert_favicon signature, cross-post thumbnails to images
"""

from __future__ import annotations

import hashlib
import json
import re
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
from ...._shared.sqlite_companions import companion_stored_paths, copy_sqlite_companions
from ...._shared.listed_file_read import read_listed_file
from ...._shared.file_list_discovery import (
    abort_on_discovery_error,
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
)
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import PartNotRead, UnreadParts
from .._parsers import detect_browser_from_path, extract_profile_from_path
from .._embedded_discovery import (
    EmbeddedRoot,
    discover_artifacts_with_embedded_roots,
    discover_embedded_roots,
    EmbeddedRootPathIndex,
)
from core.database import insert_browser_inventory, update_inventory_ingestion_status
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.chromium.favicons")


class ChromiumFaviconsExtractor(BaseExtractor):
    """
    Extract Chromium browser favicon icons and top sites from evidence images.

    Supports: Chrome, Edge, Opera, Brave.

    Features:
    - Favicon icons with page mappings
    - Top sites with URL rank
    - Icon deduplication via hashing
    - Size guardrails
    - Schema warning support
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "favicon_mappings",
        "favicons",
        "top_sites",
        "urls",
        "image_discoveries",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    SUPPORTED_BROWSERS = list(CHROMIUM_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="chromium_favicons",
            display_name="Chromium Favicons & Top Sites",
            description="Extract favicon icons and top sites from Chromium browsers (Chrome, Edge, Opera, Brave)",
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
        """Check if output directory has existing extraction output."""
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No options: a run searches every supported browser (#162)."""
        return None

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """Return output directory."""
        return case_root / "evidences" / evidence_label / "chromium_favicons"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract favicon and top sites databases from evidence.

        Copies Favicons and Top Sites SQLite databases to workspace.
        """
        callbacks.on_step("Initializing Chromium favicon extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting Chromium favicons extraction (run_id=%s)", run_id)

        # Start statistics tracking
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.get_instance()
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
            "extraction_tool": f"{self.metadata.name} v{self.metadata.version}",
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "status": "ok",
            "notes": [],
        }

        browsers_to_search = self.SUPPORTED_BROWSERS
        evidence_conn = config.get("evidence_conn")

        favicon_db_count = 0
        top_sites_db_count = 0

        callbacks.on_step("Scanning for favicon databases")

        try:
            # Once per run for favicons and top sites (#100); without a file
            # list, the first search below ends the run as before
            embedded_roots = (
                discover_embedded_roots(evidence_conn, evidence_id, callbacks=callbacks)
                if evidence_conn is not None
                else None
            )

            # Discover and copy favicon databases
            favicon_dbs = self._discover_and_copy_databases(
                evidence_fs,
                output_dir,
                browsers_to_search,
                "favicons",
                callbacks,
                evidence_conn=evidence_conn,
                evidence_id=evidence_id,
                manifest_data=manifest_data,
                embedded_roots=embedded_roots,
            )
            manifest_data["files"].extend(favicon_dbs)
            favicon_db_count = len(favicon_dbs)

            callbacks.on_step("Scanning for top sites databases")

            # Discover and copy top sites databases
            top_sites_dbs = self._discover_and_copy_databases(
                evidence_fs,
                output_dir,
                browsers_to_search,
                "top_sites",
                callbacks,
                evidence_conn=evidence_conn,
                evidence_id=evidence_id,
                manifest_data=manifest_data,
                embedded_roots=embedded_roots,
            )
            manifest_data["files"].extend(top_sites_dbs)
            top_sites_db_count = len(top_sites_dbs)
        except Exception as exc:
            # Databases copied before the error stay in the manifest, and
            # they get their audit rows like the files of a complete run
            if manifest_data["files"]:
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
            return abort_on_discovery_error(
                exc, "favicon and top sites databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        if not favicon_dbs and not top_sites_dbs:
            # A run that skipped databases of a partition stays partial (#79)
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Chromium favicon or top sites databases found")
            LOGGER.info("No Chromium favicon or top sites databases found")

        # Write manifest
        callbacks.on_step("Writing manifest")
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

        LOGGER.info(
            "Chromium favicons extraction complete: %d favicon DBs, %d top sites DBs",
            favicon_db_count,
            top_sites_db_count,
        )

        # Complete statistics tracking
        final_status = "skipped" if manifest_data["status"] == "skipped" else "success" if manifest_data["status"] == "ok" else "partial"
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, favicon_dbs=favicon_db_count, top_sites_dbs=top_sites_db_count)
            stats.finish_run(evidence_id, self.metadata.name, status=final_status)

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
        Parse extracted databases and ingest into evidence database.
        """
        from core.database import insert_urls
        from extractors._shared.extraction_warnings import ExtractionWarningCollector
        from ._parsers import parse_favicons_database, parse_top_sites_database

        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"records": 0, "favicons": 0, "favicon_mappings": 0, "top_sites": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        named = []
        for file_info in files:
            named.append(file_info.get("local_path"))
            # Paths of the journal files in a manifest of an earlier version
            named.extend(file_info.get("journal_files") or [])
        named.extend(companion_stored_paths(files))
        missing = missing_files(named, output_dir)
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"records": 0, "favicons": 0, "favicon_mappings": 0, "top_sites": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Continue statistics tracking with same run_id from extraction
        stats = StatisticsCollector.get_instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not files:
            callbacks.on_log("No databases to ingest", "warning")
            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, records=0, favicons=0, top_sites=0)
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"records": 0, "favicons": 0, "favicon_mappings": 0, "top_sites": 0}

        favicon_count = 0
        mapping_count = 0
        top_sites_count = 0
        failed_files = 0
        url_records: List[Dict[str, Any]] = []
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"
        parsers = {"favicons": parse_favicons_database, "top_sites": parse_top_sites_database}
        names = {"favicons": "Chromium Favicons", "top_sites": "Chromium Top Sites"}

        callbacks.on_progress(0, len(files), "Processing databases")

        try:
            for i, file_info in enumerate(files):
                if callbacks.is_cancelled():
                    break

                local_path = file_info.get("local_path")
                if not local_path:
                    callbacks.on_error("Database not found", "the manifest names no local file")
                    failed_files += 1
                    continue

                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                db_path = resolve_stored_path(local_path, output_dir)
                if not db_path.exists():
                    callbacks.on_error("Database not found", str(db_path))
                    failed_files += 1
                    continue

                browser = file_info.get("browser")
                profile = file_info.get("profile")
                artifact_type = file_info.get("artifact_type")

                callbacks.on_progress(i + 1, len(files), f"Processing {browser} {artifact_type}")

                source_path = file_info.get("source_path", "")
                inventory_id = None
                try:
                    inventory_id = insert_browser_inventory(
                        evidence_conn,
                        evidence_id=evidence_id,
                        browser=browser or "unknown",
                        artifact_type=artifact_type or "favicons",
                        run_id=run_id,
                        extracted_path=inventory_path(db_path, output_dir),
                        extraction_status="ok",
                        extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                        logical_path=source_path,
                        profile=profile,
                        partition_index=file_info.get("partition_index"),
                        fs_type=file_info.get("fs_type"),
                        extraction_tool=manifest_data.get("extraction_tool"),
                        file_size_bytes=file_info.get("size_bytes"),
                        file_md5=file_info.get("md5"),
                        file_sha256=file_info.get("sha256"),
                    )
                    parse = parsers.get(artifact_type)
                    if parse is None:
                        raise PartNotRead(f"the type of the file is not known: {artifact_type}")

                    # A file that fails leaves no row
                    unread = UnreadParts(names[artifact_type], source_path, db_path)
                    with file_unit(evidence_conn) as conn:
                        *counts, urls = parse(
                            db_path=db_path,
                            evidence_conn=conn,
                            evidence_id=evidence_id,
                            run_id=run_id,
                            browser=browser,
                            profile=profile,
                            file_info=file_info,
                            output_dir=output_dir,
                            extractor_name=self.metadata.name,
                            extractor_version=self.metadata.version,
                            callbacks=callbacks,
                            warning_collector=warning_collector,
                            unread=unread,
                        )
                        urls = [
                            url_info for url_info in urls
                            if not url_info["url"].startswith(("javascript:", "data:"))
                        ]
                        # A file read in part is not "ok" (#233)
                        update_inventory_ingestion_status(
                            conn,
                            inventory_id=inventory_id,
                            status=unread.status,
                            urls_parsed=len(urls),
                            records_parsed=sum(counts),
                            notes=unread.note,
                        )
                    if artifact_type == "favicons":
                        favicon_count += counts[0]
                        mapping_count += counts[1]
                    else:
                        top_sites_count += counts[0]
                    if unread:
                        failed_files += 1

                    # Collect URLs without deduplication
                    for url_info in urls:
                        url_records.append({
                            "url": url_info["url"],
                            "domain": url_info["domain"],
                            "scheme": url_info["scheme"],
                            "discovered_by": discovered_by,
                            "run_id": run_id,
                            "source_path": file_info.get("source_path"),
                            "context": url_info["context"],
                            "first_seen_utc": url_info["timestamp"],
                        })

                except Exception as e:
                    error_msg = f"Failed to ingest {artifact_type} from {source_path} (copy {db_path}): {e}"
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

            # Cross-post URLs to unified urls table for analysis
            urls_table_count = 0
            if url_records:
                insert_urls(evidence_conn, evidence_id, url_records)
                urls_table_count = len(url_records)
                LOGGER.debug("Cross-posted %d favicon/top_sites URLs to urls table", urls_table_count)

            evidence_conn.commit()

        finally:
            # Always flush warnings at the end
            warning_count = warning_collector.flush_to_database(evidence_conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d extraction warnings", warning_count)
                callbacks.on_log(f"Recorded {warning_count} schema warnings", "info")

        # Report ingested counts and finish statistics tracking
        total_records = favicon_count + mapping_count + top_sites_count
        if stats:
            stats.report_ingested(evidence_id, self.metadata.name, records=total_records, favicons=favicon_count, top_sites=top_sites_count)
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            stats.finish_run(
                evidence_id, self.metadata.name, status="partial" if failed_files else "success"
            )

        return {
            "records": total_records,
            "favicons": favicon_count,
            "favicon_mappings": mapping_count,
            "top_sites": top_sites_count,
            "urls_table": urls_table_count,
            "failed_files": failed_files,
        }

    # =========================================================================
    # Helper Methods
    # =========================================================================

    def _get_e01_context(self, evidence_fs) -> dict:
        """Extract E01 context."""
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

    def _discover_and_copy_databases(
        self,
        evidence_fs,
        output_dir: Path,
        browsers: List[str],
        artifact_type: str,
        callbacks: ExtractorCallbacks,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
        manifest_data: Optional[Dict[str, Any]] = None,
        embedded_roots: Optional[List[EmbeddedRoot]] = None,
    ) -> List[Dict]:
        """
        Discover and copy databases for a given artifact type.

        ``embedded_roots`` are the roots discovered once for the run; if
        None, they are discovered here (#100).

        The databases are found through the file list, the only source: no
        filesystem is searched. Databases of a partition that cannot be
        opened are not copied; they are recorded in ``manifest_data``.

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file_list query failed
        """
        copied_files = []
        # Keyed by partition and path: the same path on two partitions is
        # two databases, and each is copied (#112)
        copied_paths: set[tuple[int, str]] = set()
        # The names of the copies: two databases never share one copy
        output_names = OutputNames(output_dir, own_names=["manifest.json"])

        filename_patterns = ["Favicons"] if artifact_type == "favicons" else ["Top Sites"]

        count = require_file_list(evidence_conn, evidence_id)
        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")
        path_patterns = set()
        for browser in browsers:
            if browser not in CHROMIUM_BROWSERS:
                continue
            try:
                for pattern in get_artifact_patterns(browser, artifact_type):
                    path_patterns.add(glob_to_sql_like(pattern))
            except ValueError:
                continue

        result, embedded_roots = discover_artifacts_with_embedded_roots(
            evidence_conn,
            evidence_id,
            artifact=artifact_type,
            filename_patterns=filename_patterns,
            path_patterns=sorted(path_patterns) if path_patterns else None,
            embedded_roots=embedded_roots,
        )
        if manifest_data is not None:
            # Embedded roots left out of the search make the run partial;
            # the search for top sites gives the same note again, which is
            # recorded once (#109)
            record_discovery_notes(manifest_data, callbacks, result.notes)

        # Root paths per partition, normalised once (#130)
        root_paths = EmbeddedRootPathIndex(embedded_roots)
        # Lowest partition first: the order of the manifest and of ingestion
        # does not depend on the order of the file list query (#112)
        for partition_index, matches in sorted(result.matches_by_partition.items()):
            # The databases to copy: no journal files, browsers of the family only
            embedded_paths = root_paths.for_partition(partition_index)
            databases: List[tuple] = []
            for match in matches:
                path_str = match.file_path
                if "-journal" in path_str or "-wal" in path_str or "-shm" in path_str:
                    continue

                browser = detect_browser_from_path(path_str, embedded_roots=embedded_paths)
                if browser and browser not in browsers and browser != "chromium_embedded":
                    continue
                # The match goes with the path to the read (#227)
                databases.append((path_str, browser, match))
            if not databases:
                continue

            # Every database is read from the partition the file list gives
            # for it; a partition that cannot be read is skipped (#79, #90, #111)
            try:
                with open_listed_partition(evidence_fs, partition_index) as partition_fs:
                    for path_str, browser, row in databases:
                        if (partition_index, path_str) in copied_paths:
                            continue

                        file_info = self._copy_database(
                            partition_fs,
                            path_str,
                            output_dir,
                            browser or "chromium",
                            artifact_type,
                            callbacks,
                            partition_index=partition_index,
                            output_names=output_names,
                            manifest_data=manifest_data,
                            evidence_conn=evidence_conn,
                            evidence_id=evidence_id,
                            row=row,
                        )
                        if file_info:
                            copied_paths.add((partition_index, path_str))
                            copied_files.append(file_info)
                            callbacks.on_log(
                                f"Copied {file_info['browser']} {artifact_type} (partition {partition_index}): {path_str}",
                                "info",
                            )
                        elif manifest_data is not None:
                            # The file list gives the database, so it must be copied (#90)
                            record_failed_copy(
                                manifest_data, callbacks, path_str, partition_index,
                                "the database could not be read",
                            )
                            stats = StatisticsCollector.get_instance()
                            if stats:
                                stats.report_failed(evidence_id, self.metadata.name, files=1)
            except PartitionUnavailable as exc:
                if manifest_data is not None:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [path_str for path_str, _browser, _row in databases],
                        exc.reason,
                        "favicon database" if artifact_type == "favicons" else "top sites database",
                    )

        return copied_files

    def _copy_database(
        self,
        evidence_fs,
        source_path: str,
        output_dir: Path,
        browser: str,
        artifact_type: str,
        callbacks: ExtractorCallbacks,
        partition_index: Optional[int] = None,
        output_names: Optional[OutputNames] = None,
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
        row: Any = None,
    ) -> Optional[Dict]:
        """Copy a single database file and its journal files.

        ``output_names`` holds the names given by this search: two databases
        never get the same copy. The ``-wal``, ``-journal`` and ``-shm``
        files go beside the copy (#151); one that the file list has and that
        cannot be copied is recorded in ``manifest_data``. ``row`` is the file
        list match of the database (see ``listed_file_read``); without it the
        file is read by its path.
        """
        try:
            read = read_listed_file(evidence_fs, source_path, row)
            content = read.content

            # Extract profile from path
            profile = extract_profile_from_path(source_path) or "Default"

            # Generate safe filename
            safe_browser = re.sub(r'[^a-zA-Z0-9_-]', '_', browser)
            safe_profile = re.sub(r'[^a-zA-Z0-9_-]', '_', profile)

            # Determine original filename
            original_name = Path(source_path).name
            partition_suffix = f"_p{partition_index}" if partition_index is not None else ""
            # Mini-hash of source path prevents collision when same browser/profile
            # exists under different OS users (e.g., dual-boot, multiple Windows accounts)
            path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
            # One usable file name. The hash is short: two paths with the
            # same hash get numbered copies.
            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            dest_path = output_names.unique(
                safe_name(
                    f"{safe_browser}_{safe_profile}{partition_suffix}_{path_hash}_{original_name}",
                    200,
                ),
                source_path,
            )
            dest_path.write_bytes(content)

            # Calculate hashes
            md5 = hashlib.md5(content).hexdigest()
            sha256 = hashlib.sha256(content).hexdigest()

            # The journal files of the database, beside its copy (#151)
            companion_files = copy_sqlite_companions(
                evidence_fs, source_path, dest_path, output_dir,
                output_names=output_names, partition_index=partition_index,
                manifest_data=manifest_data, callbacks=callbacks,
                evidence_conn=evidence_conn, evidence_id=evidence_id,
            )

            return {
                "local_path": stored_path(dest_path, output_dir),
                "source_path": source_path,
                "browser": browser,
                "profile": profile,
                "artifact_type": artifact_type,
                "partition_index": partition_index,
                "md5": md5,
                "sha256": sha256,
                "size_bytes": len(content),
                "companion_files": companion_files,
                **read.record(),
            }

        except Exception as e:
            LOGGER.error("Failed to copy %s: %s", source_path, e)
            return None

    def _extract_profile(self, path: str, browser: str) -> str:
        """Compatibility wrapper for tests/callers."""
        if browser in ("opera", "opera_gx"):
            return "Default"
        return extract_profile_from_path(path) or "Default"
