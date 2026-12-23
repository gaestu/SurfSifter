"""
Safari History Extractor.

Extracts browser history from Safari on macOS.
Uses Cocoa timestamps (seconds since January 1, 2001).

Note: Safari support is EXPERIMENTAL.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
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
from ...._shared.file_list_discovery import (
    abort_on_discovery_error,
    record_skipped_partition,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
)
from ...._shared.sqlite_companions import (
    COMPANION_SUFFIXES,
    companion_stored_paths,
    copy_sqlite_companions,
)
from ...._shared.listed_file_read import read_listed_file
from ...._shared.unread_parts import PartNotRead, UnreadParts
from .._discovery import discover_safari_files
from .._patterns import get_patterns, extract_user_from_path, get_browser_display_name
from .._parsers import parse_history_visits, get_history_stats, cocoa_to_iso

from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_urls,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.safari.history")


class SafariHistoryExtractor(BaseExtractor):
    """
    Extract Safari history from macOS evidence.

    Parses History.db SQLite database with Cocoa timestamps.

    Safari History Schema:
    - history_items: id, url, domain_expansion, ...
    - history_visits: history_item, title, visit_time, redirect_source, redirect_destination

    Timestamps are Cocoa format (seconds since 2001-01-01 UTC).
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("browser_history", "urls", "browser_cache_inventory")

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="safari_history",
            display_name="Safari History (macOS)",
            description="Extract Safari browser history from macOS - EXPERIMENTAL",
            category="browser",
            requires_tools=[],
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
        """Return output directory for Safari history extraction."""
        return case_root / "evidences" / evidence_label / "safari_history"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Safari History.db files from evidence.

        Discovers and copies all History.db files along with WAL/journal files.
        """
        from core.statistics_collector import StatisticsCollector

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")

        # Start statistics tracking
        collector = StatisticsCollector.get_instance()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        callbacks.on_step("Initializing Safari history extraction")
        LOGGER.info("Starting Safari history extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)
        files_dir = output_dir / run_id
        files_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "status": "ok",
            "notes": ["Safari support is EXPERIMENTAL"],
        }

        # Discovery through the file list, on all partitions
        callbacks.on_step("Discovering Safari history databases")
        evidence_conn = config.get("evidence_conn")

        try:
            files_by_partition = discover_safari_files(
                evidence_conn, evidence_id,
                artifact_names=["history"],
                callbacks=callbacks,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Safari history databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        manifest_data["multi_partition"] = len(files_by_partition) > 1
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        total_discovered = sum(len(v) for v in files_by_partition.values())

        # Report discovered count
        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=total_discovered)

        if not files_by_partition:
            manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Safari history databases found")
            LOGGER.info("No Safari history found")

            if collector:
                collector.finish_run(evidence_id, self.metadata.name, status="skipped")
        else:
            callbacks.on_step(f"Extracting {total_discovered} Safari history files")

            multi = len(files_by_partition) > 1
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(files_dir, own_names=["manifest.json"])

            for partition_idx in sorted(files_by_partition.keys()):
                partition_files = files_by_partition[partition_idx]

                # Every file is read from the partition the file list gives
                # for it. A partition that cannot be read is skipped (#79, #111).
                # The -wal, -journal and -shm of a database that was copied
                # lie beside its copy (#151); one whose database was not
                # copied is copied as a file of its own, as before.
                copied_databases = set()
                try:
                    with open_listed_partition(evidence_fs, partition_idx) as fs_to_use:
                        for file_data in sorted(
                            partition_files,
                            key=lambda f: _database_of(f["logical_path"]) is not None,
                        ):
                            if _database_of(file_data["logical_path"]) in copied_databases:
                                continue
                            try:
                                path_str = file_data["logical_path"]
                                file_info = self._extract_file(
                                    fs_to_use, path_str, files_dir, run_id,
                                    partition_index=partition_idx if multi else None,
                                    output_names=output_names,
                                    # Relative to the output folder, not the run folder (#174)
                                    stored_base=output_dir,
                                    manifest_data=manifest_data,
                                    callbacks=callbacks,
                                    evidence_conn=evidence_conn,
                                    evidence_id=evidence_id,
                                    file_list_partition=partition_idx,
                                    row=file_data,
                                )
                                if file_info:
                                    file_info["partition_index"] = partition_idx
                                    if file_data.get("inode"):
                                        file_info["inode"] = file_data["inode"]
                                    manifest_data["files"].append(file_info)
                                    callbacks.on_log(f"Copied: {path_str}", "info")
                                    if file_info["artifact_type"] == "history_db":
                                        copied_databases.add(path_str)
                            except Exception as e:
                                record_failed_copy(
                                    manifest_data, callbacks, file_data["logical_path"],
                                    partition_idx, e,
                                )
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_idx,
                        [file_data["logical_path"] for file_data in partition_files],
                        exc.reason, "history database",
                    )

            if collector:
                status = (
                    "success"
                    if manifest_data["files"] and manifest_data["status"] != "partial"
                    else "partial"
                )
                collector.finish_run(evidence_id, self.metadata.name, status=status)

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

        LOGGER.info("Safari history extraction complete: %d files", len(manifest_data["files"]))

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
        Parse extracted Safari history and ingest into database.
        """
        from core.statistics_collector import StatisticsCollector
        from core.database import insert_browser_history_rows

        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"visits": 0, "urls": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id", "unknown")

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
        manifest_files = manifest_data.get("files", [])
        missing = missing_files(
            [*(f.get("local_path") for f in manifest_files), *companion_stored_paths(manifest_files)],
            output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return {"visits": 0, "urls": 0}

        evidence_label = config.get("evidence_label", "")

        # Continue statistics tracking
        collector = StatisticsCollector.get_instance()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        files = manifest_data.get("files", [])

        if not files:
            callbacks.on_log("No Safari history files to ingest", "warning")
            if collector:
                # CRITICAL: Report ingested counts even when 0
                collector.report_ingested(
                    evidence_id, self.metadata.name,
                    records=0, visits=0, urls=0
                )
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"visits": 0, "urls": 0}

        total_visits = 0
        total_urls = 0
        all_records = []
        url_records = []  # Collect URLs for unified urls table

        discovered_by = self.metadata.name

        failed_files = 0
        for file_info in files:
            if callbacks.is_cancelled():
                break
            artifact_type = file_info.get("artifact_type", "")
            local_path = file_info.get("local_path")
            source_path = file_info.get("source_path", "")

            # Skip WAL/journal files - only parse main History.db
            if not local_path or not artifact_type == "history_db":
                continue

            # The stored path is relative to the output folder; one of an
            # earlier version is absolute and is mapped to it (#174)
            local_path = resolve_stored_path(local_path, output_dir)
            if not local_path.exists():
                continue

            callbacks.on_step(f"Parsing {local_path.name}")

            # Extract user from path
            user = extract_user_from_path(source_path)
            profile = user or "Default"

            inventory_id = insert_browser_inventory(
                evidence_conn,
                evidence_id=evidence_id,
                browser="safari",
                artifact_type="history",
                run_id=run_id,
                extracted_path=inventory_path(local_path, output_dir),
                extraction_status="ok",
                extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc", ""),
                logical_path=source_path,
                profile=profile,
                partition_index=file_info.get("partition_index"),
                fs_type=file_info.get("fs_type"),
                forensic_path=source_path,
                file_size_bytes=file_info.get("size_bytes"),
                file_md5=file_info.get("md5"),
                file_sha256=file_info.get("sha256"),
            )

            # What this file adds; a file that fails adds nothing
            kept = (len(all_records), len(url_records), total_visits, total_urls)

            try:
                unread = UnreadParts("Safari History", source_path, local_path)
                visits = []
                try:
                    for visit in parse_history_visits(local_path, unread=unread):
                        visits.append(visit)
                except PartNotRead as error:
                    # What was read before the error is stored (#233)
                    unread.add("visits", error)
                unread.raise_if_nothing(visits)
                unread.report(callbacks, LOGGER)

                for visit in visits:
                    all_records.append({
                        "browser": "safari",
                        "profile": profile,
                        "url": visit.url,
                        "title": visit.title or "",
                        "visit_time_utc": visit.visit_time_utc,
                        "visit_count": 1,
                        "typed_count": 0,
                        "transition_type": "link",
                        "run_id": run_id,
                        "source_path": source_path,
                        "partition_index": file_info.get("partition_index"),
                        "fs_type": file_info.get("fs_type"),
                        "logical_path": source_path,
                        "forensic_path": source_path,
                        "discovered_by": discovered_by,
                    })

                    # Collect URL for unified urls table
                    if visit.url:
                        try:
                            parsed = urlparse(visit.url)
                            domain, scheme = parsed.netloc or None, parsed.scheme or None
                        except ValueError:
                            # A malformed URL ("http://[x") is stored all the same
                            domain = scheme = None
                        url_records.append({
                            "url": visit.url,
                            "domain": domain,
                            "scheme": scheme,
                            "discovered_by": discovered_by,
                            "run_id": run_id,
                            "source_path": source_path,
                            "context": f"history:safari:{profile}",
                            "first_seen_utc": visit.visit_time_utc,
                        })

                total_visits += len(visits)
                stats = get_history_stats(visits)
                total_urls += stats.get("unique_urls", 0)

                callbacks.on_log(
                    f"Parsed {len(visits)} visits from {profile}",
                    "info"
                )

                # A file read in part is not "ok" (#233)
                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status=unread.status,
                    urls_parsed=len(visits),
                    records_parsed=len(visits),
                    notes=unread.note,
                )
                if unread:
                    failed_files += 1

            except Exception as e:
                error_msg = f"Failed to parse {source_path} (copy {local_path}): {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                failed_files += 1
                del all_records[kept[0]:]
                del url_records[kept[1]:]
                total_visits, total_urls = kept[2], kept[3]
                if "inventory_id" in locals():
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=str(e),
                    )

        if callbacks.is_cancelled():
            return {"visits": 0, "urls": 0}

        # Batch insert all records (a write error ends the ingestion: it is
        # rolled back)
        inserted = 0
        if all_records:
            callbacks.on_step("Inserting history records")
            inserted = insert_browser_history_rows(evidence_conn, evidence_id, all_records)
            evidence_conn.commit()
            callbacks.on_log(f"Ingested {inserted} history records", "info")

        # Cross-post URLs to unified urls table for analysis
        if url_records:
            insert_urls(evidence_conn, evidence_id, url_records)
            evidence_conn.commit()
            LOGGER.debug("Cross-posted %d history URLs to urls table", len(url_records))

        # Update manifest with parsed counts
        manifest_data["parsed_counts"] = {
            "visits": total_visits,
            "unique_urls": total_urls,
        }
        manifest_path.write_text(json.dumps(manifest_data, indent=2))

        # Report ingested counts (always, even if 0)
        if collector:
            collector.report_ingested(
                evidence_id, self.metadata.name,
                records=inserted, visits=total_visits, urls=total_urls
            )
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            # A history with no visit is read in full, not in part
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        return {"visits": total_visits, "urls": total_urls, "failed_files": failed_files}

    # =========================================================================
    # Helper Methods
    # =========================================================================

    def _get_e01_context(self, evidence_fs) -> dict:
        """Extract E01 context safely."""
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

    def _extract_file(
        self,
        evidence_fs,
        path_str: str,
        output_dir: Path,
        run_id: str,
        partition_index: Optional[int] = None,
        output_names: Optional[OutputNames] = None,
        stored_base: Optional[Path] = None,
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        callbacks: Optional[ExtractorCallbacks] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
        file_list_partition: Optional[int] = None,
        row: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Extract a single file from evidence, with its file list row
        (``row``, the dict of ``discover_safari_files``; #227).

        Returns the file info. Raises if the file cannot be read or written;
        the caller records the failed copy. The ``-wal``, ``-journal`` and
        ``-shm`` of ``History.db`` go beside its copy (#151); one that the
        file list has (on ``file_list_partition``) and that cannot be copied
        is recorded in ``manifest_data``.
        """
        read = read_listed_file(evidence_fs, path_str, row)
        content = read.content

        # Generate safe filename
        original_name = Path(path_str).name

        # Determine artifact type
        if original_name == "History.db":
            artifact_type = "history_db"
        elif original_name.endswith("-wal"):
            artifact_type = "history_wal"
        elif original_name.endswith("-journal"):
            artifact_type = "history_journal"
        elif original_name.endswith("-shm"):
            artifact_type = "history_shm"
        else:
            artifact_type = "history_other"

        # Extract user for unique naming (include partition and path hash for disambiguation)
        # Path hash prevents collisions when same user exists in different locations
        user = extract_user_from_path(path_str) or "unknown"
        path_hash = hashlib.sha256(path_str.encode()).hexdigest()[:8]
        if partition_index is not None:
            local_name = f"safari_{user}_p{partition_index}_{path_hash}_{original_name}"
        else:
            local_name = f"safari_{user}_{path_hash}_{original_name}"

        # The hash is short: a second path that gets the same name (in this
        # run, ``output_names``) gets a numbered copy
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(local_name, 200), path_str)
        dest_path.write_bytes(content)

        md5 = hashlib.md5(content).hexdigest()
        sha256 = hashlib.sha256(content).hexdigest()

        file_info = {
            "local_path": stored_path(dest_path, stored_base or output_dir),
            "source_path": path_str,
            "artifact_type": artifact_type,
            "browser": "safari",
            "user": user,
            "md5": md5,
            "sha256": sha256,
            "size_bytes": len(content),
            **read.record(),
        }
        if artifact_type == "history_db":
            # The journal files of the database, beside its copy (#151)
            file_info["companion_files"] = copy_sqlite_companions(
                evidence_fs, path_str, dest_path, stored_base or output_dir,
                output_names=output_names, partition_index=file_list_partition,
                manifest_data=manifest_data, callbacks=callbacks,
                evidence_conn=evidence_conn, evidence_id=evidence_id,
            )
        return file_info


def _database_of(path: str) -> Optional[str]:
    """The database of a ``-wal``, ``-journal`` or ``-shm`` path, else None."""
    for suffix in COMPANION_SUFFIXES:
        if path.endswith(suffix):
            return path[: -len(suffix)]
    return None
