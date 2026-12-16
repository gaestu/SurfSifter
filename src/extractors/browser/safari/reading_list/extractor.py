"""Safari Reading List extractor implementation."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from PySide6.QtWidgets import QWidget

from core.database import (
    insert_bookmarks,
    insert_browser_inventory,
    insert_urls,
    update_inventory_ingestion_status,
)
from core.logging import get_logger
from core.output_paths import OutputNames, OutputPathError, safe_name
from extractors._shared.output_reuse import run_manifests_by_time
from extractors._shared.extracted_files_audit import record_browser_files
from extractors._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from extractors._shared.file_list_discovery import (
    abort_on_discovery_error,
    record_skipped_partition,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
)
from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.listed_file_read import read_listed_file
from .._discovery import discover_safari_files
from .._parsers import SafariReadingListItem, get_reading_list_stats, parse_reading_list
from .._patterns import extract_user_from_path
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.safari.reading_list")


class SafariReadingListExtractor(BaseExtractor):
    """Extract Safari Reading List entries from macOS evidence."""

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("bookmarks", "urls", "browser_cache_inventory")

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="safari_reading_list",
            display_name="Safari Reading List",
            description="Extract Safari Reading List entries from Bookmarks.plist",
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
        manifest_path = self._find_latest_manifest(output_dir)
        if not manifest_path:
            return False, "No extraction manifest found - run extraction first"
        try:
            manifest = json.loads(manifest_path.read_text())
        except Exception as exc:
            return False, f"Failed to read manifest: {exc}"
        if not isinstance(manifest, dict):
            # JSON, but not an object (#214)
            name = manifest_path.relative_to(output_dir).as_posix()
            return False, f"Manifest {name} is not a JSON object - re-run extraction"
        status = manifest.get("status", "ok")
        # A partial run (#79: files of a partition that cannot be opened were
        # skipped) still has the files that were copied
        if status not in ("ok", "partial"):
            return False, f"Extraction status is {status!r} - re-run extraction"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        return self._find_latest_manifest(output_dir) is not None

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No configuration options."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None,
    ) -> Path:
        return case_root / "evidences" / evidence_label / "safari_reading_list"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        from core.statistics_collector import StatisticsCollector

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        callbacks.on_step("Initializing Safari reading list extraction")
        LOGGER.info("Starting Safari reading list extraction (run_id=%s)", run_id)

        collector = StatisticsCollector.get_instance()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        output_dir.mkdir(parents=True, exist_ok=True)
        run_dir = output_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)

        manifest_data: Dict[str, Any] = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Discovering Safari reading list artifacts")
        evidence_conn = config.get("evidence_conn")
        try:
            files_by_partition = discover_safari_files(
                evidence_conn, evidence_id,
                artifact_names=["reading_list"],
                callbacks=callbacks,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Safari reading list artifacts", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
                manifest_path=run_dir / "manifest.json",
            )

        manifest_data["multi_partition"] = len(files_by_partition) > 1
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        total_discovered = sum(len(v) for v in files_by_partition.values())

        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=total_discovered)

        if not files_by_partition:
            manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Safari Bookmarks.plist files found")
        else:
            multi = len(files_by_partition) > 1
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(run_dir, own_names=["manifest.json"])

            for partition_idx in sorted(files_by_partition.keys()):
                partition_files = files_by_partition[partition_idx]

                # Every file is read from the partition the file list gives
                # for it. A partition that cannot be read is skipped (#79, #111).
                try:
                    with open_listed_partition(evidence_fs, partition_idx) as fs_to_use:
                        for file_data in partition_files:
                            if callbacks.is_cancelled():
                                manifest_data["status"] = "cancelled"
                                manifest_data["notes"].append("Extraction cancelled by user")
                                break
                            try:
                                file_info = self._extract_file(
                                    fs_to_use, file_data["logical_path"], run_dir, output_dir,
                                    partition_index=partition_idx if multi else None,
                                    output_names=output_names,
                                    row=file_data,
                                )
                            except Exception as e:
                                record_failed_copy(
                                    manifest_data, callbacks, file_data["logical_path"],
                                    partition_idx, e,
                                )
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                                continue
                            if file_info:
                                file_info["partition_index"] = partition_idx
                                if file_data.get("inode"):
                                    file_info["inode"] = file_data["inode"]
                                manifest_data["files"].append(file_info)
                                callbacks.on_log(f"Copied: {file_data['logical_path']}", "info")
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_idx,
                        [file_data["logical_path"] for file_data in partition_files],
                        exc.reason, "bookmarks file",
                    )

        manifest_path = run_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest_data, indent=2))

        record_browser_files(
            evidence_conn=config.get("evidence_conn"),
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            manifest_data=manifest_data,
            callbacks=callbacks,
        )

        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Safari reading list extraction complete")
        return manifest_data["status"] not in {"error", "cancelled"}

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, int]:
        from core.statistics_collector import StatisticsCollector

        counts = {"reading_list": 0, "urls": 0}
        manifest_path = self._find_latest_manifest(output_dir)
        if not manifest_path:
            callbacks.on_error("Manifest not found", str(output_dir))
            return counts

        manifest = json.loads(manifest_path.read_text())
        run_id = manifest.get("run_id", "")
        if not run_id:
            callbacks.on_error("Manifest missing run_id", str(manifest_path))
            return counts

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
        missing = missing_files(
            (f.get("local_path") for f in manifest.get("files", [])), output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return counts

        evidence_label = config.get("evidence_label", "")
        collector = StatisticsCollector.get_instance()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        files = manifest.get("files", [])
        if not files:
            if collector:
                collector.report_ingested(evidence_id, self.metadata.name, records=0, reading_list=0, urls=0)
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return counts

        callbacks.on_step("Initializing Safari reading list ingestion")

        bookmark_records: List[Dict[str, Any]] = []
        url_records: List[Dict[str, Any]] = []
        all_items: List[SafariReadingListItem] = []

        failed_files = 0
        for file_info in files:
            if callbacks.is_cancelled():
                break
            if file_info.get("artifact_type") != "reading_list_plist":
                continue

            local_path = file_info.get("local_path")
            if not local_path:
                continue
            # The stored path is relative to the output folder; one of an
            # earlier version is absolute and is mapped to it (#174)
            local_path_obj = resolve_stored_path(local_path, output_dir)
            if not local_path_obj.exists():
                continue

            profile = file_info.get("profile") or file_info.get("user") or "Default"
            source_path = file_info.get("source_path") or inventory_path(local_path_obj, output_dir)
            inventory_id = insert_browser_inventory(
                evidence_conn,
                evidence_id=evidence_id,
                browser="safari",
                artifact_type="reading_list",
                run_id=run_id,
                extracted_path=inventory_path(local_path_obj, output_dir),
                extraction_status="ok",
                extraction_timestamp_utc=manifest.get("extraction_timestamp_utc", ""),
                logical_path=source_path,
                profile=profile,
                partition_index=file_info.get("partition_index"),
                fs_type=file_info.get("fs_type"),
                forensic_path=source_path,
                extraction_tool=f"{self.metadata.name}:{self.metadata.version}",
                file_size_bytes=file_info.get("size_bytes"),
                file_md5=file_info.get("md5"),
                file_sha256=file_info.get("sha256"),
            )

            try:
                callbacks.on_step(f"Parsing {local_path_obj.name}")
                items = parse_reading_list(local_path_obj)
                # The records of this file join the others only when all of
                # it was read
                file_bookmark_records: List[Dict[str, Any]] = []
                file_url_records: List[Dict[str, Any]] = []

                urls_parsed = 0
                for item in items:
                    # Build notes JSON with Reading List metadata
                    notes_data: Dict[str, Any] = {}
                    if item.preview_text:
                        notes_data["preview_text"] = item.preview_text
                    if item.fetch_result is not None:
                        notes_data["fetch_result"] = item.fetch_result
                    if item.date_last_fetched_utc:
                        notes_data["date_last_fetched"] = item.date_last_fetched_utc
                    if item.date_last_viewed_utc:
                        notes_data["date_last_viewed"] = item.date_last_viewed_utc
                    notes_str = json.dumps(notes_data) if notes_data else None

                    file_bookmark_records.append({
                        "browser": "safari",
                        "profile": profile,
                        "url": item.url,
                        "title": item.title,
                        "folder_path": "com.apple.ReadingList",
                        "date_added_utc": item.date_added_utc,
                        "bookmark_type": "reading_list",
                        "run_id": run_id,
                        "source_path": source_path,
                        "partition_index": file_info.get("partition_index"),
                        "fs_type": file_info.get("fs_type"),
                        "logical_path": source_path,
                        "forensic_path": source_path,
                        "discovered_by": "safari_reading_list",
                        "notes": notes_str,
                    })

                    url_record = self._make_url_record(
                        url=item.url,
                        run_id=run_id,
                        source_path=source_path,
                        profile=profile,
                        first_seen_utc=item.date_added_utc,
                    )
                    if url_record:
                        file_url_records.append(url_record)
                        urls_parsed += 1

                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status="ok",
                    urls_parsed=urls_parsed,
                    records_parsed=len(items),
                )
                all_items.extend(items)
                bookmark_records.extend(file_bookmark_records)
                url_records.extend(file_url_records)
            except Exception as exc:
                LOGGER.error("Failed to parse %s: %s", local_path_obj, exc, exc_info=True)
                callbacks.on_error(f"Failed to parse {local_path_obj.name}", str(exc))
                failed_files += 1
                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status="error",
                    notes=str(exc),
                )

        if callbacks.is_cancelled():
            return counts

        # A write error ends the ingestion: it is rolled back
        if bookmark_records:
            counts["reading_list"] = insert_bookmarks(evidence_conn, evidence_id, bookmark_records)
        if url_records:
            counts["urls"] = insert_urls(evidence_conn, evidence_id, url_records)

        item_stats = get_reading_list_stats(all_items)

        manifest["parsed_counts"] = {
            **item_stats,
            "urls_cross_posted": counts["urls"],
        }
        manifest_path.write_text(json.dumps(manifest, indent=2))

        evidence_conn.commit()
        callbacks.on_step("Safari reading list ingestion complete")

        if collector:
            collector.report_ingested(
                evidence_id,
                self.metadata.name,
                records=counts["reading_list"],
                reading_list=counts["reading_list"],
                urls=counts["urls"],
            )
            status = "success" if counts["reading_list"] > 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        counts["failed_files"] = failed_files
        return counts

    def _extract_file(
        self,
        evidence_fs,
        source_path: str,
        run_dir: Path,
        output_dir: Path,
        partition_index: Optional[int] = None,
        output_names: Optional[OutputNames] = None,
        row: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        # With the file list row (the dict of discover_safari_files, #227)
        read = read_listed_file(evidence_fs, source_path, row)
        content = read.content

        user = extract_user_from_path(source_path) or "unknown"
        profile = self._extract_profile(source_path, user=user)
        if partition_index is not None:
            base_name = f"safari_{_safe_slug(profile)}_p{partition_index}_Bookmarks.plist"
        else:
            base_name = f"safari_{_safe_slug(profile)}_Bookmarks.plist"
        # A name given in this run (``output_names``, compared without case)
        # gets a hash of the path; a second source with that name too gets a
        # numbered copy
        if output_names is None:
            output_names = OutputNames(run_dir, own_names=["manifest.json"])
        try:
            dest_path = output_names.claim(safe_name(base_name, 200), source_path)
        except OutputPathError:
            suffix = hashlib.sha1(source_path.encode("utf-8", errors="ignore")).hexdigest()[:8]
            dest_path = output_names.unique(
                safe_name(f"safari_{_safe_slug(profile)}_{suffix}_Bookmarks.plist", 200), source_path,
            )
        dest_path.write_bytes(content)

        # Relative to the output folder (#174)
        extracted_path = stored_path(dest_path, output_dir)
        return {
            "local_path": extracted_path,
            "extracted_path": extracted_path,
            "source_path": source_path,
            "artifact_type": "reading_list_plist",
            "browser": "safari",
            "user": user,
            "profile": profile,
            "md5": hashlib.md5(content).hexdigest(),
            "sha256": hashlib.sha256(content).hexdigest(),
            "size_bytes": len(content),
            "partition_index": getattr(evidence_fs, "partition_index", None),
            "fs_type": getattr(evidence_fs, "fs_type", None),
            **read.record(),
        }

    @staticmethod
    def _make_url_record(
        *,
        url: str,
        run_id: str,
        source_path: str,
        profile: str,
        first_seen_utc: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        candidate = (url or "").strip()
        if not candidate:
            return None

        lowered = candidate.lower()
        if lowered.startswith(("about:", "safari-", "javascript:", "data:")):
            return None

        parsed = urlparse(candidate)
        return {
            "url": candidate,
            "domain": parsed.netloc or None,
            "scheme": parsed.scheme or None,
            "discovered_by": "safari_reading_list",
            "run_id": run_id,
            "source_path": source_path,
            "context": f"reading_list:safari:{profile}",
            "first_seen_utc": first_seen_utc,
        }

    @staticmethod
    def _extract_profile(source_path: str, *, user: str) -> str:
        normalized = source_path.replace("\\", "/")
        parts = [part for part in normalized.split("/") if part]
        try:
            idx = parts.index("Profiles")
        except ValueError:
            idx = -1
        if idx >= 0 and idx + 1 < len(parts):
            profile_id = parts[idx + 1]
            return f"{user}:{profile_id}" if user else profile_id
        return user or "Default"

    @staticmethod
    def _find_latest_manifest(output_dir: Path) -> Optional[Path]:
        manifests = run_manifests_by_time(output_dir)
        if manifests:
            return manifests[-1]
        fallback = output_dir / "manifest.json"
        if fallback.exists():
            return fallback
        return None

    @staticmethod
    def _get_e01_context(evidence_fs) -> Dict[str, Any]:
        try:
            source_path = getattr(evidence_fs, "source_path", None)
            fs_type = getattr(evidence_fs, "fs_type", "unknown")
            return {
                "image_path": str(source_path) if source_path else None,
                "fs_type": fs_type if isinstance(fs_type, str) else "unknown",
            }
        except Exception:
            return {"image_path": None, "fs_type": "unknown"}


def _safe_slug(value: str) -> str:
    out = []
    for char in value:
        if char.isalnum() or char in {"-", "_", "."}:
            out.append(char)
        else:
            out.append("_")
    return "".join(out) or "unknown"
