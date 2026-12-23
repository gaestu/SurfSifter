"""
Safari Cookies Extractor.

Extracts cookies from Safari on macOS.
Uses binary cookies format (Cookies.binarycookies).

Note: Safari support is EXPERIMENTAL.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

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
from ...._shared.listed_file_read import read_listed_file
from ...._shared.unread_parts import UnreadParts
from .._discovery import discover_safari_files
from .._patterns import get_patterns, extract_user_from_path
from .._parsers import parse_cookies, get_cookie_stats

from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_browser_inventory,
    insert_urls,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.safari.cookies")


class SafariCookiesExtractor(BaseExtractor):
    """
    Extract Safari cookies from macOS evidence.

    Parses Cookies.binarycookies binary format file.

    Note: Safari cookies are NOT encrypted locally (unlike Chromium).
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("cookies", "urls", "browser_cache_inventory")
    # Earlier versions stored the expiry of a cookie here (#258); a tag on
    # such a URL finds the new row
    ingestion_not_compared = {"urls": ("last_seen_utc",)}

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="safari_cookies",
            display_name="Safari Cookies (macOS)",
            description="Extract Safari cookies from macOS - EXPERIMENTAL",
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
        """Return output directory for Safari cookies extraction."""
        return case_root / "evidences" / evidence_label / "safari_cookies"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """Extract Safari Cookies.binarycookies files from evidence."""
        from core.statistics_collector import StatisticsCollector

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")

        collector = StatisticsCollector.get_instance()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        callbacks.on_step("Initializing Safari cookies extraction")
        LOGGER.info("Starting Safari cookies extraction (run_id=%s)", run_id)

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
        callbacks.on_step("Discovering Safari cookies files")
        evidence_conn = config.get("evidence_conn")

        try:
            files_by_partition = discover_safari_files(
                evidence_conn, evidence_id,
                artifact_names=["cookies"],
                callbacks=callbacks,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Safari cookies files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        manifest_data["multi_partition"] = len(files_by_partition) > 1
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        total_discovered = sum(len(v) for v in files_by_partition.values())

        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=total_discovered)

        if not files_by_partition:
            LOGGER.info("No Safari cookies files found")
            manifest_data["notes"].append("No Safari cookies files found")
        else:
            callbacks.on_step(f"Extracting {total_discovered} Safari cookies files")

            multi = len(files_by_partition) > 1
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(files_dir, own_names=["manifest.json"])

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
                                path_str = file_data["logical_path"]
                                file_info = self._extract_file(
                                    fs_to_use, path_str, files_dir, run_id,
                                    partition_index=partition_idx if multi else None,
                                    output_names=output_names,
                                    # Relative to the output folder, not the run folder (#174)
                                    stored_base=output_dir,
                                    row=file_data,
                                )
                                if file_info:
                                    file_info["partition_index"] = partition_idx
                                    if file_data.get("inode"):
                                        file_info["inode"] = file_data["inode"]
                                    manifest_data["files"].append(file_info)
                                    callbacks.on_log(f"Copied: {path_str}", "info")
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
                        exc.reason, "cookie file",
                    )

        # Finish statistics tracking (exactly once)
        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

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

        LOGGER.info("Safari cookies extraction complete: %d files", len(manifest_data["files"]))

        return manifest_data["status"] != "error"

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """Parse extracted Safari cookies and ingest into database."""
        from core.statistics_collector import StatisticsCollector
        from core.database import insert_cookies

        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"cookies": 0, "domains": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id", "unknown")

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
        missing = missing_files(
            (f.get("local_path") for f in manifest_data.get("files", [])), output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return {"cookies": 0, "domains": 0}

        evidence_label = config.get("evidence_label", "")

        collector = StatisticsCollector.get_instance()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        files = manifest_data.get("files", [])

        if not files:
            callbacks.on_log("No Safari cookies files to ingest", "warning")
            if collector:
                # CRITICAL: Report ingested counts even when 0
                collector.report_ingested(
                    evidence_id, self.metadata.name,
                    records=0,
                    cookies=0,
                )
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"cookies": 0, "domains": 0}

        total_cookies = 0
        total_domains = 0
        all_records = []
        url_records = []  # Collect URLs for unified urls table

        discovered_by = self.metadata.name

        failed_files = 0
        for file_info in files:
            if callbacks.is_cancelled():
                break
            local_path = file_info.get("local_path")
            source_path = file_info.get("source_path", "")

            if not local_path:
                continue

            # The stored path is relative to the output folder; one of an
            # earlier version is absolute and is mapped to it (#174)
            local_path = resolve_stored_path(local_path, output_dir)
            if not local_path.exists():
                continue

            callbacks.on_step(f"Parsing {local_path.name}")

            user = extract_user_from_path(source_path)
            profile = user or "Default"

            inventory_id = insert_browser_inventory(
                evidence_conn,
                evidence_id=evidence_id,
                browser="safari",
                artifact_type="cookies",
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
            kept = (len(all_records), len(url_records), total_cookies, total_domains)

            try:
                unread = UnreadParts("Safari Cookies", source_path, local_path)
                cookies = parse_cookies(local_path, unread=unread)
                unread.raise_if_nothing(cookies)
                unread.report(callbacks, LOGGER)

                for cookie in cookies:
                    all_records.append({
                        "browser": "safari",
                        "profile": profile,
                        "domain": cookie.domain,
                        "name": cookie.name,
                        "value": cookie.value,
                        "path": cookie.path,
                        "expires_utc": cookie.expires_utc,
                        "creation_utc": cookie.creation_time_utc,
                        "is_secure": cookie.is_secure,
                        "is_httponly": cookie.is_httponly,
                        "is_encrypted": False,  # Safari cookies are not encrypted
                        "run_id": run_id,
                        "source_path": source_path,
                        "partition_index": file_info.get("partition_index"),
                        "fs_type": file_info.get("fs_type"),
                        "logical_path": source_path,
                        "forensic_path": source_path,
                        "discovered_by": discovered_by,
                    })

                # Collect unique cookie domains as URLs for cross-posting
                seen_domains = set()
                # A cookie whose creation time could not be read does not
                # stand for its domain when another one has a time
                for cookie in sorted(cookies, key=lambda cookie: cookie.creation_time_utc is None):
                    domain = cookie.domain
                    if domain and domain not in seen_domains:
                        seen_domains.add(domain)
                        # Normalise bare domain to https URL for the urls table
                        clean = domain.lstrip('.')
                        if clean:
                            url_records.append({
                                "url": f"https://{clean}/",
                                "domain": clean,
                                "scheme": "https",
                                "discovered_by": discovered_by,
                                "run_id": run_id,
                                "source_path": source_path,
                                "context": f"cookie:safari:{profile}",
                                # No last_seen_utc: the expiry of a cookie
                                # is not when its site was seen (#258)
                                "first_seen_utc": cookie.creation_time_utc,
                            })

                stats = get_cookie_stats(cookies)
                total_cookies += stats.get("total_cookies", 0)
                total_domains += stats.get("unique_domains", 0)

                callbacks.on_log(f"Parsed {len(cookies)} cookies from {profile}", "info")

                # A file read in part is not "ok" (#258)
                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status=unread.status,
                    records_parsed=len(cookies),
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
                total_cookies, total_domains = kept[2], kept[3]
                if "inventory_id" in locals():
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=str(e),
                    )

        if callbacks.is_cancelled():
            return {"cookies": 0, "domains": 0}

        # A write error ends the ingestion: it is rolled back
        inserted = 0
        if all_records:
            callbacks.on_step("Inserting cookie records")
            inserted = insert_cookies(evidence_conn, evidence_id, all_records)
            evidence_conn.commit()
            callbacks.on_log(f"Ingested {inserted} cookies", "info")

        # Cross-post cookie domain URLs to unified urls table
        urls_inserted = 0
        if url_records:
            urls_inserted = insert_urls(evidence_conn, evidence_id, url_records)
            evidence_conn.commit()
            LOGGER.debug("Cross-posted %d cookie domain URLs to urls table", urls_inserted)

        manifest_data["parsed_counts"] = {
            "cookies": total_cookies,
            "domains": total_domains,
        }
        manifest_path.write_text(json.dumps(manifest_data, indent=2))

        # Report ingested counts (always, even if 0) and finish
        if collector:
            collector.report_ingested(
                evidence_id, self.metadata.name,
                records=inserted,
                cookies=inserted,
            )
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            # A file with no cookie is read in full, not in part
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        return {"cookies": total_cookies, "domains": total_domains, "failed_files": failed_files}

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
        row: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Extract a single file from evidence, with its file list row
        (``row``, the dict of ``discover_safari_files``; #227)."""
        read = read_listed_file(evidence_fs, path_str, row)
        content = read.content

        original_name = Path(path_str).name
        user = extract_user_from_path(path_str) or "unknown"
        # Path hash prevents collisions when same user exists in different locations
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

        return {
            "local_path": stored_path(dest_path, stored_base or output_dir),
            "source_path": path_str,
            "artifact_type": "cookies",
            "browser": "safari",
            "user": user,
            "md5": md5,
            "sha256": sha256,
            "size_bytes": len(content),
            **read.record(),
        }
