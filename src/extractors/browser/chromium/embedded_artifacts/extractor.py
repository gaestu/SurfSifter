"""
Chromium Embedded Artifacts Extractor.

Discovers and ingests artifacts from embedded Chromium/CEF/CefSharp
applications that are not covered by standard browser extractors.

Currently supported artifacts:

  * **debug.log** — Chromium internal log that contains JavaScript console
    source URLs, navigation events, and error context.

Architecture
------------
  Extraction:
    1. Discover embedded Chromium roots via ``_embedded_discovery``
    2. Find ``debug.log`` files near those roots via ``file_list``
    3. Copy matching files to the case workspace

  Ingestion:
    1. Parse each ``debug.log`` using ``_debuglog`` parser
    2. Extract unique URLs
    3. Insert into ``urls`` table with ``discovered_by = "embedded_debuglog"``
    4. Give each file its Browser Inventory row: how its ingestion ended
    5. Log the operation via ``process_log``

Forensic Value
--------------
  CefSharp/CEF debug.log may contain thousands of CONSOLE source URLs
  (JavaScript execution origins) that are unavailable from any other artifact.
  The timestamps embedded in the log format enable activity correlation.
"""

from __future__ import annotations

import hashlib
import json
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
from ...._shared.file_unit import file_unit
from ...._shared.file_list_discovery import (
    abort_on_discovery_error,
    discover_from_file_list,
    require_file_list,
    open_listed_partition,
    PartitionUnavailable,
    FileListDiscoveryResult,
    record_failed_copy,
    record_discovery_notes,
    record_skipped_partition,
)
from ...._shared.listed_file_read import read_listed_file
from ...._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from ...._shared.unread_parts import RowsNotRead
from .._embedded_discovery import (
    discover_embedded_roots,
    EmbeddedRoot,
    is_pattern_too_long,
    skipped_root_note,
)
from ._debuglog import parse_debuglog, extract_urls
from core.logging import get_logger
from core.output_paths import OutputNames
from core.database.helpers.sql_utils import escape_like
from core.database import (
    insert_browser_inventory,
    insert_urls,
    insert_process_log,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.chromium.embedded_artifacts")


class ChromiumEmbeddedArtifactsExtractor(BaseExtractor):
    """
    Extract artifacts from embedded Chromium/CEF/CefSharp applications.

    Currently handles ``debug.log`` — future artifacts (``settings.ini``,
    CefSharp preferences, etc.) can be added as new sub-parsers.
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("urls", "browser_cache_inventory")
    # The names it writes into discovered_by
    ingestion_discovered_by = ("chromium_embedded_artifacts", "embedded_debuglog")

    # ─────────────────────────────────────────────────────────────────
    # Metadata
    # ─────────────────────────────────────────────────────────────────

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="chromium_embedded_artifacts",
            display_name="Embedded Chromium Artifacts",
            description=(
                "Extract debug.log and related artifacts from embedded "
                "Chromium/CEF/CefSharp applications"
            ),
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    # ─────────────────────────────────────────────────────────────────
    # Capability checks
    # ─────────────────────────────────────────────────────────────────

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        if evidence_fs is None:
            return False, "No evidence filesystem mounted."
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found — run extraction first."
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        return (output_dir / "manifest.json").exists()

    # ─────────────────────────────────────────────────────────────────
    # UI widgets
    # ─────────────────────────────────────────────────────────────────

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        # No configuration needed — auto-discovers embedded roots.
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None,
    ) -> Path:
        return case_root / "evidences" / evidence_label / "chromium_embedded_artifacts"

    # ─────────────────────────────────────────────────────────────────
    # Extraction
    # ─────────────────────────────────────────────────────────────────

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        """Discover and copy embedded Chromium artifact files from evidence."""
        callbacks.on_step("Initialising embedded artifacts extraction")

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_conn = config.get("evidence_conn")

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest: Dict[str, Any] = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "files": [],
            "embedded_roots": [],
            "status": "ok",
            "notes": [],
        }

        # --- Discover embedded roots ---
        callbacks.on_step("Discovering embedded Chromium roots")

        # The file list is the only source (#91): without one the run ends
        # with an error
        try:
            count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "embedded Chromium roots", manifest, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
            )

        callbacks.on_log(f"file_list contains {count:,} records", "info")

        try:
            # Logs the number of roots, with a warning above the limit (#100)
            embedded_roots = discover_embedded_roots(
                evidence_conn, evidence_id, callbacks=callbacks
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "embedded Chromium roots", manifest, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
            )
        if not embedded_roots:
            callbacks.on_log("No embedded Chromium roots detected", "info")
            manifest["notes"].append("No embedded Chromium roots found")
            self._write_manifest(output_dir, manifest)
            return True  # not a failure — just nothing to do

        manifest["embedded_roots"] = [
            {
                "root_path": r.root_path,
                "partition_index": r.partition_index,
                "signals": r.signals,
                "signal_count": r.signal_count,
            }
            for r in embedded_roots
        ]
        # Root paths come from the evidence and can be very long (#109, #111)
        callbacks.on_log(
            "Embedded root paths: "
            + log_safe(", ".join(r.root_path for r in embedded_roots), EVIDENCE_TEXT_LIMIT),
            "info",
        )

        # --- Find debug.log files near embedded roots ---
        callbacks.on_step("Searching for debug.log files")

        root_path_patterns = []
        seen_patterns: set[str] = set()
        skipped_notes: List[str] = []
        for root in embedded_roots:
            norm = root.root_path.replace("\\", "/").rstrip("/")
            # CefSharp/CEF writes debug.log to the application working
            # directory which is often the *parent* of the browser data
            # root (e.g. /Application/debug.log when root is /Application/cache).
            parent = norm.rsplit("/", 1)[0] if "/" in norm else ""
            # The paths are matched literally: a % or _ in a folder name is
            # no wildcard (#109)
            root_patterns = [
                # Inside and one level below the root
                f"{escape_like(norm)}/debug.log",
                f"{escape_like(norm)}/%/debug.log",
            ]
            if parent:
                root_patterns.append(f"{escape_like(parent)}/debug.log")
            if any(is_pattern_too_long(pat) for pat in root_patterns):
                # A path too long for a query would fail the query for every
                # root; this root is left out and the run is partial (#109)
                note = skipped_root_note(root)
                LOGGER.warning(note)
                skipped_notes.append(note)
                continue
            for pat in root_patterns:
                if pat not in seen_patterns:
                    seen_patterns.add(pat)
                    root_path_patterns.append(pat)
        record_discovery_notes(manifest, callbacks, skipped_notes)

        if root_path_patterns:
            try:
                result = discover_from_file_list(
                    evidence_conn,
                    evidence_id,
                    filename_patterns=["debug.log"],
                    path_patterns=root_path_patterns,
                    exclude_deleted=True,
                    # Escaped literal paths: a * in a folder name is no glob
                    path_patterns_are_like=True,
                )
            except Exception as exc:
                return abort_on_discovery_error(
                    exc, "debug.log files", manifest, output_dir, callbacks,
                    extractor_name=self.metadata.name, evidence_id=evidence_id,
                )
        else:
            # Every root was left out. Without path patterns the query would
            # match every debug.log of the evidence.
            result = FileListDiscoveryResult()

        if result.is_empty:
            callbacks.on_log("No debug.log found near embedded roots", "info")
            manifest["notes"].append("No debug.log files found")
            self._write_manifest(output_dir, manifest)
            return True

        # --- Copy files from evidence ---
        all_matches = result.get_all_matches()
        callbacks.on_log(f"Found {len(all_matches)} debug.log file(s)", "info")
        callbacks.on_progress(0, len(all_matches), "Copying files")

        copied = 0
        # The names of the copies of this run: the hash in the name is of
        # the content and short, two files never share one copy
        output_names = OutputNames(output_dir, own_names=["manifest.json"])

        # Every file is read from the partition the file list gives for it;
        # the files of a partition that cannot be read are skipped, with one
        # record per partition (#79, #90, #111)
        skipped_by_partition: Dict[Optional[int], List[str]] = {}
        skip_reasons: Dict[Optional[int], str] = {}

        for idx, match in enumerate(all_matches):
            if callbacks.is_cancelled():
                manifest["status"] = "cancelled"
                manifest["notes"].append("Extraction cancelled by user")
                break

            callbacks.on_progress(idx + 1, len(all_matches), f"Copying {match.file_path}")

            partition_index = match.partition_index
            if partition_index in skip_reasons:
                skipped_by_partition[partition_index].append(match.file_path)
                continue

            try:
                with open_listed_partition(evidence_fs, partition_index) as fs:
                    try:
                        # By the metadata address of its row (#227)
                        read = read_listed_file(fs, match.file_path, match)
                        file_content = read.content

                        md5 = hashlib.md5(file_content).hexdigest()
                        sha256 = hashlib.sha256(file_content).hexdigest()

                        safe_name = f"debug_p{partition_index}_{md5[:8]}.log"
                        dest = output_names.unique(safe_name, match.file_path)
                        safe_name = dest.name
                        dest.write_bytes(file_content)
                    except Exception as exc:
                        LOGGER.warning("Failed to extract %s: %s", match.file_path, exc, exc_info=True)
                        manifest["files"].append({
                            "logical_path": match.file_path,
                            "partition_index": partition_index,
                            "copy_status": "error",
                            "error_message": str(exc),
                        })
                        record_failed_copy(manifest, callbacks, match.file_path, partition_index, exc)
                        continue
            except PartitionUnavailable as exc:
                skip_reasons[partition_index] = exc.reason
                skipped_by_partition[partition_index] = [match.file_path]
                continue

            manifest["files"].append({
                "logical_path": match.file_path,
                "extracted_path": stored_path(dest, output_dir),
                "filename": safe_name,
                "artifact_type": "debug_log",
                "partition_index": partition_index,
                "file_size_bytes": len(file_content),
                "md5": md5,
                "sha256": sha256,
                "copy_status": "ok",
                **read.record(),
            })
            copied += 1
            callbacks.on_log(
                f"Copied {match.file_path} ({len(file_content):,} bytes)", "info"
            )

        for skipped_partition, skipped_paths in skipped_by_partition.items():
            record_skipped_partition(
                manifest, callbacks, skipped_partition, skipped_paths,
                skip_reasons[skipped_partition], "debug.log file",
            )

        callbacks.on_log(f"Extraction complete: {copied} file(s) copied", "info")
        self._write_manifest(output_dir, manifest)
        return True

    # ─────────────────────────────────────────────────────────────────
    # Ingestion
    # ─────────────────────────────────────────────────────────────────

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, int]:
        """Parse extracted debug.log files and ingest URLs into the database."""
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"urls": 0}

        manifest = json.loads(manifest_path.read_text())
        run_id = manifest["run_id"]
        files = [f for f in manifest.get("files", []) if f.get("copy_status") == "ok"]

        if not files:
            callbacks.on_log("No successfully extracted files to ingest", "warning")
            return {"urls": 0}

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files((f.get("extracted_path") for f in files), output_dir)
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return {"urls": 0}

        callbacks.on_progress(0, len(files), "Parsing debug.log files")

        total_urls = 0
        total_entries = 0
        failed_files = 0

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                evidence_conn.rollback()
                return {"urls": 0}

            # The stored path is relative to the output folder; one of an
            # earlier version is absolute and is mapped to it (#174)
            extracted_path = resolve_stored_path(file_entry["extracted_path"], output_dir)
            logical_path = file_entry["logical_path"]
            partition_index = file_entry.get("partition_index")

            callbacks.on_progress(i + 1, len(files), f"Parsing {extracted_path.name}")

            if not extracted_path.exists():
                callbacks.on_log(
                    f"Extracted file missing: {extracted_path}", "warning"
                )
                callbacks.on_error("Extracted file missing", str(extracted_path))
                failed_files += 1
                continue

            inventory_id = None
            try:
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser="chromium_embedded",
                    artifact_type="debug_log",
                    run_id=run_id,
                    extracted_path=inventory_path(extracted_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest.get("extraction_timestamp_utc"),
                    logical_path=logical_path,
                    partition_index=partition_index,
                    file_size_bytes=file_entry.get("file_size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )

                before_first = RowsNotRead()
                entries = parse_debuglog(extracted_path, before_first=before_first)
                url_records = extract_urls(entries)
                total_entries += len(entries)

                callbacks.on_log(
                    f"{extracted_path.name}: {len(entries)} log entries, "
                    f"{len(url_records)} unique URLs",
                    "info",
                )

                # Build URL dicts for the urls table
                discovered_by = (
                    f"embedded_debuglog:{self.metadata.version}:{run_id}"
                )
                db_records = self._build_url_records(
                    url_records=url_records,
                    discovered_by=discovered_by,
                    run_id=run_id,
                    logical_path=logical_path,
                    partition_index=partition_index,
                )

                # A file that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    if db_records:
                        insert_urls(conn, evidence_id, db_records, run_id=run_id)
                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status="ok",
                        urls_parsed=len(db_records),
                        records_parsed=len(entries),
                        # A log can be cut off at its start: named, no fault
                        notes=(
                            f"{before_first.count} line(s) before the first log entry not read"
                            if before_first.count else None
                        ),
                    )
                total_urls += len(db_records)

            except Exception as exc:
                failed_files += 1
                error_msg = f"Failed to ingest {logical_path} (copy {extracted_path}): {exc}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                if inventory_id is not None:
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=str(exc),
                    )

        # Write process_log entry (forensic audit trail)
        try:
            insert_process_log(
                evidence_conn,
                evidence_id,
                tool_name=self.metadata.name,
                command_line=f"ingestion run_id={run_id}",
                finished_at=datetime.now(timezone.utc).isoformat(),
                exit_code=0,
                # The output folder, below the evidence folder (#174)
                output_path=output_dir.name,
                run_id=run_id,
                # A summary beside the row of the ingestion step; its count
                # is one of an ingestion (#168)
                extractor_name=f"{self.metadata.name}:ingest_summary",
                extractor_version=self.metadata.version,
                records_ingested=total_urls,
                metadata=json.dumps({
                    "log_entries_parsed": total_entries,
                    "unique_urls_ingested": total_urls,
                    "files_processed": len(files),
                    "files_failed": failed_files,
                }),
            )
        except Exception as exc:
            LOGGER.warning("Failed to write process_log: %s", exc)

        callbacks.on_log(
            f"Ingestion complete: {total_urls} URLs from {total_entries} log entries",
            "info",
        )
        return {"urls": total_urls, "failed_files": failed_files}

    # ─────────────────────────────────────────────────────────────────
    # Helpers
    # ─────────────────────────────────────────────────────────────────

    @staticmethod
    def _build_url_records(
        url_records: List[Dict[str, object]],
        discovered_by: str,
        run_id: str,
        logical_path: str,
        partition_index: Optional[int],
    ) -> List[Dict[str, Any]]:
        """Convert parsed URL dicts to urls-table records."""
        records: List[Dict[str, Any]] = []
        for rec in url_records:
            url = str(rec["url"])
            try:
                parsed = urlparse(url)
                domain = parsed.netloc or None
            except Exception:
                domain = None

            occurrence_count = int(rec.get("occurrence_count", 1))  # type: ignore[arg-type]
            notes_parts = [
                f"context={rec.get('source_context', '')}",
                f"severity={rec.get('severity', '')}",
                f"occurrences={occurrence_count}",
            ]
            first_seen_code = str(rec.get("first_seen", ""))
            last_seen_code = str(rec.get("last_seen", ""))
            if first_seen_code:
                notes_parts.append(f"first_seen_logtime={first_seen_code}")
            if last_seen_code:
                notes_parts.append(f"last_seen_logtime={last_seen_code}")

            records.append({
                "url": url,
                "domain": domain,
                "discovered_by": discovered_by,
                "run_id": run_id,
                "source_path": logical_path,
                "partition_index": partition_index,
                "notes": "; ".join(notes_parts),
            })
        return records

    @staticmethod
    def _write_manifest(output_dir: Path, manifest: Dict[str, Any]) -> None:
        manifest_path = output_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2, default=str))
