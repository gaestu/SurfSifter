"""
macOS Plist System Extractor

Extracts macOS system artifacts from property list (plist) files of every
partition of the evidence.  Supports both XML and binary plist formats via
the stdlib ``plistlib`` module.

Extraction phase:
    Find the known plist paths in the file list on every partition, copy
    each file from its partition to the case workspace
    (``plists/p<partition>/...``), and write ``manifest.json``.

Ingestion phase:
    Parse the copied plists (and the QuarantineEventsV2 SQLite DB),
    extract OS indicators, and insert them into the ``os_indicators`` table.
"""
from __future__ import annotations

import json
import plistlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from PySide6.QtWidgets import QWidget

from ...base import BaseExtractor, ExtractorMetadata
from ...callbacks import ExtractorCallbacks
from ..._shared.extracted_paths import (
    missing_files,
    report_missing_files,
    resolve_stored_path
)
from ..._shared.file_list_discovery import (
    abort_extraction,
    abort_on_discovery_error,
    discover_root_globs,
    require_file_list,
)
from ..._shared.listed_file_copy import copy_listed_files, safe_name
from ..._shared.listed_file_read import listed_row, read_record_of
from ..._shared.sqlite_companions import companion_stored_paths
from core.logging import get_logger
from core.statistics_collector import StatisticsCollector
from ..._shared.run_id import run_id_for

LOGGER = get_logger("extractors.system.macos_plist")


# ---------------------------------------------------------------------------
# Search patterns for macOS plist files
# ---------------------------------------------------------------------------

# Each entry is (glob_pattern, parser_function_name)
# The parser name is used during ingestion to dispatch to the correct parser.
PLIST_SEARCH_PATTERNS: List[tuple[str, str]] = [
    # System config
    ("System/Library/CoreServices/SystemVersion.plist", "system_version"),
    ("Library/Preferences/com.apple.SystemProfiler.plist", "system_profiler"),
    ("Library/Preferences/SystemConfiguration/preferences.plist", "network_config"),
    ("Library/Preferences/.GlobalPreferences.plist", "global_preferences"),
    # Installed applications
    ("Applications/*/Contents/Info.plist", "app_info_plist"),
    ("var/db/receipts/*.plist", "install_receipt"),
    # Application execution
    ("Users/*/Library/Preferences/com.apple.LaunchServices.plist", "launch_services"),
    # User activity
    ("Users/*/Library/Preferences/com.apple.recentitems.plist", "recent_items"),
    ("Users/*/Library/Preferences/com.apple.finder.plist", "finder_preferences"),
    ("Users/*/Library/Preferences/com.apple.Spotlight.plist", "spotlight_preferences"),
    # Quarantine (SQLite, not plist — handled separately during ingestion)
    (
        "Users/*/Library/Preferences/com.apple.LaunchServices.QuarantineEventsV2",
        "quarantine_events",
    ),
    # Default browser detection
    (
        "Users/*/Library/Preferences/com.apple.LaunchServices/com.apple.launchservices.secure.plist",
        "default_browser",
    ),
]


def plist_output_path(source_path: str, partition_index: Optional[int]) -> str:
    """
    Path of the copy of a plist below the ``plists`` folder:
    ``p{partition}/<path in the evidence>``.

    The same path occurs on several partitions, so the partition is the first
    folder. Every part of the evidence path becomes one folder or file name
    (``safe_name``): a part such as ``..`` cannot leave the output folder.
    """
    parts = [
        safe_name(part, max_bytes=200)
        for part in source_path.replace("\\", "/").split("/")
        if part
    ]
    return "/".join([f"p{partition_index}", *parts])


def _manifest_entry(entry: Dict[str, Any]) -> Dict[str, Any]:
    """
    Manifest entry of a plist file. ``local_path`` is relative to the
    ``plists`` folder; a file that could not be copied has none. A copied
    file has how it was read (``read_by``, and ``stored_as`` for a file that
    was stored compressed, #227).
    """
    result = {
        "original_path": entry["logical_path"],
        "logical_path": entry["logical_path"],
        "partition_index": entry.get("partition_index"),
        "inode": entry.get("inode"),
        "parser": entry.get("parser"),
        "artifact_type": "macOS plist",
        "copy_status": entry.get("copy_status"),
    }
    if entry.get("copy_status") == "ok":
        result.update({
            "local_path": entry["local_filename"][len("plists/"):],
            "local_filename": entry["local_filename"],
            "size": entry.get("size_bytes"),
            "size_bytes": entry.get("size_bytes"),
            "md5": entry.get("md5"),
            "sha256": entry.get("sha256"),
        })
        result.update(read_record_of(entry))
        if "companion_files" in entry:
            # Stored relative to the output folder, not the plists folder
            result["companion_files"] = entry["companion_files"]
    else:
        result["error_message"] = entry.get("error_message")
        result["error"] = entry.get("error_message")
    return result


class SystemMacosPlistExtractor(BaseExtractor):
    """
    Extract macOS system artifacts from property list (plist) files.

    Features:
    - Finds system, application, and user plist files through the file list,
      on every partition
    - Copies files to case workspace for reproducible analysis
    - Parses both XML and binary plists via stdlib ``plistlib``
    - Handles QuarantineEventsV2 SQLite database
    - Forensic provenance tracking via ``os_indicators.provenance = 'macos_plist'``
    - StatisticsCollector integration
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("os_indicators",)
    # A finding without a date of its own gets the time of the ingestion:
    # not compared when a tag looks for the equal new row
    ingestion_not_compared = {"os_indicators": ("detected_at_utc",)}

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="system_macos_plist",
            display_name="macOS Plist Reader",
            description="Extract macOS system artifacts from property list (plist) files",
            category="system",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    # ------------------------------------------------------------------
    # Capability checks
    # ------------------------------------------------------------------

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """plistlib is stdlib — always available."""
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        return (output_dir / "manifest.json").exists()

    # ------------------------------------------------------------------
    # UI widgets
    # ------------------------------------------------------------------

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No options: every known plist path is searched."""
        return None

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        return case_root / "evidences" / evidence_label / "macos_plist"

    # ------------------------------------------------------------------
    # Extraction
    # ------------------------------------------------------------------

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        """
        Copy the known plist files of every partition to the case workspace.

        The files are found through the file list and each one is read from
        the partition the file list gives for it (#93). Without a file list
        the run ends with an error and nothing is searched (#91).
        """
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")
        run_id = run_id_for(config)

        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        callbacks.on_step("Starting macOS plist extraction")

        output_dir.mkdir(parents=True, exist_ok=True)
        plists_dir = output_dir / "plists"
        plists_dir.mkdir(parents=True, exist_ok=True)

        manifest: Dict[str, Any] = {
            "run_id": run_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "extractor": "macos_plist",
            "version": self.metadata.version,
            "status": "ok",
            "notes": [],
            "patterns_scanned": [p[0] for p in PLIST_SEARCH_PATTERNS],
            "files": [],
        }

        try:
            callbacks.on_step("Finding plist files in the file list")
            count = require_file_list(evidence_conn, evidence_id)
            callbacks.on_log(f"Using file_list for discovery ({count} files indexed)", "info")
            found = discover_root_globs(
                evidence_conn, evidence_id, [p[0] for p in PLIST_SEARCH_PATTERNS]
            )
        except Exception as exc:
            # No file list, a file list query failed, or another error of the
            # discovery: no filesystem search in its place (#91, #97, #153)
            return abort_on_discovery_error(
                exc, "plist files", manifest, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        try:
            parser_by_pattern = dict(PLIST_SEARCH_PATTERNS)
            plists: List[Dict[str, Any]] = []
            for pattern, match in found:
                plists.append({
                    "logical_path": match.file_path,
                    "partition_index": match.partition_index,
                    "inode": match.inode,
                    "parser": parser_by_pattern[pattern],
                    "local_filename": "plists/" + plist_output_path(
                        match.file_path, match.partition_index
                    ),
                    # Read by the metadata address of its row (#227)
                    **listed_row(match),
                })

            cancelled = False
            if not plists and callbacks.is_cancelled():
                # A cancel while the file list was searched (#190); with
                # files found, the copy loop sees it before the first one
                manifest["status"] = "cancelled"
                manifest["notes"].append("Extraction cancelled by user")
                callbacks.on_log("Cancelled by user", "warning")
            elif not plists:
                manifest["status"] = "skipped"
                manifest["notes"].append("No macOS plist files found in the file list")
                callbacks.on_log("No macOS plist files found in the file list", "info")
            else:
                partitions = sorted({plist["partition_index"] for plist in plists})
                callbacks.on_log(
                    f"Found {len(plists)} plist files on partition(s) "
                    f"{', '.join(str(p) for p in partitions)}",
                    "info",
                )
                entries, cancelled = copy_listed_files(
                    evidence_fs, plists, output_dir, manifest, callbacks,
                    artifact="plist file",
                    # QuarantineEventsV2 is SQLite: its journal files go
                    # beside the copy (#151)
                    is_sqlite=lambda plist: plist["parser"] == "quarantine_events",
                    evidence_conn=evidence_conn,
                    evidence_id=evidence_id,
                )
                manifest["files"] = [_manifest_entry(entry) for entry in entries]
                if cancelled:
                    manifest["status"] = "cancelled"
                    manifest["notes"].append("Extraction cancelled by user")
                    callbacks.on_log("Cancelled by user", "warning")

            (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))

            copied = sum(1 for f in manifest["files"] if f.get("copy_status") == "ok")
            failed = sum(1 for f in manifest["files"] if f.get("copy_status") == "error")

            # Record extracted files for audit
            try:
                from extractors._shared.extracted_files_audit import record_browser_files
                record_browser_files(
                    evidence_conn=evidence_conn,
                    evidence_id=evidence_id,
                    run_id=run_id,
                    extractor_name=self.metadata.name,
                    extractor_version=self.metadata.version,
                    manifest_data=manifest,
                    callbacks=callbacks,
                )
            except Exception as e:
                LOGGER.warning("Failed to record extracted files audit: %s", e)

            status = manifest["status"]
            if stats:
                stats.report_discovered(evidence_id, self.metadata.name, plists=copied)
                if failed:
                    stats.report_failed(evidence_id, self.metadata.name, plists=failed)
                stats.finish_run(
                    evidence_id, self.metadata.name,
                    "success" if status in ("ok", "skipped") else status,
                )

        except Exception as e:
            LOGGER.exception("macOS plist extraction failed")
            return abort_extraction(
                manifest, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                error="macOS plist extraction failed",
                message=f"macOS plist extraction failed: {e}",
                collector=stats,
            )

        callbacks.on_step(f"macOS plist extraction complete: {copied} files copied")
        LOGGER.info(
            "macOS plist extraction complete (run_id=%s, files=%d, status=%s)",
            run_id, copied, status,
        )
        # A cancelled run is recorded in the manifest; its output is not
        # reused or ingested (#96)
        return True

    # ------------------------------------------------------------------
    # Ingestion
    # ------------------------------------------------------------------

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        from .parsers import (
            parse_system_version,
            parse_system_profiler,
            parse_global_preferences,
            parse_network_config,
            parse_app_info_plist,
            parse_install_receipt,
            parse_launch_services,
            parse_recent_items,
            parse_finder_preferences,
            parse_spotlight_preferences,
            parse_quarantine_events,
            parse_default_browser,
        )

        evidence_label = config.get("evidence_label", "")

        stats = StatisticsCollector.instance()
        callbacks.on_step("Starting macOS plist ingestion")

        # Read manifest
        manifest_path = output_dir / "manifest.json"
        if not manifest_path.exists():
            if stats:
                stats.finish_run(evidence_id, self.metadata.name, "error")
            callbacks.on_error("No manifest.json found")
            return False

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id") or run_id_for(config)

        # A file the manifest names and that is not there stops the run
        # and the rows of the earlier ingestion stay (#174). ``local_path``
        # is relative to the plists folder of the output folder.
        missing = missing_files(
            (
                entry.get("local_path")
                for entry in manifest_data.get("files", [])
                if entry.get("copy_status", "ok") == "ok"
            ),
            output_dir / "plists",
        ) + missing_files(companion_stored_paths(manifest_data.get("files", [])), output_dir)
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return False

        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Parser dispatch table
        parser_map = {
            "system_version": parse_system_version,
            "system_profiler": parse_system_profiler,
            "global_preferences": parse_global_preferences,
            "network_config": parse_network_config,
            "app_info_plist": parse_app_info_plist,
            "install_receipt": parse_install_receipt,
            "launch_services": parse_launch_services,
            "recent_items": parse_recent_items,
            "finder_preferences": parse_finder_preferences,
            "spotlight_preferences": parse_spotlight_preferences,
            # quarantine_events handled separately (SQLite, not plist)
            "default_browser": parse_default_browser,
        }

        files_list = manifest_data.get("files", [])
        plists_dir = output_dir / "plists"
        all_records: List[Dict[str, Any]] = []
        errors = 0

        try:
            for idx, file_info in enumerate(files_list, 1):
                if callbacks.is_cancelled():
                    callbacks.on_log("Cancelled by user", "warning")
                    if stats:
                        stats.finish_run(evidence_id, self.metadata.name, "cancelled")
                    return False

                local_rel = file_info.get("local_path", "")
                if not local_rel or file_info.get("copy_status", "ok") != "ok":
                    # A file that could not be copied (it is listed in the
                    # manifest with its error)
                    continue
                parser_name = file_info.get("parser", "")
                original_path = file_info.get("original_path", local_rel)
                # Partition the plist was read from; None in a manifest
                # written before the partition was recorded (#93)
                partition_index = file_info.get("partition_index")
                # Relative to the plists folder; an absolute path is mapped
                # to it as well (#174)
                local_path = resolve_stored_path(local_rel, plists_dir)

                callbacks.on_progress(idx, len(files_list), f"Parsing: {Path(local_rel).name}")

                if not local_path.exists():
                    LOGGER.warning("File not found: %s", local_path)
                    callbacks.on_error("Plist file not found", str(local_rel))
                    errors += 1
                    continue

                # Quarantine events are SQLite — special handling
                if parser_name == "quarantine_events":
                    try:
                        records = parse_quarantine_events(str(local_path), original_path, run_id)
                        for record in records:
                            record["partition_index"] = partition_index
                        all_records.extend(records)
                        callbacks.on_log(
                            f"Parsed quarantine DB: {len(records)} events", "info"
                        )
                    except Exception as e:
                        LOGGER.error("Error parsing quarantine DB %s: %s", local_path, e)
                        callbacks.on_error("Error parsing quarantine DB", f"{local_rel}: {e}")
                        errors += 1
                    continue

                # Normal plist parsing
                parser_func = parser_map.get(parser_name)
                if not parser_func:
                    LOGGER.warning("Unknown parser %s for %s", parser_name, local_rel)
                    callbacks.on_error("Unknown plist parser", f"{parser_name} for {local_rel}")
                    errors += 1
                    continue

                try:
                    raw_data = local_path.read_bytes()
                    plist_data = plistlib.loads(raw_data)
                except Exception as e:
                    LOGGER.error("Failed to parse plist %s: %s", local_path, e)
                    callbacks.on_error("Failed to parse plist", f"{local_rel}: {e}")
                    errors += 1
                    continue

                try:
                    records = parser_func(plist_data, original_path, run_id)
                    for record in records:
                        record["partition_index"] = partition_index
                    all_records.extend(records)
                    if records:
                        callbacks.on_log(
                            f"Parsed {Path(local_rel).name}: {len(records)} indicators", "info"
                        )
                except Exception as e:
                    LOGGER.error("Error in parser %s for %s: %s", parser_name, local_rel, e)
                    callbacks.on_error("Plist parser error", f"{local_rel}: {e}")
                    errors += 1

            # Batch insert
            inserted = 0
            if all_records:
                try:
                    from core.database import insert_os_indicators
                    insert_os_indicators(evidence_conn, evidence_id, all_records)
                    inserted = len(all_records)
                    callbacks.on_step(f"Inserted {inserted} macOS indicators")
                except Exception as e:
                    LOGGER.exception("Failed to insert macOS plist indicators: %s", e)
                    callbacks.on_error(f"Database insert failed: {e}")
                    errors += len(all_records)
            else:
                callbacks.on_log("No indicators extracted from plist files", "warning")

            # Write ingestion summary
            summary = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "run_id": run_id,
                "files_processed": len(files_list),
                "indicators_inserted": inserted,
                "errors": errors,
            }
            try:
                (output_dir / "ingestion_macos_plist.json").write_text(
                    json.dumps(summary, indent=2)
                )
            except Exception as e:
                LOGGER.error("Failed to save ingestion summary: %s", e)

            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, indicators=inserted)
                if errors > 0:
                    stats.report_failed(evidence_id, self.metadata.name, indicators=errors)
                status = "ok" if errors == 0 else "partial"
                stats.finish_run(evidence_id, self.metadata.name, status)

        except Exception as e:
            if stats:
                stats.finish_run(evidence_id, self.metadata.name, "error")
            callbacks.on_error(f"macOS plist ingestion failed: {e}")
            LOGGER.exception("macOS plist ingestion failed")
            return False

        callbacks.on_step(f"Ingested {inserted} indicators ({errors} errors)")
        LOGGER.info("macOS plist ingestion complete (inserted=%d, errors=%d)", inserted, errors)
        return True

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

