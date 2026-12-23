"""First-class Firefox browser configuration extractor."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from PySide6.QtWidgets import QWidget

from ...._shared.extraction_warnings import WARNINGS_PER_FILE, ExtractionWarningCollector
from ...._shared.file_list_discovery import (
    abort_on_discovery_error,
    PartitionUnavailable,
    discover_from_file_list,
    open_listed_partition,
    record_failed_copy,
    record_skipped_partition,
    require_file_list,
)
from ...._shared.file_unit import file_unit
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.unread_parts import UnreadParts
from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from .._patterns import (
    FIREFOX_BROWSERS,
)
from .._profile_search import ProfileSearch, find_profiles
from ._parser import parse_firefox_pref_file
from ._search_engines import parse_search_engines
from core.database import (
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from core.database.helpers.browser_config import insert_browser_configs
from core.database.helpers.sql_utils import bindable_record, bindable_value
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.firefox.config")

MAX_CONFIG_FILE_BYTES = 16 * 1024 * 1024

# File name -> file type, which is the config_type of its rows too
FILE_TYPES = {
    "prefs.js": "prefs_js",
    "user.js": "user_js",
    "search.json.mozlz4": "search_json",
}


class FirefoxConfigExtractor(BaseExtractor):
    """Extract curated Firefox prefs.js and user.js settings and the search engines of search.json.mozlz4."""

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("browser_config", "browser_cache_inventory", "extraction_warnings")

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="firefox_config",
            display_name="Firefox Browser Config",
            description=(
                "Extract curated Firefox browser configuration from prefs.js and user.js, "
                "and the default and added search engines"
            ),
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        if evidence_fs is None:
            return False, "No evidence filesystem mounted. Please mount E01 image first."
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found - run extraction first"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No options: a run searches every supported browser (#162)."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None,
    ) -> Path:
        return case_root / "evidences" / evidence_label / "firefox_config"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        callbacks.on_step("Initializing Firefox browser config extraction")

        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data: Dict[str, Any] = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_extraction_tool_version(),
            "e01_context": self._get_e01_context(evidence_fs),
            "multi_partition": True,
            "files": [],
            "status": "ok",
            "notes": [],
        }

        browsers_to_search = list(self.SUPPORTED_BROWSERS)

        # The file list is the only source for discovery (all partitions)
        callbacks.on_step("Scanning for Firefox config files")
        try:
            profiles = find_profiles(
                evidence_fs, evidence_conn, evidence_id, browsers_to_search, callbacks, manifest_data
            )
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn,
                evidence_id,
                browsers_to_search,
                callbacks,
                profiles=profiles,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "config files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        total_files = sum(len(files) for files in files_by_partition.values())
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=total_files)

        callbacks.on_log(f"Found {total_files} Firefox config file(s)")

        file_index = 0
        if total_files == 0:
            LOGGER.info("No Firefox config files found")
        else:
            callbacks.on_progress(0, total_files, "Copying Firefox config files")
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
            for partition_index in self._sorted_partitions(files_by_partition):
                files = self._sorted_file_entries(files_by_partition[partition_index])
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
                                file_index,
                                total_files,
                                f"Copying {file_info['browser']} {file_info['file_type']}",
                            )
                            extracted_file = self._extract_file(
                                partition_fs, file_info, output_dir, callbacks,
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
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [f["logical_path"] for f in files],
                        exc.reason, "config file",
                    )
                    file_index += len(files)

        if stats:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Writing manifest")
        manifest_path = output_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest_data, indent=2))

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
            "Firefox browser config extraction complete: %d files, status=%s",
            len(manifest_data["files"]),
            manifest_data["status"],
        )
        return manifest_data["status"] != "error"

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, int]:
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"
        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"records": 0, "config_records": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = self._sorted_file_entries(manifest_data.get("files", []))
        evidence_label = config.get("evidence_label", "")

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
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"records": 0, "config_records": 0}

        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
            limit_per_file=WARNINGS_PER_FILE,
        )

        total_records = 0
        failed_files = 0
        # Every file is parsed before the rows of the first one are written:
        # the note on user.js needs both files of a profile
        parsed_files: List[Tuple[Dict[str, Any], Path, Union[List[Dict[str, Any]], Exception], UnreadParts]] = []
        callbacks.on_progress(0, len(files), "Parsing Firefox config files")
        try:
            for index, file_entry in enumerate(files):
                if callbacks.is_cancelled():
                    break

                callbacks.on_progress(
                    index + 1,
                    len(files),
                    f"Parsing {file_entry.get('browser', 'firefox')} {file_entry.get('file_type', 'config')}",
                )

                if file_entry.get("copy_status") == "error":
                    callbacks.on_log(
                        f"Skipping failed extraction: {file_entry.get('error_message', 'unknown')}",
                        "warning",
                    )
                    continue

                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                extracted_path = resolve_stored_path(file_entry["extracted_path"], output_dir)
                unread = UnreadParts("Firefox Browser Config", file_entry["logical_path"], extracted_path)
                parsed: Union[List[Dict[str, Any]], Exception]
                try:
                    self._validate_config_file_size(extracted_path, file_entry)
                    parsed = self._parse_file(extracted_path, file_entry, run_id, warning_collector, unread)
                    # A file of which something was not read and that gave no
                    # row is one that could not be ingested (#233)
                    unread.raise_if_nothing(parsed)
                except Exception as exc:
                    parsed = exc
                    warning_collector.add_file_corrupt(
                        filename=file_entry["logical_path"],
                        error=str(exc),
                        artifact_type=file_entry.get("file_type"),
                    )
                parsed_files.append((file_entry, extracted_path, parsed, unread))

            self._annotate_user_js_overrides(
                [record for _, _, parsed, _ in parsed_files if isinstance(parsed, list) for record in parsed]
            )
            for file_entry, extracted_path, parsed, unread in parsed_files:
                if callbacks.is_cancelled():
                    break
                written = self._write_file(
                    evidence_conn, evidence_id, output_dir, manifest_data,
                    file_entry, extracted_path, parsed, unread, callbacks,
                )
                total_records += written or 0
                if written is None or unread:
                    failed_files += 1
        finally:
            warning_collector.flush_to_database(evidence_conn)

        evidence_conn.commit()

        if stats:
            stats.report_ingested(
                evidence_id,
                self.metadata.name,
                records=total_records,
                config_records=total_records,
            )
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            stats.finish_run(evidence_id, self.metadata.name, status="partial" if failed_files else "success")

        # The ingestion frame ends a run with failed files "partial"
        return {"records": total_records, "config_records": total_records, "failed_files": failed_files}

    def _write_file(
        self,
        evidence_conn,
        evidence_id: int,
        output_dir: Path,
        manifest_data: Dict[str, Any],
        file_entry: Dict[str, Any],
        extracted_path: Path,
        parsed: Union[List[Dict[str, Any]], Exception],
        unread: UnreadParts,
        callbacks: ExtractorCallbacks,
    ) -> Optional[int]:
        """Write the rows of one file, all or none, and its inventory row.
        Returns the number of rows; None: the file could not be ingested."""
        inventory_id = insert_browser_inventory(
            evidence_conn,
            evidence_id=evidence_id,
            browser=file_entry["browser"],
            artifact_type="config",
            run_id=manifest_data["run_id"],
            extracted_path=inventory_path(extracted_path, output_dir),
            extraction_status="ok",
            extraction_timestamp_utc=manifest_data["extraction_timestamp_utc"],
            logical_path=file_entry["logical_path"],
            profile=file_entry.get("profile"),
            partition_index=file_entry.get("partition_index"),
            fs_type=file_entry.get("fs_type"),
            forensic_path=file_entry.get("forensic_path"),
            extraction_tool=manifest_data.get("extraction_tool"),
            file_size_bytes=file_entry.get("file_size_bytes"),
            file_md5=file_entry.get("md5"),
            file_sha256=file_entry.get("sha256"),
        )
        try:
            if isinstance(parsed, Exception):
                raise parsed
            unread.report(callbacks, LOGGER)
            with file_unit(evidence_conn) as unit_conn:
                count = insert_browser_configs(unit_conn, evidence_id, map(bindable_record, parsed))
                # A file read in part is not "ok" (#233)
                update_inventory_ingestion_status(
                    unit_conn,
                    inventory_id=inventory_id,
                    status=unread.status,
                    records_parsed=count,
                    notes=unread.note,
                )
        except Exception as exc:
            error_msg = f"Failed to ingest {file_entry['logical_path']} (copy {file_entry['extracted_path']}): {exc}"
            LOGGER.error(error_msg, exc_info=True)
            callbacks.on_error(error_msg, "")
            update_inventory_ingestion_status(
                evidence_conn,
                inventory_id=inventory_id,
                status="error",
                notes=bindable_value(str(exc)),
            )
            return None
        return count

    @staticmethod
    def _parse_file(
        extracted_path: Path,
        file_entry: Dict[str, Any],
        run_id: str,
        warning_collector: ExtractionWarningCollector,
        unread: UnreadParts,
    ) -> List[Dict[str, Any]]:
        """The rows of one copied file; raises if it cannot be read. What of it
        cannot be read is added to ``unread``."""
        file_type = file_entry.get("file_type", "prefs_js")
        provenance = {
            "browser": file_entry.get("browser", "firefox"),
            "profile": file_entry.get("profile") or "Default",
            "source_path": file_entry["logical_path"],
            "run_id": run_id,
            "config_type": file_type,
            "partition_index": file_entry.get("partition_index"),
            "fs_type": file_entry.get("fs_type"),
            "logical_path": file_entry.get("logical_path"),
            "forensic_path": file_entry.get("forensic_path"),
        }
        if file_type == "search_json":
            return parse_search_engines(extracted_path.read_bytes(), unread=unread, **provenance)
        return parse_firefox_pref_file(
            extracted_path.read_text(encoding="utf-8", errors="replace"),
            warning_collector=warning_collector,
            unread=unread,
            **provenance,
        )

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        profiles: Optional[ProfileSearch] = None,
    ) -> Dict[Optional[int], List[Dict[str, Any]]]:
        count = require_file_list(evidence_conn, evidence_id)

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")
        files_by_partition: Dict[Optional[int], List[Dict[str, Any]]] = {}
        seen: set[tuple[Optional[int], str]] = set()

        # The config files at any depth below the profile roots of the
        # browsers searched, the root at the start of a folder name (#195)
        profiles = profiles or ProfileSearch(browsers)
        path_patterns = profiles.like_patterns()
        if not path_patterns:
            # Never reached with the browsers of the family; an empty list
            # would mean no path filter at all
            return files_by_partition

        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=list(FILE_TYPES),
            path_patterns=path_patterns,
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        callbacks.on_log(
            f"config discovery: {result.total_matches} files across "
            f"{len(result.partitions_with_matches)} partition(s)",
            "info",
        )

        for partition in self._sorted_partitions(result.matches_by_partition):
            matches = sorted(
                result.matches_by_partition[partition],
                key=lambda match: (match.file_path, match.inode or 0),
            )
            for match in matches:
                key = (partition, match.file_path)
                if key in seen:
                    continue
                seen.add(key)

                file_type = self._classify_file_type(match.file_path)
                if file_type is None:
                    continue

                browser = profiles.browser_of(match.file_path, match.partition_index)
                if browser and browser not in browsers:
                    continue

                browser = browser or "firefox"
                profile = profiles.profile_of(match.file_path, match.partition_index)
                display_name = FIREFOX_BROWSERS.get(browser, {}).get("display_name", "Mozilla Firefox")

                files_by_partition.setdefault(partition, []).append({
                    "logical_path": match.file_path,
                    "browser": browser,
                    "profile": profile or "Default",
                    "file_type": file_type,
                    "artifact_type": "config",
                    "partition_index": partition,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    "forensic_path": self._build_forensic_path(partition, match.file_path),
                    "display_name": display_name,
                    **listed_row(match),
                })

        return files_by_partition

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict[str, Any],
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
    ) -> Dict[str, Any]:
        # output_names holds the names given in this run: a second file that
        # would get the same name (the hash is short) gets a numbered copy
        source_path = file_info["logical_path"]
        browser = file_info.get("browser") or "firefox"
        profile = file_info.get("profile") or "Default"
        file_type = file_info.get("file_type") or "prefs_js"
        partition_index = file_info.get("partition_index")
        if partition_index is None:
            partition_index = getattr(evidence_fs, "partition_index", 0) or 0

        fs_type = file_info.get("fs_type") or getattr(evidence_fs, "fs_type", None)
        forensic_path = file_info.get("forensic_path") or self._build_forensic_path(partition_index, source_path)

        declared_size = self._coerce_size(file_info.get("size_bytes") or file_info.get("file_size_bytes"))
        if declared_size is not None and declared_size > MAX_CONFIG_FILE_BYTES:
            message = f"Config file exceeds {MAX_CONFIG_FILE_BYTES} byte safety limit"
            callbacks.on_log(f"Skipping {source_path}: {message}", "warning")
            return self._build_failed_file_entry(
                file_info,
                browser=browser,
                profile=file_info.get("profile"),
                file_type=file_type,
                source_path=source_path,
                partition_index=partition_index,
                fs_type=fs_type,
                forensic_path=forensic_path,
                error_message=message,
                size_bytes=declared_size,
            )

        try:
            safe_profile = re.sub(r"[^A-Za-z0-9_-]", "_", str(profile))[:40] or "Default"
            path_hash = hashlib.sha256(source_path.encode("utf-8")).hexdigest()[:10]
            suffix = ".mozlz4" if file_type == "search_json" else ".js"
            filename = f"{browser}_{safe_profile}_p{partition_index}_{path_hash}_{file_type}{suffix}"
            if output_names is None:
                output_names = OutputNames(output_dir, own_names=["manifest.json"])
            dest_path = output_names.unique(safe_name(filename, 200), source_path)

            callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")
            read = read_listed_file(evidence_fs, source_path, file_info)
            file_content = read.content
            dest_path.write_bytes(file_content)

            return {
                "copy_status": "ok",
                "size_bytes": len(file_content),
                "file_size_bytes": len(file_content),
                "md5": hashlib.md5(file_content).hexdigest(),
                "sha256": hashlib.sha256(file_content).hexdigest(),
                "extracted_path": stored_path(dest_path, output_dir),
                "browser": browser,
                "profile": file_info.get("profile"),
                "file_type": file_type,
                "logical_path": source_path,
                "artifact_type": "config",
                "partition_index": partition_index,
                "fs_type": fs_type,
                "forensic_path": forensic_path,
                **read.record(),
            }
        except Exception as exc:
            callbacks.on_log(f"Failed to extract {source_path}: {exc}", "error")
            return self._build_failed_file_entry(
                file_info,
                browser=browser,
                profile=file_info.get("profile"),
                file_type=file_type,
                source_path=source_path,
                partition_index=partition_index,
                fs_type=fs_type,
                forensic_path=forensic_path,
                error_message=str(exc),
            )

    @staticmethod
    def _annotate_user_js_overrides(records: List[Dict[str, Any]]) -> None:
        # Only the two preference files: user.js changes nothing in the search engines
        records = [record for record in records if record.get("config_type") in ("prefs_js", "user_js")]
        overlap_keys: set[tuple[str, str, str]] = set()

        grouped: Dict[tuple[str, str, str], set[str]] = {}
        for record in records:
            key = (
                record.get("browser") or "firefox",
                record.get("profile") or "Default",
                record.get("config_key") or "",
            )
            grouped.setdefault(key, set()).add(record.get("config_type") or "")

        for key, source_types in grouped.items():
            if "prefs_js" in source_types and "user_js" in source_types:
                overlap_keys.add(key)

        for record in records:
            key = (
                record.get("browser") or "firefox",
                record.get("profile") or "Default",
                record.get("config_key") or "",
            )
            if key not in overlap_keys:
                continue

            override_note = "present in prefs.js and user.js; user.js may override on startup"
            existing = record.get("notes")
            record["notes"] = override_note if not existing else f"{existing}; {override_note}"

    @staticmethod
    def _classify_file_type(path: str) -> Optional[str]:
        filename = path.replace("\\", "/").rsplit("/", 1)[-1].lower()
        return FILE_TYPES.get(filename)

    @staticmethod
    def _sorted_partitions(mapping) -> List[Optional[int]]:
        return sorted(mapping.keys(), key=lambda value: (-1 if value is None else value))

    @staticmethod
    def _sorted_file_entries(files: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        return sorted(
            files,
            key=lambda item: (
                -1 if item.get("partition_index") is None else item.get("partition_index"),
                item.get("logical_path") or "",
                item.get("file_type") or "",
                item.get("inode") or 0,
            ),
        )

    @staticmethod
    def _build_forensic_path(partition_index: Optional[int], logical_path: Optional[str]) -> Optional[str]:
        if not logical_path:
            return None
        partition = 0 if partition_index is None else partition_index
        return f"p{partition}:{logical_path}"

    @staticmethod
    def _coerce_size(value: Any) -> Optional[int]:
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def _validate_config_file_size(self, extracted_path: Path, file_entry: Dict[str, Any]) -> None:
        declared_size = self._coerce_size(file_entry.get("file_size_bytes") or file_entry.get("size_bytes"))
        if declared_size is not None and declared_size > MAX_CONFIG_FILE_BYTES:
            raise ValueError(f"Config file exceeds {MAX_CONFIG_FILE_BYTES} byte safety limit")

        actual_size = extracted_path.stat().st_size
        if actual_size > MAX_CONFIG_FILE_BYTES:
            raise ValueError(f"Copied config file exceeds {MAX_CONFIG_FILE_BYTES} byte safety limit")

    def _build_failed_file_entry(
        self,
        file_info: Dict[str, Any],
        *,
        browser: str,
        profile: Optional[str],
        file_type: str,
        source_path: str,
        partition_index: Optional[int],
        fs_type: Optional[str],
        forensic_path: Optional[str],
        error_message: str,
        size_bytes: int = 0,
    ) -> Dict[str, Any]:
        return {
            "copy_status": "error",
            "size_bytes": size_bytes,
            "file_size_bytes": size_bytes,
            "md5": None,
            "sha256": None,
            "extracted_path": None,
            "browser": browser,
            "profile": profile,
            "file_type": file_type,
            "logical_path": source_path,
            "artifact_type": "config",
            "partition_index": partition_index,
            "fs_type": fs_type,
            "forensic_path": forensic_path,
            "error": error_message,
            "error_message": error_message,
            "inode": file_info.get("inode"),
        }

    def _get_e01_context(self, evidence_fs) -> dict:
        try:
            source_path = getattr(evidence_fs, "source_path", None)
            if source_path is not None and not isinstance(source_path, (str, Path)):
                source_path = None

            fs_type = getattr(evidence_fs, "fs_type", "unknown")
            if not isinstance(fs_type, str):
                fs_type = "unknown"

            return {"image_path": str(source_path) if source_path else None, "fs_type": fs_type}
        except Exception:
            return {"image_path": None, "fs_type": "unknown"}

    def _get_extraction_tool_version(self) -> str:
        try:
            import pytsk3

            pytsk_version = pytsk3.TSK_VERSION_STR
        except ImportError:
            pytsk_version = "unknown"

        return f"pytsk3:{pytsk_version}"
