"""
Firefox Profiles extractor: the profiles, the installations and the containers
of Firefox, Tor Browser and the Firefox forks (#6, #4).

- ``profiles.ini``, ``installs.ini``: which profiles there are, where they are,
  which one is the default of which installation;
- ``compatibility.ini``: the version of Firefox that used a profile last;
- ``containers.json``: the containers of a profile (Personal, Work, …), whose
  numbers the cookies, tabs and site data of the profile have.

The folder of every profile is looked up in the file list at extraction and
written into the manifest; the ingestion takes it from there. The other
Firefox extractors read ``profiles.ini`` themselves (``_profile_search.py``).
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from PySide6.QtWidgets import QWidget

from core.database import insert_browser_inventory, update_inventory_ingestion_status
from core.database.helpers.firefox_profiles import (
    insert_firefox_containers,
    insert_firefox_installs,
    insert_firefox_profiles,
)
from core.database.helpers.sql_utils import bindable_value
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.statistics_collector import StatisticsCollector

from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ...._shared.extraction_warnings import (
    CATEGORY_INI,
    CATEGORY_JSON,
    SEVERITY_INFO,
    SEVERITY_WARNING,
    WARNING_TYPE_FILE_CORRUPT,
    WARNING_TYPE_INI_UNKNOWN_KEY,
    WARNING_TYPE_JSON_TYPE_MISMATCH,
    WARNING_TYPE_JSON_UNKNOWN_KEY,
    WARNING_TYPE_PROFILE_ENCRYPTED,
    WARNING_TYPE_PROFILE_NOT_FOUND,
    WARNINGS_PER_FILE,
    ExtractionWarningCollector,
)
from ...._shared.file_list_discovery import (
    FileListMatch,
    PartitionUnavailable,
    abort_on_discovery_error,
    discover_from_file_list,
    open_listed_partition,
    record_failed_copy,
    record_skipped_partition,
    require_file_list,
)
from ...._shared.file_unit import file_unit
from ...._shared.listed_file_read import listed_row
from ...._shared.run_id import run_id_for
from ...._shared.unread_parts import UnreadParts
from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from .._patterns import FIREFOX_BROWSERS
from .._profiles_ini import MAX_INI_BYTES
from .._profile_search import (
    NOT_SEARCHED_TEXTS,
    PROFILES_INI,
    STATE_DEFAULT,
    STATE_UNRESOLVED,
    ProfileSearch,
    browser_of_ini,
    find_ini_files,
    read_profiles_ini_files,
    read_small_file,
    record_custom_profiles,
    record_unread_notes,
    resolve_profiles,
)
from ._parsers import (
    IGNORED_LINES,
    SHORTENED,
    UNKNOWN_KEY,
    Compatibility,
    Problem,
    ProfilesIniContent,
    parse_compatibility_ini,
    parse_containers_json,
    parse_installs_ini,
    parse_profiles_ini,
)

LOGGER = get_logger("extractors.browser.firefox.profiles")

INSTALLS_INI = "installs.ini"
COMPATIBILITY_INI = "compatibility.ini"
CONTAINERS_JSON = "containers.json"

# Name of the file -> its file_type. The ingestion reads them in this order.
FILE_TYPES = {
    PROFILES_INI: "profiles_ini",
    INSTALLS_INI: "installs_ini",
    COMPATIBILITY_INI: "compatibility_ini",
    CONTAINERS_JSON: "containers_json",
}

# Real files have a few KB; a larger one is reported and not copied
MAX_CONTAINERS_BYTES = 4 * 1024 * 1024

# Not more than this many installations are named in the row of one profile,
# each with this many characters (a hash has 16): a file of 1 MB could fill the
# disk with them. The row of the installation has the whole hash
_MAX_HASHES = 20
_MAX_HASH_LENGTH = 64


def _max_bytes(file_type: str) -> int:
    """The largest file of this type that is read."""
    return MAX_CONTAINERS_BYTES if file_type == "containers_json" else MAX_INI_BYTES


# (partition, folder without a "/" in front)
_Folder = Tuple[Optional[int], str]


def _limited_list(items: List[str]) -> str:
    text = ", ".join(
        item if len(item) <= _MAX_HASH_LENGTH else f"{item[:_MAX_HASH_LENGTH]}…" for item in items[:_MAX_HASHES]
    )
    return text if len(items) <= _MAX_HASHES else f"{text} and {len(items) - _MAX_HASHES:d} more"


def _folder_of(entry: Dict[str, Any]) -> _Folder:
    """The folder a file of the manifest lies in."""
    return entry.get("partition_index"), entry["logical_path"].strip("/").rpartition("/")[0]


class FirefoxProfilesExtractor(BaseExtractor):
    """Extract the profiles, installations and containers of Firefox."""

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "firefox_profiles",
        "firefox_installs",
        "firefox_containers",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="firefox_profiles",
            display_name="Firefox Profiles",
            description="Extract Firefox profiles, installations and containers "
                        "(profiles.ini, installs.ini, compatibility.ini, containers.json)",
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
        if not (output_dir / "manifest.json").exists():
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
        return case_root / "evidences" / evidence_label / "firefox_profiles"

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
        callbacks.on_step("Initializing Firefox profiles extraction")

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
            "extraction_tool": self._extraction_tool(),
            "e01_context": self._e01_context(evidence_fs),
            "multi_partition": True,
            "files": [],
            "profile_folders": [],
            "unread_profiles_ini": 0,
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Scanning for Firefox profile files")
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_fs, evidence_conn, evidence_id, self.SUPPORTED_BROWSERS, callbacks, manifest_data,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "profile files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )

        total_files = sum(len(files) for files in files_by_partition.values())
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=total_files)
        callbacks.on_log(f"Found {total_files} Firefox profile file(s)")
        if not total_files:
            # An unread profiles.ini leaves the run partial: there may be files
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Firefox profile files found")

        self._copy_files(evidence_fs, files_by_partition, total_files, output_dir, manifest_data, callbacks,
                         evidence_id, stats)

        if stats:
            status = "success" if manifest_data["status"] in ("ok", "skipped") else manifest_data["status"]
            stats.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Writing manifest")
        (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))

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
            "Firefox profiles extraction complete: %d files, status=%s",
            len(manifest_data["files"]), manifest_data["status"],
        )
        return manifest_data["status"] != "error"

    def _discover_files_multi_partition(
        self,
        evidence_fs,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        manifest_data: Dict[str, Any],
    ) -> Dict[int, List[Dict[str, Any]]]:
        """
        Find the four files on all partitions through the file list, and the
        folder of every profile a ``profiles.ini`` names (``profile_folders``
        in the manifest).

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file list query fails
        """
        count = require_file_list(evidence_conn, evidence_id)
        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")

        notes: List[str] = []
        copies: List[str] = []
        ini_files = read_profiles_ini_files(evidence_fs, evidence_conn, evidence_id, browsers, notes, copies)
        folders = resolve_profiles(evidence_conn, evidence_id, browsers, ini_files, notes)
        profiles = ProfileSearch(browsers, folders, notes, copies)
        manifest_data["profile_folders"] = [folder.to_dict() for folder in folders]
        manifest_data["unread_profiles_ini"] = len(notes)
        record_unread_notes(manifest_data, callbacks, notes)
        record_custom_profiles(manifest_data, callbacks, profiles)

        # The two files beside the profiles
        ini_matches, _copies = find_ini_files(evidence_conn, evidence_id, browsers, [PROFILES_INI, INSTALLS_INI])
        # The two files of a profile
        profile_result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=[COMPATIBILITY_INI, CONTAINERS_JSON],
            path_patterns=profiles.like_patterns(),
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        files_by_partition: Dict[int, List[Dict[str, Any]]] = {}
        for match in ini_matches:
            self._add_file(files_by_partition, match, browser_of_ini(match.file_path), None)
        for match in profile_result.get_all_matches():
            self._add_file(
                files_by_partition, match,
                profiles.browser_of(match.file_path, match.partition_index),
                profiles.profile_of(match.file_path, match.partition_index),
            )
        for files in files_by_partition.values():
            files.sort(key=lambda item: item["logical_path"])
        return files_by_partition

    @staticmethod
    def _add_file(
        files_by_partition: Dict[int, List[Dict[str, Any]]],
        match: FileListMatch,
        browser: str,
        profile: Optional[str],
    ) -> None:
        file_type = FILE_TYPES.get(match.file_name.lower())
        if file_type is None:
            return
        files_by_partition.setdefault(match.partition_index, []).append({
            "logical_path": match.file_path,
            "browser": browser,
            "profile": profile,
            "file_type": file_type,
            "partition_index": match.partition_index,
            "size_bytes": match.size_bytes,
            **listed_row(match),
        })

    def _copy_files(
        self,
        evidence_fs,
        files_by_partition: Dict[int, List[Dict[str, Any]]],
        total_files: int,
        output_dir: Path,
        manifest_data: Dict[str, Any],
        callbacks: ExtractorCallbacks,
        evidence_id: int,
        stats,
    ) -> None:
        """Copy the files of every partition and write their entries into the manifest."""
        # The names of the copies of this run: two files never share one
        output_names = OutputNames(output_dir, own_names=["manifest.json"])
        done = 0

        def cancelled() -> bool:
            if not callbacks.is_cancelled():
                return False
            manifest_data["status"] = "cancelled"
            manifest_data["notes"].append("Extraction cancelled by user")
            return True

        for partition_index in sorted(files_by_partition):
            files = files_by_partition[partition_index]
            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90, #111).
            try:
                with open_listed_partition(evidence_fs, partition_index) as partition_fs:
                    for file_info in files:
                        if cancelled():
                            return
                        done += 1
                        callbacks.on_progress(done, total_files, f"Copying {file_info['file_type']}")
                        entry = self._copy_file(partition_fs, file_info, output_dir, callbacks, output_names)
                        manifest_data["files"].append(entry)
                        if entry["copy_status"] == "error":
                            record_failed_copy(
                                manifest_data, callbacks, file_info["logical_path"],
                                partition_index, entry["error_message"],
                            )
                            if stats:
                                stats.report_failed(evidence_id, self.metadata.name, files=1)
            except PartitionUnavailable as exc:
                record_skipped_partition(
                    manifest_data, callbacks, partition_index,
                    [f["logical_path"] for f in files], exc.reason, "profile file",
                )
                done += len(files)

    def _copy_file(
        self,
        partition_fs,
        file_info: Dict[str, Any],
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: OutputNames,
    ) -> Dict[str, Any]:
        """Copy one file; an entry with ``copy_status`` ``error`` if that fails."""
        source_path = file_info["logical_path"]
        partition_index = file_info["partition_index"]
        fs_type = getattr(partition_fs, "fs_type", None)
        entry: Dict[str, Any] = {
            "copy_status": "ok",
            "extracted_path": None,
            "browser": file_info["browser"],
            "profile": file_info["profile"],
            "file_type": file_info["file_type"],
            "artifact_type": "profiles",
            "logical_path": source_path,
            "partition_index": partition_index,
            "fs_type": fs_type if isinstance(fs_type, str) else None,
            "forensic_path": f"p{partition_index}:{source_path}",
        }
        try:
            read = read_small_file(partition_fs, source_path, file_info, _max_bytes(file_info["file_type"]))

            label = re.sub(r"[^A-Za-z0-9_-]", "_", file_info["profile"] or "")[:40]
            path_hash = hashlib.sha256(source_path.encode("utf-8", errors="replace")).hexdigest()[:10]
            stem, _, extension = file_info["file_type"].rpartition("_")
            name = "_".join(filter(None, [file_info["browser"], label, f"p{partition_index}", path_hash, stem]))
            dest_path = output_names.unique(safe_name(f"{name}.{extension}", 200), source_path)
            callbacks.on_log(f"Copying {source_path} to {dest_path.name}", "info")
            dest_path.write_bytes(read.content)
        except Exception as exc:
            callbacks.on_log(f"Failed to extract {source_path}: {exc}", "error")
            entry.update({
                "copy_status": "error", "size_bytes": 0, "file_size_bytes": 0, "md5": None, "sha256": None,
                "error": str(exc), "error_message": str(exc),
            })
            return entry

        entry.update({
            "extracted_path": stored_path(dest_path, output_dir),
            "size_bytes": len(read.content),
            "file_size_bytes": len(read.content),
            "md5": hashlib.md5(read.content).hexdigest(),
            "sha256": hashlib.sha256(read.content).hexdigest(),
            **read.record(),
        })
        return entry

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
    ) -> Dict[str, int]:
        nothing = {"records": 0, "profiles": 0, "installs": 0, "containers": 0}
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"
        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return nothing

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            (f.get("extracted_path") for f in files if f.get("copy_status") != "error"), output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return nothing

        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        warnings = ExtractionWarningCollector(
            extractor_name=self.metadata.name, run_id=run_id, evidence_id=evidence_id,
            limit_per_file=WARNINGS_PER_FILE,
        )
        ingestion = _Ingestion(evidence_conn, evidence_id, manifest_data, output_dir, callbacks, warnings)
        try:
            counts = ingestion.run()
        finally:
            warnings.flush_to_database(evidence_conn)
        evidence_conn.commit()

        records = sum(counts.values())
        failed_files = ingestion.failed_files
        if stats:
            stats.report_ingested(evidence_id, self.metadata.name, records=records, **counts)
            if failed_files:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_files)
            stats.finish_run(evidence_id, self.metadata.name, status="partial" if failed_files else "success")
        # The ingestion frame ends a run with failed files "partial"
        return {"records": records, **counts, "failed_files": failed_files}

    # ------------------------------------------------------------------

    @staticmethod
    def _e01_context(evidence_fs) -> Dict[str, Any]:
        source_path = getattr(evidence_fs, "source_path", None)
        fs_type = getattr(evidence_fs, "fs_type", None)
        return {
            "image_path": str(source_path) if isinstance(source_path, (str, Path)) else None,
            "fs_type": fs_type if isinstance(fs_type, str) else "unknown",
        }

    @staticmethod
    def _extraction_tool() -> str:
        try:
            import pytsk3
        except ImportError:
            return "pytsk3:unknown"
        return f"pytsk3:{pytsk3.TSK_VERSION_STR}"


class _Ingestion:
    """
    One ingestion: the files are parsed first, because a row of
    ``firefox_profiles`` has values of two files, then the rows of each file
    are written as a unit (``file_unit``).
    """

    def __init__(self, conn, evidence_id, manifest_data, output_dir, callbacks, warnings) -> None:
        self.conn = conn
        self.evidence_id = evidence_id
        self.manifest = manifest_data
        self.run_id = manifest_data["run_id"]
        self.output_dir = output_dir
        self.callbacks = callbacks
        self.warnings: ExtractionWarningCollector = warnings
        self.counts = {"profiles": 0, "installs": 0, "containers": 0}
        # Files that could not be ingested, or not in full (#233)
        self.failed_files = 0

        order = list(FILE_TYPES.values())
        self.files = sorted(
            (f for f in manifest_data.get("files", []) if f.get("file_type") in order),
            key=lambda f: (order.index(f["file_type"]), f.get("partition_index") or 0, f["logical_path"]),
        )
        # The place of each profile section, from the extraction
        self.places: Dict[Tuple[Any, str, str], List[Dict[str, Any]]] = {}
        # The state of each folder that a profiles.ini names
        self.states: Dict[_Folder, str] = {}
        for place in manifest_data.get("profile_folders", []):
            key = (place["profiles_ini_partition"], place["profiles_ini"], place["section"])
            self.places.setdefault(key, []).append(place)
            if place["folder"]:
                self.states.setdefault((place["partition_index"], place["folder"]), place["state"])
        # A profiles.ini whose content is not known: a profile it names is not
        # known to be missing in it
        self.unread_profiles_ini = bool(manifest_data.get("unread_profiles_ini")) or any(
            f["file_type"] == "profiles_ini" and f.get("copy_status") == "error" for f in self.files
        )

        self.parsed: Dict[int, Any] = {}
        # What of each file could not be read
        self.unread: Dict[int, UnreadParts] = {}
        self.compatibility: Dict[_Folder, Tuple[Dict[str, Any], Compatibility]] = {}
        # (file type, folder) -> the content of the INI file there
        self.ini_contents: Dict[Tuple[str, _Folder], ProfilesIniContent] = {}
        # The folders that have a row of firefox_profiles
        self.written_folders: set = set()

    def run(self) -> Dict[str, int]:
        self._parse_all()
        self.callbacks.on_progress(0, len(self.files), "Ingesting Firefox profile files")
        for index, entry in enumerate(self.files):
            if self.callbacks.is_cancelled():
                break
            self.callbacks.on_progress(index + 1, len(self.files), f"Ingesting {entry['file_type']}")
            if entry.get("copy_status") == "error":
                self.callbacks.on_log(
                    f"Skipping failed extraction: {entry.get('error_message', 'unknown')}", "warning",
                )
                continue
            self._ingest_file(index, entry)
        return self.counts

    def _parse_all(self) -> None:
        """Parse every file; an error is kept in place of the content and
        reported when the file is ingested."""
        parsers = {
            "profiles_ini": parse_profiles_ini,
            "installs_ini": parse_installs_ini,
            "compatibility_ini": parse_compatibility_ini,
            "containers_json": parse_containers_json,
        }
        for index, entry in enumerate(self.files):
            if entry.get("copy_status") == "error":
                continue
            path = resolve_stored_path(entry["extracted_path"], self.output_dir)
            unread = self.unread[index] = UnreadParts("Firefox Profiles", entry["logical_path"], path)
            try:
                limit = _max_bytes(entry["file_type"])
                if path.stat().st_size > limit:
                    raise ValueError(f"the file is larger than {limit:d} bytes")
                content = parsers[entry["file_type"]](path.read_bytes(), unread=unread)
            except Exception as exc:
                self.parsed[index] = exc
                if entry["file_type"] == "profiles_ini":
                    self.unread_profiles_ini = True
                continue
            self.parsed[index] = content
            if entry["file_type"] == "compatibility_ini":
                self.compatibility[_folder_of(entry)] = (entry, content)
            elif isinstance(content, ProfilesIniContent):
                self.ini_contents[entry["file_type"], _folder_of(entry)] = content

    def _ingest_file(self, index: int, entry: Dict[str, Any]) -> None:
        """Write the rows of one file, all or none, and its inventory row."""
        source = entry["logical_path"]
        inventory_id = insert_browser_inventory(
            self.conn,
            evidence_id=self.evidence_id,
            browser=entry["browser"],
            artifact_type="profiles",
            run_id=self.run_id,
            extracted_path=inventory_path(
                resolve_stored_path(entry["extracted_path"], self.output_dir), self.output_dir,
            ),
            extraction_status="ok",
            extraction_timestamp_utc=self.manifest["extraction_timestamp_utc"],
            logical_path=source,
            profile=entry.get("profile"),
            partition_index=entry.get("partition_index"),
            fs_type=entry.get("fs_type"),
            forensic_path=entry.get("forensic_path"),
            extraction_tool=self.manifest.get("extraction_tool"),
            file_size_bytes=entry.get("file_size_bytes"),
            file_md5=entry.get("md5"),
            file_sha256=entry.get("sha256"),
        )
        content, unread = self.parsed[index], self.unread[index]
        try:
            if isinstance(content, Exception):
                raise content
            unread.report(self.callbacks, LOGGER)
            write = getattr(self, f"_write_{entry['file_type']}")
            with file_unit(self.conn) as conn:
                written = write(conn, entry, content)
                # A file read in part is not "ok" (#233)
                update_inventory_ingestion_status(
                    conn, inventory_id=inventory_id, status=unread.status,
                    records_parsed=sum(written.values()), notes=unread.note,
                )
        except Exception as exc:
            self.failed_files += 1
            self._warn(entry, WARNING_TYPE_FILE_CORRUPT, source.rsplit("/", 1)[-1], str(exc))
            error_msg = f"Failed to ingest {source} (copy {entry['extracted_path']}): {exc}"
            LOGGER.error(error_msg, exc_info=True)
            self.callbacks.on_error(error_msg, "")
            update_inventory_ingestion_status(
                self.conn, inventory_id=inventory_id, status="error", notes=bindable_value(str(exc)),
            )
            return
        if unread:
            self.failed_files += 1
        for kind, count in written.items():
            self.counts[kind] += count
        self._report_problems(entry, content.problems)

    # -- rows ----------------------------------------------------------

    def _provenance(self, entry: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "browser": entry["browser"],
            "source_path": entry["logical_path"],
            "partition_index": entry.get("partition_index"),
            "fs_type": entry.get("fs_type"),
            "logical_path": entry["logical_path"],
            "forensic_path": entry.get("forensic_path"),
        }

    def _write_profiles_ini(self, conn, entry: Dict[str, Any], content: ProfilesIniContent) -> Dict[str, int]:
        # The path of a profile -> the installations it is the default of
        hashes: Dict[str, Dict[str, None]] = {}
        for item in self._installs_beside(entry, content):
            if item.default_path:
                hashes.setdefault(item.default_path, {})[item.install_hash] = None
        default_of = {path: _limited_list(list(found)) for path, found in hashes.items()}
        rows = []
        for profile in content.profiles:
            key = (entry.get("partition_index"), entry["logical_path"], profile.section)
            # Without a place the profiles.ini could not be read at the start
            # of the extraction, or names too many folders
            for place in self.places.get(key) or [{"state": STATE_UNRESOLVED, "note": "the folder was not looked up"}]:
                rows.append(self._profile_row(entry, content, profile, default_of.get(profile.path or ""), place))
        written = {
            "profiles": insert_firefox_profiles(conn, self.evidence_id, rows),
            "installs": insert_firefox_installs(
                conn, self.evidence_id, self._install_rows(entry, content.installs, content),
            ),
        }
        self.written_folders.update(
            (row["folder_partition"], row["folder_path"]) for row in rows if row["folder_path"]
        )
        return written

    def _profile_row(self, entry, content, profile, default_of, place) -> Dict[str, Any]:
        """The row of one profile at one place, with a warning if its folder
        is not there."""
        folder = place.get("folder")
        partition = place.get("partition_index")
        state = place["state"]
        name = (folder or profile.path or "").replace("\\", "/").rstrip("/").rsplit("/", 1)[-1] or None
        notes = [place["note"]] if place.get("note") else []
        if profile.behind_gap:
            notes.append("Firefox does not reach this section: a number before it is missing")
        row = {
            **self._provenance(entry),
            "browser": place.get("browser") or entry["browser"],
            "profile": name,
            "profile_name": profile.name,
            "section": profile.section,
            "path_written": profile.path,
            "is_relative": profile.is_relative,
            "is_default": profile.is_default,
            "default_of_installs": default_of,
            "start_with_last": content.start_with_last,
            "store_id": profile.store_id,
            "show_selector": profile.show_selector,
            "in_profiles_ini": 1,
            "folder_state": state,
            "folder_path": folder,
            "folder_partition": partition,
        }
        if folder:
            row.update(self._compatibility_values((partition, folder)))
        if state in NOT_SEARCHED_TEXTS:
            self._warn(
                entry, WARNING_TYPE_PROFILE_NOT_FOUND, profile.name or profile.section,
                f"{profile.path}: {place.get('note') or NOT_SEARCHED_TEXTS[state]}",
            )
        row["notes"] = "; ".join(notes) or None
        return row

    def _compatibility_values(self, folder: _Folder) -> Dict[str, Any]:
        found = self.compatibility.get(folder)
        if found is None:
            return {}
        return {**found[1].values(), "compatibility_path": found[0]["logical_path"]}

    def _installs_beside(self, entry: Dict[str, Any], content: ProfilesIniContent) -> list:
        """The installations of a ``profiles.ini`` and of the ``installs.ini``
        in its folder."""
        installs = list(content.installs)
        other = self.ini_contents.get(("installs_ini", _folder_of(entry)))
        return installs + (other.installs if other else [])

    def _install_rows(self, entry, installs, profiles: Optional[ProfilesIniContent]) -> List[Dict[str, Any]]:
        names = {item.path: item.name for item in (profiles.profiles if profiles else []) if item.path}
        return [
            {
                **self._provenance(entry),
                "install_hash": item.install_hash,
                "default_path": item.default_path,
                "default_profile": names.get(item.default_path),
                "is_locked": item.is_locked,
                "file_name": entry["logical_path"].rsplit("/", 1)[-1],
            }
            for item in installs
        ]

    def _write_installs_ini(self, conn, entry: Dict[str, Any], content: ProfilesIniContent) -> Dict[str, int]:
        rows = self._install_rows(entry, content.installs, self.ini_contents.get(("profiles_ini", _folder_of(entry))))
        return {"installs": insert_firefox_installs(conn, self.evidence_id, rows)}

    def _write_compatibility_ini(self, conn, entry: Dict[str, Any], content: Compatibility) -> Dict[str, int]:
        if content.encrypted_databases:
            self._warn(
                entry, WARNING_TYPE_PROFILE_ENCRYPTED, entry.get("profile") or "profile",
                "the databases of this profile are encrypted: the other Firefox extractors cannot read them",
            )
        partition, folder = _folder_of(entry)
        if (partition, folder) in self.written_folders:
            return {"profiles": 0}
        # A profile no profiles.ini names: removed from the list, or the list
        # is not in the evidence
        row = {
            **self._provenance(entry),
            "profile": folder.rsplit("/", 1)[-1],
            "in_profiles_ini": None if self.unread_profiles_ini else 0,
            "folder_state": self.states.get((partition, folder), STATE_DEFAULT),
            "folder_path": folder,
            "folder_partition": partition,
            **self._compatibility_values((partition, folder)),
        }
        return {"profiles": insert_firefox_profiles(conn, self.evidence_id, [row])}

    def _write_containers_json(self, conn, entry: Dict[str, Any], content) -> Dict[str, int]:
        rows = [
            {**self._provenance(entry), "profile": entry.get("profile"), **container}
            for container in content.containers
        ]
        return {"containers": insert_firefox_containers(conn, self.evidence_id, rows)}

    # -- warnings ------------------------------------------------------

    def _warn(self, entry: Dict[str, Any], kind: str, item: str, detail: str, severity: str = SEVERITY_WARNING) -> None:
        self.warnings.add_warning(
            warning_type=kind,
            item_name=item,
            severity=severity,
            category=CATEGORY_JSON if entry["file_type"] == "containers_json" else CATEGORY_INI,
            artifact_type=entry["file_type"],
            source_file=entry["logical_path"],
            item_value=detail,
        )

    def _report_problems(self, entry: Dict[str, Any], problems: List[Problem]) -> None:
        is_json = entry["file_type"] == "containers_json"
        for problem in problems:
            if problem.kind == UNKNOWN_KEY:
                kind = WARNING_TYPE_JSON_UNKNOWN_KEY if is_json else WARNING_TYPE_INI_UNKNOWN_KEY
                self._warn(entry, kind, problem.item, problem.detail, SEVERITY_INFO)
            elif problem.kind in (IGNORED_LINES, SHORTENED):
                self._warn(entry, WARNING_TYPE_FILE_CORRUPT, problem.item, problem.detail)
            else:
                self._warn(entry, WARNING_TYPE_JSON_TYPE_MISMATCH, problem.item, problem.detail)
