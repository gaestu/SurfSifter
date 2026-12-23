"""
Chromium Extensions Extractor

Extracts and analyzes browser extensions from Chrome, Edge, Opera, Brave
with permission risk classification and known extension matching.

Features:
- Extension metadata extraction from manifest.json
- JavaScript file extraction (background scripts, content scripts, service workers)
- Secure Preferences / Preferences parsing for the state (enabled/disabled,
  install and update time); an extension without state data is unknown
- Permission risk classification (low/medium/high/critical)
- Known extension reference list matching
- All installed versions captured (installation history)
- Content Security Policy (CSP) extraction for security analysis
- update_url tracking for alternative update server detection
- Schema warning support for unknown manifest keys and preference fields
- StatisticsCollector integration

Data Sources:
- Extensions/{id}/{version}/manifest.json — Static extension metadata
- Extensions/{id}/{version}/*.js — Background/content scripts for code analysis
- Secure Preferences and Preferences (extensions.settings) — State, timestamps,
  installation info. Chrome and Edge on Windows and macOS keep the entry in
  Secure Preferences, Chromium on Linux in Preferences; where both hold one,
  that of Secure Preferences is taken (#160):
  - first_install_time / install_time, last_update_time (WebKit timestamps)
  - state: 1=enabled, other=disabled (older versions)
  - disable_reasons: bitmask (older) or list of bits (newer) of why disabled;
    an entry without state and disable_reasons is enabled
  - location: Installation source code (webstore, sideload, policy, etc.)
  - from_webstore: Boolean indicating official store installation
  - granted_permissions: Permissions actually granted at runtime

Architecture:
- _schemas.py: Constants, known tables/fields, enum mappings
- _discovery.py: Extension manifest discovery and parsing
- _preferences.py: Secure Preferences / Preferences parsing for the state
- _scripts.py: JavaScript file extraction

Refactored into multiple modules, added schema warning support,
         partition tracking, CSP/update_url extraction
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.extracted_paths import stored_path
from core.output_paths import OutputPathError
from ...._shared.file_list_discovery import (
    abort_on_discovery_error,
    require_file_list,
    glob_to_sql_like,
    get_ewf_paths_from_evidence_fs,
    listed_file_states,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_failed_copies,
    record_discovery_notes,
    record_skipped_partition,
)
from .._patterns import CHROMIUM_ARTIFACTS, CHROMIUM_BROWSERS
from .._patterns import get_artifact_patterns
from extractors._shared.file_unit import file_unit
from .._embedded_discovery import (
    EmbeddedRoot,
    discover_artifacts_with_embedded_roots,
    discover_embedded_roots,
    get_embedded_root_paths,
    skipped_root_note,
)
from core.database.helpers.sql_utils import bindable_record
from core.logging import get_logger
from core.statistics_collector import StatisticsCollector

# Import shared utilities
from ...._shared.listed_file_copy import remove_partial_output
from ...._shared.listed_file_read import ListedRead, read_record_of
from ...._shared.risk_classifier import calculate_risk_level
from ...._shared.known_extensions import load_known_extensions, match_known_extension
from ...._shared.path_utils import normalize_evidence_path
from ...._shared.unsupported_artifacts import discover_unsupported_chromium_artifacts

# Import local modules
from ._schemas import (
    INSTALL_LOCATION_MAP,
    decode_disable_reasons,
    WEB_REQUEST_PERMISSIONS,
)
from ._discovery import UNREAD_MANIFEST_MESSAGE, discover_extensions, extract_profile_from_path
from ._output_names import claim_name, output_prefix
from ._preferences import (
    KIND_PREFERENCES,
    STATE_ARTIFACT,
    STATE_FILE_NAMES,
    merge_preferences_data,
    parse_all_preferences,
)
from ._scripts import (
    extract_extension_manifest,
    extract_extension_scripts,
    missing_scripts_log_line,
)

# Import warning support
from extractors._shared.extraction_warnings import ExtractionWarningCollector
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.chromium.extensions")

# Why a script whose output path would leave the extension folder is not
# copied (#115)
REFUSED_SCRIPT_REASON = (
    "the script path leaves the output folder of the extension or is not a valid path"
)


def _record_failed_script(
    manifest_data: Dict[str, Any],
    callbacks: ExtractorCallbacks,
    output_dir: Path,
    source_path: str,
    partition_index: Optional[int],
    script_type: str,
    error: str,
    local_path: Optional[str] = None,
) -> None:
    """
    Record a script of an extension that was not copied: a note and a run
    log warning (``record_failed_copy``, run ``partial``) and a ``files``
    entry with ``copy_status: error`` for the extracted files audit (#115,
    #135). ``local_path`` is a partly written copy that could not be removed;
    the entry then names it. The caller reports the count to the statistics.
    """
    record_failed_copy(manifest_data, callbacks, source_path, partition_index, error)
    entry = {
        "source_path": source_path,
        "logical_path": source_path,
        "partition_index": partition_index,
        "type": script_type,
        "artifact_type": "extension_script",
        "copy_status": "error",
        "error": error,
    }
    if local_path:
        # Relative to the output folder (#174)
        try:
            entry["path"] = stored_path(local_path, output_dir)
            entry["local_filename"] = entry["path"]
        except OutputPathError:
            pass
    manifest_data["files"].append(entry)


def _record_failed_state_file(
    manifest_data: Dict[str, Any],
    callbacks: ExtractorCallbacks,
    output_dir: Path,
    failure: Dict[str, Any],
) -> None:
    """
    Record a state file (Secure Preferences, Preferences) that could not be
    read or parsed: a note and a run log warning that name the file
    (``record_failed_copy``), and the run ends ``partial`` (#160, as the
    scripts since #135). A file that was not copied gets a ``files`` entry
    with ``copy_status: error`` (naming a partly written copy that could not
    be removed); a file that was read but not parsed has its copy in the
    files already.
    """
    path = failure.get("source_path")
    name = STATE_FILE_NAMES.get(failure.get("file_kind"), STATE_FILE_NAMES[KIND_PREFERENCES])
    whose = "some extensions" if failure.get("in_part") else "the extensions"
    record_failed_copy(
        manifest_data, callbacks, path, failure.get("partition_index"), failure.get("error"),
        message=f"The state of {whose} could not be taken from {name}",
    )
    if failure.get("copied"):
        return
    entry = {
        "source_path": path,
        "logical_path": path,
        "partition_index": failure.get("partition_index"),
        "type": failure.get("file_kind"),
        "artifact_type": "chromium_preferences",
        "copy_status": "error",
        "error": failure.get("error"),
    }
    if failure.get("local_path"):
        # Relative to the output folder (#174)
        try:
            entry["path"] = stored_path(failure["local_path"], output_dir)
            entry["local_filename"] = entry["path"]
        except OutputPathError:
            pass
    manifest_data["files"].append(entry)


def _record_unread_manifests(
    manifest_data: Dict[str, Any],
    callbacks: ExtractorCallbacks,
    partition_index: Optional[int],
    unread_manifests: Dict[str, Dict[str, Any]],
) -> None:
    """
    Record the manifests of extensions that could not be read, or not in
    full: a note and a run log warning (``record_failed_copy``, run
    ``partial``). The manifest of an extension that is missing for it is in
    ``files`` all the same (#233, as the state files since #160): a file that
    was read with its copy and ``parse_error``, else with
    ``copy_status: error``.
    """
    for path, unread in unread_manifests.items():
        error = unread["error"]
        record_failed_copy(
            manifest_data, callbacks, path, partition_index, error,
            message=UNREAD_MANIFEST_MESSAGE[unread["in_part"]],
        )
        if not unread["in_part"]:
            manifest_data["files"].append({
                "source_path": path,
                "logical_path": path,
                "partition_index": partition_index,
                "type": "manifest",
                "artifact_type": "extension_manifest",
                **(unread["copy"] or {"copy_status": "error", "error": error}),
            })


def _copy_unread_manifest(
    output_dir: Path, partition_index: Optional[int], used_output_names: set[str],
    browser: str, path: str, error: str, read: ListedRead,
) -> Dict[str, Any]:
    """Write the copy of a manifest that was read and not parsed. Returns
    what its ``files`` entry says of the copy."""
    name = claim_name(
        output_prefix(browser, extract_profile_from_path(path), partition_index, path),
        used_output_names, "_manifest.json",
    )
    copy = output_dir / name
    try:
        copy.write_bytes(read.content)
    except OSError as copy_error:
        LOGGER.debug("Failed to copy %s: %s", path, copy_error)
        # A partly written copy is removed; one that stays is named (#135)
        named = {} if remove_partial_output(copy) else {"path": name, "local_filename": name}
        return {
            "copy_status": "error",
            "error": f"{error}; the file could not be copied: {copy_error}",
            **named,
        }
    return {
        "path": name,
        "local_filename": name,
        "size_bytes": len(read.content),
        "md5": hashlib.md5(read.content).hexdigest(),
        "sha256": hashlib.sha256(read.content).hexdigest(),
        "parse_error": error,
        # How the file was read (#227)
        **read.record(),
    }


def _permission_names(permissions: Any) -> List[str]:
    """The names of the permissions of a manifest: a permission with
    parameters is an object with its name as the key."""
    names: List[str] = []
    for permission in permissions if isinstance(permissions, list) else []:
        if isinstance(permission, str):
            names.append(permission)
        elif isinstance(permission, dict):
            names.extend(permission)
    return names


class ChromiumExtensionsExtractor(BaseExtractor):
    """
    Extract Chromium browser extension inventory from evidence images.

    Supports: Chrome, Edge, Opera, Brave (all channels).

    Features:
    - Extension metadata from manifest.json
    - Permission risk classification
    - Known extension reference list matching
    - Schema warning support for forensic completeness
    - All versions retained (no deduplication) for installation history
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155).
    # The warnings of the extraction (unknown manifest keys, artifacts no
    # extractor reads) are kept in the manifest and written again by every
    # ingestion, so that replacing the warnings does not lose them.
    ingestion_tables = ("browser_extensions", "extraction_warnings")

    SUPPORTED_BROWSERS = list(CHROMIUM_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="chromium_extensions",
            display_name="Chromium Extensions",
            description="Extract browser extensions from Chromium browsers (Chrome, Edge, Opera, Brave)",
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
        return case_root / "evidences" / evidence_label / "chromium_extensions"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract browser extension metadata from evidence.

        Three-phase discovery:
        1. Parse Preferences JSON files for extensions.settings (runtime state)
        2. Parse manifest.json files from Extensions directories (static metadata)
        3. Merge data to get complete picture with enabled/disabled state
        """
        callbacks.on_step("Initializing Chromium extension extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting Chromium extensions extraction (run_id=%s)", run_id)

        # Start statistics tracking
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "2.2.0",  # Secure Preferences and state_source_path (#160)
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "e01_context": self._get_e01_context(evidence_fs),
            "extensions": [],
            "files": [],
            "preferences_files": [],
            "status": "ok",
            "notes": [],
        }

        browsers_to_search = self.SUPPORTED_BROWSERS
        evidence_conn = config.get("evidence_conn")
        ewf_paths = get_ewf_paths_from_evidence_fs(evidence_fs)

        # The file list is the only source for the partitions to search (#91):
        # without a file list the run ends with an error, and a partition
        # without a file list row of an extension file is not searched.
        # File list paths that select each partition, for the skip record
        paths_by_partition: Dict[Optional[int], List[str]] = {}
        # Embedded roots too long for a file list query
        skipped_roots: List[EmbeddedRoot] = []
        # Discovered once for the run, by the call below (#100)
        embedded_roots_all: List[EmbeddedRoot] = []
        try:
            partitions = self._discover_relevant_partitions(
                evidence_conn, evidence_id, browsers_to_search,
                paths_by_partition=paths_by_partition,
                skipped_roots=skipped_roots,
                embedded_roots_found=embedded_roots_all,
                callbacks=callbacks,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "extension files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=stats,
            )
        # Every embedded root of a partition that is opened is searched on
        # the partition, also one the file list search left out. A root on a
        # partition that is not opened is missed: the run is partial (#109).
        record_discovery_notes(manifest_data, callbacks, [
            skipped_root_note(root) for root in skipped_roots
            if root.partition_index not in partitions
        ])

        preferences_data = {"extensions": {}, "files_parsed": [], "failed_files": []}
        extensions: List[Dict[str, Any]] = []
        skipped_a_partition = False
        searched_open_filesystem = False
        # Names of the copies of this run, so that none overwrites another (#115)
        used_output_names: set[str] = set()

        for partition_index in partitions:
            # A partition that cannot be read is not searched (#79, #90, #111)
            try:
                with open_listed_partition(evidence_fs, partition_index) as partition_fs:
                    if not ewf_paths:
                        searched_open_filesystem = True

                    partition_embedded_roots = (
                        get_embedded_root_paths(embedded_roots_all, partition_index)
                        if embedded_roots_all
                        else None
                    )

                    # A search that failed is a warning of the run and
                    # makes it partial (#232)
                    search_failures: List[str] = []
                    callbacks.on_step("Parsing Secure Preferences and Preferences for extension state")
                    pref_result = parse_all_preferences(
                        partition_fs,
                        browsers_to_search,
                        output_dir,
                        callbacks,
                        embedded_roots=partition_embedded_roots,
                        warning_collector=warning_collector,
                        partition_index=partition_index,
                        used_output_names=used_output_names,
                        discovery_notes=search_failures,
                    )
                    # Keys hold the partition, so no partition replaces the
                    # Preferences data of another (#115)
                    preferences_data["extensions"].update(pref_result.get("extensions", {}))
                    preferences_data["files_parsed"].extend(pref_result.get("files_parsed", []))
                    preferences_data["failed_files"].extend(pref_result.get("failed_files", []))

                    callbacks.on_step("Scanning for browser extension manifests")
                    unread_manifests: Dict[str, Dict[str, Any]] = {}
                    partition_extensions = discover_extensions(
                        partition_fs,
                        browsers_to_search,
                        callbacks,
                        embedded_roots=partition_embedded_roots,
                        warning_collector=warning_collector,
                        discovery_notes=search_failures,
                        unread_manifests=unread_manifests,
                        copy_unread=partial(
                            _copy_unread_manifest, output_dir, partition_index, used_output_names
                        ),
                    )
                    _record_unread_manifests(manifest_data, callbacks, partition_index, unread_manifests)
                    if stats and unread_manifests:
                        stats.report_failed(evidence_id, self.metadata.name, files=len(unread_manifests))
                    record_discovery_notes(
                        manifest_data, callbacks,
                        [f"{note} (partition {partition_index})" for note in search_failures],
                    )
                    for ext in partition_extensions:
                        ext["partition_index"] = partition_index
                    extensions.extend(partition_extensions)

                    if (
                        not pref_result.get("files_parsed")
                        and not pref_result.get("failed_files")
                        and not partition_extensions
                        and not unread_manifests
                    ):
                        # The file list gives extension files on the
                        # partition, but none of them was found (#90)
                        missing = paths_by_partition.get(partition_index, [])
                        record_failed_copies(
                            manifest_data, callbacks, partition_index, missing,
                            "the file was not found on the partition or could not be read",
                            "extension file",
                        )
                        if stats and missing:
                            stats.report_failed(
                                evidence_id, self.metadata.name, files=len(missing)
                            )
            except PartitionUnavailable as exc:
                record_skipped_partition(
                    manifest_data, callbacks, partition_index,
                    paths_by_partition.get(partition_index, []),
                    exc.reason, "extension file",
                )
                skipped_a_partition = True

        if skipped_a_partition and searched_open_filesystem:
            # The file list only selects the filesystems to search. The search
            # itself covers the whole open filesystem, so it can find a file
            # at a path that the file list gives for a skipped partition. Such
            # a file is on the open filesystem and is recorded for it.
            note = (
                "The open filesystem was searched as a whole. Extensions found on it are "
                "recorded for it, also at paths that the file list gives for a skipped partition."
            )
            callbacks.on_log(note, "warning")
            manifest_data["notes"].append(note)

        manifest_data["preferences_files"] = list(preferences_data.get("files_parsed", []))
        # The copies of Secure Preferences and Preferences are audited like
        # the other copies (#115, #160)
        for prefs_file in manifest_data["preferences_files"]:
            # Paths of copies are relative to the output folder (#174)
            prefs_file["dest_path"] = stored_path(prefs_file["dest_path"], output_dir)
            file_entry = {
                "path": prefs_file["dest_path"],
                "local_filename": prefs_file["dest_path"],
                "source_path": prefs_file["source_path"],
                "logical_path": prefs_file["source_path"],
                "partition_index": prefs_file.get("partition_index"),
                "size_bytes": prefs_file.get("size_bytes"),
                "md5": prefs_file.get("md5"),
                "sha256": prefs_file.get("sha256"),
                "type": prefs_file.get("file_kind", "preferences"),
                "artifact_type": "chromium_preferences",
                # How the file was read (#227)
                **read_record_of(prefs_file),
            }
            if prefs_file.get("parse_error"):
                file_entry["parse_error"] = prefs_file["parse_error"]
            manifest_data["files"].append(file_entry)

        # A state file that could not be read or parsed: the state of its
        # extensions is missing, the run is partial (#160)
        copied_paths = {
            (f.get("partition_index"), f.get("source_path"))
            for f in manifest_data["preferences_files"]
        }
        for failure in preferences_data.get("failed_files", []):
            failure["copied"] = (
                (failure.get("partition_index"), failure.get("source_path")) in copied_paths
            )
            _record_failed_state_file(manifest_data, callbacks, output_dir, failure)
        if stats and preferences_data.get("failed_files"):
            stats.report_failed(
                evidence_id, self.metadata.name, files=len(preferences_data["failed_files"])
            )

        # Phase 3: Merge Preferences data with manifest data (same partition
        # and profile folder only, #115)
        callbacks.on_step("Merging extension data")
        extensions = merge_preferences_data(extensions, preferences_data)

        # Deduplicate extensions by (partition, source_path, extension_id,
        # version): the same path on two partitions is two extensions (#115)
        seen_extensions = set()
        unique_extensions = []
        for ext in extensions:
            key = (
                ext.get("partition_index"),
                ext.get("source_path", ""),
                ext.get("extension_id", ""),
                ext.get("version", ""),
            )
            if key not in seen_extensions:
                seen_extensions.add(key)
                unique_extensions.append(ext)
        if len(unique_extensions) < len(extensions):
            dedup_count = len(extensions) - len(unique_extensions)
            LOGGER.info(
                "Deduplicated extensions: %d -> %d (removed %d duplicates)",
                len(extensions), len(unique_extensions), dedup_count,
            )
            callbacks.on_log(
                f"Deduplicated {dedup_count} duplicate extension entries",
                "info",
            )
        extensions = unique_extensions

        if not extensions:
            # A run that skipped a partition stays partial (#79)
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Chromium browser extensions found")
            LOGGER.info("No Chromium browser extensions found")
        else:
            callbacks.on_progress(0, len(extensions), "Processing extensions")

            # Extensions of a partition that cannot be read now are skipped,
            # with one record per partition (#90, #111)
            skipped_extensions: Dict[Optional[int], List[str]] = {}
            skip_reasons: Dict[Optional[int], str] = {}

            for i, ext_info in enumerate(extensions):
                if callbacks.is_cancelled():
                    manifest_data["status"] = "cancelled"
                    break

                try:
                    callbacks.on_progress(i + 1, len(extensions), f"Processing {ext_info['browser']} extension")

                    # Copy manifest and calculate hashes
                    ext_partition_index = ext_info.get("partition_index")
                    if ext_partition_index in skip_reasons:
                        skipped_extensions[ext_partition_index].append(ext_info.get("source_path"))
                        continue
                    refused_scripts: List[str] = []
                    failed_scripts: List[Dict[str, Any]] = []
                    missing_scripts: List[Dict[str, Any]] = []
                    try:
                        with open_listed_partition(evidence_fs, ext_partition_index) as ext_fs:
                            ext_info = extract_extension_manifest(
                                ext_fs, ext_info, output_dir, used_output_names
                            )

                            # Extract script files
                            ext_output_dir = ext_info.pop("_output_dir", None)
                            if ext_output_dir:
                                extracted_scripts = extract_extension_scripts(
                                    ext_fs, ext_info, ext_output_dir, callbacks,
                                    refused=refused_scripts,
                                    failed=failed_scripts,
                                    missing=missing_scripts,
                                    file_list_lookup=self._file_list_lookup(
                                        evidence_conn, evidence_id, ext_partition_index,
                                        directory_evidence=ewf_paths is None,
                                    ),
                                )
                                ext_info["extracted_scripts"] = extracted_scripts
                                # Named in the manifest, not on the evidence:
                                # recorded here and in the run log, the
                                # status does not change (#135)
                                ext_info["missing_scripts"] = missing_scripts
                    except PartitionUnavailable as exc:
                        skip_reasons[ext_partition_index] = exc.reason
                        skipped_extensions[ext_partition_index] = [ext_info.get("source_path")]
                        continue

                    # Paths of copies are relative to the output folder (#174)
                    if ext_info.get("file_path"):
                        ext_info["file_path"] = stored_path(ext_info["file_path"], output_dir)
                    for script in ext_info.get("extracted_scripts", []):
                        script["local_path"] = stored_path(script["local_path"], output_dir)

                    manifest_data["extensions"].append(ext_info)
                    # Each file entry names the evidence path and partition of
                    # the copy, for the extracted files audit (#115)
                    if ext_info.get("file_path"):
                        manifest_data["files"].append({
                            "path": ext_info["file_path"],
                            "local_filename": ext_info["file_path"],
                            "source_path": ext_info.get("source_path"),
                            "logical_path": ext_info.get("source_path"),
                            "partition_index": ext_partition_index,
                            "size_bytes": ext_info.get("file_size_bytes"),
                            "md5": ext_info.get("md5"),
                            "sha256": ext_info.get("sha256"),
                            "type": "manifest",
                            "artifact_type": "extension_manifest",
                            # How the file was read (#227)
                            **read_record_of(ext_info),
                        })

                    # Add extracted scripts to files list
                    for script in ext_info.get("extracted_scripts", []):
                        manifest_data["files"].append({
                            "path": script["local_path"],
                            "local_filename": script["local_path"],
                            "source_path": script.get("source_path"),
                            "logical_path": script.get("source_path"),
                            "partition_index": ext_partition_index,
                            "size_bytes": script.get("size_bytes"),
                            "md5": script.get("md5"),
                            "sha256": script.get("sha256"),
                            "type": script.get("type", "script"),
                            "artifact_type": "extension_script",
                            # How the file was read (#227)
                            **read_record_of(script),
                        })

                    # Scripts whose output path would leave the extension
                    # folder are not copied (#115)
                    for refused_path in refused_scripts:
                        _record_failed_script(
                            manifest_data, callbacks, output_dir, refused_path,
                            ext_partition_index, "script", REFUSED_SCRIPT_REASON,
                        )

                    # Scripts on the evidence that could not be read or
                    # copied (#135)
                    for failed_script in failed_scripts:
                        _record_failed_script(
                            manifest_data, callbacks, output_dir,
                            failed_script["source_path"], ext_partition_index,
                            failed_script["type"], failed_script["error"],
                            local_path=failed_script.get("local_path"),
                        )
                    failed_count = len(refused_scripts) + len(failed_scripts)
                    if stats and failed_count:
                        stats.report_failed(
                            evidence_id, self.metadata.name, files=failed_count
                        )

                    if missing_scripts:
                        log_line = missing_scripts_log_line(ext_info, missing_scripts)
                        callbacks.on_log(log_line, "info")
                        LOGGER.info(log_line)

                    if callbacks.is_cancelled():
                        # A cancel during the scripts of the last extension
                        # left scripts out; the loop checks only before the
                        # next extension (#135)
                        manifest_data["status"] = "cancelled"

                except Exception as e:
                    error_msg = f"Failed to extract {ext_info.get('extension_id', 'unknown')}: {e}"
                    LOGGER.error(error_msg, exc_info=True)
                    manifest_data["notes"].append(error_msg)
                    manifest_data["status"] = "partial"

            for skipped_partition, skipped_paths in skipped_extensions.items():
                record_skipped_partition(
                    manifest_data, callbacks, skipped_partition, skipped_paths,
                    skip_reasons[skipped_partition], "extension",
                )

        # Discover unsupported Chromium artifacts
        if evidence_conn is not None:
            unsupported_count = discover_unsupported_chromium_artifacts(
                evidence_conn, evidence_id, run_id, warning_collector,
                callbacks=callbacks,
            )
            if unsupported_count > 0:
                manifest_data["notes"].append(
                    f"Found {unsupported_count} unsupported auxiliary artifact files"
                )

        # The warnings go into the manifest: the ingestion replaces the
        # warnings of this extractor and writes these again from there (#155)
        manifest_data["extraction_warnings"] = warning_collector.to_dicts()

        # Flush warnings to database
        if evidence_conn:
            try:
                warning_count = warning_collector.flush_to_database(evidence_conn)
                if warning_count > 0:
                    LOGGER.info("Recorded %d extraction warnings", warning_count)
                    manifest_data["notes"].append(f"Recorded {warning_count} schema warnings")
            except Exception as e:
                LOGGER.warning("Failed to flush extraction warnings: %s", e)

        # Write manifest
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
            "Chromium extensions extraction complete: %d extensions, status=%s",
            len(manifest_data["extensions"]),
            manifest_data["status"],
        )

        # Complete statistics tracking
        final_status = "cancelled" if manifest_data["status"] == "cancelled" else "success" if manifest_data["status"] in ("ok", "skipped") else "partial"
        if stats:
            stats.report_discovered(evidence_id, self.metadata.name, files=len(manifest_data["files"]), extensions=len(manifest_data["extensions"]))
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
        Parse extracted extensions and ingest into database.

        All extension versions are inserted without deduplication to preserve
        complete installation history for forensic analysis.
        """
        from core.database import insert_extensions

        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"records": 0, "extensions": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        extensions = manifest_data.get("extensions", [])
        evidence_label = config.get("evidence_label", "")

        # Continue statistics tracking with same run_id from extraction
        stats = StatisticsCollector.instance()
        if stats:
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Create warning collector for ingestion-phase warnings
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        if not extensions:
            callbacks.on_log("No extensions to ingest", "warning")
            self._write_warnings(evidence_conn, evidence_id, run_id, manifest_data, warning_collector, callbacks)
            if stats:
                stats.report_ingested(evidence_id, self.metadata.name, records=0, extensions=0)
                stats.finish_run(evidence_id, self.metadata.name, status="success")
            return {"records": 0, "extensions": 0}

        # Load known extensions reference list
        known_extensions = load_known_extensions()

        records = []
        failed_extensions = 0

        callbacks.on_progress(0, len(extensions), "Processing extensions")

        for i, ext in enumerate(extensions):
            if callbacks.is_cancelled():
                # Nothing is written; the frame rolls back
                return {"records": 0, "extensions": 0}

            callbacks.on_progress(i + 1, len(extensions), f"Processing {ext.get('name', 'unknown')}")

            # An extension that cannot be used does not cost the others (#233)
            try:
                records.append(self._build_extension_record(
                    ext,
                    run_id,
                    known_extensions,
                    warning_collector,
                ))
            except Exception as e:
                failed_extensions += 1
                error_msg = (
                    f"Failed to ingest the extension {ext.get('extension_id')} "
                    f"of {ext.get('source_path')} (copy {ext.get('file_path')}): {e}"
                )
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")

        # Deduplicate records by (browser, profile, extension_id, version,
        # source_path, partition): the same path on two partitions is two
        # records (#115)
        seen_records = set()
        unique_records = []
        for record in records:
            key = (
                record.get("browser", ""),
                record.get("profile", ""),
                record.get("extension_id", ""),
                record.get("version", ""),
                record.get("source_path", ""),
                record.get("partition_index"),
            )
            if key not in seen_records:
                seen_records.add(key)
                unique_records.append(record)
        if len(unique_records) < len(records):
            dedup_count = len(records) - len(unique_records)
            LOGGER.info(
                "Deduplicated %d duplicate extension records at ingestion",
                dedup_count,
            )
        records = unique_records

        # Batch insert (all unique versions retained)
        inserted = insert_extensions(evidence_conn, evidence_id, records)
        evidence_conn.commit()

        self._write_warnings(evidence_conn, evidence_id, run_id, manifest_data, warning_collector, callbacks)

        # Report ingested counts and finish statistics tracking
        if stats:
            stats.report_ingested(evidence_id, self.metadata.name, records=inserted, extensions=inserted)
            if failed_extensions:
                stats.report_failed(evidence_id, self.metadata.name, files=failed_extensions)
            stats.finish_run(
                evidence_id, self.metadata.name, status="partial" if failed_extensions else "success"
            )

        return {"records": inserted, "extensions": inserted, "failed_files": failed_extensions}

    def _write_warnings(
        self,
        evidence_conn,
        evidence_id: int,
        run_id: str,
        manifest_data: Dict[str, Any],
        warning_collector: ExtractionWarningCollector,
        callbacks: ExtractorCallbacks,
    ) -> None:
        """
        Write the warnings of the run: those the extraction kept in the
        manifest and those of this ingestion.

        The ingestion replaces the extractor's earlier warnings (#155), the
        ones the extraction wrote for this run among them; they are written
        again from the manifest. A manifest of an earlier version has none.
        Warnings that cannot be written are reported and none of them is kept.
        """
        from core.database.helpers.extraction_warnings import insert_extraction_warnings

        columns = (
            "warning_type", "severity", "category", "artifact_type",
            "source_file", "item_name", "item_value", "context_json",
        )
        stored = [
            {**{column: warning.get(column) for column in columns},
             "run_id": run_id, "extractor_name": self.metadata.name}
            for warning in manifest_data.get("extraction_warnings") or []
            if isinstance(warning, dict) and warning.get("warning_type") and warning.get("item_name")
        ]
        try:
            with file_unit(evidence_conn) as conn:
                warning_count = insert_extraction_warnings(conn, evidence_id, stored, commit=False) if stored else 0
                warning_count += warning_collector.flush_to_database(conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d warnings", warning_count)
        except Exception as e:
            LOGGER.warning("Failed to write the warnings: %s", e)
            callbacks.on_error("Failed to write the warnings of the run", str(e))

    def _build_extension_record(
        self,
        ext: Dict[str, Any],
        run_id: str,
        known_extensions: Dict[str, Any],
        warning_collector: ExtractionWarningCollector,
    ) -> Dict[str, Any]:
        """
        Build a database record for an extension.

        Args:
            ext: Extension info dict from extraction
            run_id: Run ID for this ingestion
            known_extensions: Known extensions reference data
            warning_collector: Warning collector for unknown values

        Returns:
            Record dict ready for database insertion
        """
        # Calculate permission risk from the names; the lists are stored whole
        permissions = ext.get("permissions", [])
        host_permissions = ext.get("host_permissions", [])
        permission_names = _permission_names(permissions)
        host_names = _permission_names(host_permissions)
        risk_level = calculate_risk_level(permission_names, host_names)

        # Convert risk level to numeric score
        risk_score_map = {"critical": 90, "high": 70, "medium": 40, "low": 10}
        risk_score = risk_score_map.get(risk_level, 0)

        # Build risk factors list
        risk_factors = self._build_risk_factors(ext, risk_level, permission_names, host_names)

        # Check against known extensions
        known_match = match_known_extension(
            ext.get("extension_id", ""),
            ext.get("name") or "",
            known_extensions,
        )

        # Get install location info
        install_location = ext.get("install_location")
        disable_reasons = ext.get("disable_reasons", 0)

        record = {
            "browser": ext.get("browser"),
            "profile": ext.get("profile"),
            "extension_id": ext.get("extension_id"),
            "name": "Unknown" if ext.get("name") is None else ext["name"],
            "version": ext.get("version"),
            "description": self._normalize_text_field(ext.get("description")),
            "author": self._normalize_text_field(ext.get("author")),
            "homepage_url": self._normalize_text_field(ext.get("homepage_url")),
            # None (unknown) when no state file has an entry for it (#160);
            # a manifest of an earlier version always holds a value
            "enabled": ext.get("enabled"),
            "manifest_version": ext.get("manifest_version"),
            "permissions": json.dumps(permissions) if permissions else None,
            "host_permissions": json.dumps(host_permissions) if host_permissions else None,
            "content_scripts": self._normalize_json_text_field(ext.get("content_scripts")),
            "install_time": ext.get("install_time_utc") or ext.get("install_time"),
            "update_time": ext.get("update_time_utc") or ext.get("update_time"),
            "risk_score": risk_score,
            "risk_factors": json.dumps(risk_factors) if risk_factors else None,
            "known_category": known_match.get("category") if known_match else None,
            # Preferences data
            "disable_reasons": disable_reasons if disable_reasons else None,
            "install_location": install_location,
            "install_location_text": INSTALL_LOCATION_MAP.get(install_location) if install_location else None,
            "from_webstore": ext.get("from_webstore"),
            "granted_permissions": self._normalize_json_text_field(ext.get("granted_permissions")),
            # The file the state came from (#160)
            "state_source_path": normalize_evidence_path(ext.get("state_source_path")),
            # Forensic provenance
            "run_id": run_id,
            "source_path": normalize_evidence_path(ext.get("source_path")),
            "partition_index": ext.get("partition_index"),
            "fs_type": ext.get("fs_type"),
            "logical_path": normalize_evidence_path(ext.get("logical_path")),
            "forensic_path": ext.get("forensic_path"),
            "notes": self._normalize_text_field(known_match.get("notes") if known_match else None),
        }

        # The texts come from the evidence: characters SQLite cannot store
        return bindable_record(record)

    def _build_risk_factors(
        self,
        ext: Dict[str, Any],
        risk_level: str,
        permissions: List[str],
        host_permissions: List[str],
    ) -> List[str]:
        """
        Build list of risk factors for an extension.

        Args:
            ext: Extension info dict
            risk_level: Calculated risk level
            permissions: Extension permissions
            host_permissions: Extension host permissions

        Returns:
            List of risk factor strings
        """
        risk_factors = []

        if risk_level == "critical":
            risk_factors.append(f"Critical risk: {risk_level}")
        elif risk_level == "high":
            risk_factors.append("High risk permissions detected")

        if "<all_urls>" in permissions or "<all_urls>" in host_permissions:
            risk_factors.append("Has access to all URLs")

        # Check for web request interception permissions
        web_request_perms = set(permissions) & WEB_REQUEST_PERMISSIONS
        if web_request_perms:
            risk_factors.append(f"Can intercept web traffic: {', '.join(web_request_perms)}")

        # Check for alternative update URL (potential malicious distribution)
        update_url = ext.get("update_url")
        if update_url and "clients2.google.com" not in update_url:
            risk_factors.append(f"Uses alternative update server: {update_url}")

        # Check for relaxed or missing CSP
        csp = ext.get("content_security_policy")
        if csp:
            if isinstance(csp, str) and "unsafe-eval" in csp:
                risk_factors.append("CSP allows unsafe-eval")
            elif isinstance(csp, dict):
                for policy in csp.values():
                    if isinstance(policy, str) and "unsafe-eval" in policy:
                        risk_factors.append("CSP allows unsafe-eval")
                        break

        # Add risk factors from Preferences data
        disable_reasons = ext.get("disable_reasons", 0)
        if disable_reasons:
            risk_factors.append(f"Disabled (reasons: {decode_disable_reasons(disable_reasons)})")

        if ext.get("from_webstore") == 0:
            risk_factors.append("Not from official webstore (sideloaded)")

        install_location = ext.get("install_location")
        if install_location == 4:  # Unpacked/developer mode
            risk_factors.append("Loaded in developer mode (unpacked)")

        return risk_factors

    @staticmethod
    def _file_list_lookup(
        evidence_conn,
        evidence_id: int,
        partition_index: Optional[int],
        *,
        directory_evidence: bool,
    ) -> Optional[Callable[[Sequence[str]], Dict[str, str]]]:
        """
        Lookup of script paths in the file list of an extension's partition,
        for scripts that could not be read (#135). None without a database
        connection: such scripts are then failed copies.
        """
        if evidence_conn is None:
            return None

        def lookup(paths):
            return listed_file_states(
                evidence_conn, evidence_id, partition_index, paths,
                directory_evidence=directory_evidence,
            )

        return lookup

    def _discover_relevant_partitions(
        self,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        paths_by_partition: Optional[Dict[Optional[int], List[str]]] = None,
        skipped_roots: Optional[List[EmbeddedRoot]] = None,
        embedded_roots_found: Optional[List[EmbeddedRoot]] = None,
        callbacks: Optional[ExtractorCallbacks] = None,
    ) -> List[Optional[int]]:
        """
        Find partitions containing extension manifests or Preferences files.

        The file list is the only source. Without a match the list is empty,
        and no partition is searched.

        If ``paths_by_partition`` is given, the file list paths found on each
        partition are added to it. If ``skipped_roots`` is given, the embedded
        roots that the search left out are added to it (#109).

        The embedded Chromium roots are discovered once, here, and added to
        ``embedded_roots_found`` if it is given (#100); with ``callbacks``,
        their number goes to the evidence log.

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file_list query failed
        """
        require_file_list(evidence_conn, evidence_id)

        embedded_roots = discover_embedded_roots(evidence_conn, evidence_id, callbacks=callbacks)
        if embedded_roots_found is not None:
            embedded_roots_found.extend(embedded_roots)

        partitions: set[Optional[int]] = set()
        for artifact, filenames in (
            # Secure Preferences and Preferences (#160)
            (STATE_ARTIFACT, list(CHROMIUM_ARTIFACTS[STATE_ARTIFACT])),
            ("extensions", ["manifest.json"]),
        ):
            path_patterns = set()
            for browser in browsers:
                if browser not in CHROMIUM_BROWSERS:
                    continue
                try:
                    for pattern in get_artifact_patterns(browser, artifact):
                        path_patterns.add(glob_to_sql_like(pattern))
                except ValueError:
                    continue

            result, _ = discover_artifacts_with_embedded_roots(
                evidence_conn,
                evidence_id,
                artifact=artifact,
                filename_patterns=filenames,
                path_patterns=sorted(path_patterns) if path_patterns else None,
                skipped_roots=skipped_roots,
                embedded_roots=embedded_roots,
            )
            partitions.update(result.matches_by_partition.keys())
            if paths_by_partition is not None:
                for partition, matches in result.matches_by_partition.items():
                    paths_by_partition.setdefault(partition, []).extend(
                        match.file_path for match in matches
                    )

        return sorted(partitions)

    def _normalize_text_field(self, value) -> Optional[str]:
        """Normalize a value for insertion into a TEXT column."""
        if value is None:
            return None
        if isinstance(value, str):
            return value
        if isinstance(value, (dict, list)):
            return json.dumps(value, ensure_ascii=False, sort_keys=True)
        return str(value)

    def _normalize_json_text_field(self, value) -> Optional[str]:
        """Normalize a value for insertion into a JSON-as-TEXT column."""
        if value is None or value == {} or value == []:
            return None
        if isinstance(value, str):
            return value
        return json.dumps(value, ensure_ascii=False, sort_keys=True)

    def _get_e01_context(self, evidence_fs) -> Dict[str, Any]:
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
