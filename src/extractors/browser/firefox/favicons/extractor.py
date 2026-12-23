"""
Firefox Favicons Extractor

Extracts favicon icons from Firefox, Tor Browser and the Firefox forks.

Features:
- Firefox favicons.sqlite parsing (moz_icons, moz_pages_w_icons, moz_icons_to_pages)
- Legacy Firefox support (moz_favicons table for Firefox < 55)
- Multi-partition support via file_list discovery
- Schema warning support for unknown tables/columns
- Icon deduplication via SHA256 hashing
- Size guardrails (skip icons > 1MB)
- Page URL to icon mapping
- StatisticsCollector integration
- Clean URL fields (no hash fallback pollution)
- URL integration: icon URLs and page URLs added to urls table
- Image integration: icons >= 64px added to images table with pHash

Data Sources:
- favicons.sqlite: moz_icons (icon data), moz_pages_w_icons (URLs), moz_icons_to_pages (mapping)
- Legacy: moz_favicons table (Firefox < 55, ~2017)

Notes:
- fixed_icon_url_hash in moz_icons is a numeric hash, not a URL - we don't use it as fallback
- Legacy moz_favicons support enables forensic analysis of older Firefox profiles
"""

from __future__ import annotations

import hashlib
import io
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List, Tuple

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
from .._patterns import (
    FIREFOX_BROWSERS,
    FIREFOX_ARTIFACTS,
)
from .._profile_search import ProfileSearch, find_profiles
from ...._shared.sqlite_companions import companion_stored_paths, copy_sqlite_companions
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
    require_file_list,
    abort_on_discovery_error,
)
from ...._shared.listed_file_read import listed_row, read_listed_file
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import UnreadParts, id_key, open_copy
from extractors._shared.urls import domain_and_scheme
from ._parsers import parse_favicons_database
from extractors._shared.extraction_warnings import ExtractionWarningCollector
from core.database import insert_browser_inventory, update_inventory_ingestion_status
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.phash import compute_phash, compute_phash_prefix
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.firefox.favicons")

# Minimum icon size for image table integration (64px - standard favicon size is 16px)
MIN_ICON_SIZE_FOR_IMAGES = 64


class FirefoxFaviconsExtractor(BaseExtractor):
    """
    Extract Firefox browser favicon icons from evidence images.

    Supports: Firefox, Firefox ESR, Tor Browser and the Firefox forks.

    Features:
    - Favicon icons with page mappings
    - Multi-partition support via file_list discovery
    - Schema warning support for unknown tables/columns
    - Icon deduplication via hashing
    - Size guardrails
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "favicon_mappings",
        "favicons",
        "urls",
        "image_discoveries",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    SUPPORTED_BROWSERS = list(FIREFOX_BROWSERS.keys())

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata."""
        return ExtractorMetadata(
            name="firefox_favicons",
            display_name="Firefox Favicons",
            description="Extract favicon icons from Firefox browsers (Firefox, Firefox ESR, Tor Browser, Firefox forks)",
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
        return case_root / "evidences" / evidence_label / "firefox_favicons"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract favicon databases from evidence.

        Copies favicons.sqlite databases to workspace.
        Uses file_list discovery for multi-partition support.
        """
        callbacks.on_step("Initializing Firefox favicon extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting Firefox favicons extraction (run_id=%s)", run_id)

        # Start statistics tracking
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")
        collector = self._get_statistics_collector()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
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

        callbacks.on_step("Scanning for favicon databases")

        # Discover favicon databases through the file list (all partitions)
        try:
            profiles = find_profiles(
                evidence_fs, evidence_conn, evidence_id, browsers_to_search, callbacks, manifest_data
            )
            files_by_partition = self._discover_via_file_list(
                evidence_fs, evidence_conn, evidence_id, browsers_to_search, callbacks,
                profiles=profiles,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "favicon databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        # Extract files from each partition
        total_files = sum(len(files) for files in files_by_partition.values())

        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=total_files)

        if not files_by_partition:
            # "partial" stays: a profiles.ini could not be read, so profiles may be missing
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Firefox favicon databases found")
            LOGGER.info("No Firefox favicon databases found")
        else:
            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90, #111).
            file_index = 0
            # The names of the copies of this run: two files never share one.
            # Ingestion writes the icons into "favicons".
            output_names = OutputNames(
                output_dir, own_names=["manifest.json", "favicons"]
            )
            for partition_index, file_list in files_by_partition.items():
                if callbacks.is_cancelled():
                    manifest_data["status"] = "cancelled"
                    break

                try:
                    with open_listed_partition(evidence_fs, partition_index) as part_fs:
                        for file_info in file_list:
                            if callbacks.is_cancelled():
                                break

                            file_index += 1
                            callbacks.on_progress(file_index, total_files, f"Copying {file_info['browser']} favicons")

                            try:
                                extracted = self._copy_database(
                                    part_fs, file_info, output_dir, callbacks,
                                    output_names=output_names,
                                    manifest_data=manifest_data,
                                    evidence_conn=evidence_conn,
                                    evidence_id=evidence_id,
                                )
                                if not extracted:
                                    raise RuntimeError("the copy could not be written")
                                manifest_data["files"].append(extracted)
                                callbacks.on_log(
                                    f"Copied {file_info['browser']} favicons: {file_info['logical_path']}", "info"
                                )
                            except Exception as e:
                                LOGGER.debug("Failed to copy %s: %s", file_info['logical_path'], e)
                                record_failed_copy(
                                    manifest_data, callbacks, file_info["logical_path"],
                                    partition_index, e,
                                )
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [f["logical_path"] for f in file_list],
                        exc.reason, "favicon database",
                    )
                    file_index += len(file_list)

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
            "Firefox favicons extraction complete: %d favicon DBs",
            len(manifest_data["files"]),
        )

        # Finish statistics tracking (exactly once)
        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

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
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", f"No manifest at {manifest_path}")
            return {"favicons": 0, "favicon_mappings": 0, "urls": 0, "images": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data["run_id"]
        files = manifest_data.get("files", [])
        evidence_label = config.get("evidence_label", "")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174)
        missing = missing_files(
            [*(f.get("local_path") for f in files), *companion_stored_paths(files)], output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"favicons": 0, "favicon_mappings": 0, "urls": 0, "images": 0}

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.metadata.name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        # Continue statistics tracking with same run_id
        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Handle empty case
        if not files:
            callbacks.on_log("No databases to ingest", "warning")
            if collector:
                collector.report_ingested(
                    evidence_id, self.metadata.name,
                    records=0, favicons=0, favicon_mappings=0, urls=0, images=0
                )
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"favicons": 0, "favicon_mappings": 0, "urls": 0, "images": 0}

        favicon_count = 0
        mapping_count = 0
        url_count = 0
        image_count = 0
        failed_files = 0

        callbacks.on_progress(0, len(files), "Processing databases")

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

            callbacks.on_progress(i + 1, len(files), f"Processing {browser} favicons")

            source_path = file_info.get("source_path", "")
            inventory_id = None
            try:
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=browser or "unknown",
                    artifact_type="favicons",
                    run_id=run_id,
                    extracted_path=inventory_path(db_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                    logical_path=source_path,
                    profile=profile,
                    partition_index=file_info.get("partition_index"),
                    fs_type=file_info.get("fs_type"),
                    forensic_path=source_path,
                    extraction_tool=manifest_data.get("extraction_tool"),
                    file_size_bytes=file_info.get("size_bytes"),
                    file_md5=file_info.get("md5"),
                    file_sha256=file_info.get("sha256"),
                )

                # An error takes back the rows of the file
                unread = UnreadParts("Firefox Favicons", source_path, db_path)
                with file_unit(evidence_conn) as unit_conn:
                    fc, mc, uc, ic = self._ingest_favicons(
                        db_path, unit_conn, evidence_id, run_id,
                        browser, profile, file_info, callbacks, output_dir,
                        warning_collector=warning_collector, unread=unread,
                    )
                    # A file read in part is not "ok" (#233)
                    update_inventory_ingestion_status(
                        unit_conn,
                        inventory_id=inventory_id,
                        status=unread.status,
                        urls_parsed=uc,
                        records_parsed=fc + mc,
                        notes=unread.note,
                    )
                favicon_count += fc
                mapping_count += mc
                url_count += uc
                image_count += ic
                if unread:
                    failed_files += 1

            except Exception as e:
                error_msg = f"Failed to ingest favicons from {source_path} (copy {db_path}): {e}"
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

        # Flush collected warnings to database before commit
        # (warnings that cannot be written are reported and none of them is kept)
        try:
            with file_unit(evidence_conn) as unit_conn:
                warning_count = warning_collector.flush_to_database(unit_conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)
        except Exception as e:
            LOGGER.warning("Failed to flush extraction warnings: %s", e)
            callbacks.on_error("Could not write the extraction warnings", str(e))

        evidence_conn.commit()

        # Report ingested counts and finish
        if collector:
            collector.report_ingested(
                evidence_id, self.metadata.name,
                records=favicon_count + mapping_count + url_count + image_count,
                favicons=favicon_count,
                favicon_mappings=mapping_count,
                urls=url_count,
                images=image_count
            )
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        return {
            "favicons": favicon_count,
            "favicon_mappings": mapping_count,
            "urls": url_count,
            "images": image_count,
            # The ingestion frame ends a run with failed files "partial"
            "failed_files": failed_files,
        }

    # =========================================================================
    # Discovery Methods
    # =========================================================================

    def _discover_via_file_list(
        self,
        evidence_fs,
        evidence_conn,
        evidence_id: int,
        browsers: List[str],
        callbacks: ExtractorCallbacks,
        profiles: Optional[ProfileSearch] = None,
    ) -> Dict[int, List[Dict]]:
        """
        Discover favicon databases using file_list for multi-partition support.

        The file list is the only source: no filesystem is searched.

        Returns dict mapping partition_index -> list of file info dicts;
        empty if the file list has no match.

        Raises:
            FileListMissingError: If the evidence has no file list
            FileListQueryError: If a file list query fails
        """
        require_file_list(evidence_conn, evidence_id)

        # Path patterns from the profile roots of the browsers searched,
        # every browser of the family; Firefox ESR has the roots of Firefox
        # (#136, #162)
        profiles = profiles or ProfileSearch(browsers)
        path_patterns = profiles.like_patterns()
        if not path_patterns:
            # Never reached with the browsers of the family; an empty list
            # would mean no path filter at all
            return {}

        # Query file_list for favicons.sqlite files
        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=["favicons.sqlite"],
            path_patterns=path_patterns,
            path_patterns_are_like=True,
            match_check=profiles.check,
        )

        if result.is_empty:
            callbacks.on_log(
                "No favicons.sqlite files found in file_list",
                "info"
            )
            return {}

        if result.is_multi_partition:
            callbacks.on_log(
                f"Found favicons.sqlite on {len(result.partitions_with_matches)} partitions: {result.partitions_with_matches}",
                "info"
            )

        # Convert FileListMatch objects to extractor's expected format
        files_by_partition: Dict[int, List[Dict]] = {}

        for partition_index, matches in result.matches_by_partition.items():
            files_list = []
            for match in matches:
                # Detect browser from path
                browser = profiles.browser_of(match.file_path, match.partition_index)
                if browser and browser not in browsers:
                    continue  # Skip if browser not in selection

                profile = profiles.profile_of(match.file_path, match.partition_index)

                files_list.append({
                    "logical_path": match.file_path,
                    "browser": browser or "firefox",
                    "profile": profile,
                    "artifact_type": "favicons",
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })

            if files_list:
                files_by_partition[partition_index] = files_list

        return files_by_partition

    # =========================================================================
    # File Copy Methods
    # =========================================================================

    def _copy_database(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
        *,
        manifest_data: Optional[Dict[str, Any]] = None,
        evidence_conn=None,
        evidence_id: Optional[int] = None,
    ) -> Optional[Dict]:
        """
        Copy a single database file and its journal files.

        Raises the error of a file that cannot be read: the caller records
        the failed copy (#90). The ``-wal``, ``-journal`` and ``-shm`` files
        go beside the copy (#151); one that the file list has and that cannot
        be copied is recorded in ``manifest_data``.
        """
        source_path = file_info["logical_path"]
        read = read_listed_file(evidence_fs, source_path, file_info)
        content = read.content
        if output_names is None:
            output_names = OutputNames(
                output_dir, own_names=["manifest.json", "favicons"]
            )
        result = self._copy_database_from_content(
            file_info, content, output_dir, callbacks, output_names=output_names,
        )
        if result:
            result.update(read.record())
            result["companion_files"] = copy_sqlite_companions(
                evidence_fs, source_path,
                resolve_stored_path(result["local_path"], output_dir), output_dir,
                output_names=output_names,
                partition_index=file_info.get("partition_index", 0),
                manifest_data=manifest_data, callbacks=callbacks,
                evidence_conn=evidence_conn, evidence_id=evidence_id,
            )
        return result

    def _copy_database_from_content(
        self,
        file_info: Dict,
        content: bytes,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
    ) -> Optional[Dict]:
        """Copy database content to output directory with collision-safe naming.

        The name holds a short hash of the content: ``output_names`` holds
        the names given in this run, and a second file that would get the
        same name gets a numbered copy.
        """
        try:
            source_path = file_info["logical_path"]
            browser = file_info["browser"]
            profile = file_info["profile"]
            partition_index = file_info.get("partition_index", 0)

            # Calculate hashes
            md5 = hashlib.md5(content).hexdigest()
            sha256 = hashlib.sha256(content).hexdigest()

            # Generate safe filename with hash prefix to prevent collisions
            safe_browser = re.sub(r'[^a-zA-Z0-9_-]', '_', browser)
            safe_profile = re.sub(r'[^a-zA-Z0-9_-]', '_', profile)
            original_name = Path(source_path).name
            content_hash = sha256[:8]

            # Format: {browser}_{profile}_{hash}_{original_name}
            filename = f"{safe_browser}_{safe_profile}_{content_hash}_{original_name}"

            if output_names is None:
                output_names = OutputNames(
                    output_dir, own_names=["manifest.json", "favicons"]
                )
            dest_path = output_names.unique(safe_name(filename, 200), source_path)
            dest_path.write_bytes(content)

            return {
                "local_path": stored_path(dest_path, output_dir),
                "source_path": source_path,
                "logical_path": source_path,
                "browser": browser,
                "profile": profile,
                "artifact_type": "favicons",
                "md5": md5,
                "sha256": sha256,
                "size_bytes": len(content),
                "partition_index": partition_index,
            }

        except Exception as e:
            LOGGER.error("Failed to copy database: %s", e)
            return None

    # =========================================================================
    # Ingestion Methods
    # =========================================================================

    def _ingest_favicons(
        self,
        db_path: Path,
        evidence_conn,
        evidence_id: int,
        run_id: str,
        browser: str,
        profile: str,
        file_info: Dict,
        callbacks: ExtractorCallbacks,
        output_dir: Path,
        *,
        warning_collector: Optional[ExtractionWarningCollector] = None,
        unread: Optional[UnreadParts] = None,
    ) -> Tuple[int, int, int, int]:
        """Ingest favicon data from a favicons.sqlite database.

        What cannot be read is added to ``unread`` and reported, the rest is
        stored (#233). The address of an icon without a picture and those of
        its pages go into the URL list only: there is no icon to show.

        Raises ``PartNotRead`` when something could not be read and nothing
        was; without ``unread`` as soon as something cannot be read.

        Returns:
            Tuple of (favicon_count, mapping_count, url_count, image_count)
        """
        from core.database import insert_favicon_mappings, insert_favicon_with_status, insert_urls

        favicon_count = 0
        mapping_count = 0
        url_count = 0
        image_count = 0

        source_file = file_info.get("source_path", str(db_path))
        try:
            # Read-only: an open that may write would move the -wal into the
            # copy and delete it (#151)
            with open_copy(db_path, callbacks) as conn:
                # Parse database using new parser module
                icons, page_mappings, is_legacy = parse_favicons_database(
                    conn, source_file, warning_collector=warning_collector, unread=unread
                )
            if unread is not None:
                # An icon with neither a picture nor an address gives no row
                unread.raise_if_nothing(
                    [icon for icon in icons if icon["data"] is not None or icon["icon_url"]], page_mappings
                )
        except Exception as e:
            if warning_collector:
                warning_collector.add_file_corrupt(filename=source_file, error=str(e), artifact_type="favicons")
            # The file is reported by the caller
            raise

        # Process icons
        discovered_by = f"firefox_favicons:{self.metadata.version}"
        collected_urls: List[Dict[str, Any]] = []
        icon_id_map: Dict[str, int] = {}  # original_id -> favicon_id

        for icon in icons:
            # Collect icon URL for batch insert
            if icon["icon_url"]:
                collected_urls.append(self._make_url_record(
                    url=icon["icon_url"],
                    discovered_by=discovered_by,
                    run_id=run_id,
                    source_path=file_info.get("source_path"),
                    context=f"favicon_icon:{browser}:{profile}",
                ))
            if icon["data"] is None:
                continue

            # An icon already stored from this database writes no row;
            # its pages are mapped to the existing row, but it is not
            # counted again (#116).
            favicon_id, inserted = insert_favicon_with_status(
                evidence_conn, evidence_id,
                browser=browser,
                icon_url=icon["icon_url"] or "",
                profile=profile,
                icon_type=icon["icon_type"],
                width=icon["width"],
                height=None,
                icon_md5=icon["icon_md5"],
                icon_sha256=icon["icon_sha256"],
                run_id=run_id,
                source_path=file_info.get("source_path"),
                partition_index=file_info.get("partition_index"),
                fs_type=file_info.get("fs_type"),
                logical_path=file_info.get("source_path"),
                forensic_path=file_info.get("source_path"),
                notes="Legacy schema" if is_legacy else None,
            )

            if favicon_id:
                if inserted:
                    favicon_count += 1
                icon_id_map[id_key(icon["id"])] = favicon_id

                # Add large icons to images table
                if icon["width"] and icon["width"] >= MIN_ICON_SIZE_FOR_IMAGES:
                    image_count += self._store_picture(
                        unread,
                        evidence_conn=evidence_conn,
                        evidence_id=evidence_id,
                        icon_data=icon["data"],
                        icon_sha256=icon["icon_sha256"],
                        icon_md5=icon["icon_md5"],
                        icon_url=icon["icon_url"],
                        run_id=run_id,
                        file_info=file_info,
                        browser=browser,
                        profile=profile,
                        output_dir=output_dir,
                    )

        # Process page mappings
        mappings_to_insert = []
        for mapping in page_mappings:
            if id_key(mapping["icon_id"]) in icon_id_map:
                mappings_to_insert.append({
                    "favicon_id": icon_id_map[id_key(mapping["icon_id"])],
                    "page_url": mapping["page_url"],
                    "browser": browser,
                    "profile": profile,
                    "run_id": run_id,
                })
            # Collect page URL for batch insert
            if mapping["page_url"]:
                collected_urls.append(self._make_url_record(
                    url=mapping["page_url"],
                    discovered_by=discovered_by,
                    run_id=run_id,
                    source_path=file_info.get("source_path"),
                    context=f"favicon_page:{browser}:{profile}",
                ))
        if mappings_to_insert:
            mapping_count = insert_favicon_mappings(evidence_conn, evidence_id, mappings_to_insert)

        # Batch insert all URLs
        if collected_urls:
            insert_urls(evidence_conn, evidence_id, collected_urls)
            url_count = len(collected_urls)
            LOGGER.info("Inserted %d URLs from favicons", url_count)

        # Last: a picture that cannot be written is one of the reasons
        if unread is not None:
            unread.report(callbacks, LOGGER)

        return favicon_count, mapping_count, url_count, image_count

    # =========================================================================
    # Helper Methods
    # =========================================================================

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance if available."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except ImportError:
            return None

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

    def _make_url_record(
        self,
        url: str,
        discovered_by: str,
        run_id: str,
        source_path: Optional[str],
        context: str,
    ) -> Dict[str, Any]:
        """Create a URL record for insertion into urls table.

        Note: first_seen_utc is set to None because Firefox favicons.sqlite
        does not store creation/visit timestamps for favicon URLs.
        The expire_ms field is an expiration time, not a first-seen time.
        """
        domain, scheme = domain_and_scheme(url)
        return {
            "url": url,
            "domain": domain,
            "scheme": scheme,
            "discovered_by": discovered_by,
            "run_id": run_id,
            "source_path": source_path,
            "context": context,
            "first_seen_utc": None,  # No creation timestamp in favicons.sqlite
        }

    def _store_picture(self, unread: Optional[UnreadParts], **picture) -> int:
        """``_insert_icon_as_image``; a picture whose file cannot be written
        is left out and counted, its icon stays."""
        try:
            return self._insert_icon_as_image(**picture)
        except OSError as error:
            if unread is None:
                raise
            unread.rows("icons", "picture file(s)").add(
                OSError(f"the file could not be written: {error}")
            )
            return 0

    def _insert_icon_as_image(
        self,
        evidence_conn,
        evidence_id: int,
        icon_data: bytes,
        icon_sha256: str,
        icon_md5: str,
        icon_url: Optional[str],
        run_id: str,
        file_info: Dict,
        browser: str,
        profile: str,
        output_dir: Path,
    ) -> int:
        """Insert icon as image with discovery record and write it to disk.

        A file that cannot be written raises ``OSError``, and the image has
        no row then.

        Returns:
            1, the number of images inserted or enriched
        """
        from core.database import insert_image_with_discovery

        # Generate paths for the image file
        # rel_path format: favicons/<browser>/<hash_prefix>/<sha256>.<ext>
        # Determine extension from magic bytes
        ext = self._detect_image_extension(icon_data)
        rel_path = f"favicons/{browser}/{icon_sha256[:2]}/{icon_sha256}.{ext}"
        filename = f"{icon_sha256}.{ext}"

        # Check if file already exists before writing
        image_dir = output_dir / "favicons" / browser / icon_sha256[:2]
        image_path = image_dir / filename

        # Compute pHash from icon bytes
        phash = compute_phash(io.BytesIO(icon_data))
        phash_prefix = compute_phash_prefix(phash)

        image_data = {
            "rel_path": rel_path,
            "filename": filename,
            "md5": icon_md5,
            "sha256": icon_sha256,
            "phash": phash,
            "phash_prefix": phash_prefix,
            "size_bytes": len(icon_data),
            "notes": f"Favicon from {browser}/{profile}",
        }

        discovery_data = {
            "discovered_by": "firefox_favicons",
            "run_id": run_id,
            "extractor_version": self.metadata.version,
            "source_path": file_info.get("source_path"),
            "cache_url": icon_url,  # Store icon URL as cache_url for provenance
        }

        # The file first: without it the image gets no row
        written = not image_path.exists()
        if written:
            image_dir.mkdir(parents=True, exist_ok=True)
            try:
                image_path.write_bytes(icon_data)
            except OSError:
                image_path.unlink(missing_ok=True)
                raise

        image_id, was_inserted = insert_image_with_discovery(
            evidence_conn, evidence_id, image_data, discovery_data
        )
        if was_inserted:
            LOGGER.debug("Inserted favicon as image id=%d (sha256=%s)", image_id, icon_sha256[:8])
        else:
            # The image has its file from an earlier find. One of this
            # extractor is written again: a new extraction empties the folder
            [stored] = evidence_conn.execute("SELECT rel_path FROM images WHERE id = ?", (image_id,)).fetchone()
            if written and stored != rel_path:
                image_path.unlink()
            LOGGER.debug("Enriched existing image id=%d with favicon discovery", image_id)

        return 1

    def _detect_image_extension(self, data: bytes) -> str:
        """Detect image format from magic bytes and return appropriate extension."""
        if len(data) < 8:
            return "ico"

        # PNG: 89 50 4E 47 0D 0A 1A 0A
        if data[:8] == b'\x89PNG\r\n\x1a\n':
            return "png"
        # JPEG: FF D8 FF
        if data[:3] == b'\xff\xd8\xff':
            return "jpg"
        # GIF: GIF87a or GIF89a
        if data[:6] in (b'GIF87a', b'GIF89a'):
            return "gif"
        # WebP: RIFF....WEBP
        if data[:4] == b'RIFF' and data[8:12] == b'WEBP':
            return "webp"
        # BMP: BM
        if data[:2] == b'BM':
            return "bmp"
        # ICO: 00 00 01 00
        if data[:4] == b'\x00\x00\x01\x00':
            return "ico"
        # SVG: starts with <svg or <?xml (check first 100 bytes for svg tag)
        text_start = data[:100].lower()
        if b'<svg' in text_start or (b'<?xml' in text_start and b'svg' in text_start):
            return "svg"

        # Default to bin for unknown binary data
        return "bin"
