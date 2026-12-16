"""
Internet Explorer Favorites Extractor

Extracts bookmarks/favorites from .url shortcut files in the Favorites folder.

IE/Edge favorites are stored as Windows URL shortcut files (.url) which are
INI-style text files containing:
- URL - The bookmark URL
- IconFile - Optional icon path
- IconIndex - Icon index in the file
- Modified - Optional modification timestamp

Favorites folder locations:
- Users/{username}/Favorites/*.url
- Users/{username}/Favorites/**/*.url (subfolders = bookmark folders)

Features:
- INI-style .url file parsing
- Folder hierarchy extraction
- Multi-user support
- Multi-partition discovery via file_list
- Integration with bookmarks table
"""

from __future__ import annotations

import configparser
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.file_unit import file_unit
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ...._shared.listed_file_read import listed_row, read_listed_file, stat_listed_file
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    require_file_list,
    abort_on_discovery_error,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
)
from .._patterns import (
    detect_browser_from_path,
    extract_user_from_path,
)
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_bookmark_row,
    insert_browser_inventory,
    insert_urls,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for


LOGGER = get_logger("extractors.browser.ie_legacy.favorites")


class IEFavoritesExtractor(BaseExtractor):
    """
    Extract IE/Legacy Edge favorites (bookmarks) from .url files.

    This extractor scans for .url shortcut files in the Favorites folder
    and parses them to extract bookmark URLs.

    Unlike the WebCache-based extractors, this handles both extraction
    AND ingestion since .url files are simple text files that can be
    parsed directly.

    Workflow:
    1. Scan evidence for .url files in Favorites folders
    2. Copy files to workspace (optional, for forensic preservation)
    3. Parse INI-style content
    4. Insert into bookmarks table
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("bookmarks", "urls", "browser_cache_inventory")

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="ie_favorites",
            display_name="IE/Edge Favorites",
            description="Extract bookmarks from .url shortcut files",
            category="browser",
            requires_tools=[],  # Pure Python
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        if evidence_fs is None:
            return False, "No evidence filesystem mounted"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """Check if ingestion can run (manifest exists)."""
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
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "ie_favorites"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract .url files from evidence.

        Workflow:
            1. Generate run_id
            2. Scan evidence for .url files (all partitions via file_list)
            3. Copy files to output_dir/ with metadata
            4. Write manifest.json
        """
        callbacks.on_step("Initializing IE/Edge Favorites extraction")

        # Generate run_id
        run_id = run_id_for(config)
        LOGGER.info("Starting IE/Edge Favorites extraction (run_id=%s)", run_id)

        # Create output directory
        output_dir.mkdir(parents=True, exist_ok=True)

        # Get configuration
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        # Start statistics tracking
        collector = self._get_statistics_collector()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Initialize manifest
        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "multi_partition_extraction": True,
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "files": [],
            "status": "ok",
            "notes": [],
        }

        # Scan for .url files
        callbacks.on_step("Scanning for .url favorites files")

        try:
            count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Favorites .url files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        callbacks.on_log(f"Using file_list discovery ({count:,} files indexed)", "info")
        try:
            files_by_partition = self._discover_files_multi_partition(
                evidence_conn, evidence_id, callbacks
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Favorites .url files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        # Flatten for counting
        all_files = []
        for files_list in files_by_partition.values():
            all_files.extend(files_list)

        # Update manifest with partition info
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())
        manifest_data["partitions_with_artifacts"] = sorted(
            p for p, files in files_by_partition.items() if files
        )

        # Report discovered files
        if collector:
            collector.report_discovered(evidence_id, self.metadata.name, files=len(all_files))

        callbacks.on_log(f"Found {len(all_files)} .url file(s) across {len(manifest_data['partitions_with_artifacts'])} partition(s)", "info")

        if not all_files:
            LOGGER.info("No .url files found in any Favorites folders")
            callbacks.on_log("No .url files found in any Favorites folders", "warning")
            manifest_data["notes"].append("No .url files found in Favorites folders")
        else:
            callbacks.on_log(f"Starting extraction of {len(all_files)} favorites file(s)", "info")
            callbacks.on_progress(0, len(all_files), "Extracting favorites")

            file_index = 0
            # The names of the copies of this run: two files never share one
            output_names = OutputNames(output_dir, own_names=["manifest.json"])

            # Every file is read from the partition the file list gives for
            # it. A partition that cannot be read is skipped (#79, #90, #111).
            for partition_index in sorted(files_by_partition.keys()):
                partition_files = files_by_partition[partition_index]

                try:
                    with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                        for file_info in partition_files:
                            if callbacks.is_cancelled():
                                manifest_data["status"] = "cancelled"
                                break

                            file_index += 1
                            callbacks.on_progress(
                                file_index, len(all_files),
                                f"Copying {file_info.get('name', 'unknown')}"
                            )

                            try:
                                result = self._extract_file(
                                    fs_to_use, file_info, output_dir, callbacks,
                                    output_names=output_names,
                                )
                                result["partition_index"] = partition_index
                                manifest_data["files"].append(result)
                            except Exception as e:
                                LOGGER.error(
                                    "Failed to extract %s: %s", file_info.get("logical_path"), e,
                                    exc_info=True,
                                )
                                record_failed_copy(
                                    manifest_data, callbacks, file_info.get("logical_path"),
                                    partition_index, e,
                                )
                                if collector:
                                    collector.report_failed(evidence_id, self.metadata.name, files=1)
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_index,
                        [file_info["logical_path"] for file_info in partition_files],
                        exc.reason, "favorites file",
                    )
                    file_index += len(partition_files)

        # Finish statistics
        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        # Write manifest
        callbacks.on_step("Writing manifest")
        (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))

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

        # Log completion summary
        successful_files = len([f for f in manifest_data["files"] if f.get("copy_status") == "ok"])
        LOGGER.info(
            "IE/Edge Favorites extraction complete: %d/%d files extracted, status=%s",
            successful_files,
            len(all_files) if all_files else 0,
            manifest_data["status"],
        )
        callbacks.on_log(
            f"Extraction complete: {successful_files} file(s) extracted successfully",
            "info" if manifest_data["status"] == "ok" else "warning"
        )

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
        Parse extracted .url files and ingest into database.

        Workflow:
            1. Read manifest.json
            2. For each .url file:
               - Parse INI-style content
               - Extract URL and metadata
               - Insert into bookmarks table
               - Cross-post URL to urls table
            3. Return counts
        """
        from urllib.parse import urlparse

        callbacks.on_step("Reading favorites manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"bookmarks": 0, "urls": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id") or run_id_for(config)
        evidence_label = config.get("evidence_label", "")
        files = manifest_data.get("files", [])

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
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
            return {"bookmarks": 0, "urls": 0}

        # Continue statistics tracking
        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        callbacks.on_log(f"Found {len(files)} extracted file(s) in manifest", "info")

        if not files:
            callbacks.on_log("No files to ingest - manifest is empty", "warning")
            if collector:
                collector.finish_run(evidence_id, self.metadata.name, status="success")
            return {"bookmarks": 0, "urls": 0}

        total_bookmarks = 0
        failed_files = 0
        url_records = []  # Collect URLs for unified urls table

        callbacks.on_progress(0, len(files), "Parsing favorites")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            callbacks.on_progress(
                i + 1, len(files),
                f"Parsing {file_entry.get('name', 'unknown')}"
            )

            inventory_id = None
            file_url_records = []
            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                db_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                if not db_path.exists():
                    callbacks.on_log(f"File not found: {db_path}", "warning")
                    failed_files += 1
                    continue

                # Register in browser inventory
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=file_entry.get("browser", "ie"),
                    artifact_type="bookmarks",
                    run_id=run_id,
                    extracted_path=inventory_path(db_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                    logical_path=file_entry.get("logical_path", ""),
                    profile=file_entry.get("user"),
                    partition_index=file_entry.get("partition_index"),
                )

                # Parse and insert; a file that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    bookmark = self._parse_url_file(db_path, file_entry, run_id)

                    if bookmark and bookmark.get("url"):
                        insert_bookmark_row(
                            conn,
                            evidence_id=evidence_id,
                            **bookmark
                        )

                        # Collect URL for unified urls table (dual-write)
                        url = bookmark["url"]
                        if not url.startswith(("javascript:", "data:")):
                            try:
                                parsed = urlparse(url)
                                browser = file_entry.get("browser", "ie")
                                user = file_entry.get("user", "unknown")
                                file_url_records.append({
                                    "url": url,
                                    "domain": parsed.netloc or None,
                                    "scheme": parsed.scheme or None,
                                    "discovered_by": bookmark.get("discovered_by", f"{self.metadata.name}:{self.metadata.version}:{run_id}"),
                                    "run_id": run_id,
                                    "source_path": file_entry.get("logical_path", ""),
                                    "context": f"bookmark:{browser}:{user}",
                                    "first_seen_utc": bookmark.get("date_added"),
                                })
                            except Exception as e:
                                LOGGER.debug("Failed to parse URL for cross-post: %s - %s", url[:100], e)

                        update_inventory_ingestion_status(
                            conn,
                            inventory_id=inventory_id,
                            status="ok",
                            records_parsed=1,
                        )
                    else:
                        update_inventory_ingestion_status(
                            conn,
                            inventory_id=inventory_id,
                            status="ok",
                            records_parsed=0,
                            notes="No URL found in file",
                        )

                if bookmark and bookmark.get("url"):
                    total_bookmarks += 1
                    url_records.extend(file_url_records)

            except Exception as e:
                error_msg = f"Failed to parse {file_entry.get('extracted_path')}: {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                failed_files += 1
                if inventory_id:
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=str(e),
                    )

        if callbacks.is_cancelled():
            return {"bookmarks": total_bookmarks, "urls": 0}

        # Cross-post URLs to unified urls table for analysis (a write error
        # ends the ingestion: it is rolled back)
        if url_records:
            insert_urls(evidence_conn, evidence_id, url_records)
            LOGGER.debug("Cross-posted %d favorite URLs to urls table", len(url_records))

        evidence_conn.commit()

        # Report final statistics
        if collector:
            collector.report_ingested(
                evidence_id, self.metadata.name,
                records=total_bookmarks,
            )
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        # Log detailed completion summary
        callbacks.on_log(
            f"Ingestion complete: {total_bookmarks} bookmark(s), {len(url_records)} URL(s), {failed_files} failed",
            "info" if failed_files == 0 else "warning"
        )
        LOGGER.info(
            "IE/Edge Favorites ingestion complete: %d bookmarks, %d URLs, %d failed files",
            total_bookmarks, len(url_records), failed_files
        )

        return {"bookmarks": total_bookmarks, "urls": len(url_records), "failed_files": failed_files}

    # =========================================================================
    # Private Helper Methods
    # =========================================================================

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance (may be None in tests)."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except Exception:
            return None

    def _discover_files_multi_partition(
        self,
        evidence_conn,
        evidence_id: int,
        callbacks: ExtractorCallbacks,
    ) -> Dict[int, List[Dict]]:
        """Discover .url files across ALL partitions using file_list."""
        result = discover_from_file_list(
            evidence_conn,
            evidence_id,
            filename_patterns=["*.url"],
            path_patterns=["%Favorites%"],
        )

        if result.is_empty:
            callbacks.on_log("No Favorites .url files found in file_list", "info")
            return {}

        files_by_partition: Dict[int, List[Dict]] = {}

        for partition_index, matches in result.matches_by_partition.items():
            files_list = []
            for match in matches:
                if not match.file_name.lower().endswith(".url"):
                    continue

                browser = detect_browser_from_path(match.file_path)
                user = extract_user_from_path(match.file_path)
                folder_path = self._extract_folder_path(match.file_path)
                name = Path(match.file_name).stem

                files_list.append({
                    "logical_path": match.file_path,
                    "browser": browser,
                    "user": user,
                    "name": name,
                    "folder_path": folder_path,
                    "partition_index": partition_index,
                    "inode": match.inode,
                    "size_bytes": match.size_bytes,
                    **listed_row(match),
                })

            if files_list:
                files_by_partition[partition_index] = files_list

        return files_by_partition

    def _extract_folder_path(self, file_path: str) -> str:
        """Extract folder hierarchy from Favorites path."""
        # Normalize path
        path = file_path.replace("\\", "/")

        # Find Favorites folder
        parts = path.split("/")
        try:
            fav_idx = next(
                i for i, p in enumerate(parts)
                if p.lower() == "favorites"
            )
            # Get subfolders between Favorites and the file
            subfolders = parts[fav_idx + 1:-1]  # Exclude Favorites and filename
            return "/".join(subfolders) if subfolders else ""
        except StopIteration:
            return ""

    def _extract_file(
        self,
        evidence_fs,
        file_info: Dict,
        output_dir: Path,
        callbacks: ExtractorCallbacks,
        output_names: Optional[OutputNames] = None,
    ) -> Dict:
        """Copy .url file from evidence to workspace.

        ``output_names`` holds the names given in this run: two files of the
        evidence never get the same copy.
        """
        source_path = file_info["logical_path"]
        user = file_info.get("user", "unknown")
        name = file_info.get("name", "unknown")
        folder = file_info.get("folder_path", "")

        # Create output filename with path hash for collision prevention
        # Path hash prevents collisions when same user/folder exists in different locations
        safe_user = user.replace(" ", "_").replace("/", "_").replace("\\", "_")
        safe_folder = folder.replace("/", "_").replace("\\", "_") if folder else "root"
        path_hash = hashlib.sha256(source_path.encode()).hexdigest()[:8]
        partition_index = file_info.get("partition_index", 0)
        base_filename = f"p{partition_index}_{safe_user}_{safe_folder}_{path_hash}_{name}"

        # Get original timestamps from evidence BEFORE copying
        crtime_epoch = None
        mtime_epoch = None
        try:
            # Of the entry that is read below, with the same row (#227)
            stat_info = stat_listed_file(evidence_fs, source_path, file_info)
            crtime_epoch = stat_info.crtime_epoch
            mtime_epoch = stat_info.mtime_epoch
        except Exception as e:
            LOGGER.debug("Failed to stat %s: %s", source_path, e)

        # Read and write file
        read = read_listed_file(evidence_fs, source_path, file_info)
        file_content = read.content
        # The hash is short: two paths with the same hash get numbered copies
        if output_names is None:
            output_names = OutputNames(output_dir, own_names=["manifest.json"])
        dest_path = output_names.unique(safe_name(f"{base_filename}.url", 200), source_path)
        dest_path.write_bytes(file_content)

        # Calculate hashes
        md5 = hashlib.md5(file_content).hexdigest()
        sha256 = hashlib.sha256(file_content).hexdigest()

        return {
            "copy_status": "ok",
            "size_bytes": len(file_content),
            "md5": md5,
            "sha256": sha256,
            "extracted_path": stored_path(dest_path, output_dir),
            "logical_path": source_path,
            "browser": file_info.get("browser", "ie"),
            "user": user,
            "name": name,
            "folder_path": folder,
            "crtime_epoch": crtime_epoch,
            "mtime_epoch": mtime_epoch,
            **read.record(),
        }

    def _parse_url_file(
        self,
        file_path: Path,
        file_entry: Dict,
        run_id: str
    ) -> Optional[Dict]:
        """
        Parse a .url shortcut file.

        Format is INI-style:
        [InternetShortcut]
        URL=http://example.com
        IconFile=...
        IconIndex=...
        """
        # Try multiple encodings: UTF-8, UTF-16, Windows-1252, Latin-1
        content = None
        raw_bytes = file_path.read_bytes()

        for encoding in ("utf-8", "utf-16", "cp1252", "latin-1"):
            try:
                content = raw_bytes.decode(encoding)
                # Validate we got something reasonable
                if "[" in content or "url=" in content.lower():
                    break
            except (UnicodeDecodeError, LookupError):
                continue

        if content is None:
            # Last resort: force decode with replacement
            content = raw_bytes.decode("utf-8", errors="replace")

        # Parse as INI
        config = configparser.ConfigParser(interpolation=None)
        try:
            config.read_string(content)
        except Exception:
            # Try to extract URL manually
            for line in content.splitlines():
                if line.lower().startswith("url="):
                    url = line[4:].strip()
                    return self._build_bookmark_record(url, file_entry, run_id, file_path)
            return None

        # Get URL from InternetShortcut section
        url = None
        if config.has_section("InternetShortcut"):
            url = config.get("InternetShortcut", "URL", fallback=None)
        elif config.has_section("DEFAULT"):
            url = config.get("DEFAULT", "URL", fallback=None)

        if not url:
            return None

        return self._build_bookmark_record(url, file_entry, run_id, file_path)

    def _build_bookmark_record(
        self,
        url: str,
        file_entry: Dict,
        run_id: str,
        extracted_path: Optional[Path] = None,
    ) -> Dict:
        """Build bookmark record for database insertion."""
        # Use original evidence timestamps (crtime preferred, then mtime)
        # These are captured during extraction and stored in the manifest
        date_added = None

        # Priority: crtime (creation time) > mtime (modification time)
        crtime_epoch = file_entry.get("crtime_epoch")
        mtime_epoch = file_entry.get("mtime_epoch")

        if crtime_epoch is not None:
            try:
                date_added = datetime.fromtimestamp(crtime_epoch, tz=timezone.utc).isoformat()
            except (ValueError, OSError, OverflowError):
                pass

        if date_added is None and mtime_epoch is not None:
            try:
                date_added = datetime.fromtimestamp(mtime_epoch, tz=timezone.utc).isoformat()
            except (ValueError, OSError, OverflowError):
                pass

        return {
            "browser": file_entry.get("browser", "ie"),
            "profile": file_entry.get("user", "unknown"),
            "url": url,
            "title": file_entry.get("name", ""),
            "folder_path": file_entry.get("folder_path", ""),
            "source_path": file_entry.get("logical_path", ""),
            "discovered_by": f"{self.metadata.name}:{self.metadata.version}:{run_id}",
            "run_id": run_id,
            "partition_index": file_entry.get("partition_index", 0),
            "date_added_utc": date_added,
        }
