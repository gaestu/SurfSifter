"""
Edge Legacy Reading List Extractor.

Extracts reading list entries from Legacy Edge (EdgeHTML/UWP) browser.

Legacy Edge stored a "Reading List" feature for saving articles to read later.
This data is stored in the UWP package at:
    Microsoft.MicrosoftEdge_*/AC/MicrosoftEdge/User/Default/ReadingList/

File Format:
- Individual files per saved article
- May be JSON, XML, or proprietary format

Forensic Value:
- Shows articles user intended to read
- Contains original URLs and metadata
- May indicate interests and research topics
- Often forgotten during anti-forensic measures

Dependencies:
- None (pure Python parsing)
"""

from __future__ import annotations

import hashlib
import json
import xml.etree.ElementTree as ET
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
from ...._shared.log_text import log_safe
from ...._shared.listed_file_read import listed_row, read_listed_file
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
    get_patterns,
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


LOGGER = get_logger("extractors.browser.ie_legacy.reading_list")


class EdgeReadingListExtractor(BaseExtractor):
    """
    Extract and parse Edge Legacy Reading List.

    Reading List entries are treated similarly to bookmarks since they
    represent URLs the user wanted to save for later reading.
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("bookmarks", "urls", "browser_cache_inventory")

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="edge_reading_list",
            display_name="Edge Legacy Reading List",
            description="Extract Reading List entries from Legacy Edge",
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
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "edge_reading_list"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract Reading List files from Edge Legacy UWP paths.
        """
        callbacks.on_step("Initializing Reading List extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting Reading List extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        collector = self._get_statistics_collector()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_tool_version(),
            "files": [],
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "status": "ok",
            "notes": [],
        }

        # Get patterns (only Edge Legacy has reading list)
        patterns = get_patterns("edge_legacy", "reading_list")
        # Also check feeds patterns as they're related
        patterns.extend(get_patterns("edge_legacy", "feeds"))

        if not patterns:
            manifest_data["notes"].append("No Reading List patterns defined")
            callbacks.on_log("No Reading List patterns defined", "warning")
            if collector:
                collector.finish_run(evidence_id, self.metadata.name, status="no_artifacts")
            (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))
            return True

        LOGGER.debug("Patterns to search: %s", patterns)
        callbacks.on_step(f"Searching {len(patterns)} Reading List patterns")

        # Discover files via file_list only (fail-fast when unavailable).
        try:
            count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Reading List files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        callbacks.on_step(f"Using file_list index for discovery ({count:,} files indexed)")
        LOGGER.info("Using file_list discovery with %d indexed files", count)
        try:
            result = discover_from_file_list(
                evidence_conn, evidence_id,
                path_patterns=patterns,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Reading List files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )
        # Convert FileListMatch objects to expected dict format
        discovered_files = [
            {
                "logical_path": m.file_path,
                "filename": m.file_name,
                "partition_index": m.partition_index,
                **listed_row(m),
            }
            for m in result.get_all_matches()
        ]
        LOGGER.info("file_list discovery found %d matches", len(discovered_files))

        if not discovered_files:
            manifest_data["notes"].append("No Reading List files found")
            callbacks.on_log("No Reading List files found", "info")
            if collector:
                collector.finish_run(evidence_id, self.metadata.name, status="no_artifacts")
            (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))
            return True

        callbacks.on_log(f"Found {len(discovered_files)} Reading List files", "info")
        callbacks.on_progress(0, len(discovered_files), "Extracting Reading List files")

        partitions_with_artifacts = set()

        # Group files by partition to avoid reopening the same partition repeatedly
        files_by_partition: Dict[int, List[Dict]] = {}
        for file_info in discovered_files:
            partition_index = file_info.get("partition_index", 0)
            files_by_partition.setdefault(partition_index, []).append(file_info)

        total_files = len(discovered_files)
        file_index = 0

        # Every file is read from the partition the file list gives for it.
        # A partition that cannot be read is skipped (#79, #90, #111).
        # The names of the copies of this run: two files with the same name
        # (in two folders of one user) never share one copy
        output_names = OutputNames(output_dir, own_names=["manifest.json"])
        for partition_index in sorted(files_by_partition.keys()):
            try:
                with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                    for file_info in files_by_partition[partition_index]:
                        if callbacks.is_cancelled():
                            manifest_data["status"] = "cancelled"
                            break

                        file_index += 1
                        callbacks.on_progress(
                            file_index, total_files,
                            f"Extracting {file_info.get('filename', 'file')}"
                        )

                        try:
                            logical_path = file_info.get("logical_path", "")
                            user = extract_user_from_path(logical_path)

                            # User and file name come from the evidence path
                            out_path = output_names.unique(
                                f"p{partition_index}/{safe_name(user)}/{safe_name(Path(logical_path).name)}",
                                logical_path,
                            )
                            out_path.parent.mkdir(parents=True, exist_ok=True)

                            read = read_listed_file(fs_to_use, logical_path, file_info)
                            content = read.content
                            out_path.write_bytes(content)

                            md5 = hashlib.md5(content).hexdigest()
                            sha256 = hashlib.sha256(content).hexdigest()

                            manifest_data["files"].append({
                                "logical_path": logical_path,
                                "extracted_path": stored_path(out_path, output_dir),
                                "user": user,
                                "browser": "edge_legacy",
                                "partition_index": partition_index,
                                "size_bytes": len(content),
                                "md5": md5,
                                "sha256": sha256,
                                "artifact_type": "reading_list",
                                **read.record(),
                            })
                            partitions_with_artifacts.add(partition_index)

                        except Exception as e:
                            error_msg = f"Failed to extract {file_info.get('logical_path', 'unknown')}: {e}"
                            LOGGER.error(error_msg, exc_info=True)
                            callbacks.on_error(error_msg, "")
                            record_failed_copy(
                                manifest_data, callbacks, file_info.get("logical_path", ""),
                                partition_index, e,
                            )
                            if collector:
                                collector.report_failed(evidence_id, self.metadata.name, files=1)
            except PartitionUnavailable as exc:
                record_skipped_partition(
                    manifest_data, callbacks, partition_index,
                    [
                        file_info.get("logical_path", "")
                        for file_info in files_by_partition[partition_index]
                    ],
                    exc.reason, "Reading List file",
                )
                file_index += len(files_by_partition[partition_index])

        manifest_data["partitions_with_artifacts"] = sorted(partitions_with_artifacts)

        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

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

        LOGGER.info(
            "Reading List extraction complete: %d files, status=%s",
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
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """
        Parse Reading List files and ingest as bookmarks.
        Also cross-posts URLs to urls table.
        """
        from urllib.parse import urlparse

        callbacks.on_step("Reading manifest")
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

        if not files:
            callbacks.on_log("No Reading List files to process", "warning")
            return {"bookmarks": 0, "urls": 0}

        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        total_entries = 0
        failed_entries = 0
        failed_files = 0
        urls_failed = False
        all_url_records = []  # Collect URLs for unified urls table

        callbacks.on_progress(0, len(files), "Parsing Reading List files")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            callbacks.on_progress(i + 1, len(files), f"Parsing {file_entry.get('user', 'unknown')} entries")

            inventory_id = None
            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                extracted_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                if not extracted_path.exists():
                    callbacks.on_log(f"File not found: {extracted_path}", "warning")
                    failed_files += 1
                    continue

                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=file_entry.get("browser", "edge_legacy"),
                    artifact_type="reading_list",
                    run_id=run_id,
                    extracted_path=inventory_path(extracted_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                    logical_path=file_entry.get("logical_path", ""),
                    profile=file_entry.get("user"),
                    partition_index=file_entry.get("partition_index"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                    file_size_bytes=file_entry.get("size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )

                # Parse and insert; a file that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    entries, failed, first_error, url_records = self._parse_reading_list_file(
                        extracted_path,
                        file_entry,
                        run_id,
                        evidence_id,
                        conn,
                        callbacks,
                    )

                    # A file whose entries were parsed but not (all) written must
                    # not end "ok" with fewer records (#138)
                    if not failed:
                        file_status, notes = "ok", None
                    else:
                        file_status = "partial" if entries else "error"
                        notes = (
                            f"{failed} of {entries + failed} Reading List entries "
                            f"not inserted; first error: {first_error}"
                        )
                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status=file_status,
                        records_parsed=entries,
                        notes=notes,
                    )
                if failed:
                    callbacks.on_error(
                        f"{failed} of {entries + failed} Reading List entries not inserted "
                        f"from {log_safe(file_entry.get('extracted_path'))}",
                        log_safe(first_error),
                    )

                # Collect URLs for batch insert
                all_url_records.extend(url_records)
                total_entries += entries
                failed_entries += failed

            except Exception as e:
                error_msg = f"Failed to parse {log_safe(file_entry.get('extracted_path'))}: {log_safe(e)}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                failed_files += 1
                if inventory_id is not None:
                    # An unreadable file does not end "ok" with 0 records (#138)
                    try:
                        update_inventory_ingestion_status(
                            evidence_conn,
                            inventory_id=inventory_id,
                            status="error",
                            notes=str(e),
                        )
                    except Exception as status_error:
                        message = (
                            f"Failed to mark {log_safe(file_entry.get('extracted_path'))} "
                            f"as error in the Browser Inventory: {log_safe(status_error)}"
                        )
                        LOGGER.warning(message)
                        callbacks.on_log(message, "warning")

        if callbacks.is_cancelled():
            return {"bookmarks": total_entries, "urls": 0}

        # Cross-post URLs to unified urls table for analysis
        if all_url_records:
            try:
                # A failure takes back the URLs only; the bookmarks of the
                # files stay
                with file_unit(evidence_conn) as conn:
                    insert_urls(conn, evidence_id, all_url_records)
                LOGGER.debug("Cross-posted %d Reading List URLs to urls table", len(all_url_records))
            except Exception as e:
                urls_failed = True
                message = (
                    f"Failed to write {len(all_url_records)} Reading List URLs "
                    f"to the urls table: {log_safe(e)}"
                )
                LOGGER.warning(message)
                callbacks.on_error(message, "")

        evidence_conn.commit()

        if collector:
            collector.report_ingested(evidence_id, self.metadata.name, records=total_entries)
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            if failed_entries:
                collector.report_failed(evidence_id, self.metadata.name, records=failed_entries)
            clean = not (failed_files or failed_entries or urls_failed)
            status = "success" if clean else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        urls_written = 0 if urls_failed else len(all_url_records)
        summary = f"Ingested {total_entries} Reading List entries, {urls_written} URLs"
        if failed_entries:
            summary += f"; {failed_entries} entries not inserted"
            callbacks.on_log(summary, "warning")
        else:
            callbacks.on_log(summary, "info")

        return {"bookmarks": total_entries, "urls": urls_written, "failed_files": failed_files}

    # =========================================================================
    # Private Helper Methods
    # =========================================================================

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except Exception:
            return None

    def _get_tool_version(self) -> str:
        """Build extraction tool version string."""
        return f"{self.metadata.name}:{self.metadata.version}"

    def _parse_reading_list_file(
        self,
        file_path: Path,
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        callbacks: ExtractorCallbacks,
    ) -> tuple[int, int, Optional[str], List[Dict]]:
        """
        Parse a Reading List file.

        Attempts JSON, XML, and plain text parsing.
        Reading List entries are stored as bookmarks. A file that cannot be
        read raises, so the caller records it as failed.

        Each entry whose bookmark row cannot be written is counted and named
        in the run log (#138); its URL is not cross-posted.

        Returns:
            Tuple of (bookmarks_inserted, entries_failed, first_error,
            url_records_for_urls_table)
        """
        from urllib.parse import urlparse

        user = file_entry.get("user", "unknown")
        source_path = file_entry.get("logical_path", "")
        partition_index = file_entry.get("partition_index", 0)
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        url_records = []  # Collect URLs for dual-write

        content = file_path.read_bytes()

        # Try UTF-8, UTF-16, fallback to latin-1
        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError:
            try:
                text = content.decode("utf-16-le")
            except UnicodeDecodeError:
                text = content.decode("latin-1", errors="replace")

        entries = []

        # Try JSON first
        try:
            data = json.loads(text)
            entries = self._extract_from_json(data)
        except json.JSONDecodeError:
            pass

        # Try XML if JSON failed
        if not entries:
            try:
                root = ET.fromstring(text)
                entries = self._extract_from_xml(root)
            except ET.ParseError:
                pass

        # Try plain text URL extraction if structured parsing failed
        if not entries:
            entries = self._extract_urls_from_text(text)

        # Insert entries as bookmarks
        inserted = 0
        failed = 0
        first_error: Optional[str] = None
        for entry in entries:
            url = entry.get("url", "")
            if not url:
                continue

            date_unparsed = entry.get("date_unparsed")
            try:
                insert_bookmark_row(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser="edge_legacy",
                    profile=user,
                    title=entry.get("title", "Reading List Item"),
                    url=url,
                    date_added_utc=entry.get("date_added"),
                    folder_path="Reading List",
                    source_path=source_path,
                    discovered_by=discovered_by,
                    run_id=run_id,
                    partition_index=partition_index,
                    notes=(
                        f"date_added (unparsed): {date_unparsed}"
                        if date_unparsed is not None else None
                    ),
                )
            except Exception as e:
                failed += 1
                if first_error is None:
                    first_error = str(e)
                message = (
                    f"Reading List entry not inserted: {log_safe(url)} "
                    f"in {log_safe(source_path)}: {log_safe(e)}"
                )
                LOGGER.warning(message)
                callbacks.on_log(message, "warning")
                continue

            inserted += 1

            # Collect URL for unified urls table (dual-write)
            if not url.startswith(("javascript:", "data:")):
                try:
                    parsed = urlparse(url)
                    url_records.append({
                        "url": url,
                        "domain": parsed.netloc or None,
                        "scheme": parsed.scheme or None,
                        "discovered_by": discovered_by,
                        "run_id": run_id,
                        "source_path": source_path,
                        "context": f"reading_list:edge_legacy:{user}",
                        "first_seen_utc": entry.get("date_added"),
                    })
                except Exception:
                    pass

        return inserted, failed, first_error, url_records

    def _extract_from_json(self, data: Any) -> List[Dict]:
        """Extract reading list entries from JSON data."""
        entries = []

        if isinstance(data, dict):
            # Look for common keys
            url = data.get("url") or data.get("Url") or data.get("URI") or data.get("href")
            title = data.get("title") or data.get("Title") or data.get("name") or data.get("Name")
            date = data.get("dateAdded") or data.get("DateAdded") or data.get("timestamp")

            if url:
                entries.append({
                    "url": url,
                    "title": title or "",
                    **self._date_fields(date),
                })

            # Recursively check nested structures
            for value in data.values():
                if isinstance(value, (dict, list)):
                    entries.extend(self._extract_from_json(value))

        elif isinstance(data, list):
            for item in data:
                entries.extend(self._extract_from_json(item))

        return entries

    def _extract_from_xml(self, root: ET.Element) -> List[Dict]:
        """Extract reading list entries from XML."""
        entries = []

        for elem in root.iter():
            url = elem.get("url") or elem.get("href") or elem.findtext("url") or elem.findtext("Url")
            title = elem.get("title") or elem.get("name") or elem.findtext("title") or elem.findtext("Title")
            date = elem.get("dateAdded") or elem.findtext("dateAdded")

            if url:
                entries.append({
                    "url": url,
                    "title": title or "",
                    **self._date_fields(date),
                })

        return entries

    def _extract_urls_from_text(self, text: str) -> List[Dict]:
        """Extract URLs from plain text."""
        import re

        entries = []
        url_pattern = re.compile(r'https?://[^\s<>"\']+')

        for match in url_pattern.finditer(text):
            url = match.group(0)
            # Clean up trailing punctuation
            url = url.rstrip('.,;:!?)\'\"')
            entries.append({
                "url": url,
                "title": "",
                "date_added": None,
            })

        return entries

    def _date_fields(self, value: Any) -> Dict[str, Optional[str]]:
        """
        Date of an entry: ``date_added`` in UTC ISO 8601, and
        ``date_unparsed``, the raw value when it is present but cannot be
        read as a date (kept in the bookmark row's notes, #138).
        """
        date_added = self._parse_timestamp(value)
        unparsed = None
        # 0 means "no date", as in the browsers
        if date_added is None and value is not None and str(value).strip() not in ("", "0"):
            # Text as stored; a JSON object or list as JSON, not Python repr
            unparsed = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
        return {"date_added": date_added, "date_unparsed": unparsed}

    def _parse_timestamp(self, value: Any) -> Optional[str]:
        """
        Parse a timestamp to the UTC ISO 8601 form of the other bookmark
        extractors (``2021-03-04T10:00:00+00:00``).

        Numbers (and digit strings) are Unix seconds, Unix milliseconds or
        WebKit microseconds by size. Other strings are read as ISO 8601; one
        without a zone is taken as UTC. Returns None for a value that is
        empty or cannot be read as a date.
        """
        if value is None or isinstance(value, bool):
            return None

        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            if text.isdigit():
                try:
                    number = int(text)
                except ValueError:
                    # Over Python's int() digit limit; not a date, and not ISO
                    # text either (fromisoformat() would read it as one)
                    return None
                return self._parse_number(number)
            try:
                number = float(text)
            except ValueError:
                return self._parse_iso(text)
            return self._parse_number(number)

        if isinstance(value, (int, float)):
            return self._parse_number(value)

        return None

    @staticmethod
    def _parse_iso(text: str) -> Optional[str]:
        """ISO 8601 text to UTC ISO 8601; no zone is taken as UTC."""
        if text[-1:] in ("Z", "z"):
            # datetime.fromisoformat() reads "Z" only from Python 3.11
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
        try:
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc).isoformat()
        except (ValueError, OverflowError):
            return None

    @staticmethod
    def _parse_number(value: Any) -> Optional[str]:
        """Unix seconds, Unix milliseconds or WebKit microseconds by size."""
        if not value:
            return None
        try:
            # Unix timestamp
            if value < 1e12:
                return datetime.fromtimestamp(value, tz=timezone.utc).isoformat()
            # Milliseconds
            elif value < 1e15:
                return datetime.fromtimestamp(value / 1000, tz=timezone.utc).isoformat()
            # WebKit timestamp (microseconds since 1601)
            else:
                from .._timestamps import webkit_to_datetime
                dt = webkit_to_datetime(int(value))
                return dt.isoformat() if dt else None
        except (ValueError, OSError, OverflowError):
            return None
