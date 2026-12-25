"""
Firefox Cache Ingestion

Handles ingestion of extracted Firefox cache2 files into the evidence database.
Parses cache entries, extracts URLs, carves images, and registers inventory.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from core.logging import get_logger
from core.database import (
    insert_urls,
    insert_browser_inventory,
    update_inventory_ingestion_status,
    insert_image_with_discovery,
    insert_firefox_cache_index_entries,
)
from core.statistics_collector import StatisticsCollector
from ...._shared.output_reuse import run_manifests_by_time
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
)
from ...._shared.extraction_warnings import (
    ExtractionWarningCollector,
    CATEGORY_BINARY,
    SEVERITY_INFO,
    SEVERITY_WARNING,
    WARNINGS_PER_FILE,
)
from ....callbacks import ExtractorCallbacks

from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import PartNotRead, TextLimit, UnreadParts, value_not_read
from extractors._shared.urls import domain_and_scheme
from .._patterns import detect_browser_from_path
from .parser import Cache2ParseResult, parse_cache2_entry
from .deleted_files import RECOVERED_NOTE, withheld_from_index, withheld_from_ingestion
from .image_carver import BodyCutOff, carve_image_from_cache_entry
from .not_read import CacheFiles
from .strategies import CHUNK_SIZE
from ._index import CacheIndex, CacheIndexEntry, parse_cache_index, parse_journal
from ._schemas import (
    KNOWN_ELEMENT_KEYS,
    ELEMENT_KEY_PATTERNS,
    KNOWN_HTTP_HEADERS,
    HTTP_HEADER_PATTERNS,
    KNOWN_REQUEST_METHODS,
    KNOWN_CACHE2_VERSIONS,
)

LOGGER = get_logger("extractors.cache_firefox.ingestion")

# Index rows that are written at once
_INDEX_ROWS = 5000


def _browser_of(file_entry: Dict[str, Any]) -> str:
    """The browser of a manifest entry, from the folder of the file in the
    evidence (#3), as the Cache sub-tab does: the name of a cache file says
    nothing. A ``cache2`` folder of no known browser gives ``firefox``. The
    entry of a profile that a ``profiles.ini`` places outside the default
    folders names its browser (#6)."""
    if file_entry.get("browser"):
        return file_entry["browser"]
    path = file_entry.get("logical_path") or file_entry.get("source_path") or ""
    return detect_browser_from_path(path[:path.rfind("/") + 1])


class CacheIngestionHandler:
    """
    Handles ingestion of Firefox cache2 extraction results.

    Workflow:
    1. Load manifest.json from extraction run
    2. For each cache entry:
       - Parse cache2 format (URL, timestamps, metadata)
       - Carve images from response body
       - Insert URLs into database
       - Register in browser_cache_inventory
    """

    def __init__(
        self,
        extractor_name: str,
        extractor_version: str,
    ):
        """
        Initialize ingestion handler.

        Args:
            extractor_name: Extractor name for provenance
            extractor_version: Extractor version string
        """
        self.extractor_name = extractor_name
        self.extractor_version = extractor_version

    def run(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, Any]:
        """
        Ingest extracted Firefox cache2 files into evidence database.

        Args:
            output_dir: Directory containing extraction runs
            evidence_conn: SQLite connection to evidence database
            evidence_id: Database evidence ID
            config: Configuration dict from config widget
            callbacks: Progress and logging callbacks

        Returns:
            Ingestion statistics dict
        """
        callbacks.on_step("Initializing Firefox cache2 ingestion")
        callbacks.on_log("Starting Firefox cache2 ingestion")

        evidence_label = config.get("evidence_label", "")

        stats: Dict[str, Any] = {
            "entries_parsed": 0,
            "urls_inserted": 0,
            "images_inserted": 0,
            "supporting_files_skipped": 0,
            "failed_extractions_skipped": 0,
            # Recovered deleted files whose content may belong to another
            # file: copied, but nothing ingested from them (#121)
            "deleted_withheld": 0,
            # Images in recovered files, whose body is not verified, and
            # recovered index/journal files: not carved / not parsed (#121)
            "deleted_images_not_carved": 0,
            "deleted_index_withheld": 0,
            "inventory_entries": 0,
            "index_entries": 0,
            "doomed_entries": 0,
            "trash_entries": 0,
            # Files of which something could not be read (#233)
            "failed_files": 0,
            "errors": [],
        }

        # Find latest manifest
        manifest_path = self._find_latest_manifest(output_dir)
        if not manifest_path:
            error_msg = "No extraction manifests found"
            callbacks.on_log(error_msg)
            stats["errors"].append(error_msg)
            return stats

        manifest = json.loads(manifest_path.read_text())
        run_id = manifest.get("run_id", "")
        run_dir = manifest_path.parent

        # Track ingestion with StatisticsCollector
        stats_collector = StatisticsCollector.instance()
        if stats_collector:
            stats_collector.continue_run(
                evidence_id, evidence_label, self.extractor_name, run_id
            )

        # Check manifest status. "partial" is a finished run in which the files
        # of an unreadable partition were skipped; the copied files are ingested.
        status = manifest.get("status", "ok")
        if status not in ("ok", "partial"):
            error_msg = f"Extraction status is '{status}', not 'ok'. Re-run extraction."
            callbacks.on_log(error_msg, level="error")
            stats["errors"].append(error_msg)
            if stats_collector:
                stats_collector.report_ingested(evidence_id, self.extractor_name, records=0, urls=0)
                stats_collector.finish_run(evidence_id, self.extractor_name, status="error")
            return stats

        callbacks.on_log(f"Ingesting run_id: {run_id}")

        # A file the manifest names and that is not there stops the run
        # before anything is deleted (#174). The paths of this extractor are
        # relative to the run folder (output_dir/<run id>/), where its
        # manifest is.
        missing = missing_files(
            (
                entry.get("extracted_path")
                for entry in manifest.get("files", [])
                if entry.get("success", True)
            ),
            run_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.extractor_name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            stats["errors"].extend(item.message() for item in missing)
            return stats

        # Create warning collector for schema discovery
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.extractor_name,
            run_id=run_id,
            evidence_id=evidence_id,
            limit_per_file=WARNINGS_PER_FILE,
        )

        # Handle deferred hash computation (uses run_dir, not output_dir)
        manifest = self._compute_deferred_hashes(
            manifest, manifest_path, run_dir, callbacks
        )

        try:
            # Process files
            stats = self._process_files(
                manifest=manifest,
                output_dir=output_dir,
                run_dir=run_dir,
                run_id=run_id,
                evidence_conn=evidence_conn,
                evidence_id=evidence_id,
                callbacks=callbacks,
                stats=stats,
                warning_collector=warning_collector,
            )
            if callbacks.is_cancelled():
                # The ingestion frame rolls back
                return stats

            # Process cache index file and doomed/trash entries
            index_stats = self._process_cache_index(
                manifest=manifest,
                run_dir=run_dir,
                run_id=run_id,
                evidence_conn=evidence_conn,
                evidence_id=evidence_id,
                callbacks=callbacks,
                warning_collector=warning_collector,
            )
            stats["index_entries"] = index_stats.get("index_entries_inserted", 0)
            stats["doomed_entries"] = index_stats.get("doomed_count", 0)
            stats["trash_entries"] = index_stats.get("trash_count", 0)
            stats["deleted_index_withheld"] = index_stats.get("deleted_index_withheld", 0)
            stats["failed_files"] += index_stats["failed_files"]

            # Flush collected warnings to database before commit
            warning_count = warning_collector.flush_to_database(evidence_conn)
            if warning_count > 0:
                LOGGER.info("Recorded %d extraction warnings for schema discovery", warning_count)
                stats["schema_warnings"] = warning_count

            evidence_conn.commit()

            callbacks.on_step("Firefox cache2 ingestion complete")
            index_note = ""
            if stats.get("index_entries", 0) > 0:
                index_note = f", {stats['index_entries']} index records"
            callbacks.on_log(
                f"Ingestion complete: {stats['entries_parsed']} entries, "
                f"{stats['urls_inserted']} URLs, {stats['images_inserted']} images"
                f"{index_note}, "
                f"{stats['failed_files']} file(s) not read in full"
            )

        except Exception as e:
            evidence_conn.rollback()
            error_msg = f"Ingestion failed: {e}"
            LOGGER.error(error_msg, exc_info=True)
            callbacks.on_log(error_msg, level="error")
            stats["errors"].append(error_msg)

            if stats_collector:
                stats_collector.report_ingested(
                    evidence_id, self.extractor_name,
                    records=stats.get("urls_inserted", 0) + stats.get("images_inserted", 0),
                    urls=stats.get("urls_inserted", 0),
                    images=stats.get("images_inserted", 0)
                )
                stats_collector.finish_run(evidence_id, self.extractor_name, status="error")
            raise

        # Report success stats
        if stats_collector:
            stats_collector.report_ingested(
                evidence_id, self.extractor_name,
                records=stats.get("urls_inserted", 0) + stats.get("images_inserted", 0),
                urls=stats.get("urls_inserted", 0),
                images=stats.get("images_inserted", 0)
            )
            if stats["failed_files"]:
                stats_collector.report_failed(evidence_id, self.extractor_name, files=stats["failed_files"])
            stats_collector.finish_run(
                evidence_id, self.extractor_name, status="partial" if stats["failed_files"] else "success"
            )

        return stats

    def _find_latest_manifest(self, output_dir: Path) -> Optional[Path]:
        """Find latest manifest.json in extraction runs."""
        # Run folders sort by their time, older and newer run ids alike (#168)
        manifests = run_manifests_by_time(output_dir)
        return manifests[-1] if manifests else None

    def _compute_deferred_hashes(
        self,
        manifest: Dict[str, Any],
        manifest_path: Path,
        run_dir: Path,
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, Any]:
        """
        Compute MD5/SHA256 hashes if deferred to ingestion time.

        Args:
            manifest: Manifest dict
            manifest_path: Path to manifest file
            run_dir: Run-specific directory (where files are actually located)
            callbacks: Progress callbacks

        Returns:
            Updated manifest dict
        """
        hash_mode = manifest.get("hash_mode", "extraction")
        if hash_mode != "ingestion":
            return manifest

        callbacks.on_step("Computing deferred hashes")
        files_to_hash = manifest.get("files", [])
        hashes_computed = 0

        for idx, file_entry in enumerate(files_to_hash):
            # Skip failed entries or entries without extracted_path
            if not file_entry.get("success", True):
                continue
            if not file_entry.get("extracted_path"):
                continue
            if file_entry.get("sha256") and file_entry.get("md5"):
                continue

            # The path is relative to run_dir; an absolute one of an earlier
            # version is mapped to it (#174)
            extracted_path = resolve_stored_path(file_entry["extracted_path"], run_dir)
            if extracted_path.exists():
                md5_hash = hashlib.md5()
                sha256_hash = hashlib.sha256()

                with open(extracted_path, "rb") as f:
                    for chunk in iter(lambda: f.read(CHUNK_SIZE), b""):
                        md5_hash.update(chunk)
                        sha256_hash.update(chunk)

                file_entry["md5"] = md5_hash.hexdigest()
                file_entry["sha256"] = sha256_hash.hexdigest()
                hashes_computed += 1

            callbacks.on_progress(idx + 1, len(files_to_hash))

        if hashes_computed > 0:
            manifest["hash_mode"] = "extraction"
            manifest_path.write_text(json.dumps(manifest, indent=2))
            callbacks.on_log(f"Computed {hashes_computed} deferred MD5+SHA-256 hashes")

        return manifest

    def _process_files(
        self,
        manifest: Dict[str, Any],
        output_dir: Path,
        run_dir: Path,
        run_id: str,
        evidence_conn,
        evidence_id: int,
        callbacks: ExtractorCallbacks,
        stats: Dict[str, Any],
        *,
        warning_collector: Optional[ExtractionWarningCollector] = None,
    ) -> Dict[str, Any]:
        """
        Process extracted files from manifest.

        Args:
            manifest: Manifest dict with files list
            output_dir: Base output directory
            run_dir: Run-specific directory
            run_id: Run identifier
            evidence_conn: Database connection
            evidence_id: Evidence ID
            callbacks: Progress callbacks
            stats: Statistics dict to update
            warning_collector: Optional warning collector for schema discovery

        Returns:
            Updated statistics dict
        """
        url_batch: List[Dict[str, Any]] = []
        # Entries nothing is known of, entries read in part, and pictures
        # whose download was cut off
        failed, in_part, cut_off = CacheFiles(), CacheFiles(), CacheFiles()

        files = manifest.get("files", [])
        total_files = len(files)

        for idx, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                callbacks.on_log("Ingestion cancelled by user")
                break

            skipped = self._why_skipped(file_entry)
            if skipped:
                stats[skipped] += 1
            else:
                try:
                    url_record = self._process_single_file(
                        file_entry=file_entry,
                        output_dir=output_dir,
                        run_dir=run_dir,
                        run_id=run_id,
                        evidence_conn=evidence_conn,
                        evidence_id=evidence_id,
                        manifest=manifest,
                        stats=stats,
                        failed=failed,
                        in_part=in_part,
                        cut_off=cut_off,
                        warning_collector=warning_collector,
                    )
                except Exception as exc:
                    # Its Browser Inventory row could not be written
                    source_path = file_entry.get("source_path", "unknown")
                    LOGGER.error("Failed to ingest %s", source_path, exc_info=True)
                    failed.add(source_path, f"{type(exc).__name__}: {exc}")
                    url_record = None
                if url_record:
                    url_batch.append(url_record)

            callbacks.on_progress(idx + 1, total_files)

        # One line for all: the reason of each is in the Browser Inventory
        stats["failed_files"] += failed.count + in_part.count
        if failed:
            message = failed.line("could not be ingested")
            LOGGER.error("%s", message)
            callbacks.on_error(message, "")
        if in_part:
            message = in_part.line("were not read in full")
            LOGGER.warning("%s", message)
            callbacks.on_log(message, "warning")
        if cut_off:
            callbacks.on_log(cut_off.line(
                "hold only the beginning of a compressed picture, which is not saved (probably an "
                "interrupted download, no fault)"
            ))

        if stats["failed_extractions_skipped"]:
            callbacks.on_log(
                f"Not ingested: {stats['failed_extractions_skipped']} cache file(s) that could not be "
                "copied at the extraction",
                "warning",
            )

        if stats.get("deleted_images_not_carved"):
            callbacks.on_log(
                f"No image carved from {stats['deleted_images_not_carved']} recovered "
                "deleted cache file(s): their body is not verified"
            )

        if stats["deleted_withheld"]:
            callbacks.on_log(
                f"Not ingested: {stats['deleted_withheld']} recovered deleted cache "
                "file(s) whose content may belong to another file or was stored "
                "compressed (content_check and stored_compressed in the manifest)",
                level="warning",
            )

        # Batch insert URLs
        if url_batch:
            insert_urls(evidence_conn, evidence_id, url_batch)
            stats["urls_inserted"] = len(url_batch)
            callbacks.on_log(f"Inserted {len(url_batch)} URLs")

        # Report image count
        if stats.get("images_inserted", 0) > 0:
            callbacks.on_log(f"Inserted {stats['images_inserted']} carved images")

        if stats["inventory_entries"] > 0:
            callbacks.on_log(f"Registered {stats['inventory_entries']} cache entries in inventory")

        return stats

    @staticmethod
    def _why_skipped(file_entry: Dict[str, Any]) -> Optional[str]:
        """The count of the statistics that a file nothing is ingested from
        goes to; None for a cache entry."""
        # Failed extractions (success=False in the manifest, or no copy)
        if not file_entry.get("success", True) or not file_entry.get("extracted_path"):
            return "failed_extractions_skipped"
        # A recovered deleted file whose record may hold another file: the
        # copy stays, nothing is ingested from it (#121)
        if withheld_from_ingestion(file_entry):
            return "deleted_withheld"
        # Supporting files (index, doomed, trash)
        if file_entry.get("artifact_type", "cache_firefox") != "cache_firefox":
            return "supporting_files_skipped"
        return None

    def _process_single_file(
        self,
        file_entry: Dict[str, Any],
        output_dir: Path,
        run_dir: Path,
        run_id: str,
        evidence_conn,
        evidence_id: int,
        manifest: Dict[str, Any],
        stats: Dict[str, Any],
        *,
        failed: CacheFiles,
        in_part: CacheFiles,
        cut_off: CacheFiles,
        warning_collector: Optional[ExtractionWarningCollector] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Ingest one cache entry: its Browser Inventory row and its picture.

        Args:
            file_entry: File entry from manifest
            output_dir: Base output directory
            run_dir: Run-specific directory
            run_id: Run identifier
            evidence_conn: Database connection
            evidence_id: Evidence ID
            manifest: Full manifest dict
            stats: Statistics dict to update
            failed: Gets the file when nothing could be ingested from it
            in_part: Gets the file when something of it could not be read
            cut_off: Gets the file when its picture is only a beginning
            warning_collector: Optional warning collector for schema discovery

        Returns:
            The row for the URL list, None when the entry has no address or
            could not be ingested
        """
        source_path = file_entry.get("logical_path") or file_entry.get("source_path") or ""
        # The path is relative to run_dir (not output_dir); an absolute one
        # of an earlier version is mapped to it (#174)
        extracted_path = resolve_stored_path(file_entry["extracted_path"], run_dir)
        cache_filename = file_entry.get("cache_filename", Path(file_entry.get("source_path", "")).name)
        deleted = bool(file_entry.get("deleted"))

        unread = UnreadParts("Firefox Cache", source_path, extracted_path)
        parsed: Optional[Cache2ParseResult] = None
        error: Optional[Exception] = None
        note: Optional[str] = None
        try:
            parsed = parse_cache2_entry(extracted_path, file_entry, unread)
        except PartNotRead as exc:
            if not isinstance(exc.__cause__, OSError):
                note = self._no_entry_note(extracted_path, cache_filename, deleted)
            if note is None:
                error = exc
        except Exception as exc:
            error = exc
        if deleted and unread:
            # What follows the key can be of another file: no fault either
            note = unread.note
            unread = UnreadParts("Firefox Cache", source_path, extracted_path)

        inventory_id = insert_browser_inventory(
            evidence_conn,
            evidence_id=evidence_id,
            browser=_browser_of(file_entry),
            artifact_type="cache_firefox",
            run_id=run_id,
            extracted_path=inventory_path(extracted_path, output_dir),
            extraction_status="ok",
            extraction_timestamp_utc=manifest.get("extraction_timestamp"),
            logical_path=file_entry.get("logical_path", file_entry.get("source_path", "")),
            profile=file_entry.get("profile", "unknown"),
            partition_index=file_entry.get("partition_index"),
            fs_type=file_entry.get("fs_type"),
            forensic_path=file_entry.get("forensic_path"),
            extraction_tool=f"cache_firefox:{self.extractor_version}",
            extraction_notes=self._inventory_notes(parsed.url if parsed else None, deleted),
            file_size_bytes=file_entry.get("size_bytes"),
            file_md5=file_entry.get("md5"),
            file_sha256=file_entry.get("sha256"),
        )
        stats["inventory_entries"] += 1

        url_record = None
        carved = False
        if parsed is not None:
            try:
                if parsed.url:
                    url_record = self._build_url_record(
                        parse_result=parsed,
                        file_entry=file_entry,
                        run_id=run_id,
                        cache_filename=cache_filename,
                        deleted=deleted,
                    )
                if parsed.is_image and parsed.body_size > 0:
                    if deleted:
                        # Not from a recovered file: its body can be in clusters
                        # another file reuses, and the content check covers the
                        # key only (#121)
                        stats["deleted_images_not_carved"] += 1
                    else:
                        # An error takes back the rows of the picture
                        with file_unit(evidence_conn) as unit_conn:
                            carved = self._carve_and_insert_image(
                                extracted_path=extracted_path,
                                parse_result=parsed,
                                run_dir=run_dir,
                                run_id=run_id,
                                cache_filename=cache_filename,
                                evidence_conn=unit_conn,
                                evidence_id=evidence_id,
                            )
            except PartNotRead as exc:
                unread.add("picture", exc)
            except BodyCutOff:
                note = "the picture is not saved: only the beginning of it is there, probably an interrupted download"
                cut_off.add(source_path)
            except Exception as exc:
                error = exc

        if error is not None:
            if not isinstance(error, PartNotRead):
                LOGGER.error("Failed to ingest %s (copy %s)", source_path, extracted_path, exc_info=error)
            unread = UnreadParts("Firefox Cache", source_path, extracted_path)
            unread.add("cache entry", error)
            failed.add(source_path, unread.note or "")
        elif unread:
            in_part.add(source_path, unread.note or "")

        read = parsed is not None and error is None
        update_inventory_ingestion_status(
            evidence_conn,
            inventory_id,
            status="error" if error is not None else unread.status,
            urls_parsed=1 if read and parsed.url else 0,
            records_parsed=1 if read else 0,
            notes=unread.note or note,
        )
        if not read:
            return None

        stats["entries_parsed"] += 1
        if carved:
            stats["images_inserted"] += 1
        if warning_collector:
            # Unknown elements and headers
            self._collect_schema_warnings(
                parse_result=parsed,
                source_file=file_entry.get("source_path", cache_filename),
                warning_collector=warning_collector,
            )
        return url_record

    @staticmethod
    def _no_entry_note(extracted_path: Path, cache_filename: str, deleted: bool) -> Optional[str]:
        """The note for a file that is no cache entry and no fault; None for
        one that should be an entry."""
        if deleted:
            # Recovered with icat: its content can be that of any file (#121)
            return "the recovered file holds no cache entry"
        if ":" in cache_filename:
            return "an alternate data stream, no cache entry"
        if extracted_path.is_file() and extracted_path.stat().st_size == 0:
            return "the file is empty"
        return None

    @staticmethod
    def _inventory_notes(url: Optional[str], deleted: bool) -> Optional[str]:
        """extraction_notes of the inventory row: the URL, and that the file
        was recovered from a deleted cache file (#121)."""
        parts = []
        if deleted:
            parts.append(RECOVERED_NOTE)
        if url:
            parts.append(f"URL: {url[:100]}")
        return "; ".join(parts) or None

    def _build_url_record(
        self,
        parse_result,
        file_entry: Dict[str, Any],
        run_id: str,
        cache_filename: str,
        deleted: bool = False,
    ) -> Dict[str, Any]:
        """Build URL record for database insertion. ``deleted``: the file
        was recovered from a deleted file list row (#121)."""
        domain, scheme = domain_and_scheme(parse_result.url)
        meta = parse_result.metadata

        # Derive timestamps
        first_seen = None
        last_seen = None
        if meta.get("last_fetched"):
            last_seen = meta["last_fetched"]
            first_seen = meta.get("last_modified") or last_seen

        # Build tags from metadata
        tags_parts = []
        if meta.get("fetch_count"):
            tags_parts.append(f"fetch_count:{meta['fetch_count']}")
        if meta.get("frecency"):
            tags_parts.append(f"frecency:{meta['frecency']}")
        if meta.get("expiration"):
            tags_parts.append(f"expiration:{meta['expiration']}")
        cache_tags = ",".join(tags_parts) if tags_parts else None

        return {
            "url": parse_result.url,
            "domain": domain,
            "scheme": scheme,
            "discovered_by": f"cache_firefox:{self.extractor_version}:{run_id}",
            "first_seen_utc": first_seen,
            "last_seen_utc": last_seen,
            "source_path": file_entry.get("logical_path", file_entry.get("source_path")),
            "notes": RECOVERED_NOTE if deleted else None,
            "context": None,
            "run_id": run_id,
            "cache_key": parse_result.cache_key,
            "cache_filename": cache_filename,
            "response_code": parse_result.response_code,
            "content_type": parse_result.content_type,
            "tags": cache_tags,
        }

    def _carve_and_insert_image(
        self,
        extracted_path: Path,
        parse_result,
        run_dir: Path,
        run_id: str,
        cache_filename: str,
        evidence_conn,
        evidence_id: int,
    ) -> bool:
        """
        Carve image from cache entry and insert into database.

        Returns:
            True if image was successfully carved and inserted, False when the
            body is no picture

        Raises:
            PartNotRead: The body is damaged, or the picture cannot be saved
            BodyCutOff: The body is only the beginning of a compressed one
        """
        data = extracted_path.read_bytes()

        carved_result = carve_image_from_cache_entry(
            data=data,
            meta_offset=parse_result.body_size,
            content_encoding=parse_result.content_encoding,
            content_type=parse_result.content_type,
            run_dir=run_dir,
            cache_filename=cache_filename,
            content_length=parse_result.content_length,
        )

        if not carved_result:
            return False

        meta = parse_result.metadata
        image_ts = meta.get("last_fetched") or meta.get("last_modified")

        image_data = {
            "rel_path": carved_result["rel_path"],
            "filename": carved_result["filename"],
            "md5": carved_result["md5"],
            "sha256": carved_result["sha256"],
            "phash": carved_result["phash"],
            "ts_utc": image_ts,
            "notes": f"Carved from Firefox cache2 entry {cache_filename}",
            "size_bytes": carved_result["size_bytes"],
        }

        # Source metadata for forensic context
        elements = parse_result.elements
        source_metadata = {
            "response_code": parse_result.response_code,
            "content_type": parse_result.content_type,
            "content_encoding": parse_result.content_encoding,
            "body_size": parse_result.body_size,
            "fetch_count": meta.get("fetch_count"),
            "frecency": meta.get("frecency"),
            "last_fetched": meta.get("last_fetched"),
            "last_modified": meta.get("last_modified"),
            "response_head": elements.get("response-head"),
            "request_method": elements.get("request-method"),
            "body_storage_path": carved_result["rel_path"],
        }

        discovery_data = {
            "discovered_by": "cache_firefox",
            "run_id": run_id,
            "extractor_version": self.extractor_version,
            "cache_url": parse_result.url,
            "cache_key": parse_result.cache_key,
            "cache_filename": cache_filename,
            # The time of the cache entry, the time of the picture (#193)
            "cache_response_time": image_ts,
            "source_metadata_json": json.dumps(source_metadata),
        }

        try:
            insert_image_with_discovery(
                evidence_conn, evidence_id, image_data, discovery_data
            )
            return True
        except Exception as img_err:
            if "UNIQUE constraint" in str(img_err):
                return False
            # A write error fails the file: the caller reports it
            LOGGER.warning("Failed to insert carved image: %s", img_err)
            raise

    def _collect_schema_warnings(
        self,
        parse_result,
        source_file: str,
        warning_collector: ExtractionWarningCollector,
    ) -> None:
        """
        Collect schema warnings for unknown cache2 elements and HTTP headers.

        Args:
            parse_result: Parsed cache2 entry result
            source_file: Source file path for context
            warning_collector: Warning collector instance
        """
        # Check for unknown element keys
        if parse_result.elements:
            found_keys = set(parse_result.elements.keys())
            unknown_keys = found_keys - KNOWN_ELEMENT_KEYS

            for key in unknown_keys:
                # Filter to relevant keys using patterns
                if any(pattern in key.lower() for pattern in ELEMENT_KEY_PATTERNS):
                    warning_collector.add_warning(
                        warning_type="unknown_element_key",
                        category=CATEGORY_BINARY,
                        severity=SEVERITY_INFO,
                        artifact_type="cache_firefox",
                        source_file=source_file,
                        item_name=key,
                        item_value=parse_result.elements.get(key, "")[:200],  # Truncate long values
                    )

        # Check for unknown HTTP headers in response-head
        response_head = parse_result.elements.get("response-head", "")
        if response_head:
            self._check_unknown_http_headers(
                response_head=response_head,
                source_file=source_file,
                warning_collector=warning_collector,
            )

        # Check for unknown request methods
        request_method = parse_result.elements.get("request-method", "")
        if request_method and request_method.upper() not in KNOWN_REQUEST_METHODS:
            warning_collector.add_warning(
                warning_type="unknown_request_method",
                category=CATEGORY_BINARY,
                severity=SEVERITY_INFO,
                artifact_type="cache_firefox",
                source_file=source_file,
                item_name="request-method",
                item_value=request_method,
            )

        # Check for unknown cache2 version (from metadata)
        cache_version = parse_result.metadata.get("version")
        if cache_version is not None and cache_version not in KNOWN_CACHE2_VERSIONS:
            warning_collector.add_warning(
                warning_type="unknown_cache_version",
                category=CATEGORY_BINARY,
                severity=SEVERITY_WARNING,
                artifact_type="cache_firefox",
                source_file=source_file,
                item_name="cache2_version",
                item_value=str(cache_version),
            )

    def _check_unknown_http_headers(
        self,
        response_head: str,
        source_file: str,
        warning_collector: ExtractionWarningCollector,
    ) -> None:
        """
        Check for unknown HTTP headers in response-head element.

        Args:
            response_head: Raw response-head string
            source_file: Source file path for context
            warning_collector: Warning collector instance
        """
        lines = response_head.split('\r\n')
        if len(lines) <= 1:
            lines = response_head.split('\n')

        # Skip status line (first line)
        for line in lines[1:]:
            if ':' not in line:
                continue

            header_name, _, header_value = line.partition(':')
            header_name_lower = header_name.strip().lower()

            # Skip empty headers
            if not header_name_lower:
                continue

            # Check if header is unknown
            if header_name_lower not in KNOWN_HTTP_HEADERS:
                # Filter to relevant headers using patterns
                if any(pattern in header_name_lower for pattern in HTTP_HEADER_PATTERNS):
                    warning_collector.add_warning(
                        warning_type="unknown_http_header",
                        category=CATEGORY_BINARY,
                        severity=SEVERITY_INFO,
                        artifact_type="cache_firefox",
                        source_file=source_file,
                        item_name=header_name.strip(),
                        item_value=header_value.strip()[:200],  # Truncate long values
                    )

    # -----------------------------------------------------------------
    # Cache Index + Doomed/Trash Processing
    # -----------------------------------------------------------------
    def _process_cache_index(
        self,
        manifest: Dict[str, Any],
        run_dir: Path,
        run_id: str,
        evidence_conn,
        evidence_id: int,
        callbacks: ExtractorCallbacks,
        warning_collector: Optional[ExtractionWarningCollector] = None,
    ) -> Dict[str, Any]:
        """Parse the cache2 index and correlate with extracted entry files.

        Looks for extracted index files in the manifest (``artifact_type``
        of ``cache_index``, ``cache_doomed``, or ``cache_trash``).  When
        an index file is found it is parsed, correlated with discovered
        entry files, and the resulting metadata records are inserted into
        the ``firefox_cache_index`` table.

        Args:
            manifest: Manifest dict.
            run_dir: Run-specific directory with extracted files.
            run_id: Current run identifier.
            evidence_conn: Evidence database connection.
            evidence_id: Evidence ID.
            callbacks: Progress/log callbacks.
            warning_collector: Optional warning collector.

        Returns:
            Statistics dict with index/doomed/trash counts.
        """
        stats: Dict[str, Any] = {
            "failed_files": 0,
            "index_entries_inserted": 0,
            "journal_entries": 0,
            "doomed_count": 0,
            "trash_count": 0,
        }

        # Collect supporting file entries from the manifest
        index_files: List[Dict[str, Any]] = []
        journal_files: List[Dict[str, Any]] = []
        doomed_files: List[Dict[str, Any]] = []
        trash_files: List[Dict[str, Any]] = []

        for file_entry in manifest.get("files", []):
            if not file_entry.get("success", True):
                continue
            if not file_entry.get("extracted_path"):
                continue
            if withheld_from_ingestion(file_entry):
                continue
            # A recovered index or journal is not parsed: its rows could not
            # be told from the live index's rows (#121)
            if withheld_from_index(file_entry):
                stats["deleted_index_withheld"] = stats.get("deleted_index_withheld", 0) + 1
                continue

            artifact_type = file_entry.get("artifact_type", "cache_firefox")
            if artifact_type == "cache_index":
                index_files.append(file_entry)
            elif artifact_type == "cache_journal":
                journal_files.append(file_entry)
            elif artifact_type == "cache_doomed":
                doomed_files.append(file_entry)
            elif artifact_type == "cache_trash":
                trash_files.append(file_entry)

        stats["doomed_count"] = len(doomed_files)
        stats["trash_count"] = len(trash_files)
        if stats.get("deleted_index_withheld"):
            callbacks.on_log(
                f"Not parsed into the cache index table: {stats['deleted_index_withheld']} "
                "recovered deleted index or journal file(s); their copies are in the run folder"
            )

        if not index_files and not journal_files:
            LOGGER.debug("No cache index or journal files found in manifest")
            return stats

        callbacks.on_step("Processing Firefox cache index")

        # Build a lookup of extracted entry hashes → source type
        # by scanning the manifest for regular + doomed + trash entries
        entry_file_lookup: Dict[str, str] = {}  # hash -> source
        # Also build a hash→file_entry map for O(1) URL resolution
        # (replaces per-entry full manifest scan that was O(n*m))
        _hash_to_file_entry: Dict[str, Dict[str, Any]] = {}
        _CACHE_ARTIFACT_TYPES = {"cache_firefox", "cache_doomed", "cache_trash"}
        _ARTIFACT_SOURCE_MAP = {
            "cache_firefox": "entries",
            "cache_doomed": "doomed",
            "cache_trash": "trash",
        }
        for fe in manifest.get("files", []):
            if not fe.get("success", True) or not fe.get("extracted_path"):
                continue
            # Content that may belong to another file is not correlated (#121)
            if withheld_from_ingestion(fe):
                continue
            at = fe.get("artifact_type", "cache_firefox")
            source_name = Path(fe.get("source_path", "")).name.upper()
            # A recovered entry file does not count as the entry file of an
            # index row (has_entry_file, entry_source); its URL is still
            # looked up, unless a file that is not deleted has the name (#121)
            recovered = bool(fe.get("deleted"))
            if at in _ARTIFACT_SOURCE_MAP and not recovered:
                entry_file_lookup[source_name] = _ARTIFACT_SOURCE_MAP[at]
            if at in _CACHE_ARTIFACT_TYPES and not (
                recovered and source_name in _hash_to_file_entry
            ):
                _hash_to_file_entry[source_name] = fe

        # Folder of an index -> its version: a journal does not name its own
        versions: Dict[Tuple[Any, str], int] = {}
        urls: Dict[str, Optional[str]] = {}
        removed = metadata_only = 0
        # Index files can be made so that many rows share one address. The
        # first row is not counted: the entry file holds the text once. One
        # limit for all, because every index can name the same entry.
        copies = [resolve_stored_path(entry["extracted_path"], run_dir) for entry in index_files]
        limit = TextLimit(sum(copy.stat().st_size for copy in copies if copy.is_file()))

        for file_entry in [*index_files, *journal_files]:
            is_journal = file_entry.get("artifact_type") == "cache_journal"
            source_path = file_entry.get("source_path") or file_entry["extracted_path"]
            copy = resolve_stored_path(file_entry["extracted_path"], run_dir)
            folder = (file_entry.get("partition_index"), source_path.rpartition("/")[0])
            what = "cache journal" if is_journal else "cache index"
            if copy.is_file() and copy.stat().st_size == 0:
                callbacks.on_log(f"The {what} {source_path} is empty")
                continue

            unread = UnreadParts(f"Firefox {what}", source_path, copy)
            index: Optional[CacheIndex] = None
            try:
                if is_journal:
                    if folder not in versions:
                        raise PartNotRead(
                            "the format of its records is not known: its folder has no index that could be read"
                        )
                    entries = parse_journal(
                        copy, versions[folder], warning_collector=warning_collector, unread=unread
                    )
                else:
                    index = parse_cache_index(copy, warning_collector=warning_collector, unread=unread)
                    versions[folder] = index.version
                    entries = index.entries
                unread.raise_if_nothing(entries)
            except PartNotRead as error:
                stats["failed_files"] += 1
                message = f"Could not read the {what} {source_path} (copy {copy})"
                LOGGER.error("%s: %s", message, error)
                callbacks.on_error(message, str(error))
                continue
            if entries:
                callbacks.on_log(
                    f"Parsed {what}: {len(entries)} entries"
                    + (f" (v0x{index.version:X}, {'dirty' if index.is_dirty else 'clean'})" if index else "")
                )
            if is_journal:
                stats["journal_entries"] += len(entries)

            of_file = {
                "run_id": run_id,
                "partition_index": file_entry.get("partition_index", 0),
                "source_path": source_path,
                "browser": _browser_of(file_entry),
                "profile_path": file_entry.get("profile"),
                # A journal has no header
                "index_version": index.version if index else None,
                "index_timestamp": index.timestamp if index else None,
                "index_dirty": index.is_dirty if index else None,
            }
            cancelled = False
            for start in range(0, len(entries), _INDEX_ROWS):
                cancelled = callbacks.is_cancelled()
                if cancelled:
                    break
                rows = []
                for entry in entries[start:start + _INDEX_ROWS]:
                    file_source = entry_file_lookup.get(entry.hash)
                    url = None
                    if not is_journal:
                        # A file is read once, however often the index names it
                        again = entry.hash in urls
                        if not again:
                            urls[entry.hash] = self._find_url_for_hash_fast(
                                entry.hash, _hash_to_file_entry, run_dir, unread
                            )
                        url = urls[entry.hash]
                        try:
                            if again and url:
                                limit.take_size(len(url))
                        except ValueError as error:
                            value_not_read(error, "addresses", unread)
                            url = None
                    rows.append({
                        **of_file,
                        **self._index_values(entry),
                        "has_entry_file": file_source is not None,
                        "entry_source": file_source or ("journal" if is_journal else None),
                        "url": url,
                    })
                stats["index_entries_inserted"] += insert_firefox_cache_index_entries(
                    evidence_conn, evidence_id, rows,
                )
                removed += sum(1 for row in rows if row["is_removed"])
                metadata_only += sum(1 for row in rows if not row["has_entry_file"])
                callbacks.on_progress(
                    min(start + _INDEX_ROWS, len(entries)), len(entries), f"Storing the records of the {what}"
                )
            if unread:
                stats["failed_files"] += 1
                unread.report(callbacks, LOGGER)
            if cancelled:
                callbacks.on_log(f"Processing of the {what} cancelled by user")
                return stats

        if stats["index_entries_inserted"]:
            callbacks.on_log(
                f"Inserted {stats['index_entries_inserted']} cache index entries "
                f"({removed} removed, {metadata_only} metadata-only)"
            )

        return stats

    @staticmethod
    def _index_values(entry: CacheIndexEntry) -> Dict[str, Any]:
        """The columns of an index row that come from its record."""
        return {
            "entry_hash": entry.hash,
            "frecency": entry.frecency,
            "origin_attrs_hash": entry.origin_attrs_hash,
            "on_start_time": entry.on_start_time,
            "on_stop_time": entry.on_stop_time,
            "content_type": entry.content_type,
            "content_type_name": entry.content_type_name,
            "file_size_kb": entry.file_size_kb,
            "raw_flags": entry.flags,
            "is_initialized": entry.is_initialized,
            "is_anonymous": entry.is_anonymous,
            "is_removed": entry.is_removed,
            "is_pinned": entry.is_pinned,
            "has_alt_data": entry.has_alt_data,
        }

    @staticmethod
    def _find_url_for_hash_fast(
        entry_hash: str,
        hash_to_file_entry: Dict[str, Dict[str, Any]],
        run_dir: Path,
        unread_of_index: Optional[UnreadParts] = None,
    ) -> Optional[str]:
        """Look up the URL for a cache entry by hash (O(1) via pre-built map).

        Uses the ``hash_to_file_entry`` dict built once during
        ``_process_cache_index`` to avoid scanning the full manifest
        for every index record.

        Args:
            entry_hash: Uppercase hex SHA1 hash of the entry.
            hash_to_file_entry: Pre-built mapping of uppercase hash →
                manifest file entry dict.
            run_dir: Run directory containing extracted files.
            unread_of_index: Counts a doomed or trash file that cannot be
                read: nothing else is taken from it. One of the cache itself
                is reported where it is ingested.

        Returns:
            URL string or ``None``.
        """
        fe = hash_to_file_entry.get(entry_hash)
        if fe is None:
            return None

        extracted_path = resolve_stored_path(fe["extracted_path"], run_dir)
        if not extracted_path.exists():
            return None
        try:
            unread = UnreadParts("Firefox Cache", fe.get("source_path"), extracted_path)
            return parse_cache2_entry(extracted_path, fe, unread).url
        except Exception as error:
            of_cache = fe.get("artifact_type", "cache_firefox") == "cache_firefox"
            reported = of_cache or fe.get("deleted") or unread_of_index is None
            if not reported and extracted_path.stat().st_size:
                value_not_read(error, "addresses", unread_of_index)
            return None
