"""
Firefox Cache2 Extractor

Extracts and ingests Firefox HTTP cache with full forensic provenance.
Parses cache2 format (body-first layout), carves images, generates perceptual hashes.

Architecture:
- parser.py: Cache2 format parsing (URL, metadata, elements)
- manifest.py: Incremental JSONL part-file manifest writer
- strategies/: Pluggable extraction strategies (icat, concurrent, sequential)
- ingestion.py: Database ingestion with image carving
- image_carver.py: Image extraction and perceptual hashing
- _schemas.py: Known constants for schema warning discovery

Features:
- Multi-partition discovery via file_list for complete coverage
- Three extraction strategies: icat (fastest), concurrent, sequential
- O(1) incremental manifest writes using JSONL part-files
- Full HTTP header parsing from response-head element
- Image carving with decompression (gzip/brotli/zstd)
- MD5 + SHA-256 dual hashing for forensic chain of custody
- Schema warning support for unknown elements/headers
- Idempotent re-ingestion support

Reference:
- https://www.forensicswiki.org/wiki/Mozilla_Cache2
- https://firefox-source-docs.mozilla.org/netwerk/cache2/cache2.html
"""

from __future__ import annotations

import dataclasses
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Dict, Any, Optional, List

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.output_reuse import run_manifests_by_time
from ...._shared.run_id import run_id_for
from ...._shared.file_list_discovery import (
    FileListError,
    FileListQueryError,
    discovery_error_message,
    file_list_error_title,
    PartitionUnavailable,
    get_ewf_paths_from_evidence_fs,
    open_listed_partition,
    require_file_list,
    unreadable_partition_reason,
    record_skipped_partition,
)
from ...._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from .._patterns import get_all_browsers
from .._profile_search import load_profiles

# New modular imports
from .parser import parse_cache2_entry, Cache2ParseResult
from .manifest import ManifestWriter, create_extraction_summary, load_manifest
from .strategies import (
    CHUNK_SIZE,
    UNKNOWN_OFFSET_REASON,
    ExtractionResult,
    DiscoveredFile,
    ExtractionContext,
    ExtractionStrategy,
    IcatExtractionStrategy,
    ConcurrentExtractionStrategy,
    SequentialExtractionStrategy,
    icat_available,
    extract_profile_from_path,
)
from .icat_audit import IcatRunRecord
from .compressed_files import left_out_note, mark_compressed, not_compressed_note, stream_row_patterns
from .deleted_files import (
    DeletedFileCounts,
    record_deleted_results,
    record_skipped_deleted,
    select_deleted,
)
from .ingestion import CacheIngestionHandler
from .image_carver import carve_image_from_cache_entry

from core.logging import get_logger
from core.database import DatabaseManager, find_case_database, slugify_label
from core.statistics_collector import StatisticsCollector

LOGGER = get_logger("extractors.cache_firefox")

# A run has no options (#162): this many workers, and the hashes are
# computed at extraction. The ingestion reads the hash mode from the manifest
# of the run, so an output of an earlier version with "ingestion" still gets
# its hashes.
DEFAULT_WORKERS = min(12, os.cpu_count() or 4)
HASH_MODE = "extraction"


class CacheFirefoxExtractor(BaseExtractor):
    """
    Extract Firefox cache2 files with modular architecture.

    Firefox switched to "cache2" format in Firefox 32 (2014). Files are stored as:
    - cache2/entries/ directory
    - Each entry is a hash-based filename (e.g., "7F8A3B2E...")

    Extraction is delegated to strategy modules:
    - IcatExtractionStrategy: Uses SleuthKit icat (fastest for E01 with inodes)
    - ConcurrentExtractionStrategy: ThreadPool with per-worker E01 handles
    - SequentialExtractionStrategy: Simple sequential fallback
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "firefox_cache_index",
        "urls",
        "image_discoveries",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="cache_firefox",
            display_name="Firefox Cache",
            description="Extract Firefox HTTP cache files (cache2 format) - modular, multi-partition",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        if evidence_fs is None:
            return False, "No evidence filesystem mounted. Please mount E01 image first."
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """Check if ingestion can run (manifest exists with ok or partial status).

        ``partial`` is a finished run in which files of a partition that could
        not be read were skipped; the copied files are complete.
        """
        manifests = run_manifests_by_time(output_dir)
        if not manifests:
            return False, "No extraction manifests found. Run extraction first."

        latest_manifest = manifests[-1]
        name = f"{latest_manifest.parent.name}/{latest_manifest.name}"
        try:
            manifest_data = json.loads(latest_manifest.read_text())
        except (ValueError, OSError, RecursionError) as e:
            # ValueError: the JSON cannot be parsed or the text cannot be decoded (#214)
            return False, f"Cannot read manifest {name}: {e}"
        if not isinstance(manifest_data, dict):
            return False, f"Manifest {name} is not a JSON object. Re-run extraction."
        status = manifest_data.get("status", "ok")
        if status not in ("ok", "partial"):
            return False, f"Extraction status is '{status}', not 'ok'. Re-run extraction."

        return True, ""

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No options: a fixed worker count, the hashes at extraction (#162)."""
        return None

    def has_existing_output(self, output_dir: Path) -> bool:
        """Check if output directory has existing extraction output."""
        return any(output_dir.glob("*/manifest.json"))

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "cache_firefox"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        """
        Extract Firefox cache2 files from evidence filesystem.

        Delegates to appropriate extraction strategy based on:
        1. icat availability and file_list with inodes → IcatStrategy
        2. E01 image with PyEwfTskFS → ConcurrentStrategy
        3. Fallback → SequentialStrategy
        """
        worker_count = DEFAULT_WORKERS
        hash_mode = HASH_MODE
        evidence_id = config.get("evidence_id", 0)
        evidence_label = config.get("evidence_label", "")
        run_id = run_id_for(config)

        compute_hash = hash_mode == "extraction"

        # Track with StatisticsCollector
        stats_collector = StatisticsCollector.instance()
        if stats_collector:
            stats_collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        callbacks.on_step("Initializing Firefox cache2 extraction")
        callbacks.on_log(f"Configuration: workers={worker_count}, hash_mode={hash_mode}")

        # Create run directory
        run_dir = output_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)

        # Initialize manifest writer with extractor version
        manifest_writer = ManifestWriter(
            run_dir,
            run_id,
            extractor_version=self.metadata.version,
        )
        manifest_writer.begin()

        # Discover files
        label_notes: List[str] = []
        try:
            discovered_files, discovery_cancelled = self._discover_cache_files(
                evidence_fs, output_dir, config, callbacks, label_notes
            )
        except Exception as e:
            # No file list, a database error, or another error of the
            # discovery (#153). None is "nothing found": which cache files
            # exist is unknown, and no filesystem is searched in place of the
            # file list. The traceback of an error that is not a
            # FileListError goes to the application log.
            error_msg = discovery_error_message(e, "cache files")
            LOGGER.error(error_msg, exc_info=None if isinstance(e, FileListError) else e)
            callbacks.on_error(file_list_error_title(e), error_msg)
            # The run ends as the other extractors end since #153 (#229):
            # manifest.json of this run with status error and the note. It
            # is in the folder of this run; the folders of earlier runs are
            # not touched. As in abort_extraction, the statistics end also
            # when the manifest cannot be written; an error of that write
            # passes on.
            try:
                manifest_writer.finalize({"status": "error", "notes": [error_msg]})
            finally:
                if stats_collector:
                    stats_collector.finish_run(evidence_id, self.metadata.name, status="error")
            return False

        if discovery_cancelled:
            callbacks.on_log("Discovery cancelled", level="warning")
            manifest_writer.write_partial("cancelled")
            if stats_collector:
                stats_collector.finish_run(evidence_id, self.metadata.name, status="cancelled")
            return False

        if not discovered_files:
            callbacks.on_log("No Firefox cache files found")
            manifest_writer.finalize(create_extraction_summary(
                extraction_mode="none",
                total_discovered=0,
                total_extracted=0,
                total_errors=0,
                duration_seconds=0,
            ))
            if stats_collector:
                stats_collector.finish_run(evidence_id, self.metadata.name, status="success")
            return True

        callbacks.on_log(f"Discovered {len(discovered_files)} cache files")

        # Report discovered to stats
        if stats_collector:
            stats_collector.report_discovered(evidence_id, self.metadata.name, files=len(discovered_files))

        # Create extraction context with all necessary parameters
        import threading
        cancel_event = threading.Event()

        context = ExtractionContext(
            evidence_fs=evidence_fs,
            output_dir=run_dir,
            run_id=run_id,
            manifest_writer=manifest_writer,
            cancel_event=cancel_event,
            progress_callback=callbacks.on_progress,
            log_callback=callbacks.on_log,
            is_cancelled_callback=callbacks.is_cancelled,  # Link to callbacks
            compute_hash=compute_hash,
            extractor_version=self.metadata.version,
        )

        # Select and run strategy
        start_time = time.time()
        # The strategy is chosen from the files that are not deleted, as
        # before deleted files were read (#121); only when all are deleted
        # from those
        live_files = [f for f in discovered_files if not f.deleted]
        deleted_files = [f for f in discovered_files if f.deleted]
        strategy = self._select_strategy(
            evidence_fs, live_files or deleted_files, worker_count
        )
        callbacks.on_log(f"Using extraction strategy: {strategy.name}")

        # Files that are not read are collected here for the final manifest:
        # a note per partition, the files under skipped_files, status partial.
        skip_record: Dict[str, Any] = {"status": "ok"}
        if label_notes:
            skip_record["notes"] = list(label_notes)

        # Deleted cache files are read only with icat, which reads a file by
        # its record (#121). The others are listed under skipped_deleted with
        # the reason (deleted_files.record_skipped_deleted for the status).
        deleted_to_read, skipped_deleted = select_deleted(
            deleted_files, live_files, icat_usable=strategy.name == "icat",
        )
        record_skipped_deleted(
            skip_record, callbacks, skipped_deleted, icat_used=strategy.name == "icat",
        )

        files_to_extract = live_files + deleted_to_read
        # Deleted files that would have been read but are on a partition
        # that is skipped: they are under skipped_files, like the other
        # files of the partition (#121)
        deleted_partition_skipped = 0

        def skip_partitions(partitions, reason: str) -> None:
            nonlocal files_to_extract, deleted_partition_skipped
            for partition_index in partitions:
                record_skipped_partition(
                    skip_record, callbacks, partition_index,
                    [f.path for f in files_to_extract if f.partition_index == partition_index],
                    reason, "cache file",
                )
            deleted_partition_skipped += sum(
                1 for f in files_to_extract
                if f.deleted and f.partition_index in partitions
            )
            files_to_extract = [f for f in files_to_extract if f.partition_index not in partitions]

        # The icat calls of the run: a process_log row and the icat block
        # of the manifest (#120)
        icat_record: Optional[IcatRunRecord] = None

        def finish_icat_record(status: str, manifest_name: str) -> Dict[str, Any]:
            """
            Finish the process_log row of the icat calls; give the manifest
            fields it adds: the icat block, and notes if the row could not
            be written. Empty when the run did not use icat.
            """
            if icat_record is None:
                return {}
            icat_record.finish(status, manifest_name)
            for note in icat_record.notes:
                callbacks.on_log(note, level="warning")
                skip_record.setdefault("notes", []).append(note)
            return {"icat": icat_record.manifest_block()}

        def write_partial_record(status: str, note: str) -> None:
            """
            Write manifest.partial.json of a run that ended during the copy
            (cancelled #117, error #125): the entries so far, the notes,
            skipped_files and failed_files recorded so far, the icat block
            (#120), and ``note``.
            """
            icat_fields = finish_icat_record(status, "manifest.partial.json")
            manifest_writer.write_partial(
                status,
                notes=[*skip_record.get("notes", []), note],
                extra={
                    **{
                        key: skip_record[key]
                        for key in (
                            "skipped_files", "failed_files",
                            "skipped_deleted", "deleted_files",
                        )
                        if key in skip_record
                    },
                    **icat_fields,
                },
            )

        # Evidence without EWF paths is one filesystem: files that the file
        # list gives for another partition are not read (#79).
        listed_partitions = sorted(
            {f.partition_index for f in files_to_extract if f.partition_index is not None}
        )
        for partition_index in listed_partitions:
            skip_reason = unreadable_partition_reason(evidence_fs, partition_index)
            if skip_reason:
                skip_partitions([partition_index], skip_reason)

        # The streams of files that Windows stores compressed; they are
        # copied only if the read of the file does not decompress it (#254)
        stream_rows = sum(1 for f in files_to_extract if f.stream_row is not None)

        # Files that icat cannot read: one without an inode, and one that
        # Windows stores compressed, for which icat gives zeros (#254). They
        # are read with their file list row from their own partition after
        # the icat copy (#111, #92). Deleted files are read only with icat.
        without_icat: List[DiscoveredFile] = []
        if strategy.name == "icat":
            def not_for_icat(f: DiscoveredFile) -> bool:
                return f.inode is None or f.stream_row is not None

            without_icat = [f for f in files_to_extract if not_for_icat(f)]
            if without_icat:
                files_to_extract = [f for f in files_to_extract if not not_for_icat(f)]

            # icat reads the image at the offset of the partition. Offset 0
            # is the start of the disk: a partition whose offset is not known
            # is skipped, not read there (#111).
            skip_partitions(
                strategy.unknown_offset_partitions(files_to_extract, evidence_fs),
                UNKNOWN_OFFSET_REASON,
            )

        # Files of a partition that could not be opened when it was read
        # (#92); they are under skipped_files, not among the files to copy
        unavailable_count = 0

        def record_partition_read(
            listed_index: Optional[int], partition_fs, group: List[DiscoveredFile],
        ) -> List[DiscoveredFile]:
            """
            Files that the file list gives without a partition number (-1, 0)
            on an EWF image are read from the partition that
            ``open_listed_partition`` opens for them, which is chosen
            automatically. Their entries get that partition, so that every
            entry has the partition it was read from; a note keeps the file
            list's value (#92). Other groups are returned unchanged.
            """
            if partition_fs is evidence_fs or listed_index is None or listed_index >= 1:
                return group
            read_index = getattr(partition_fs, "partition_index", None)
            if isinstance(read_index, bool) or not isinstance(read_index, int):
                return group
            if read_index == listed_index:
                return group
            note = (
                f"{len(group)} cache file(s) that the file list gives without a "
                f"partition number (partition {listed_index}) were read from "
                f"partition {read_index}, the partition opened for them; their "
                "entries have that partition"
            )
            callbacks.on_log(note, "warning")
            LOGGER.warning(note)
            skip_record.setdefault("notes", []).append(note)
            return [dataclasses.replace(f, partition_index=read_index) for f in group]

        def read_by_partition(
            path_strategy: ExtractionStrategy, files: List[DiscoveredFile],
        ) -> tuple[int, int]:
            """
            Copy ``files`` with a strategy that reads with the file list row
            of each file, by its metadata address or by its path
            (sequential, concurrent; ``listed_file_read``, #227), one
            partition after the other (#92).

            Each partition is read through ``open_listed_partition``: the
            open partition's files from the open filesystem, another
            partition's from a handle of that partition. A partition that
            cannot be opened is skipped: a note, its files under
            skipped_files, status partial. Before, these strategies read
            only the open partition and skipped the others.

            Each partition is a run of the strategy of its own. Every file
            is copied, also one whose content is the same as that of
            another file, on its partition or another one (#128).

            Returns:
                (extracted, errors) over all partitions
            """
            nonlocal unavailable_count, deleted_partition_skipped
            groups: Dict[Optional[int], List[DiscoveredFile]] = {}
            for f in files:
                groups.setdefault(f.partition_index, []).append(f)
            # Rows without a partition first, then in ascending order
            order = sorted(groups, key=lambda p: (p is not None, p if p is not None else 0))

            total_extracted = 0
            total_errors = 0
            for partition_index in order:
                if context.is_cancelled():
                    break
                group = groups[partition_index]
                if len(order) > 1:
                    callbacks.on_log(
                        f"Reading {len(group)} cache file(s) of partition {partition_index}"
                    )
                try:
                    with open_listed_partition(evidence_fs, partition_index) as partition_fs:
                        group = record_partition_read(partition_index, partition_fs, group)
                        group_extracted, group_errors = path_strategy.run(
                            group, dataclasses.replace(context, evidence_fs=partition_fs),
                        )
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        skip_record, callbacks, partition_index,
                        [f.path for f in group], exc.reason, "cache file",
                    )
                    unavailable_count += len(group)
                    deleted_partition_skipped += sum(1 for f in group if f.deleted)
                    continue
                total_extracted += group_extracted
                total_errors += group_errors
            return total_extracted, total_errors

        if strategy.name == "icat":
            def open_icat_conn():
                # The connection record_browser_files uses, if the run has one
                conn = config.get("evidence_conn")
                if conn is not None:
                    return conn, False
                _, conn, _, _ = self._open_evidence_conn(output_dir, config, callbacks)
                return conn, conn is not None

            icat_record = IcatRunRecord(
                strategy,
                open_icat_conn,
                evidence_id=evidence_id,
                run_id=run_id,
                run_dir=run_dir,
                extractor_name=self.metadata.name,
                extractor_version=self.metadata.version,
            )
            icat_record.start(evidence_fs)

        try:
            if strategy.name == "icat":
                extracted, errors = strategy.run(files_to_extract, context)
            else:
                extracted, errors = read_by_partition(strategy, files_to_extract)
            if without_icat and not callbacks.is_cancelled():
                compressed_count = sum(1 for f in without_icat if f.stream_row is not None)
                if len(without_icat) > compressed_count:
                    callbacks.on_log(
                        f"Reading {len(without_icat) - compressed_count} cache file(s) "
                        "without an inode by path"
                    )
                if compressed_count:
                    callbacks.on_log(
                        f"Reading {compressed_count} cache file(s) with a WofCompressedData "
                        "stream with their file list row, not with icat: icat gives zeros "
                        "for a file that Windows stores compressed"
                    )
                more_extracted, more_errors = read_by_partition(
                    SequentialExtractionStrategy(), without_icat
                )
                extracted += more_extracted
                errors += more_errors
            if context.streams_to_copy and not callbacks.is_cancelled():
                # In a fixed order: the workers of the concurrent strategy
                # add them as they come
                more_extracted, more_errors = read_by_partition(
                    SequentialExtractionStrategy(),
                    sorted(context.streams_to_copy, key=lambda f: f.path),
                )
                extracted += more_extracted
                errors += more_errors
        except Exception as e:
            LOGGER.error("Extraction failed: %s", e, exc_info=True)
            callbacks.on_log(f"Extraction error: {e}", level="error")
            # As on a cancel (#117): only manifest.partial.json, with the
            # record so far and the exception (#125)
            write_partial_record("error", f"Extraction failed: {type(e).__name__}: {e}")
            if stats_collector:
                stats_collector.finish_run(evidence_id, self.metadata.name, status="error")
            return False

        # Deleted cache files (#121): only icat reads them. A failed read of
        # one is not a failed copy and does not make the run partial; its
        # entry under files has the error and the icat record (#120).
        deleted_counts = (
            strategy.deleted_counts if strategy.name == "icat" else DeletedFileCounts()
        )
        copy_errors = errors - deleted_counts.failed
        record_deleted_results(
            skip_record, callbacks,
            discovered=len(deleted_files),
            skipped=len(skipped_deleted),
            partition_skipped=deleted_partition_skipped,
            counts=deleted_counts,
        )

        # Files with the stream of a compressed file (#254)
        not_decompressed = len(context.streams_to_copy)
        if stream_rows > not_decompressed:
            note = left_out_note(stream_rows - not_decompressed)
            callbacks.on_log(note)
            skip_record.setdefault("notes", []).append(note)
        if not_decompressed:
            note = not_compressed_note(not_decompressed)
            callbacks.on_log(note, "warning")
            LOGGER.warning(note)
            skip_record.setdefault("notes", []).append(note)
            if skip_record["status"] == "ok":
                skip_record["status"] = "partial"

        # A cache file that could not be copied leaves the run partial (#90,
        # #111): one note with the count. Files the strategy tried have their
        # manifest entry with the error.
        if copy_errors:
            note = f"Failed to copy {copy_errors} cache file(s); their entries under files give the error"
            callbacks.on_log(note, "warning")
            LOGGER.warning(note)
            skip_record.setdefault("notes", []).append(note)
            if skip_record["status"] == "ok":
                skip_record["status"] = "partial"
            if stats_collector:
                stats_collector.report_failed(evidence_id, self.metadata.name, files=copy_errors)

        # A cancel during the copy leaves the copy incomplete: the run ends
        # cancelled and is neither reused nor ingested (#96, #117). As for a
        # cancelled discovery, only manifest.partial.json is written, with an
        # entry for every file copied before the cancel and the notes,
        # skipped_files and failed_files recorded so far.
        if callbacks.is_cancelled():
            # Files of skipped partitions have their own notes; the count
            # is of the files to copy
            to_copy = (
                len(files_to_extract) + len(without_icat) + len(context.streams_to_copy)
                - unavailable_count
            )
            note = (
                f"Extraction cancelled: {extracted} of {to_copy} "
                "cache file(s) copied before the cancel"
            )
            callbacks.on_log(note, level="warning")
            LOGGER.warning(note)
            write_partial_record("cancelled", note)
            if stats_collector:
                stats_collector.finish_run(evidence_id, self.metadata.name, status="cancelled")
            return False

        duration = time.time() - start_time

        # Finalize manifest
        summary = create_extraction_summary(
            extraction_mode=strategy.name,
            total_discovered=len(discovered_files),
            total_extracted=extracted,
            total_errors=errors,
            duration_seconds=duration,
            hash_mode=hash_mode,
            status="ok",
        )
        # The icat block (#120); a note if its process_log row could not be
        # written. Before the update below, which takes the notes.
        summary.update(finish_icat_record(skip_record["status"], "manifest.json"))
        # Adds notes, skipped_files, failed_files and status "partial" if a
        # partition was skipped or a file could not be copied
        summary.update(skip_record)
        manifest_path = manifest_writer.finalize(summary)

        # Record extracted files to audit table
        from extractors._shared.extracted_files_audit import record_browser_files
        if manifest_path.exists():
            manifest_data = json.loads(manifest_path.read_text())
            record_browser_files(
                evidence_conn=config.get("evidence_conn"),
                evidence_id=evidence_id,
                run_id=run_id,
                extractor_name=self.metadata.name,
                extractor_version=self.metadata.version,
                manifest_data=manifest_data,
                callbacks=callbacks,
            )

        # No rate when no time was measured (e.g. every file was skipped)
        rate = extracted / duration if duration > 0 else 0.0
        callbacks.on_log(
            f"Extraction complete: {extracted} files in {duration:.1f}s "
            f"({rate:.1f} files/sec)"
        )

        # Report stats
        if stats_collector:
            stats_collector.finish_run(
                evidence_id, self.metadata.name,
                status="success" if skip_record["status"] == "ok" else "partial",
            )

        return extracted > 0 or copy_errors == 0

    def _discover_cache_files(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
        label_notes: Optional[List[str]] = None,
    ) -> tuple[List[DiscoveredFile], bool]:
        """
        Discover Firefox cache files from evidence via file_list database.

        The file list is the only source: no filesystem is searched. It also
        provides the inode information needed for parallel icat extraction.

        ``label_notes`` gets a text for each ``profiles.ini`` that could not
        be read. The files are complete without it: every ``cache2`` folder is
        searched. Only the browser and profile of a cache in a folder it names
        may be missing.

        Raises:
            FileListMissingError: If the evidence has no file list, or there
                is no case or evidence database to open.
            FileListQueryError: If the case or evidence database cannot be
                read, or the file_list query fails.
        """
        evidence_id = config.get("evidence_id")

        callbacks.on_step("Discovering Firefox cache files from file_list")

        # Open evidence database connection
        db_manager, evidence_conn, ev_id, ev_label = self._open_evidence_conn(
            output_dir, config, callbacks
        )

        # Without a case or evidence database to open there is no file list
        if not evidence_id:
            evidence_conn = None
        require_file_list(evidence_conn, evidence_id)

        files, cancelled = self._discover_from_file_list(
            evidence_conn, evidence_id, callbacks
        )

        if cancelled:
            return [], True

        if not files:
            callbacks.on_log(
                "No Firefox cache files found in file_list. "
                "Ensure file_list was generated and evidence contains Firefox cache2 data.",
                level="warning"
            )
            return files, False

        files = mark_compressed(files)

        profiles = load_profiles(evidence_fs, evidence_conn, evidence_id, get_all_browsers())
        for note in profiles.notes:
            note = f"{note}. The browser and profile of a cache in a folder it names may be missing."
            callbacks.on_log(log_safe(note, EVIDENCE_TEXT_LIMIT), level="warning")
            if label_notes is not None:
                label_notes.append(note)
        for file in files:
            labels = profiles.custom_labels(file.path, file.partition_index)
            if labels is not None:
                file.browser, file.profile = labels
                if file.stream_row is not None:
                    file.stream_row.browser, file.stream_row.profile = labels

        return files, False

    def _discover_from_file_list(
        self,
        evidence_conn: sqlite3.Connection,
        evidence_id: int,
        callbacks: ExtractorCallbacks,
    ) -> tuple[List[DiscoveredFile], bool]:
        """Discover cache files via shared file_list discovery.

        Uses :func:`extractors._shared.file_list_discovery.discover_from_file_list`
        with cache-specific SQL LIKE patterns derived from
        :func:`extractors.browser.firefox._patterns.get_cache_discovery_patterns`,
        then classifies each match into its artifact type via
        :func:`extractors.browser.firefox._patterns.classify_cache_path`.
        """
        from extractors._shared.file_list_discovery import (
            discover_from_file_list as _discover,
        )
        from extractors.browser.firefox._patterns import (
            classify_cache_path,
            get_cache_discovery_patterns,
        )

        path_patterns = get_cache_discovery_patterns()
        # Whether Windows stores the index compressed is in a row of its own
        path_patterns += stream_row_patterns(path_patterns)
        result = _discover(
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            path_patterns=path_patterns,
            # Deleted cache files are recovered with icat when their record
            # can still be read (#121); run_extraction decides which
            exclude_deleted=False,
        )

        if result.is_empty:
            return [], False

        callbacks.on_log(f"Found {result.total_matches} Firefox cache files in file_list")

        files: List[DiscoveredFile] = []
        for match in result.get_all_matches():
            if callbacks.is_cancelled():
                return files, True

            # Extra safety filters not covered by the shared module:
            # TSK-annotated deleted files and ``$FILE_NAME`` rows. The File
            # List strips the marker and sets the deleted flag; a path that
            # still has it comes from an old import. The row of an alternate
            # data stream (``name:stream``) is kept: it is read as that
            # stream (``DiscoveredFile.icat_address``, ``open_listed_file``).
            if match.file_path.endswith(" (deleted)") or "($FILE_NAME)" in match.file_path:
                continue

            files.append(DiscoveredFile(
                path=match.file_path.lstrip("/"),
                partition_index=match.partition_index,
                inode=match.inode,
                artifact_type=classify_cache_path(match.file_path),
                deleted=match.deleted,
                realloc=match.realloc,
                size_bytes=match.size_bytes,
                listed_address=match.listed_address,
                listed_inode=match.listed_inode,
            ))

        # Log breakdown by type
        type_counts: Dict[str, int] = {}
        for f in files:
            type_counts[f.artifact_type] = type_counts.get(f.artifact_type, 0) + 1
        breakdown = ", ".join(f"{k}: {v}" for k, v in sorted(type_counts.items()))
        deleted_count = sum(1 for f in files if f.deleted)
        callbacks.on_log(
            f"Discovered {len(files)} cache files ({deleted_count} deleted)"
            if deleted_count else f"Discovered {len(files)} cache files"
        )
        if breakdown:
            callbacks.on_log(f"Cache file breakdown: {breakdown}")

        return files, False

    def _select_strategy(
        self,
        evidence_fs,
        files: List[DiscoveredFile],
        worker_count: int,
    ) -> ExtractionStrategy:
        """Select best extraction strategy based on context."""
        # Check if files have inodes and icat is available
        files_with_inodes = [f for f in files if f.inode is not None]

        if files_with_inodes and len(files_with_inodes) > len(files) * 0.8 and icat_available():
            # Most files have inodes - try icat strategy
            icat_strategy = IcatExtractionStrategy(max_workers=worker_count)
            # Create a temporary context to validate can_run
            from .manifest import ManifestWriter
            temp_manifest = ManifestWriter(Path("/tmp"), "temp")
            temp_context = ExtractionContext(
                evidence_fs=evidence_fs,
                output_dir=Path("/tmp"),
                run_id="temp",
                manifest_writer=temp_manifest,
            )
            if icat_strategy.can_run(temp_context):
                return icat_strategy

        # An EWF image is read with one handle per worker. Directory evidence
        # is never an image, whatever its folder is named (#118).
        if get_ewf_paths_from_evidence_fs(evidence_fs) is not None:
            return ConcurrentExtractionStrategy(max_workers=worker_count)

        # Fallback to sequential
        return SequentialExtractionStrategy()

    def _open_evidence_conn(
        self,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> tuple[Optional[DatabaseManager], Optional[sqlite3.Connection], Optional[int], Optional[str]]:
        """Open evidence database connection for file_list queries.

        Returns four Nones if there is no case or evidence to open.

        Raises:
            FileListQueryError: If reading the case database fails with a
                database error, or the evidence database cannot be opened.
        """
        evidence_id = config.get("evidence_id")
        evidence_label = config.get("evidence_label")
        case_root = config.get("case_root")
        case_db_path = config.get("case_db_path")

        if case_root and not isinstance(case_root, Path):
            case_root = Path(case_root)
        if case_db_path and not isinstance(case_db_path, Path):
            case_db_path = Path(case_db_path)

        if case_root is None:
            try:
                case_root = output_dir.parents[2]
            except IndexError:
                case_root = None

        if case_db_path is None and case_root is not None:
            case_db_path = find_case_database(case_root)

        if (evidence_id is None or evidence_label is None) and case_db_path:
            evidence_slug = output_dir.parent.name
            try:
                with sqlite3.connect(case_db_path) as case_conn:
                    case_conn.row_factory = sqlite3.Row
                    rows = case_conn.execute("SELECT id, label FROM evidences").fetchall()
                for row in rows:
                    label = row["label"]
                    ev_id = row["id"]
                    try:
                        slug = slugify_label(label, ev_id)
                    except ValueError:
                        continue
                    if slug == evidence_slug:
                        evidence_id = ev_id
                        evidence_label = label
                        break
            except sqlite3.Error as exc:
                LOGGER.error("Reading the evidences of the case database failed: %s", exc)
                raise FileListQueryError(str(exc)) from exc

        if case_root is None or case_db_path is None:
            return None, None, None, None
        if evidence_id is None or evidence_label is None:
            return None, None, None, None

        try:
            db_manager = DatabaseManager(case_root, case_db_path=case_db_path)
            evidence_conn = db_manager.get_evidence_conn(evidence_id, evidence_label)
            return db_manager, evidence_conn, evidence_id, evidence_label
        except Exception as exc:
            # Not "no file list": the database that holds it could not be
            # opened (SQLite error, failed schema check, unusable label)
            LOGGER.error("Opening the evidence database failed: %s", exc)
            raise FileListQueryError(str(exc)) from exc

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, Any]:
        """
        Ingest extracted Firefox cache2 files into evidence database.

        Delegates to CacheIngestionHandler for modular ingestion logic.
        """
        handler = CacheIngestionHandler(
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
        )
        return handler.run(
            output_dir=output_dir,
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            config=config,
            callbacks=callbacks,
        )

    # -------------------------------------------------------------------------
    # Backward Compatibility Methods (for tests that call these directly)
    # -------------------------------------------------------------------------

    def _parse_cache2_entry(self, file_path, file_entry=None):
        """Parse cache2 entry file (backward compatibility wrapper)."""
        result = parse_cache2_entry(
            file_path if isinstance(file_path, Path) else Path(file_path),
            file_entry
        )
        return result.to_dict()

    def _extract_url_from_key(self, key_str):
        """Extract URL from cache key (backward compatibility wrapper)."""
        from .parser import extract_url_from_key as _extract_url
        return _extract_url(key_str)

    def _parse_elements(self, data):
        """Parse elements section (backward compatibility wrapper)."""
        from .parser import parse_elements as _parse_elem
        return _parse_elem(data)

    def _extract_http_metadata(self, elements):
        """Extract HTTP metadata (backward compatibility wrapper)."""
        from .parser import extract_http_metadata as _extract_meta
        result = _extract_meta(elements)
        return result.to_dict()


# Backward compatibility alias
FirefoxCacheExtractor = CacheFirefoxExtractor


# Backward compatibility: expose parser functions as module-level
# These were previously methods on the extractor class
def _parse_cache2_entry_compat(file_path, file_entry=None):
    """Backward compatibility wrapper for parse_cache2_entry."""
    result = parse_cache2_entry(file_path if isinstance(file_path, Path) else Path(file_path), file_entry)
    return result.to_dict()


def _extract_url_from_key_compat(key_str):
    """Backward compatibility wrapper for extract_url_from_key."""
    from .parser import extract_url_from_key
    return extract_url_from_key(key_str)


def _parse_elements_compat(data):
    """Backward compatibility wrapper for parse_elements."""
    from .parser import parse_elements
    return parse_elements(data)


def _extract_http_metadata_compat(elements):
    """Backward compatibility wrapper for extract_http_metadata."""
    from .parser import extract_http_metadata
    result = extract_http_metadata(elements)
    return result.to_dict()
