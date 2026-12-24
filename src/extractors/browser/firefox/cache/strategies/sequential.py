"""
Firefox Cache Extraction - Sequential Strategy

Simple sequential extraction using single EvidenceFS handle.
Fallback strategy for MountedFS or when parallel extraction is disabled.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, List, Tuple

from core.logging import get_logger
from .base import (
    free_output_name,
    ExtractionStrategy,
    ExtractionContext,
    ExtractionResult,
    DiscoveredFile,
    note_not_decompressed,
    stream_copy_with_hash_from_iterator,
    extract_profile_from_path,
    CHUNK_SIZE,
)
from extractors._shared.listed_file_copy import remove_partial_output
from extractors._shared.listed_file_read import open_listed_file

LOGGER = get_logger("extractors.cache_firefox.strategies.sequential")


class SequentialExtractionStrategy(ExtractionStrategy):
    """
    Sequential extraction using single EvidenceFS handle.

    Simple, reliable strategy that processes files one at a time.
    Used for:
    - Mounted filesystems (no need for parallel I/O)
    - Small batches where parallel overhead isn't worth it
    - When parallel extraction is explicitly disabled
    """

    @property
    def name(self) -> str:
        return "sequential"

    def can_run(self, context: ExtractionContext) -> bool:
        """Sequential extraction always works."""
        return True

    def run(
        self,
        files: List[DiscoveredFile],
        context: ExtractionContext,
    ) -> Tuple[int, int]:
        """
        Extract files sequentially.

        Args:
            files: List of discovered files
            context: Extraction context

        Returns:
            Tuple of (extracted_count, error_count)
        """
        if not files:
            return 0, 0

        extracted = 0
        errors = 0
        total = len(files)

        evidence_fs = context.evidence_fs

        for i, file in enumerate(files):
            # Check cancellation (uses unified is_cancelled() method)
            if context.is_cancelled():
                LOGGER.info("Extraction cancelled at %d/%d", i, total)
                break

            result = self._extract_single(
                file=file,
                evidence_fs=evidence_fs,
                context=context,
            )

            # Write to manifest
            context.manifest_writer.append(result.to_dict())

            if result.success:
                extracted += 1
            else:
                errors += 1

            # Progress callback (every 50 files or so)
            if context.progress_callback and (i % 50 == 0 or i == total - 1):
                context.progress_callback(
                    i + 1,
                    total,
                    f"Extracted {extracted}, errors {errors}"
                )

            # Log callback
            if context.log_callback and i % 100 == 0:
                context.log_callback(f"Processing {i}/{total} files...")

        return extracted, errors

    def _extract_single(
        self,
        file: DiscoveredFile,
        evidence_fs: Any,
        context: ExtractionContext,
    ) -> ExtractionResult:
        """
        Extract a single file.

        Every file read is copied, also one whose content is the same as
        that of a file already copied: it is a cache entry of its own
        (e.g. the same URL in another profile), as with icat (#128).

        Args:
            file: File to extract
            evidence_fs: EvidenceFS instance
            context: Extraction context

        Returns:
            ExtractionResult
        """
        output_path = None
        try:
            # Generate output path
            # A name already in the run folder, or one the extractor writes
            # there itself (the manifest), gets a counter
            output_filename = free_output_name(
                context.output_dir, Path(file.path).name, context.used_names,
            )
            output_path = context.output_dir / output_filename

            # Read file from evidence, in chunks, with the file list row of
            # the file (the DiscoveredFile): by its metadata address where
            # the entry there is proven to be the listed file, by its path
            # otherwise (#227). A folder added as evidence is read by path:
            # MountedFS keeps the path inside the folder and opens a regular
            # file only. An error of the read is raised while the chunks are
            # read.
            try:
                listed = open_listed_file(evidence_fs, file.path, file, CHUNK_SIZE)
                file_size, md5, sha256 = stream_copy_with_hash_from_iterator(
                    listed.chunks, output_path,
                    compute_hash=context.compute_hash,
                )
                read_record = listed.record()
                note_not_decompressed(file, listed.stored_as, context)

            except FileNotFoundError:
                # A streamed read creates the output before the first chunk
                remove_partial_output(output_path)
                return ExtractionResult(
                    success=False,
                    source_path=file.path,
                    error="File not found",
                    partition_index=file.partition_index,
                )
            except Exception as e:
                # Clean up partial file
                remove_partial_output(output_path)
                return ExtractionResult(
                    success=False,
                    source_path=file.path,
                    error=f"Read error: {e}",
                    partition_index=file.partition_index,
                )

            profile = file.profile or extract_profile_from_path(file.path)

            return ExtractionResult(
                success=True,
                source_path=file.path,
                extracted_path=output_path.name,  # Just filename, ingestion joins with run_dir
                size_bytes=file_size,
                md5=md5,
                sha256=sha256,
                partition_index=file.partition_index,
                inode=file.inode,
                logical_path=file.path,
                profile=profile,
                browser=file.browser,
                artifact_type=file.artifact_type,
                read_record=read_record,
            )

        except Exception as e:
            LOGGER.error("Error extracting %s: %s", file.path, e)
            # The entry has no extracted_path: no file may be left for it
            if output_path is not None:
                remove_partial_output(output_path)
            return ExtractionResult(
                success=False,
                source_path=file.path,
                error=str(e),
                partition_index=file.partition_index,
            )
