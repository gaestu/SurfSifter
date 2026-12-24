"""
Firefox Cache Extraction - icat Strategy

Uses SleuthKit's icat command for fast inode-based extraction from E01 images.
This is the fastest strategy when inodes are available in the file_list.
"""

from __future__ import annotations

import subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from threading import Event
from typing import Any, Dict, List, Optional, Tuple, Union

from core.logging import get_logger
from extractors._shared.file_list_discovery import get_ewf_paths_from_evidence_fs
from extractors.system.file_list.sleuthkit_utils import (
    get_sleuthkit_bin,
    get_sleuthkit_version,
)
from core.subprocess_env import clean_subprocess_env
from ..deleted_files import CHECK_MATCH, DeletedFileCounts, check_content
from ..icat_audit import IcatCallLog
from .base import (
    free_output_name,
    ExtractionStrategy,
    ExtractionContext,
    ExtractionResult,
    IcatResult,
    DiscoveredFile,
    compute_file_hashes,
    extract_profile_from_path,
    CHUNK_SIZE,
)
from extractors._shared.listed_file_copy import remove_partial_output

LOGGER = get_logger("extractors.cache_firefox.strategies.icat")

# Why the files of a partition are not read with icat (#111)
UNKNOWN_OFFSET_REASON = (
    "the offset of the partition in the image is not known, so icat cannot read it"
)
# Why a file is not read with icat, which reads a file by its inode (#111)
NO_INODE_REASON = "the file list has no inode for the file, so icat cannot read it"

# Bytes of a call's stderr kept in its manifest entry (#120)
STDERR_LIMIT = 4096


def _decode_stderr(raw: Any) -> Tuple[Optional[str], bool]:
    """stderr of an icat call as text, from at most STDERR_LIMIT bytes, and
    whether it was cut. None for no output."""
    if not raw:
        return None, False
    if not isinstance(raw, bytes):
        raw = str(raw).encode("utf-8", errors="replace")
    truncated = len(raw) > STDERR_LIMIT
    return raw[:STDERR_LIMIT].decode("utf-8", errors="replace"), truncated


class IcatExtractionStrategy(ExtractionStrategy):
    """
    Extraction strategy using SleuthKit's icat command.

    Fastest approach for E01 images with inode information.
    Runs icat commands in parallel with configurable worker count.
    """

    def __init__(self, max_workers: int = 4):
        """
        Initialize icat strategy.

        Args:
            max_workers: Maximum parallel icat processes
        """
        self._max_workers = max_workers
        self._icat_path: Optional[str] = None
        self._icat_version: Optional[str] = None
        self._version_probed = False
        self._partition_info: Optional[dict] = None
        # The image icat reads, and the record of the run's calls (#120)
        self.image: Optional[str] = None
        self.call_log = IcatCallLog()
        # Deleted files of the last run (#121): copies, failed reads, and
        # the content checks of the copies by result
        self.deleted_counts = DeletedFileCounts()

    @property
    def name(self) -> str:
        return "icat"

    @property
    def icat_path(self) -> Optional[str]:
        """The icat binary that ``can_run`` found."""
        return self._icat_path

    def can_run(self, context: ExtractionContext) -> bool:
        """
        Check if icat is available and evidence has inode data.

        Requires:
        - icat binary available in PATH
        - Evidence is an EWF image (E01/Ex01), as
          ``get_ewf_paths_from_evidence_fs`` decides. Any ``source_path`` is
          not enough: for directory evidence (``MountedFS``) it is the
          folder, which icat cannot read as an image (#118).
        """
        # Check for icat binary
        self._icat_path = get_sleuthkit_bin("icat")
        if not self._icat_path:
            LOGGER.debug("icat not available (bundled or PATH)")
            return False

        if get_ewf_paths_from_evidence_fs(context.evidence_fs) is None:
            LOGGER.debug("Evidence is not an EWF image - icat cannot read it")
            return False

        return True

    def run(
        self,
        files: List[DiscoveredFile],
        context: ExtractionContext,
    ) -> Tuple[int, int]:
        """
        Extract files using parallel icat commands.

        Args:
            files: List of discovered files. The extractor hands over only
                files with an inode; a file without one cannot be read and
                gets a manifest entry with ``NO_INODE_REASON`` (#111).
            context: Extraction context

        Returns:
            Tuple of (extracted_count, error_count)
        """
        self.deleted_counts = DeletedFileCounts()

        if not files:
            return 0, 0

        extracted = 0
        errors = 0

        # Every file gets a manifest entry: one without an inode is not
        # dropped (#111)
        files_with_inodes = []
        for file in files:
            if file.inode is not None:
                files_with_inodes.append(file)
                continue
            entry = ExtractionResult(
                success=False,
                source_path=file.path,
                error=NO_INODE_REASON,
                partition_index=file.partition_index,
            )
            context.manifest_writer.append(entry.to_dict())
            errors += 1
        if not files_with_inodes:
            LOGGER.warning("No files with inode information for icat extraction")
            return 0, errors

        evidence_fs = context.evidence_fs
        e01_path = self.image or self.resolve_image(evidence_fs)

        # Progress counts the files without an inode as errors
        total = len(files)

        # Get partition info for offset calculation
        partition_info = self.partition_offsets(evidence_fs)

        # Track used output filenames to avoid collisions
        used_filenames = context.used_names

        # Process in parallel
        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            futures = {}

            for i, file in enumerate(files_with_inodes):
                # Check cancellation (unified method)
                if context.is_cancelled():
                    LOGGER.info("Extraction cancelled")
                    break

                # Calculate offset for partition
                offset = self._calculate_offset(file.partition_index, partition_info)
                if offset is None:
                    # Never read at offset 0 in its place: that is the start
                    # of the disk, not the partition (#111). The extractor
                    # skips such partitions before the run.
                    entry = ExtractionResult(
                        success=False,
                        source_path=file.path,
                        error=UNKNOWN_OFFSET_REASON,
                        partition_index=file.partition_index,
                        inode=file.inode,
                        deleted=file.deleted,
                        realloc=file.realloc,
                    )
                    context.manifest_writer.append(entry.to_dict())
                    errors += 1
                    self._count_failed(file)
                    continue

                # Generate unique output path with collision handling
                # (a name in the run folder, or one the extractor writes
                # there itself, is taken too: icat writes into the file)
                output_filename = free_output_name(
                    context.output_dir, Path(file.path).name, used_filenames,
                )
                output_path = context.output_dir / output_filename

                # Submit icat task
                future = executor.submit(
                    self._run_icat_single,
                    e01_path=str(e01_path),
                    # For the row of a named stream the address with its
                    # attribute, so that icat reads the stream (#227)
                    inode=file.icat_address,
                    output_path=output_path,
                    offset=offset,
                )
                futures[future] = (file, offset)

            # Collect results
            cancel_seen = False
            for future in as_completed(futures):
                file, offset = futures[future]

                # On a cancel the icat runs that have not started are dropped.
                # Leaving the executor waits for the running ones, so their
                # results are still collected: every file icat wrote gets a
                # manifest entry (#117).
                if not cancel_seen and context.is_cancelled():
                    cancel_seen = True
                    LOGGER.info("Extraction cancelled")
                    for pending in futures:
                        pending.cancel()
                if future.cancelled():
                    continue

                result: Optional[IcatResult] = None
                icat_record: Optional[Dict[str, Any]] = None
                try:
                    result = future.result()
                    icat_record = self.call_log.record(file, offset, result)

                    if result.success and result.output_path and result.output_path.exists():
                        # Compute hashes if enabled
                        md5, sha256 = None, None
                        if context.compute_hash:
                            md5, sha256 = compute_file_hashes(result.output_path)

                        # A recovered file is checked against its name: its
                        # record may hold another file now (#121)
                        content_check = None
                        if file.deleted:
                            content_check = check_content(result.output_path, file.path)

                        # Create extraction result with correct field names
                        entry = ExtractionResult(
                            success=True,
                            source_path=file.path,
                            extracted_path=result.output_path.name,  # Just filename
                            size_bytes=result.file_size,
                            md5=md5,
                            sha256=sha256,
                            partition_index=file.partition_index,
                            inode=file.inode,
                            logical_path=file.path,
                            profile=file.profile or extract_profile_from_path(file.path),
                            browser=file.browser,
                            artifact_type=file.artifact_type,
                            icat=icat_record,
                            deleted=file.deleted,
                            realloc=file.realloc,
                            content_check=content_check,
                            body_verified=False if file.deleted else None,
                            stored_compressed=file.stored_compressed and content_check != CHECK_MATCH,
                        )

                        # Write to manifest
                        context.manifest_writer.append(entry.to_dict())
                        extracted += 1
                        self.call_log.copied += 1
                        if file.deleted:
                            self.deleted_counts.count_copy(content_check, file)
                    else:
                        entry = ExtractionResult(
                            success=False,
                            source_path=file.path,
                            error=result.error or "icat failed",
                            partition_index=file.partition_index,
                            inode=file.inode,
                            icat=icat_record,
                            deleted=file.deleted,
                            realloc=file.realloc,
                        )
                        context.manifest_writer.append(entry.to_dict())
                        errors += 1
                        self._count_failed(file)

                except Exception as e:
                    LOGGER.error("Error processing icat result for %s: %s", file.path, e)
                    if result is not None:
                        # The call keeps its record (#120)
                        if icat_record is None:
                            icat_record = self.call_log.record(file, offset, result)
                        # A copy that could not be recorded (for example its
                        # hash failed) is not left in the run folder (#125)
                        if result.output_path is not None:
                            remove_partial_output(result.output_path)
                    entry = ExtractionResult(
                        success=False,
                        source_path=file.path,
                        error=str(e),
                        partition_index=file.partition_index,
                        inode=file.inode,
                        icat=icat_record,
                        deleted=file.deleted,
                        realloc=file.realloc,
                    )
                    context.manifest_writer.append(entry.to_dict())
                    errors += 1
                    self._count_failed(file)

                # Progress callback
                if context.progress_callback:
                    context.progress_callback(
                        extracted + errors,
                        total,
                        f"Extracted {extracted}, errors {errors}"
                    )

        return extracted, errors

    def _count_failed(self, file: DiscoveredFile) -> None:
        """Count a failed read of a deleted file in ``deleted_counts`` (#121).
        The returned error count has all failed reads; the extractor does not
        count these as failed copies."""
        if file.deleted:
            self.deleted_counts.failed += 1

    def _run_icat_single(
        self,
        e01_path: str,
        inode: Union[int, str],
        output_path: Path,
        offset: int = 0,
    ) -> IcatResult:
        """
        Run single icat command to extract file by inode.

        Args:
            e01_path: Path to E01 image
            inode: File inode number, or for the row of a named stream the
                address with the attribute (``DiscoveredFile.icat_address``)
            output_path: Destination path
            offset: Partition offset in sectors

        Returns:
            IcatResult with success status, and the argument list, exit code
            and stderr of the call for its record (#120)
        """
        # Build icat command
        cmd = [self._icat_path]

        # Add offset if non-zero
        if offset > 0:
            cmd.extend(["-o", str(offset)])

        cmd.extend([e01_path, str(inode)])

        try:
            # Run icat and capture output to file
            with open(output_path, 'wb') as f:
                result = subprocess.run(
                    cmd,
                    stdout=f,
                    stderr=subprocess.PIPE,
                    timeout=60,  # 1 minute timeout per file
                    env=clean_subprocess_env(),
                )

            stderr, truncated = _decode_stderr(result.stderr)
            if result.returncode != 0:
                LOGGER.debug("icat failed for inode %s: %s", inode, stderr)
                # Remove partial file
                remove_partial_output(output_path)
                return IcatResult(
                    success=False,
                    error=(stderr or "")[:200],
                    command=cmd,
                    exit_code=result.returncode,
                    stderr=stderr,
                    stderr_truncated=truncated,
                )

            file_size = output_path.stat().st_size
            return IcatResult(
                success=True,
                output_path=output_path,
                file_size=file_size,
                command=cmd,
                exit_code=result.returncode,
                stderr=stderr,
                stderr_truncated=truncated,
            )

        except subprocess.TimeoutExpired as e:
            LOGGER.warning("icat timeout for inode %s", inode)
            remove_partial_output(output_path)
            stderr, truncated = _decode_stderr(e.stderr)
            return IcatResult(
                success=False,
                error="timeout",
                command=cmd,
                stderr=stderr,
                stderr_truncated=truncated,
                timed_out=True,
            )
        except Exception as e:
            LOGGER.error("icat error for inode %s: %s", inode, e)
            remove_partial_output(output_path)
            return IcatResult(success=False, error=str(e), command=cmd)

    # -- What the record of the calls needs (#120) ---------------------------

    def resolve_image(self, evidence_fs: Any) -> Optional[str]:
        """Set and give the image icat reads: the first EWF segment, else
        ``source_path``."""
        ewf_paths = getattr(evidence_fs, 'ewf_paths', None)
        image = ewf_paths[0] if ewf_paths else getattr(evidence_fs, 'source_path', None)
        self.image = str(image) if image is not None else None
        return self.image

    def icat_version(self) -> Optional[str]:
        """Version line of the icat binary (``icat -V``), probed once per run."""
        if not self._version_probed:
            self._version_probed = True
            if self._icat_path:
                self._icat_version = get_sleuthkit_version(self._icat_path)
        return self._icat_version

    def partition_offsets(self, evidence_fs: Any) -> dict:
        """
        Sector offsets of the partitions of the image, by partition index.

        Read once per strategy (``_get_partition_info``). A partition from 1
        on that is not in the result has no known offset: icat cannot read
        its files (see ``unknown_offset_partitions``).
        """
        if self._partition_info is None:
            self._partition_info = self._get_partition_info(evidence_fs)
        return self._partition_info

    def unknown_offset_partitions(
        self, files: List[DiscoveredFile], evidence_fs: Any,
    ) -> List[int]:
        """Partitions from 1 on that ``files`` list and whose offset is not known."""
        offsets = self.partition_offsets(evidence_fs)
        return sorted({
            f.partition_index
            for f in files
            if self._calculate_offset(f.partition_index, offsets) is None
        })

    def _get_partition_info(self, evidence_fs: Any) -> dict:
        """
        Get partition information from evidence filesystem.

        Uses list_ewf_partitions to get accurate byte offsets for each partition.
        Falls back to _partition_index if available.

        Args:
            evidence_fs: EvidenceFS instance (PyEwfTskFS)

        Returns:
            Dict mapping partition_index to sector offset (offset in sectors, not bytes)
        """
        info = {}

        # Try to get partition offsets via list_ewf_partitions (most reliable)
        ewf_paths = getattr(evidence_fs, 'ewf_paths', None)
        if ewf_paths:
            try:
                from core.evidence_fs import list_ewf_partitions
                partitions = list_ewf_partitions(ewf_paths)
                # list_ewf_partitions returns byte offsets; icat needs sector offsets
                for p in partitions:
                    idx = p.get("index", 0)
                    byte_offset = p.get("offset", 0)
                    # Convert byte offset to sector offset (512-byte sectors)
                    sector_offset = byte_offset // 512
                    info[idx] = sector_offset
                if info:
                    LOGGER.debug("Got partition offsets from list_ewf_partitions: %s", info)
                    return info
            except Exception as e:
                LOGGER.debug("list_ewf_partitions failed: %s", e)

        # Fallback: a filesystem at the start of the image (partition 0).
        # icat reads the whole image, so offset 0 is right only there; the
        # offset of a partition from 1 on is not known without the partition
        # table, and its files are not read (#111).
        partition_index = getattr(evidence_fs, '_partition_index', None)
        if partition_index == 0:
            info[partition_index] = 0
            LOGGER.debug("Using single partition fallback: index=%d, offset=0", partition_index)

        return info

    def _calculate_offset(
        self,
        partition_index: Optional[int],
        partition_info: dict,
    ) -> Optional[int]:
        """
        Calculate sector offset for partition.

        Args:
            partition_index: Partition index (0-based)
            partition_info: Partition info dict

        Returns:
            Sector offset, or None for a partition from 1 on whose offset is
            not known. Rows without a partition number (None, -1) and
            partition 0 are read at offset 0, as before.
        """
        if partition_index is None:
            return 0

        if partition_index >= 1 and partition_index not in partition_info:
            return None

        return partition_info.get(partition_index, 0)


def icat_available() -> bool:
    """Check if icat command is available."""
    return get_sleuthkit_bin("icat") is not None
