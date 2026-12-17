"""
SleuthKit-based file list generator for EWF images.

Uses `fls` command to rapidly enumerate all files in an EWF image,
populating the file_list table for fast SQL-based discovery.

This enables:
- Instant SQL queries by extension (vs hours of pytsk3 walking)
- Pre-populated file list usable by ALL extractors
- Multi-partition support with partition context preservation

Requirements:
- SleuthKit binaries available (bundled or in PATH)
- EWF (E01/Ex01) image format only

See Also:
    - docs/user/INVESTIGATOR_GUIDE.md for installation instructions
    - planning/wip/filesystem_images_discovery_performance.md for design
"""
from __future__ import annotations

import shlex
import sqlite3
import subprocess
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Callable, List, Optional

from .bodyfile_parser import BodyfileEntry, BodyfileParser
from .table_writer import (
    FILE_LIST_INDEXES,
    GenerationCancelled,  # raised here; defined with the code both generators share
    create_indexes,
    drop_indexes,
    ensure_unique_index,
    insert_rows,
)
from .run_status import ENCRYPTION_SIGNATURE_NAMES
from .sleuthkit_utils import (
    NO_STDERR,
    first_error_line,
    get_sleuthkit_bin,
    get_sleuthkit_version,
)
from ..._shared.file_list_marks import REALLOC_METADATA  # "(deleted-realloc)" rows (#121)
from ..._shared.log_text import log_safe
from ..._shared.tool_calls import (
    CANCEL_POLL_SECONDS,
    CANCELLED,
    ERROR,
    ToolCallLog,
    status_of_exit,
)
from core.evidence_fs import list_ewf_partitions, pytsk3_sleuthkit_version
from core.subprocess_env import clean_subprocess_env
from core.logging import get_logger

if TYPE_CHECKING:
    from ..._shared.tool_calls import ToolCall

logger = get_logger("extractors.system.file_list.sleuthkit_generator")


# How the partitions of the image are detected. The partition number of a
# file list row is used to open the partition with PyEwfTskFS, which numbers
# the partitions with pytsk3; the file list uses the same detection.
PARTITION_DETECTION_METHOD = "pytsk3"

# Error of a generation after which no partition has entries in the file
# list although fls ended with an error on at least one of them
NO_PARTITION_LISTED = "No partition of the image could be listed"

# Partitions named in that error; the others are in the result
_MAX_PARTITIONS_IN_ERROR = 5

# Seconds fls has to exit after its output ended, before it is terminated
FLS_EXIT_WAIT = 30


@dataclass
class GenerationResult:
    """
    Result of file list generation.

    Attributes:
        success: True if generation completed successfully
        total_files: Total files added to file_list table
        partitions_processed: Number of partitions on which fls was run
        duration_seconds: Time taken for generation
        error_message: Error description if success is False
        partition_stats: Per-partition counts of the rows added in this run
        cancelled: True if generation was cancelled by user
        fls_errors: List of fls non-zero exit codes encountered
        partitions: One record per detected partition, in detection order:
            index, description, offset, length, block_size,
            filesystem_readable (pytsk3 could open a file system),
            entries_added (rows added in this run), entries (rows in the
            database after the run), listed (entries > 0), completed (both
            fls passes ran to their end; False when the generation stopped
            before or during this partition), fls_failed (fls ended with an
            error in a pass of this run) and reason (why the partition has
            no entries or was not completed, else None)
        tools: Path and version of the external tools that ran
            ({"fls": {"path": ..., "version": ...}})
        partition_detection: How the partitions were detected
            ({"method": ..., "sleuthkit_version": ...})
        fls_calls: The record of every fls call of the run, in the order of
            the calls (ToolCall.record: command, partition, pass_type,
            exit_code, status, stderr, process_log_id; issue #126)
        notes: Why a process_log row of an fls call could not be written
    """
    success: bool
    total_files: int
    partitions_processed: int
    duration_seconds: float
    error_message: Optional[str] = None
    partition_stats: dict = field(default_factory=dict)
    cancelled: bool = False
    fls_errors: list = field(default_factory=list)
    partitions: list = field(default_factory=list)
    tools: dict = field(default_factory=dict)
    partition_detection: dict = field(default_factory=dict)
    fls_calls: list = field(default_factory=list)
    notes: list = field(default_factory=list)


class SleuthKitFileListGenerator:
    """
    Generate file list from EWF image using SleuthKit fls.

    This class uses the `fls` command-line tool to rapidly enumerate
    all files in an E01 image, storing results in the file_list table
    with partition context for accurate extraction.

    Features:
    - Partition detection via list_ewf_partitions() (pytsk3), the numbering
      that PyEwfTskFS uses to open a partition
    - fls is run on every detected partition; a partition without entries
      is reported with the reason
    - Block size detection for 4K sector support
    - Deferred index creation for faster bulk inserts
    - Progress callbacks for UI integration
    - Robust bodyfile parsing with edge case handling

    Example:
        >>> generator = SleuthKitFileListGenerator(
        ...     evidence_conn, evidence_id, [Path("image.E01")]
        ... )
        >>> if generator.fls_available:
        ...     result = generator.generate()
        ...     print(f"Generated {result.total_files} files")
    """

    BATCH_SIZE = 5000  # Rows per batch insert

    def __init__(
        self,
        evidence_conn: sqlite3.Connection,
        evidence_id: int,
        ewf_paths: List[Path],
        tool_calls: Optional[ToolCallLog] = None,
        is_cancelled: Optional[Callable[[], bool]] = None,
    ):
        """
        Initialize generator.

        Args:
            evidence_conn: SQLite connection to evidence database
            evidence_id: Evidence ID for file_list records
            ewf_paths: List of EWF segment paths (E01, E02, etc.)
            tool_calls: Records every fls call in process_log, one row per
                pass (issue #126); None records them only in the result
            is_cancelled: Asked every ``CANCEL_POLL_SECONDS`` while fls runs
                (#190); when it answers True, fls is terminated and the pass
                ends as a cancel, also while fls writes nothing. Without it
                a cancel is seen only through ``progress_callback``, once
                per batch of rows.
        """
        self.evidence_conn = evidence_conn
        self.evidence_id = evidence_id
        self.ewf_paths = ewf_paths
        self._fls_path = get_sleuthkit_bin("fls")
        self._fls_version: Optional[str] = None
        # Without a log of the run the calls are only recorded in the result
        self._tool_calls = tool_calls if tool_calls is not None else ToolCallLog.records_only()
        self._fls_calls: List["ToolCall"] = []
        self._log_callback: Optional[Callable[[str, str], None]] = None
        self._is_cancelled = is_cancelled

    @property
    def fls_available(self) -> bool:
        """Check if fls command is available (bundled or in PATH)."""
        return self._fls_path is not None

    def _log(self, message: str, level: str = "info") -> None:
        """Write to the application log and, if given, to the run log."""
        getattr(logger, level, logger.info)(message)
        if self._log_callback is not None:
            self._log_callback(message, level)

    def _detect_partitions(self) -> List[dict]:
        """
        Detect the partitions of the image with pytsk3 (list_ewf_partitions).

        This is the only detection: PyEwfTskFS opens a partition by the same
        numbering, so a file list row and the partition it is read from
        always agree. An image without a partition table gives one entry with
        index 0 (direct filesystem).

        Returns:
            List of partition dicts for _process_partition(), in the order of
            the partition table. Partitions on which pytsk3 could not open a
            file system are included (filesystem_readable is False).

        Raises:
            RuntimeError: If the detection fails.
        """
        try:
            raw_partitions = list_ewf_partitions(self.ewf_paths)
        except Exception as exc:
            raise RuntimeError(
                f"Partition detection failed ({type(exc).__name__}: {exc})"
            ) from exc

        return [
            {
                'index': p.get('index', 0),
                'offset': p.get('offset', 0),
                'length': p.get('length', 0),
                'block_size': p.get('block_size', 512),
                'description': p.get('description', ''),
                'filesystem_readable': bool(p.get('filesystem_readable', True)),
                'encryption_type': p.get('encryption_type'),
            }
            for p in raw_partitions or []
        ]

    def _count_entries(self, partition_index: int, default: int) -> int:
        """Rows of this evidence and partition in file_list (default on error)."""
        try:
            return self.evidence_conn.execute(
                "SELECT COUNT(*) FROM file_list WHERE evidence_id = ? AND partition_index = ?",
                (self.evidence_id, partition_index),
            ).fetchone()[0]
        except Exception:
            return default

    def _partition_record(
        self,
        partition: dict,
        entries_added: int,
        pass_errors: List[dict],
        stopped: Optional[str] = None,
    ) -> dict:
        """
        Describe what the run did for one partition (GenerationResult.partitions).

        A partition counts as listed when the file list has entries for it
        after the run; a repeated run adds no rows for entries that are
        already there. A partition without entries gets the reason.

        Args:
            partition: Partition dict from _detect_partitions()
            entries_added: Rows this run added for the partition
            pass_errors: Errors of the fls passes on the partition
            stopped: Why the generation stopped before both passes on this
                partition had ended (cancelled, error), else None. Such a
                partition is not completed, whatever entries it has.
        """
        entries = self._count_entries(partition['index'], default=entries_added)
        reason = None
        if stopped is not None:
            reason = f"the generation stopped before the partition was listed completely ({stopped or 'error'})"
        elif entries == 0:
            reasons = []
            encryption_type = partition.get('encryption_type')
            signature = (
                ENCRYPTION_SIGNATURE_NAMES.get(encryption_type)
                if isinstance(encryption_type, str) else None
            )
            if signature:
                reasons.append(f"the partition has a {signature} signature")
            if not partition.get('filesystem_readable', True):
                reasons.append("pytsk3 could not open a file system on the partition")
            if pass_errors:
                details = "; ".join(
                    f"{err['pass_type']} pass: exit code {err['exit_code']}"
                    + (f": {first_error_line(err['stderr'])}" if first_error_line(err['stderr']) else "")
                    for err in pass_errors
                )
                reasons.append(f"fls failed ({details})")
            else:
                reasons.append("fls ran without error and reported no entries")
            reason = "; ".join(reasons)

        return {
            'index': partition['index'],
            'description': partition.get('description', ''),
            'offset': partition.get('offset', 0),
            'length': partition.get('length', 0),
            'block_size': partition.get('block_size', 512),
            'filesystem_readable': bool(partition.get('filesystem_readable', True)),
            'encryption_type': partition.get('encryption_type'),
            'entries_added': entries_added,
            'entries': entries,
            'listed': entries > 0,
            'completed': stopped is None,
            'fls_failed': bool(pass_errors),
            'reason': reason,
        }

    def generate(
        self,
        progress_callback: Optional[Callable[[int, int, str], None]] = None,
        log_callback: Optional[Callable[[str, str], None]] = None,
    ) -> GenerationResult:
        """
        Generate file list for all partitions in the EWF image.

        This method:
        1. Detects the partitions of the image (pytsk3)
        2. Drops indexes for faster bulk inserts
        3. Runs fls on every partition, streaming output
        4. Parses bodyfile output and inserts into file_list
        5. Recreates indexes after completion

        fls is also run on a partition on which pytsk3 could not open a file
        system; its error is the reason recorded for the partition. The
        generation fails when no partition has an entry in the file list
        after the run and fls ended with an error on at least one of them.
        An image on which fls reports no entries without any error gives an
        empty file list and a successful run.

        Args:
            progress_callback: Optional callback(files_processed, partition_index, message)
                              Called periodically during generation.
                              Raise InterruptedError to cancel generation.
            log_callback: Optional callback(message, level) for the run log:
                              the fls that is used, the detected partitions
                              and every fls command with its exit code.

        Returns:
            GenerationResult with statistics and success status. It has a
            record for every detected partition, also when the generation
            stopped with an error before all of them were listed.

        Raises:
            GenerationCancelled: When cancelled, after cleanup. It is an
                InterruptedError and carries the result up to that point.
        """
        self._log_callback = log_callback

        if not self.fls_available:
            return GenerationResult(
                success=False,
                total_files=0,
                partitions_processed=0,
                duration_seconds=0,
                error_message="fls command not found. Install sleuthkit or bundle binaries: "
                              "Linux: apt install sleuthkit, "
                              "macOS: brew install sleuthkit, "
                              "Windows: download from sleuthkit.org",
            )

        start_time = datetime.now(timezone.utc)
        import_timestamp = start_time.strftime("%Y-%m-%dT%H:%M:%SZ")

        # Track state for partial progress reporting
        total_files = 0
        partition_stats = {}
        partitions_completed = 0
        fls_errors: List[dict] = []
        partition_records: List[dict] = []
        partitions: List[dict] = []
        entries_before: dict = {}
        # fls errors per partition, filled pass by pass: a pass that failed
        # is kept when a later pass of the same partition stops the run
        errors_by_partition: dict = {}
        cancelled = False
        error_message: Optional[str] = None

        # Record the tool that runs: the fls on PATH or bundled can be
        # another version of The Sleuth Kit than the one in pytsk3.
        fls_version = get_sleuthkit_version(self._fls_path)
        self._fls_version = fls_version
        self._fls_calls = []
        tools = {"fls": {"path": self._fls_path, "version": fls_version}}
        partition_detection = {
            "method": PARTITION_DETECTION_METHOD,
            "sleuthkit_version": pytsk3_sleuthkit_version(),
        }
        self._log(f"Using fls: {self._fls_path} ({fls_version or 'version unknown'})")

        try:
            partitions = self._detect_partitions()
            if not partitions:
                raise RuntimeError("No partitions were found in the EWF image")

            self._log(
                f"Detected {len(partitions)} partition(s) with {PARTITION_DETECTION_METHOD} "
                f"(The Sleuth Kit {partition_detection['sleuthkit_version'] or 'version unknown'}): "
                + ", ".join(str(p['index']) for p in partitions)
            )

            # Ensure unique index exists BEFORE dropping other indexes.
            # This is critical for INSERT OR IGNORE to work correctly.
            self._ensure_unique_index()

            # Drop non-unique indexes for faster bulk insert
            self._drop_indexes()

            for part in partitions:
                partition_index = part['index']
                entries_before[partition_index] = self._count_entries(partition_index, default=0)

                if progress_callback:
                    progress_callback(
                        total_files,
                        partition_index,
                        f"Processing partition {partition_index}..."
                    )

                pass_errors = errors_by_partition.setdefault(partition_index, [])
                files_in_partition, _ = self._process_partition(
                    part,
                    import_timestamp,
                    progress_callback,
                    errors_out=pass_errors,
                )

                total_files += files_in_partition
                partition_stats[partition_index] = files_in_partition
                fls_errors.extend(pass_errors)
                partitions_completed += 1
                partition_records.append(
                    self._partition_record(part, files_in_partition, pass_errors)
                )

                logger.info(
                    "Partition %d: %d files",
                    partition_index,
                    files_in_partition
                )

            # Log all errors; the entries of the other passes and partitions
            # are kept, and the caller reports the errors.
            for err in fls_errors:
                logger.warning(
                    "fls error on partition %d (%s): exit code %d - %s",
                    err['partition'], err['pass_type'],
                    err['exit_code'], err['stderr']
                )

            # Nothing is listed and fls failed: this is not an empty file
            # list, it is no file list.
            if (
                not any(r['listed'] for r in partition_records)
                and any(r['fls_failed'] for r in partition_records)
            ):
                shown = partition_records[:_MAX_PARTITIONS_IN_ERROR]
                details = " ".join(
                    f"Partition {r['index']}: {r['reason']}." for r in shown
                )
                more = len(partition_records) - len(shown)
                if more > 0:
                    details += f" ({more} more partition(s) not shown.)"
                error_message = f"{NO_PARTITION_LISTED}. {details}"
                logger.warning("File list generation failed: %s", error_message)
            else:
                logger.info(
                    "File list generation complete: %d files from %d partition(s) in %.2fs",
                    total_files,
                    partitions_completed,
                    (datetime.now(timezone.utc) - start_time).total_seconds(),
                )

        except InterruptedError:
            # Cancellation requested - clean up and re-raise
            cancelled = True
            error_message = "Generation cancelled by user"
            logger.info("File list generation cancelled after %d files from %d partition(s)",
                       total_files, partitions_completed)

        except Exception as e:
            logger.exception("File list generation failed")
            # The text can come from a library that read the image; an
            # exception without a text is named by its type
            error_message = log_safe(e, limit=1000) or type(e).__name__

        finally:
            # Always recreate indexes
            try:
                self._create_indexes()
            except Exception as idx_err:
                logger.warning("Failed to recreate indexes: %s", idx_err)

        # The generation stopped (cancelled, error) before every partition
        # was listed: name the remaining ones too. The one that was being
        # listed can have entries from the batches written before the stop.
        recorded = {record['index'] for record in partition_records}
        if error_message is not None and len(recorded) < len(partitions):
            # error_message is already escaped (log_safe) on the exception path
            stopped = "cancelled by the user" if cancelled else (error_message or "error")
            for part in partitions:
                index = part['index']
                if index in recorded:
                    continue
                before = entries_before.get(index)
                added = 0
                if before is not None:
                    added = max(0, self._count_entries(index, default=before) - before)
                    total_files += added
                    partition_stats[index] = added
                interrupted_errors = errors_by_partition.get(index, [])
                fls_errors.extend(interrupted_errors)
                partition_records.append(
                    self._partition_record(part, added, interrupted_errors, stopped=stopped)
                )

        duration = (datetime.now(timezone.utc) - start_time).total_seconds()

        # Build result with partial progress info
        result = GenerationResult(
            success=(not cancelled and error_message is None),
            total_files=total_files,
            partitions_processed=partitions_completed,
            duration_seconds=duration,
            error_message=error_message,
            partition_stats=partition_stats,
            cancelled=cancelled,
            fls_errors=fls_errors,
            partitions=partition_records,
            tools=tools,
            partition_detection=partition_detection,
            fls_calls=[call.record() for call in self._fls_calls],
            notes=list(self._tool_calls.notes),
        )

        # Raise so the caller can handle the cancellation; the result says
        # what is in the file list now
        if cancelled:
            raise GenerationCancelled(error_message, result)

        return result

    def _process_partition(
        self,
        partition: dict,
        import_timestamp: str,
        progress_callback: Optional[Callable],
        errors_out: Optional[List[dict]] = None,
    ) -> tuple[int, List[dict]]:
        """
        Process single partition with fls.

        Runs fls twice to enumerate both allocated and deleted files:
        1. First pass: allocated files (no -d flag)
        2. Second pass: deleted files only (-d flag)

        Args:
            partition: Partition info dict from _detect_partitions()
            import_timestamp: ISO timestamp for this import
            progress_callback: Optional progress callback
            errors_out: Optional list that receives the error dicts pass by
                pass (the returned list is this list), so the errors of a
                finished pass survive an exception in the next one

        Returns:
            Tuple of (files_processed, list of error dicts)

        Raises:
            InterruptedError: If cancelled via progress_callback
        """
        partition_index = partition['index']
        block_size = partition.get('block_size', 512)
        offset = partition['offset']

        # Calculate sector offset
        sector_offset = offset // block_size

        # Determine if NTFS metadata filtering should be applied
        # Check description for NTFS or common Windows filesystem identifiers
        description = partition.get('description', '').upper()
        is_ntfs = 'NTFS' in description or 'EXFAT' in description or '0X07' in description

        # Default to True for safety when we can't determine filesystem type
        # NTFS filtering doesn't harm non-NTFS filesystems (just won't match anything)
        # This covers:
        # - Empty description
        # - "Direct filesystem" fallback (raw NTFS without partition table)
        # - Unknown partition types
        if not is_ntfs:
            # Non-Windows filesystems we can confidently skip filtering for
            # Includes Apple-specific labels (e.g. _DS_DEV_DISK_X_, Apple_HFS)
            non_windows_fs = [
                'EXT', 'HFS', 'APFS', 'LINUX', 'SWAP', 'BSD', 'UFS',
                'APPLE', '_DS_DEV_', 'CORESTORAGE',
            ]
            is_non_windows = any(fs in description for fs in non_windows_fs)
            if not is_non_windows:
                logger.debug(
                    "Enabling NTFS metadata filtering for partition %d (description: %r)",
                    partition_index, partition.get('description', '')
                )
                is_ntfs = True

        total_files = 0
        all_errors: List[dict] = errors_out if errors_out is not None else []

        # Pass 1: Enumerate allocated files
        allocated_count, alloc_errors = self._run_fls_pass(
            partition_index=partition_index,
            sector_offset=sector_offset,
            block_size=block_size,
            is_ntfs=is_ntfs,
            deleted_only=False,
            import_timestamp=import_timestamp,
            progress_callback=progress_callback,
            current_total=total_files,
        )
        total_files += allocated_count
        all_errors.extend(alloc_errors)

        # Pass 2: Enumerate deleted files
        deleted_count, del_errors = self._run_fls_pass(
            partition_index=partition_index,
            sector_offset=sector_offset,
            block_size=block_size,
            is_ntfs=is_ntfs,
            deleted_only=True,
            import_timestamp=import_timestamp,
            progress_callback=progress_callback,
            current_total=total_files,
        )
        total_files += deleted_count
        all_errors.extend(del_errors)

        logger.info(
            "Partition %d: %d allocated + %d deleted = %d total files",
            partition_index,
            allocated_count,
            deleted_count,
            total_files,
        )

        return total_files, all_errors

    def _run_fls_pass(
        self,
        partition_index: int,
        sector_offset: int,
        block_size: int,
        is_ntfs: bool,
        deleted_only: bool,
        import_timestamp: str,
        progress_callback: Optional[Callable],
        current_total: int,
    ) -> tuple[int, List[dict]]:
        """
        Run a single fls pass (allocated or deleted files).

        Args:
            partition_index: Partition index for tagging entries
            sector_offset: Sector offset for -o flag
            block_size: Block size for -b flag
            is_ntfs: Whether to apply NTFS metadata filtering
            deleted_only: If True, use -d flag for deleted files only
            import_timestamp: ISO timestamp for records
            progress_callback: Optional progress callback
            current_total: Current total files for progress reporting

        Returns:
            Tuple of (files_processed, list of error dicts)

        Raises:
            InterruptedError: If cancelled via progress_callback
        """
        # Build fls command
        cmd = [
            self._fls_path,
            "-r",  # Recursive
            "-p",  # Full path
            "-m", "/",  # Bodyfile format with / as mount point
        ]

        # Add -d flag for deleted files only pass
        if deleted_only:
            cmd.append("-d")

        # Add block size if not default 512
        if block_size != 512:
            cmd.extend(["-b", str(block_size)])

        # Add offset if not 0
        if sector_offset > 0:
            cmd.extend(["-o", str(sector_offset)])

        # Add image path (first segment)
        cmd.append(str(self.ewf_paths[0]))

        pass_type = "deleted" if deleted_only else "allocated"
        self._log(
            f"Running fls ({pass_type}) on partition {partition_index}: "
            f"{log_safe(shlex.join(cmd), limit=2000)}"
        )

        # stderr is read by a thread of its own (no deadlock), the exit
        # code says whether the pass failed
        process: Optional[subprocess.Popen] = None
        stderr_lines: List[str] = []
        errors: List[dict] = []

        # The process_log row of this call, written before fls starts (#126)
        call = self._tool_calls.start(
            "fls", cmd, path=self._fls_path, version=self._fls_version,
            details={"partition": partition_index, "pass_type": pass_type},
        )
        self._fls_calls.append(call)

        try:
            process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,  # Line buffered
                env=clean_subprocess_env(),
            )
        except FileNotFoundError as exc:
            call.finish(exit_code=None, stderr=f"{type(exc).__name__}: {exc}", status=ERROR)
            raise RuntimeError(f"fls command not found at {self._fls_path}")
        except PermissionError as exc:
            call.finish(exit_code=None, stderr=f"{type(exc).__name__}: {exc}", status=ERROR)
            raise RuntimeError(f"Permission denied running fls at {self._fls_path}")
        except Exception as exc:
            call.finish(exit_code=None, stderr=f"{type(exc).__name__}: {exc}", status=ERROR)
            raise

        # Start a thread to drain stderr to avoid deadlock
        # fls can write warnings/errors to stderr while outputting to stdout
        def drain_stderr():
            try:
                for line in process.stderr:
                    stderr_lines.append(line.rstrip())
            except Exception:
                pass

        stderr_thread = threading.Thread(target=drain_stderr, daemon=True)
        stderr_thread.start()

        # A cancel while fls writes nothing, or fewer lines than a batch
        # (#190): terminating fls ends its output, and the pass ends as a
        # cancel below
        cancel_seen = threading.Event()
        pass_ended = threading.Event()

        def watch_cancel() -> None:
            while not pass_ended.wait(CANCEL_POLL_SECONDS):
                try:
                    cancelled = self._is_cancelled() is True
                except Exception:
                    cancelled = False
                if cancelled:
                    cancel_seen.set()
                    try:
                        process.terminate()
                    except OSError:
                        pass
                    return

        watcher: Optional[threading.Thread] = None
        if self._is_cancelled is not None:
            watcher = threading.Thread(target=watch_cancel, daemon=True)
            watcher.start()

        # Track how many new rows were actually inserted into SQLite.
        # IMPORTANT: The schema enforces a unique key per row (#159):
        #   idx_file_list_unique_entry (evidence_id, COALESCE(partition_index,-1),
        #   file_path, COALESCE(deleted,0), COALESCE(inode,''))
        # and we use INSERT OR IGNORE, so an entry listed again with the same
        # key (every entry of the deleted pass, an entry already in the list
        # from an earlier run) is ignored. Returning inserted counts keeps
        # UI/manifest consistent with what's actually stored in the DB.
        before_count = 0
        try:
            before_count = self.evidence_conn.execute(
                "SELECT COUNT(*) FROM file_list WHERE evidence_id = ? AND partition_index = ?",
                (self.evidence_id, partition_index),
            ).fetchone()[0]
        except Exception:
            # Best-effort only; generation should not fail due to a COUNT() issue.
            before_count = 0

        parser = BodyfileParser(
            partition_index=partition_index,
            skip_ntfs_metadata=is_ntfs,
        )
        batch: List[BodyfileEntry] = []
        parsed_in_pass = 0
        # How the pass was stopped before fls ended: (status, reason)
        stopped: Optional[tuple] = None

        try:
            # Stream and parse fls output
            for entry in parser.parse_lines(iter(process.stdout.readline, '')):
                batch.append(entry)

                if len(batch) >= self.BATCH_SIZE:
                    if cancel_seen.is_set():
                        # fls was terminated after Cancel: what is left in
                        # the pipe can end in a cut-off line
                        raise InterruptedError("Generation cancelled by user")
                    self._insert_batch(batch, import_timestamp)
                    parsed_in_pass += len(batch)

                    # Report progress - may raise InterruptedError
                    if progress_callback:
                        progress_callback(
                            current_total + parsed_in_pass,
                            partition_index,
                            f"Partition {partition_index} ({pass_type}): {current_total + parsed_in_pass:,} records parsed..."
                        )

                    batch = []

            # Output ended: the watcher stops before the check, so a cancel
            # after this point no longer terminates fls; its exit code says
            # how it ended, and the cancel is seen by the next pass or the
            # worker
            pass_ended.set()
            if watcher is not None:
                watcher.join(timeout=5)
            if cancel_seen.is_set():
                # fls was terminated after Cancel: its output is incomplete
                raise InterruptedError("Generation cancelled by user")

            # Insert remaining batch
            if batch:
                self._insert_batch(batch, import_timestamp)
                parsed_in_pass += len(batch)

        except InterruptedError:
            # Cancellation requested - terminate fls and re-raise
            stopped = (CANCELLED, "terminated after Cancel")
            self._log(
                f"fls ({pass_type}) on partition {partition_index}: terminated after Cancel",
                "warning",
            )
            if process:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            raise

        except Exception as exc:
            # The finally below terminates fls; say so in the run log
            stopped = (ERROR, f"terminated after an error ({type(exc).__name__}: {exc})")
            self._log(
                f"fls ({pass_type}) on partition {partition_index}: terminated after an error "
                f"({type(exc).__name__}: {log_safe(exc)})",
                "warning",
            )
            raise

        finally:
            pass_ended.set()
            if watcher is not None:
                watcher.join(timeout=5)
            if process and stopped is None:
                # stdout ended: fls is closing; its exit code, not a
                # terminate, says how the pass ended
                try:
                    process.wait(timeout=FLS_EXIT_WAIT)
                except subprocess.TimeoutExpired:
                    stopped = (
                        ERROR,
                        f"did not end within {FLS_EXIT_WAIT} s after its output ended and was stopped",
                    )
                except BaseException:
                    pass
            # Ensure process is cleaned up
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if stopped is not None:
                # The row of a pass that was stopped: the exit code of the
                # terminated fls and what it wrote to stderr until then
                stderr_thread.join(timeout=2)
                call.finish(
                    exit_code=process.returncode,
                    stderr="\n".join(stderr_lines) or None,
                    status=stopped[0],
                    details={"stopped": stopped[1]},
                )

        # Wait for stderr thread to finish
        stderr_thread.join(timeout=2)

        after_count = before_count
        try:
            after_count = self.evidence_conn.execute(
                "SELECT COUNT(*) FROM file_list WHERE evidence_id = ? AND partition_index = ?",
                (self.evidence_id, partition_index),
            ).fetchone()[0]
        except Exception:
            after_count = before_count

        inserted_in_pass = max(0, after_count - before_count)
        ignored_as_duplicates = max(0, parsed_in_pass - inserted_in_pass)

        call.finish(
            exit_code=process.returncode,
            stderr="\n".join(stderr_lines) or None,
            status=status_of_exit(process.returncode),
            details={"entries_parsed": parsed_in_pass, "entries_added": inserted_in_pass},
        )

        # Check exit code. A failed pass is reported by the caller from the
        # returned errors; a successful one is written to the run log here.
        if process.returncode == 0:
            self._log(
                f"fls ({pass_type}) on partition {partition_index}: exit code 0, "
                f"{inserted_in_pass:,} entries added"
            )
        else:
            stderr_text = '\n'.join(stderr_lines) if stderr_lines else NO_STDERR
            logger.warning(
                "fls (%s) exited with code %d: %s",
                pass_type,
                process.returncode,
                stderr_text[:500]  # Truncate long stderr
            )
            errors.append({
                'partition': partition_index,
                'pass_type': pass_type,
                'exit_code': process.returncode,
                'stderr': stderr_text[:500],
            })

        logger.info(
            "Parser stats for partition %d (%s): %s",
            partition_index, pass_type, parser.stats
        )

        if ignored_as_duplicates:
            logger.info(
                "Partition %d (%s): %d parsed, %d inserted, %d ignored "
                "(same path, deleted flag and metadata address)",
                partition_index,
                pass_type,
                parsed_in_pass,
                inserted_in_pass,
                ignored_as_duplicates,
            )

        return inserted_in_pass, errors

    def _insert_batch(self, entries: List[BodyfileEntry], import_timestamp: str) -> None:
        """
        Insert batch of entries using executemany.

        Uses INSERT OR IGNORE on the key (evidence_id, partition_index,
        file_path, deleted, inode) (#159), which means:
        - A live file and a deleted entry with the same path are both kept;
          the first pass (no -d) lists both, in the order of the directories
        - Deleted entries of one path with different metadata addresses are
          all kept
        - A row equal in the whole key is dropped: it names the same metadata
          record, from which fls takes times and size. The deleted pass (-d)
          lists again what the first pass listed, so its rows are dropped

        Args:
            entries: List of BodyfileEntry objects
            import_timestamp: ISO timestamp for this import
        """
        if not entries:
            return

        rows = [
            (
                self.evidence_id,
                e.file_path,
                e.file_name,
                e.extension,
                e.size_bytes,
                e.created_ts,
                e.modified_ts,
                e.accessed_ts,
                e.md5_hash,
                None,  # sha1_hash - not computed by fls
                None,  # sha256_hash - not computed by fls
                None,  # file_type
                1 if e.deleted else 0,
                REALLOC_METADATA if e.realloc else None,  # metadata
                "fls",  # import_source
                import_timestamp,
                e.partition_index,
                e.inode,
            )
            for e in entries
        ]

        # The values are in the order of table_writer.ROW_COLUMNS
        insert_rows(self.evidence_conn, rows)

    def _drop_indexes(self) -> None:
        """Drop indexes for faster bulk insert (except unique constraint)."""
        drop_indexes(self.evidence_conn)

    def _ensure_unique_index(self) -> None:
        """Ensure the unique index exists before bulk insert (INSERT OR IGNORE needs it)."""
        ensure_unique_index(self.evidence_conn)

    def _create_indexes(self) -> None:
        """Recreate indexes after bulk insert."""
        create_indexes(self.evidence_conn)

    def clear_existing(self) -> int:
        """
        Clear existing file_list entries for this evidence.

        Returns:
            Number of rows deleted
        """
        cursor = self.evidence_conn.execute(
            "DELETE FROM file_list WHERE evidence_id = ?",
            (self.evidence_id,)
        )
        self.evidence_conn.commit()
        deleted = cursor.rowcount
        logger.info("Cleared %d existing file_list entries for evidence %d",
                   deleted, self.evidence_id)
        return deleted

    def get_file_count(self) -> int:
        """
        Get current file count for this evidence.

        Returns:
            Number of files in file_list for this evidence
        """
        cursor = self.evidence_conn.execute(
            "SELECT COUNT(*) FROM file_list WHERE evidence_id = ?",
            (self.evidence_id,)
        )
        return cursor.fetchone()[0]
