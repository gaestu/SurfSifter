"""
File list generator for directory evidence (a folder).

SleuthKit fls reads a disk image, not a folder. For a folder (a mounted
image, a logical copy) the file list is made by walking it:
``MountedFS.walk_files()`` gives every regular file, and each becomes a row
of ``file_list`` with the same columns as a row written from fls output.

What differs from an fls row:

- ``partition_index`` is -1: a folder is one file system without a partition
  number. The extractors read such rows from the folder itself.
- ``inode`` is empty and ``deleted`` is 0: a folder walk sees neither inodes
  nor deleted files.
- ``import_source`` is ``folder``.
- The times are stored only when the folder was added with the statement
  that its file times are the original times; else they stay empty. On a
  copied folder the times can be those of the copy.
- The accessed time is stored only when the caller says so on top of that.
  Reading updates it on a file system that is not mounted read-only, so
  the extractor asks for it only for a folder on a read-only file system.
- A file that an older version listed for this evidence with partition 0
  (a CSV import) is not listed a second time: the extractors read such a
  row from the folder too.

Links are not followed and special files are not listed. A folder or entry
that cannot be read, and a name that cannot be stored, mean that files can
be missing from the list: the result says so, and the run is partial.
"""
from __future__ import annotations

import logging
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Callable, Dict, List, Optional, Set

from .run_status import INCOMPLETE_KINDS, LEFT_OUT_KINDS
from .table_writer import (
    GenerationCancelled,
    create_indexes,
    drop_indexes,
    ensure_unique_index,
    insert_rows,
)
from ..._shared.log_text import log_safe

try:
    from core.logging import get_logger
    logger = get_logger("extractors.system.file_list.folder_generator")
except Exception:
    logger = logging.getLogger(__name__)

__all__ = [
    "FOLDER_IMPORT_SOURCE",
    "FOLDER_PARTITION_INDEX",
    "INCOMPLETE_KINDS",
    "LEFT_OUT_KINDS",
    "MAX_LEFT_OUT_EXAMPLES",
    "FolderGenerationResult",
    "FolderFileListGenerator",
]

# What a row of a folder walk has in import_source and partition_index
FOLDER_IMPORT_SOURCE = "folder"
FOLDER_PARTITION_INDEX = -1

# Entries named per kind in the result and in manifest.json; all are counted
MAX_LEFT_OUT_EXAMPLES = 100

_YEAR_3000_EPOCH = 32503680000


def _epoch_to_iso(epoch: Optional[float]) -> Optional[str]:
    """Unix time as the fls rows have it (ISO 8601 UTC, seconds), or None."""
    if epoch is None:
        return None
    try:
        seconds = int(epoch)
        if seconds <= 0 or seconds > _YEAR_3000_EPOCH:
            return None
        return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, OSError, OverflowError):
        return None


@dataclass
class FolderGenerationResult:
    """
    Result of a folder walk.

    Attributes:
        success: True if the walk ran to its end
        total_files: Rows this run added to file_list
        entries: Rows of the folder in file_list after the run
        files_seen: Regular files the walk reported
        already_listed: Files not written because an older version listed
            them for this evidence with partition 0
        duration_seconds: Time taken
        error_message: Error description if success is False
        cancelled: True if the walk was cancelled
        file_times: "stored" or "not_stored"
        accessed_time: "stored" or "not_stored" (only stored together with
            the other file times)
        left_out: Per kind (link, special, unreadable, name) the number of
            entries left out and up to MAX_LEFT_OUT_EXAMPLES of them
            ({"count": n, "examples": [{"path": ..., "detail": ...}]}).
            Paths and details are as the folder has them (not escaped).
    """
    success: bool
    total_files: int
    entries: int
    files_seen: int
    duration_seconds: float
    error_message: Optional[str] = None
    cancelled: bool = False
    file_times: str = "not_stored"
    accessed_time: str = "not_stored"
    left_out: Dict[str, dict] = field(default_factory=dict)
    already_listed: int = 0

    @property
    def incomplete_kinds(self) -> List[str]:
        """The kinds left out after which files can be missing from the list."""
        return [
            kind for kind in INCOMPLETE_KINDS
            if (self.left_out.get(kind) or {}).get("count", 0) > 0
        ]


class FolderFileListGenerator:
    """
    Generate the file list of directory evidence by walking the folder.

    Example:
        >>> generator = FolderFileListGenerator(evidence_conn, evidence_id, mounted_fs)
        >>> result = generator.generate()
        >>> print(f"Listed {result.entries} files")
    """

    BATCH_SIZE = 5000  # Rows per batch insert
    PROGRESS_EVERY = 1000  # Files between two progress reports
    # Seconds after which a progress report is made when a folder is entered:
    # a tree with few files would else report nothing and could not be cancelled
    PROGRESS_SECONDS = 0.5

    def __init__(
        self,
        evidence_conn: sqlite3.Connection,
        evidence_id: int,
        evidence_fs,
        store_file_times: bool = False,
        store_accessed_time: bool = False,
    ):
        """
        Args:
            evidence_conn: SQLite connection to the evidence database
            evidence_id: Evidence ID for the file_list rows
            evidence_fs: The folder (``MountedFS``)
            store_file_times: True to write the modified and created time
                of the files to the rows; False leaves all times empty
            store_accessed_time: True to write the accessed time too (only
                with store_file_times). For a folder on a read-only file
                system: elsewhere reading updates the accessed time.
        """
        self.evidence_conn = evidence_conn
        self.evidence_id = evidence_id
        self.evidence_fs = evidence_fs
        self.store_file_times = bool(store_file_times)
        self.store_accessed_time = bool(store_file_times and store_accessed_time)
        self._log_callback: Optional[Callable[[str, str], None]] = None

    def _log(self, message: str, level: str = "info") -> None:
        """Write to the application log and, if given, to the run log."""
        getattr(logger, level, logger.info)(message)
        if self._log_callback is not None:
            self._log_callback(message, level)

    def _count_entries(self, default: int) -> int:
        """Rows of this evidence without a partition number (default on error)."""
        try:
            return self.evidence_conn.execute(
                "SELECT COUNT(*) FROM file_list "
                "WHERE evidence_id = ? AND COALESCE(partition_index, -1) = ?",
                (self.evidence_id, FOLDER_PARTITION_INDEX),
            ).fetchone()[0]
        except Exception:
            return default

    def _paths_listed_with_partition_0(self) -> Set[str]:
        """
        Paths that an older version listed for this evidence with partition 0.

        A CSV import with a partition column could store 0. The extractors
        read such a row from the folder, as they read a row of the walk, so
        the walk does not list these files again. Empty for every folder
        that was added with the form.
        """
        try:
            return {
                row[0] for row in self.evidence_conn.execute(
                    "SELECT file_path FROM file_list WHERE evidence_id = ? AND partition_index = 0",
                    (self.evidence_id,),
                )
            }
        except Exception:
            return set()

    def _row(self, rel_path: str, stat, import_timestamp: str) -> tuple:
        """One file_list row (values in the order of table_writer.ROW_COLUMNS)."""
        file_path = "/" + rel_path
        try:
            path_obj = PurePosixPath(file_path)
            file_name = path_obj.name
            extension = path_obj.suffix.lower() if path_obj.suffix else None
        except Exception:
            file_name = rel_path.rsplit("/", 1)[-1]
            extension = None
        times = (None, None, None)
        if self.store_file_times:
            times = (
                _epoch_to_iso(stat.crtime_epoch),
                _epoch_to_iso(stat.mtime_epoch),
                _epoch_to_iso(stat.atime_epoch) if self.store_accessed_time else None,
            )
        return (
            self.evidence_id,
            file_path,
            file_name,
            extension,
            stat.size_bytes,
            times[0],  # created_ts
            times[1],  # modified_ts
            times[2],  # accessed_ts
            None,  # md5_hash: nothing is hashed during the walk
            None,  # sha1_hash
            None,  # sha256_hash
            None,  # file_type
            0,     # deleted: a folder walk sees no deleted files
            None,  # metadata
            FOLDER_IMPORT_SOURCE,
            import_timestamp,
            FOLDER_PARTITION_INDEX,
            None,  # inode: not used for a folder
        )

    def generate(
        self,
        progress_callback: Optional[Callable[[int, str], None]] = None,
        log_callback: Optional[Callable[[str, str], None]] = None,
    ) -> FolderGenerationResult:
        """
        Walk the folder and write its files to file_list.

        A repeated run adds only the files that are not in the list yet
        (INSERT OR IGNORE on the path); rows that are there stay as they are.

        Args:
            progress_callback: Optional callback(files_seen, message), called
                before the walk and every PROGRESS_EVERY files, and when a
                folder is entered more than PROGRESS_SECONDS after the last
                call. Raise InterruptedError to cancel.
            log_callback: Optional callback(message, level) for the run log.

        Returns:
            FolderGenerationResult, also when the walk stopped with an error.

        Raises:
            GenerationCancelled: When cancelled, after cleanup. It is an
                InterruptedError and carries the result up to that point;
                the rows written before the cancel stay in the file list.
        """
        self._log_callback = log_callback
        start_time = datetime.now(timezone.utc)
        import_timestamp = start_time.strftime("%Y-%m-%dT%H:%M:%SZ")

        left_out: Dict[str, dict] = {
            kind: {"count": 0, "examples": []} for kind in LEFT_OUT_KINDS
        }

        def on_left_out(path: str, kind: str, detail: str) -> None:
            record = left_out.setdefault(kind, {"count": 0, "examples": []})
            record["count"] += 1
            if len(record["examples"]) < MAX_LEFT_OUT_EXAMPLES:
                record["examples"].append({"path": path, "detail": detail})

        files_seen = 0
        already_listed = 0
        cancelled = False
        error_message: Optional[str] = None
        entries_before = self._count_entries(default=0)
        last_progress = time.monotonic()

        def on_folder(_path: str) -> None:
            # Affects only when progress is reported, not what is listed
            nonlocal last_progress
            if progress_callback and time.monotonic() - last_progress >= self.PROGRESS_SECONDS:
                last_progress = time.monotonic()
                progress_callback(files_seen, f"{files_seen:,} files...")

        self._log(
            "Walking the evidence folder (no link is followed); file times are "
            + ("stored" if self.store_file_times else "not stored")
            + (
                ", without the accessed time"
                if self.store_file_times and not self.store_accessed_time else ""
            )
        )

        try:
            if progress_callback:
                progress_callback(0, "Walking the folder...")

            # Read before the indexes are dropped
            listed_with_0 = self._paths_listed_with_partition_0()
            if listed_with_0:
                self._log(
                    f"The file list has {len(listed_with_0):,} entries of this evidence with "
                    "partition 0 from an older version; the files they name are not listed again"
                )

            # Required for INSERT OR IGNORE; the other indexes are dropped
            # for the bulk insert and created again below
            ensure_unique_index(self.evidence_conn)
            drop_indexes(self.evidence_conn)

            batch: List[tuple] = []
            for rel_path, stat in self.evidence_fs.walk_files(on_left_out, on_folder):
                files_seen += 1
                if listed_with_0 and "/" + rel_path in listed_with_0:
                    already_listed += 1
                else:
                    batch.append(self._row(rel_path, stat, import_timestamp))
                if len(batch) >= self.BATCH_SIZE:
                    insert_rows(self.evidence_conn, batch)
                    batch = []
                if progress_callback and files_seen % self.PROGRESS_EVERY == 0:
                    last_progress = time.monotonic()
                    progress_callback(files_seen, f"{files_seen:,} files...")
            insert_rows(self.evidence_conn, batch)

        except InterruptedError:
            cancelled = True
            error_message = "Generation cancelled by user"
            logger.info("Folder walk cancelled after %d files", files_seen)

        except Exception as exc:
            logger.exception("Folder walk failed")
            # The text can hold a path of the folder
            error_message = log_safe(exc, limit=1000) or type(exc).__name__

        finally:
            try:
                create_indexes(self.evidence_conn)
            except Exception as idx_err:
                logger.warning("Failed to recreate indexes: %s", idx_err)

        entries = self._count_entries(default=entries_before)
        result = FolderGenerationResult(
            success=(not cancelled and error_message is None),
            total_files=max(0, entries - entries_before),
            entries=entries,
            files_seen=files_seen,
            duration_seconds=(datetime.now(timezone.utc) - start_time).total_seconds(),
            error_message=error_message,
            cancelled=cancelled,
            file_times="stored" if self.store_file_times else "not_stored",
            accessed_time="stored" if self.store_accessed_time else "not_stored",
            left_out=left_out,
            already_listed=already_listed,
        )

        if cancelled:
            raise GenerationCancelled(error_message or "cancelled", result)

        if result.success:
            logger.info(
                "Folder walk complete: %d files seen, %d rows added in %.2fs",
                files_seen, result.total_files, result.duration_seconds,
            )
        return result
