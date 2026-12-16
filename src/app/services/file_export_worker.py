"""
Background worker for exporting files from an evidence image to disk.

Uses :class:`BaseTask` (QRunnable) so it runs on the shared
:class:`QThreadPool` with progress / cancellation support.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from app.services.evidence_access import EvidenceAccessError, open_evidence_fs
from app.services.workers import BaseTask
from core.evidence_fs import READ_BY_METADATA_ADDRESS, EvidenceFS, listed_stored_as
from core.logging import get_logger

logger = get_logger(__name__)


def _address_on(fs: EvidenceFS, req: "FileExportRequest") -> Optional[int]:
    """The metadata address of a request, if ``fs`` is the partition of its
    row: an address belongs to the partition it was listed for. A file system
    that opened as another partition (The Sleuth Kit falls back to a file
    system at the start of the image) reads by path, as before."""
    if req.metadata_address is None or req.partition_index is None:
        return None
    if getattr(fs, "partition_index", None) != req.partition_index:
        return None
    return req.metadata_address


@dataclass
class FileExportRequest:
    """One file to export from evidence."""

    file_path: str  # path inside the evidence image
    partition_index: Optional[int] = None  # None → use evidence default
    # The metadata address a read may use and the size of the file list row
    # (core.evidence_fs.listed_metadata_address); None for the read by path
    metadata_address: Optional[int] = None
    size_bytes: Optional[int] = None


# Files written decompressed that the process_log row of an export names
DECOMPRESSED_LOG_LIMIT = 200


@dataclass
class FileExportResult:
    """Summary returned by :class:`FileExportTask`."""

    exported: int = 0
    failed: int = 0
    errors: List[str] = field(default_factory=list)
    # How the exported files were read (#227), and the files that Windows
    # stores compressed (WOF) and that were written decompressed:
    # "<path> (<compression>)"
    read_by_metadata_address: int = 0
    read_by_path: int = 0
    decompressed: List[str] = field(default_factory=list)

    @property
    def total(self) -> int:
        return self.exported + self.failed

    def log_text(self) -> str:
        """The record of the export for its ``process_log`` row: the counts,
        how the files were read, and the files written decompressed (at most
        ``DECOMPRESSED_LOG_LIMIT`` of them by name)."""
        lines = [
            f"exported={self.exported}, failed={self.failed}, "
            f"read_by_metadata_address={self.read_by_metadata_address}, "
            f"read_by_path={self.read_by_path}, decompressed={len(self.decompressed)}"
        ]
        if self.decompressed:
            lines.append("Stored compressed by Windows (WOF), written decompressed:")
            lines.extend(f"  {entry}" for entry in self.decompressed[:DECOMPRESSED_LOG_LIMIT])
            if len(self.decompressed) > DECOMPRESSED_LOG_LIMIT:
                lines.append(f"  ... and {len(self.decompressed) - DECOMPRESSED_LOG_LIMIT} more")
        return "\n".join(lines)

    def summary_message(self) -> str:
        if self.failed == 0:
            return f"Successfully exported {self.exported:,} file(s)."
        lines = [
            f"Exported {self.exported:,} of {self.total:,} file(s). "
            f"{self.failed:,} failed:"
        ]
        # Show at most 20 errors
        for err in self.errors[:20]:
            lines.append(f"  • {err}")
        if len(self.errors) > 20:
            lines.append(f"  … and {len(self.errors) - 20} more")
        return "\n".join(lines)


# Characters not allowed in filenames on Windows / most Linux UIs
_UNSAFE_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')


def _safe_filename(name: str) -> str:
    """Sanitise a filename for the host filesystem."""
    return _UNSAFE_CHARS.sub("_", name).strip(". ") or "unnamed"


def _unique_dest(dest_dir: Path, name: str) -> Path:
    """Return *dest_dir/name*, appending ``_1``, ``_2`` … on collision."""
    candidate = dest_dir / name
    if not candidate.exists():
        return candidate

    stem = candidate.stem
    suffix = candidate.suffix
    counter = 1
    while True:
        candidate = dest_dir / f"{stem}_{counter}{suffix}"
        if not candidate.exists():
            return candidate
        counter += 1


class FileExportTask(BaseTask):
    """Export selected files from evidence to a user-chosen directory.

    One :class:`EvidenceFS` instance is opened per unique ``partition_index``
    encountered in the request list (pyewf handles must not be shared across
    threads, and partition switches require a new handle).

    Emits ``signals.progress(percent, message)`` for each file.
    """

    def __init__(
        self,
        evidence: Dict[str, Any],
        files: List[FileExportRequest],
        dest_dir: Path,
    ) -> None:
        super().__init__()
        self._evidence = evidence
        self._files = files
        self._dest_dir = dest_dir

    # ------------------------------------------------------------------
    def run_task(self) -> FileExportResult:
        result = FileExportResult()
        total = len(self._files)
        if total == 0:
            return result

        # Group files by partition_index so we can re-use a single FS
        # handle for the common case (all files in the same partition).
        groups: Dict[Optional[int], List[FileExportRequest]] = {}
        for req in self._files:
            groups.setdefault(req.partition_index, []).append(req)

        processed = 0
        for partition_idx, requests in groups.items():
            self.raise_if_cancelled()

            # Build an evidence dict for this specific partition
            ev = dict(self._evidence)
            if partition_idx is not None:
                ev["partition_index"] = partition_idx

            try:
                fs = open_evidence_fs(ev)
            except EvidenceAccessError as exc:
                # All files in this partition group fail
                for req in requests:
                    result.failed += 1
                    result.errors.append(f"{req.file_path}: {exc}")
                    processed += 1
                    self.report_progress(
                        int(processed * 100 / total),
                        f"Failed: {req.file_path}",
                    )
                continue

            try:
                for req in requests:
                    self.raise_if_cancelled()
                    processed += 1
                    self.report_progress(
                        int(processed * 100 / total),
                        f"Exporting: {req.file_path}",
                    )
                    self._export_one(fs, req, result)
            finally:
                # Close the EvidenceFS handle (important for PyEwfTskFS)
                _close = getattr(fs, "close", None)
                if callable(_close):
                    try:
                        _close()
                    except Exception:
                        pass

        return result

    # ------------------------------------------------------------------
    def _export_one(
        self,
        fs: EvidenceFS,
        req: FileExportRequest,
        result: FileExportResult,
    ) -> None:
        """Stream a single file from evidence to *self._dest_dir*.

        The file is read as a file of the file list (#227): by the metadata
        address of its row where the entry there is proven to be the listed
        file, by its path otherwise. Read by path, two names of a folder that
        differ only in case give the content of one file. A file that Windows
        stores compressed (WOF) is written decompressed, as Windows gives it.
        """
        dest_path: Optional[Path] = None
        try:
            # Derive a safe output filename
            basename = Path(req.file_path).name
            safe_name = _safe_filename(basename) if basename else "unnamed"
            dest_path = _unique_dest(self._dest_dir, safe_name)

            read_by, chunks = fs.open_listed_for_stream(
                req.file_path,
                metadata_address=_address_on(fs, req),
                size=req.size_bytes,
            )
            with open(dest_path, "wb") as out:
                for chunk in chunks:
                    out.write(chunk)

            result.exported += 1
            if read_by == READ_BY_METADATA_ADDRESS:
                result.read_by_metadata_address += 1
            else:
                result.read_by_path += 1
            stored_as = listed_stored_as(chunks)
            if stored_as:
                result.decompressed.append(f"{req.file_path} ({stored_as})")
            logger.debug("Exported %s → %s", req.file_path, dest_path)

        except FileNotFoundError:
            result.failed += 1
            result.errors.append(f"{req.file_path}: file not found in evidence")
            self._cleanup_partial(dest_path)
        except Exception as exc:
            result.failed += 1
            result.errors.append(f"{req.file_path}: {exc}")
            logger.warning("Export failed for %s: %s", req.file_path, exc)
            self._cleanup_partial(dest_path)

    @staticmethod
    def _cleanup_partial(path: Optional[Path]) -> None:
        """Remove a partially-written output file, if it exists."""
        if path is None:
            return
        try:
            if path.exists():
                path.unlink()
                logger.debug("Removed partial file: %s", path)
        except OSError as exc:
            logger.warning("Could not remove partial file %s: %s", path, exc)
