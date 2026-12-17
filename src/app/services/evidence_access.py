"""
Shared utility for opening an EvidenceFS from an evidence metadata dict.

Consolidates the mount logic that was previously duplicated in
ExtractionTab.mount_evidence_filesystem() and CaseWideExtractionTask._mount_evidence().
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, Optional

from core.evidence_fs import EvidenceFS, MountedFS, PyEwfTskFS, find_ewf_segments, is_ewf_first_segment
from core.logging import get_logger

logger = get_logger(__name__)


class EvidenceAccessError(Exception):
    """Raised when evidence cannot be opened."""


def open_evidence_fs(evidence: Dict[str, Any]) -> EvidenceFS:
    """Open an EvidenceFS for the given evidence metadata dict.

    Args:
        evidence: Dict from ``CaseDataAccess.get_evidence(evidence_id)``.
            Must contain at least ``source_path``.  ``partition_index``
            is optional (defaults to *-1* = auto-detect).

    Returns:
        A ready-to-use :class:`EvidenceFS` instance (either
        :class:`PyEwfTskFS` or :class:`MountedFS`).

    Raises:
        EvidenceAccessError: If the source cannot be opened for any reason
            (missing path, file not found, encrypted FS, unsupported format).
    """
    source_path_str = evidence.get("source_path", "")
    if not source_path_str:
        raise EvidenceAccessError("Evidence has no source_path — cannot open")

    source_path = Path(source_path_str)

    # Check existence (may fail on encrypted FS)
    try:
        exists = source_path.exists()
    except OSError as exc:
        if exc.errno == 126:
            raise EvidenceAccessError(
                f"Cannot access evidence — file is on encrypted filesystem "
                f"and key not loaded: {source_path}"
            ) from exc
        raise EvidenceAccessError(
            f"Cannot access evidence file: {exc}"
        ) from exc

    if not exists:
        raise EvidenceAccessError(f"Evidence source not found: {source_path}")

    # Directory → MountedFS
    if source_path.is_dir():
        try:
            return MountedFS(source_path)
        except Exception as exc:
            raise EvidenceAccessError(
                f"Failed to mount directory {source_path}: {exc}"
            ) from exc

    # E01 image (its first segment) → PyEwfTskFS
    if is_first_segment(source_path):
        try:
            segments = find_ewf_segments(source_path)
            if not segments:
                raise EvidenceAccessError(
                    f"No E01 segments found for {source_path}"
                )

            partition_index = evidence.get("partition_index")
            if partition_index is None:
                partition_index = -1  # auto-detect

            fs = PyEwfTskFS(segments, partition_index=partition_index)
            logger.info(
                "Opened E01: %s (partition %s, fs_type=%s)",
                source_path.name,
                partition_index,
                fs.fs_type,
            )
            return fs
        except EvidenceAccessError:
            raise
        except Exception as exc:
            raise EvidenceAccessError(
                f"Failed to mount E01 {source_path.name}: {exc}"
            ) from exc

    raise EvidenceAccessError(
        f"Unsupported evidence format: {source_path.suffix} "
        "(an image is opened by its first segment, .E01)"
    )


def evidence_has_source(evidence: Optional[Dict[str, Any]]) -> bool:
    """Check whether the evidence dict points to an accessible source.

    This is a *fast* check (stat only, no EWF open) suitable for deciding
    whether to show/enable export actions in the UI.

    Returns:
        ``True`` if ``source_path`` exists on disk (file or directory).
    """
    if evidence is None:
        return False

    source_path_str = evidence.get("source_path", "")
    if not source_path_str:
        return False

    try:
        return Path(source_path_str).exists()
    except OSError:
        return False


_EWF_SEGMENT = re.compile(r"\.e\d\d$", re.IGNORECASE)


def is_image_evidence(evidence: Dict[str, Any]) -> bool:
    """True for an evidence whose source is an EWF image (not a folder).

    Decided by the extension of the stored path (``.E00`` to ``.E99``, any
    case), since the path itself may be gone (Relink Image, #41). A folder
    that still exists under such a name is a folder. This is wider than
    what ``open_evidence_fs`` mounts (the first segment, ``.E01``): it only
    decides which evidences Relink Image lists.
    """
    source = evidence.get("source_path") or ""
    if not _EWF_SEGMENT.search(source):
        return False
    try:
        return not Path(source).is_dir()
    except OSError:
        return True


# True if a path names the first segment of an EWF image (``.E01``): the one
# rule of core.evidence_fs, under the name the app uses
is_first_segment = is_ewf_first_segment
