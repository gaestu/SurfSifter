"""
Filesystem Images Extractor Utilities

Shared utility functions for filesystem image extraction.
Decoupled from main extractor to avoid GUI dependencies in worker code.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Optional

from core.output_paths import safe_name, safe_relative_path


def compute_flat_rel_path(
    fs_path: str,
    filename: Optional[str],
    inode: Optional[int],
    prefix: Optional[str] = None,
) -> str:
    """
    Compute relative path for flat extraction mode.

    Format: [prefix/]inode-hash_filename or [prefix/]hash_filename
    - inode: forensic identifier (unique within partition)
    - hash: 8-char SHA256 of full path (collision avoidance)
    - filename: original name for easy identification

    This is shared by parallel and sequential extraction to ensure
    deterministic output regardless of extraction mode.

    Args:
        fs_path: Full filesystem path of the source file
        filename: Original filename (or None to extract from fs_path)
        inode: Inode number (or None if not available)
        prefix: Optional path prefix (e.g., "partition_1")

    Returns:
        Relative path for the extracted file
    """
    path_hash = hashlib.sha256(
        fs_path.encode("utf-8", "replace")
    ).hexdigest()[:8]
    # The name comes from the evidence: one name that is usable on every
    # platform. A usable name stays as it is.
    name = safe_name(filename or fs_path.rsplit("/", 1)[-1], 200)
    prefix_str = f"{prefix}/" if prefix else ""

    if inode is not None:
        return f"{prefix_str}{inode}-{path_hash}_{name}"
    else:
        return f"{prefix_str}{path_hash}_{name}"


def compute_preserved_rel_path(fs_path: str, prefix: Optional[str] = None) -> str:
    """
    Compute relative path for the mode that keeps the folders of the evidence.

    Format: [prefix/]folder/.../filename, the path of the evidence with every
    part made one usable name (``core.output_paths.safe_relative_path``): no
    part is ``.`` or ``..``, so the path stays below the output folder. A
    path of usable names stays as it is.

    Shared by parallel and sequential extraction.

    Raises:
        core.output_paths.OutputPathError: the path of the evidence is empty.
    """
    prefix_str = f"{prefix}/" if prefix else ""
    return f"{prefix_str}{safe_relative_path(fs_path, 200)}"


def remove_partial_copy(error: BaseException, written_path: Optional[Path], rel_path: Optional[str]) -> str:
    """
    Remove the partly written output file of an image whose copy failed, and
    return the reason for its ``failed_files`` entry (#228).

    ``written_path`` is the output file the copy began, or None if the copy
    failed before it was opened. A file that is left would be in the case
    folder without an entry in the manifest; if it cannot be removed, the
    reason names it.
    """
    reason = str(error)
    if written_path is None:
        return reason
    try:
        written_path.unlink()
    except FileNotFoundError:
        pass
    except OSError as exc:
        return f"{reason} (the partly written copy {rel_path} could not be removed: {exc})"
    return reason
