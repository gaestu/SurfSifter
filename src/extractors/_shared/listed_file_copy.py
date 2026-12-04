"""
Copy files found through the file list, each from the partition it is listed on.

One loop for extractors that copy single files to fixed places in their output
folder (Registry Reader, DPAPI Decrypt, macOS Plist Reader, #93). It applies
the rules of the file list extractors:

- every file is read through ``open_listed_partition``, never from another
  partition than the one the file list gives for it (#90);
- a partition that cannot be read is recorded with ``record_skipped_partition``
  and a file that cannot be copied with ``record_failed_copy``; both make the
  run ``partial`` (#111);
- a cancel stops the loop, and the caller ends the run ``cancelled`` (#96).

Usage:
    entries, cancelled = copy_listed_files(
        evidence_fs, files, output_dir, manifest_data, callbacks,
        artifact="registry hive",
    )
    manifest_data["files"] = entries
    if cancelled:
        manifest_data["status"] = "cancelled"
"""
from __future__ import annotations

import hashlib
import re
import unicodedata
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from core.logging import get_logger
from .file_list_discovery import (
    PartitionUnavailable,
    open_listed_partition,
    record_failed_copy,
    record_skipped_partition,
)
from .log_text import EVIDENCE_TEXT_LIMIT, log_safe

__all__ = ["copy_listed_files", "remove_partial_output", "safe_name"]

LOGGER = get_logger("extractors._shared.listed_file_copy")

_CHUNK_SIZE = 65536


# Names Windows reserves for devices, with or without an extension
_RESERVED_NAMES = frozenset(
    ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"]
    + [f"COM{n}" for n in "123456789\u00b9\u00b2\u00b3"]
    + [f"LPT{n}" for n in "123456789\u00b9\u00b2\u00b3"]
)

# The end that safe_name gives a changed name
_CHANGED_NAME_END = re.compile(r"~[0-9a-f]{8}$")


def safe_name(text: Any, max_bytes: int = 120) -> str:
    """
    Make a name from the evidence usable as one part of an output path.

    A name that is usable as it is stays unchanged. Otherwise:

    - path separators, control characters and characters that are not allowed
      in file names on Windows become ``_``;
    - dots and spaces at the end are removed, so a name of dots only (``.``,
      ``..``) cannot leave the output folder;
    - a name Windows reserves for a device (``NUL``, ``COM1.txt``) gets a
      ``_`` in front;
    - a name longer than ``max_bytes`` bytes (UTF-8) is cut.

    A changed name gets ``~`` and eight hex characters of the SHA-256 of the
    original name at its end, so two different names of the evidence do not
    become the same output name. A name of the evidence that already ends
    like that gets the ending too: it could otherwise equal the changed name
    of another file. The source path stays unchanged in the manifest.
    """
    original = str(text)
    name = "".join(
        "_" if (ch in '/\\:*?"<>|' or ord(ch) < 32) else ch
        for ch in original
    ).rstrip(". ")
    if not name:
        name = "_"
    if name.split(".", 1)[0].rstrip(" ").upper() in _RESERVED_NAMES:
        name = "_" + name

    # Cut by bytes: the limit of a file system is in bytes, not characters
    kept = []
    size = 0
    for ch in name:
        size += len(ch.encode("utf-8", "surrogatepass"))
        if size > max_bytes:
            break
        kept.append(ch)
    name = "".join(kept).rstrip(". ") or "_"

    if name != original or _CHANGED_NAME_END.search(name):
        digest = hashlib.sha256(original.encode("utf-8", "surrogatepass")).hexdigest()[:8]
        name = f"{name}~{digest}"
    return name


def copy_listed_files(
    evidence_fs,
    files: Sequence[Dict[str, Any]],
    output_dir: Path,
    manifest_data: Dict[str, Any],
    callbacks,
    *,
    artifact: str = "file",
) -> Tuple[List[Dict[str, Any]], bool]:
    """
    Copy files from the partitions the file list gives for them.

    Args:
        evidence_fs: The open evidence filesystem
        files: One dict per file with ``logical_path`` (path in the
            evidence), ``partition_index`` (from the file list) and
            ``local_filename`` (where the copy goes, relative to
            ``output_dir``, with ``/`` between parts). All other keys are
            kept in the entry of the file.
        output_dir: Output folder of the run
        manifest_data: Manifest of the run; gets the notes, ``skipped_files``
            and status ``partial`` of files that were not copied
        callbacks: Extractor callbacks (``on_log``, ``on_progress``,
            ``is_cancelled``)
        artifact: What the files are, for notes and progress texts

    Returns:
        ``(entries, cancelled)``. ``entries`` has one dict per file that was
        read or failed, in the order partition, then input order: the input
        dict plus ``copy_status`` (``ok`` or ``error``); for ``ok`` also
        ``size_bytes``, ``md5`` and ``sha256``; for ``error`` also
        ``error_message`` and ``error``, and no file is left in the output
        folder. Files of a partition that cannot be read have no entry: they
        are under ``skipped_files``. ``cancelled`` is True if the run was
        cancelled before all files were handled.
    """
    output_root = Path(output_dir).resolve()
    by_partition: Dict[Optional[int], List[Dict[str, Any]]] = {}
    for file_info in files:
        by_partition.setdefault(file_info.get("partition_index"), []).append(file_info)

    entries: List[Dict[str, Any]] = []
    # Destinations used in this run, compared without case: a second file
    # must not replace the copy of the first
    used_destinations: Dict[str, str] = {}
    total = len(files)
    done = 0

    for partition_index in sorted(by_partition, key=lambda index: (index is None, index or 0)):
        partition_files = by_partition[partition_index]
        if callbacks.is_cancelled():
            return entries, True

        try:
            with open_listed_partition(evidence_fs, partition_index) as partition_fs:
                for file_info in partition_files:
                    if callbacks.is_cancelled():
                        return entries, True
                    done += 1
                    source_path = file_info["logical_path"]
                    callbacks.on_progress(
                        done, total, f"Copying {artifact} {done}/{total} (partition {partition_index})"
                    )

                    entry = dict(file_info)
                    reserved: Optional[str] = None
                    try:
                        dest_path, reserved = _destination(
                            output_root, file_info["local_filename"], source_path, used_destinations
                        )
                        entry.update(_copy_file(partition_fs, source_path, dest_path))
                        entry["copy_status"] = "ok"
                    except Exception as exc:  # noqa: BLE001 - every failure is recorded
                        if reserved is not None:
                            # Nothing was left there: the name is free again
                            used_destinations.pop(reserved, None)
                        entry["copy_status"] = "error"
                        entry["error_message"] = str(exc)
                        # Key read by the extracted_files audit
                        entry["error"] = str(exc)
                        record_failed_copy(
                            manifest_data, callbacks, source_path, partition_index, exc
                        )
                    entries.append(entry)
        except PartitionUnavailable as exc:
            record_skipped_partition(
                manifest_data, callbacks, partition_index,
                [file_info["logical_path"] for file_info in partition_files],
                exc.reason, artifact,
            )
            done += len(partition_files)

    return entries, False


def _destination(
    output_root: Path,
    local_filename: str,
    source_path: str,
    used_destinations: Dict[str, str],
) -> Tuple[Path, str]:
    """
    Where the copy goes, and the key under which the destination is now
    reserved in ``used_destinations``. Raises if the path leaves the output
    folder or another file of this run was already copied there.
    """
    dest_path = (output_root / local_filename).resolve()
    if dest_path == output_root or output_root not in dest_path.parents:
        raise ValueError("the copy would be written outside the output folder")

    # Compared without case and in one Unicode form: on a file system that
    # ignores case or normalises names, both would be the same file.
    # lower(), not casefold(): casefold() also makes names equal that every
    # file system keeps apart ("strasse" and "straße").
    key = unicodedata.normalize("NFC", str(dest_path)).lower()
    other = used_destinations.get(key)
    if other is not None:
        raise ValueError(
            f"the output name {local_filename!r} is already used by the copy of {other}"
        )
    used_destinations[key] = source_path
    return dest_path, key


def remove_partial_output(output_path: Path) -> bool:
    """
    Remove the output file of a copy that failed, if it was created.

    A failed read or write can leave an empty or partly written file in the
    run folder. Its manifest entry has the error and no output path, so the
    file would be a copy of nothing that no entry points to (Firefox Cache
    #125, Chromium Extensions #135). Only call this for a path chosen for
    this copy.

    A removal that fails is logged and not raised: the manifest entry keeps
    the error of the copy.

    Args:
        output_path: Output file of the failed copy

    Returns:
        True if the file is gone (removed, or never created); False if it is
        still there
    """
    try:
        output_path.unlink(missing_ok=True)
    except OSError as e:
        # The output name can come from the evidence (script names, #135)
        LOGGER.warning(
            "Could not remove partial output file %s: %s",
            log_safe(output_path, EVIDENCE_TEXT_LIMIT), log_safe(e, EVIDENCE_TEXT_LIMIT),
        )
        return False
    return True


def _copy_file(partition_fs, source_path: str, dest_path: Path) -> Dict[str, Any]:
    """Copy one file and return its size and hashes. A partly written copy is removed."""
    md5 = hashlib.md5()
    sha256 = hashlib.sha256()
    size = 0
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with partition_fs.open_for_read(source_path) as src, open(dest_path, "wb") as dst:
            while True:
                chunk = src.read(_CHUNK_SIZE)
                if not chunk:
                    break
                dst.write(chunk)
                md5.update(chunk)
                sha256.update(chunk)
                size += len(chunk)
    except BaseException:
        try:
            dest_path.unlink()
        except OSError:
            pass
        raise

    LOGGER.debug("Copied %s (%d bytes)", dest_path.name, size)
    return {"size_bytes": size, "md5": md5.hexdigest(), "sha256": sha256.hexdigest()}
