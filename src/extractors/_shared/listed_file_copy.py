"""
Copy files found through the file list, each from the partition it is listed on.

One loop for extractors that copy single files to fixed places in their output
folder (Registry Reader, DPAPI Decrypt, macOS Plist Reader, #93). It applies
the rules of the file list extractors:

- every file is read through ``open_listed_partition``, never from another
  partition than the one the file list gives for it (#90);
- every file is read with ``open_listed_file`` (#227): by the metadata address
  of its file list row where the entry there is proven to be the listed file,
  by its path otherwise; its entry says which (``read_by``);
- a partition that cannot be read is recorded with ``record_skipped_partition``
  and a file that cannot be copied with ``record_failed_copy``; both make the
  run ``partial`` (#111);
- a cancel stops the loop, and the caller ends the run ``cancelled`` (#96);
- the ``-wal``, ``-journal`` and ``-shm`` of a file that ``is_sqlite`` names
  go beside its copy (``copy_sqlite_companions``, #151).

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
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from core.logging import get_logger
from core.output_paths import contained_path, name_key, safe_name
from .file_list_discovery import (
    PartitionUnavailable,
    open_listed_partition,
    record_failed_copy,
    record_skipped_partition,
)
from .listed_file_read import open_listed_file
from .log_text import EVIDENCE_TEXT_LIMIT, log_safe
from .sqlite_companions import copy_sqlite_companions

__all__ = ["copy_listed_files", "remove_partial_output", "safe_name"]

LOGGER = get_logger("extractors._shared.listed_file_copy")

_CHUNK_SIZE = 65536


def copy_listed_files(
    evidence_fs,
    files: Sequence[Dict[str, Any]],
    output_dir: Path,
    manifest_data: Dict[str, Any],
    callbacks,
    *,
    artifact: str = "file",
    is_sqlite: Optional[Callable[[Dict[str, Any]], bool]] = None,
    evidence_conn=None,
    evidence_id: Optional[int] = None,
) -> Tuple[List[Dict[str, Any]], bool]:
    """
    Copy files from the partitions the file list gives for them.

    Args:
        evidence_fs: The open evidence filesystem
        files: One dict per file with ``logical_path`` (path in the
            evidence), ``partition_index`` (from the file list) and
            ``local_filename`` (where the copy goes, relative to
            ``output_dir``, with ``/`` between parts), and the keys of
            ``listed_file_read.listed_row(match)`` for the read by metadata
            address (without them the file is read by its path). All other
            keys are kept in the entry of the file.
        output_dir: Output folder of the run
        manifest_data: Manifest of the run; gets the notes, ``skipped_files``
            and status ``partial`` of files that were not copied
        callbacks: Extractor callbacks (``on_log``, ``on_progress``,
            ``is_cancelled``)
        artifact: What the files are, for notes and progress texts
        is_sqlite: True for a file (its input dict) that is an SQLite
            database: its ``-wal``, ``-journal`` and ``-shm`` are copied
            beside its copy and listed under ``companion_files`` of its
            entry, with stored paths relative to ``output_dir`` (#151)
        evidence_conn: Evidence database, for the file list lookup of a
            companion file that cannot be read
        evidence_id: Evidence of the file list rows

    Returns:
        ``(entries, cancelled)``. ``entries`` has one dict per file that was
        read or failed, in the order partition, then input order: the input
        dict plus ``copy_status`` (``ok`` or ``error``); for ``ok`` also
        ``size_bytes``, ``md5``, ``sha256`` and ``read_by`` (and
        ``stored_as`` for a file that was stored compressed, #228); for
        ``error`` also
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
                        entry.update(_copy_file(partition_fs, source_path, dest_path, file_info))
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
                    if (
                        entry["copy_status"] == "ok"
                        and is_sqlite is not None
                        and is_sqlite(file_info)
                    ):
                        # The journal files of the database, beside its copy (#151)
                        entry["companion_files"] = copy_sqlite_companions(
                            partition_fs, source_path, dest_path, output_root,
                            output_names=_Destinations(output_root, used_destinations),
                            partition_index=partition_index,
                            manifest_data=manifest_data, callbacks=callbacks,
                            evidence_conn=evidence_conn, evidence_id=evidence_id,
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
    dest_path = contained_path(output_root, local_filename).resolve()

    # Compared as a file system that ignores case or normalises names
    # would compare them (core.output_paths.name_key)
    key = name_key(str(dest_path))
    other = used_destinations.get(key)
    if other is not None:
        raise ValueError(
            f"the output name {local_filename!r} is already used by the copy of {other}"
        )
    used_destinations[key] = source_path
    return dest_path, key


class _Destinations:
    """
    The destinations of ``copy_listed_files`` in the form that
    ``copy_sqlite_companions`` reserves names with (``root``, ``claim``,
    ``release`` of ``core.output_paths.OutputNames``): a companion file is
    reserved under the same rule as the files of the run.
    """

    def __init__(self, output_root: Path, used_destinations: Dict[str, str]):
        self.root = output_root
        self._used = used_destinations

    def claim(self, relative: Union[str, Path], source: str = "") -> Path:
        dest_path, _key = _destination(self.root, str(relative), source, self._used)
        return dest_path

    def release(self, dest_path: Union[str, Path]) -> None:
        self._used.pop(name_key(str(Path(dest_path).resolve())), None)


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


def _copy_file(
    partition_fs, source_path: str, dest_path: Path, row: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Copy one file and return its size and hashes and how it was read
    (``row``: the dict of the file, see ``listed_file_read``). A partly
    written copy is removed."""
    md5 = hashlib.md5()
    sha256 = hashlib.sha256()
    size = 0
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        listed = open_listed_file(partition_fs, source_path, row, _CHUNK_SIZE)
        with open(dest_path, "wb") as dst:
            for chunk in listed.chunks:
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
    return {
        "size_bytes": size, "md5": md5.hexdigest(), "sha256": sha256.hexdigest(),
        **listed.record(),
    }
