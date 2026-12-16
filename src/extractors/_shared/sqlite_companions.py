"""
Copy the companion files of an SQLite database beside its copy (#151).

A database in WAL mode keeps what was written last in ``<database>-wal``
until it is moved into the database; a database in rollback mode has a
``<database>-journal`` during a transaction; ``<database>-shm`` is the index
of the log. SQLite reads these files only if they lie beside the database
under exactly that name. So the companion files of a copied database are
copied under the name of the database copy plus the suffix, and nowhere else.

The rule for every extractor that copies an SQLite database:

- every companion is ``<evidence path of the database><suffix>``, read from
  the filesystem (partition) the database was read from. It is read with
  ``read_listed_file`` (#227) and the file list row of exactly that path
  (``listed_live_rows``), so by the metadata address of its own row where the
  entry there is proven to be the file. Without such a row (no evidence
  database was passed, the lookup failed, a folder evidence, a companion
  whose name is written in another case than the database) it is read by
  its path;
- a database must not get the log of another database whose path differs
  only in case (``History`` and ``HISTORY`` in a case-sensitive folder),
  which a read by path can give: The Sleuth Kit resolves ``History-wal`` to
  ``HISTORY-wal`` when the folder has no ``History-wal``. A companion that
  was read by a path the file list does not have as written is therefore
  looked up without regard to case (``_of_another_database``): if the file
  list has it as the companion of another file that it lists, it is not
  taken, and the run log says so. It is not a failed copy: the database has
  no such companion;
- its copy is ``<copy of the database><suffix>``, reserved with the
  ``OutputNames`` of the run (``claim``: exactly this name, or a failed copy);
- a companion that was read and cannot be written is a failed copy;
- a companion that cannot be read is looked up in the file list: a listed
  file is a failed copy, anything else means there is no such companion;
- a failed copy is recorded with ``record_failed_copy`` (a note that names the
  file, the run ends ``partial``) and gets an entry with ``copy_status:
  error``;
- every copied companion gets an entry with its evidence path, stored path,
  size and hashes, and how it was read (``read_by``). The extractor keeps the
  entries under ``companion_files``
  of the database entry; ``companion_stored_paths`` gives their paths to the
  missing-file check of the ingestion.

The copy of ``-shm`` is the file as it was in the evidence. SQLite rebuilds
the index when it opens the database, also with a read-only connection, so
the recorded hash of ``-shm`` describes the copy at the time of the
extraction. The database and its ``-wal`` are not changed by a read-only open.

Usage::

    companions = copy_sqlite_companions(
        fs, source_path, dest_path, output_dir,
        output_names=output_names, partition_index=partition_index,
        manifest_data=manifest_data, callbacks=callbacks,
        evidence_conn=evidence_conn, evidence_id=evidence_id,
    )
    entry["companion_files"] = companions
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional

from core.logging import get_logger
from core.output_paths import OutputNames
from .extracted_paths import stored_path
from .file_list_discovery import (
    LISTED,
    FileListQueryError,
    get_ewf_paths_from_evidence_fs,
    listed_file_states,
    listed_live_rows,
    listed_other_case_rows,
    record_failed_copy,
    same_listed_path,
)
from .listed_file_read import read_listed_file
from .log_text import EVIDENCE_TEXT_LIMIT, log_safe

__all__ = [
    "COMPANION_SUFFIXES",
    "companion_stored_paths",
    "copy_sqlite_companions",
]

LOGGER = get_logger("extractors._shared.sqlite_companions")

# The files SQLite reads beside a database, in the order they are copied
COMPANION_SUFFIXES = ("-wal", "-journal", "-shm")


def copy_sqlite_companions(
    fs,
    source_path: str,
    dest_path: Path,
    output_dir: Path,
    *,
    output_names: OutputNames,
    partition_index: Optional[int],
    manifest_data: Optional[Dict[str, Any]] = None,
    callbacks=None,
    evidence_conn=None,
    evidence_id: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """
    Copy the companion files of one database beside its copy.

    Args:
        fs: The filesystem the database was read from
        source_path: Evidence path of the database, as it was read
        dest_path: The copy of the database; it lies below
            ``output_names.root``
        output_dir: The folder the stored paths are relative to (the output
            folder of the extractor)
        output_names: The names of the run; the companions are reserved there
            with ``claim`` (an ``OutputNames``, or an object with its
            ``root``, ``claim`` and ``release``: ``copy_listed_files``)
        partition_index: Partition of the database (file list and notes)
        manifest_data: Manifest of the run; gets the note and status
            ``partial`` of a failed copy. Without it a failure is only logged.
        callbacks: Extractor callbacks (run log of a failed copy)
        evidence_conn: Evidence database, for the file list rows of the
            companions (the read by metadata address) and for the lookup of a
            companion that could not be read. Without it a companion is read
            by its path, and one that cannot be read counts as not there.
        evidence_id: Evidence of the file list rows

    Returns:
        One entry per companion that was copied or failed, in the order of
        ``COMPANION_SUFFIXES``: ``suffix``, ``logical_path``, ``copy_status``
        and, for ``ok``, ``extracted_path``, ``size_bytes``, ``md5``,
        ``sha256`` and ``read_by``; for ``error``, ``error``.
    """
    relative = Path(dest_path).relative_to(output_names.root).as_posix()
    copied: Dict[str, Dict[str, Any]] = {}
    unread: Dict[str, Exception] = {}
    rows = _rows(fs, source_path, partition_index, evidence_conn, evidence_id)

    for suffix in COMPANION_SUFFIXES:
        companion_path = source_path + suffix
        try:
            read = read_listed_file(fs, companion_path, rows.get(companion_path))
        except Exception as exc:  # noqa: BLE001 - decided by the file list below
            unread[suffix] = exc
            continue
        content = read.content
        if companion_path not in rows:
            owner = _of_another_database(
                fs, source_path, suffix, partition_index, evidence_conn, evidence_id,
            )
            if owner is not None:
                message = (
                    f"Companion not copied: the file list has no {companion_path}; "
                    f"the file at that path is the {suffix} of {owner}, "
                    "whose name differs only in case"
                )
                LOGGER.info("%s", log_safe(message, EVIDENCE_TEXT_LIMIT))
                if callbacks is not None:
                    callbacks.on_log(message, "info")
                continue

        entry: Dict[str, Any] = {"suffix": suffix, "logical_path": companion_path}
        copied[suffix] = entry
        companion_dest: Optional[Path] = None
        try:
            companion_dest = output_names.claim(relative + suffix, companion_path)
            companion_dest.write_bytes(content)
        except Exception as exc:  # noqa: BLE001 - every failure is recorded
            if companion_dest is not None:
                try:
                    companion_dest.unlink(missing_ok=True)
                except OSError:
                    pass
                output_names.release(companion_dest)
            entry.update(copy_status="error", error=str(exc))
            _record_failure(manifest_data, callbacks, companion_path, partition_index, exc)
            continue

        entry.update(
            copy_status="ok",
            extracted_path=stored_path(companion_dest, output_dir),
            size_bytes=len(content),
            md5=hashlib.md5(content).hexdigest(),
            sha256=hashlib.sha256(content).hexdigest(),
            **read.record(),
        )
        if callbacks is not None:
            callbacks.on_log(f"Copied companion: {companion_path}", "info")

    if unread:
        failed = _listed(fs, source_path, unread, partition_index, evidence_conn, evidence_id)
        for suffix, error in failed.items():
            companion_path = source_path + suffix
            copied[suffix] = {
                "suffix": suffix, "logical_path": companion_path,
                "copy_status": "error", "error": error,
            }
            _record_failure(manifest_data, callbacks, companion_path, partition_index, error)

    return [copied[suffix] for suffix in COMPANION_SUFFIXES if suffix in copied]


def _rows(
    fs,
    source_path: str,
    partition_index: Optional[int],
    evidence_conn,
    evidence_id: Optional[int],
) -> Dict[str, Any]:
    """Companion path -> its file list row, for the read by metadata address;
    empty where the file list cannot be asked (then every companion is read
    by its path)."""
    if evidence_conn is None or evidence_id is None:
        return {}
    try:
        return listed_live_rows(
            evidence_conn, evidence_id, partition_index,
            [source_path + suffix for suffix in COMPANION_SUFFIXES],
            directory_evidence=get_ewf_paths_from_evidence_fs(fs) is None,
        )
    except FileListQueryError as exc:
        LOGGER.debug(
            "File list rows of the companion files of %s could not be read, reading by path: %s",
            log_safe(source_path, EVIDENCE_TEXT_LIMIT), exc,
        )
        return {}


def _of_another_database(
    fs,
    source_path: str,
    suffix: str,
    partition_index: Optional[int],
    evidence_conn,
    evidence_id: Optional[int],
) -> Optional[str]:
    """
    For a companion that was read by a path the file list does not have as
    written: the path of the other file it belongs to, or None if it is the
    companion of ``source_path``.

    The file that was read is a row whose path differs from the companion
    path only in case (``listed_other_case_rows``). It belongs to another
    file if the file list has that file: a row, not deleted, whose path is
    the path of the companion row without the suffix, and is not
    ``source_path``. Where the file list has no such file (a folder that is
    not case sensitive, in which the log was written under another case of
    the name), the companion is that of ``source_path``. The same holds
    where the file list has no row of ``source_path`` as it is written here:
    then the other file can be the database itself, under the case the file
    list has for it.

    Where the file list cannot be asked, None: the companion is taken, as
    before.
    """
    if evidence_conn is None or evidence_id is None:
        return None
    directory_evidence = get_ewf_paths_from_evidence_fs(fs) is None
    try:
        others = listed_other_case_rows(
            evidence_conn, evidence_id, partition_index, source_path + suffix,
            directory_evidence=directory_evidence,
        )
        owner_paths = [
            match.file_path[:-len(suffix)] for match in others
            if not same_listed_path(match.file_path[:-len(suffix)], source_path)
        ]
        if not owner_paths:
            return None
        owners = listed_live_rows(
            evidence_conn, evidence_id, partition_index, [*owner_paths, source_path],
            directory_evidence=directory_evidence,
        )
    except FileListQueryError as exc:
        LOGGER.debug(
            "File list rows near the companion files of %s could not be read: %s",
            log_safe(source_path, EVIDENCE_TEXT_LIMIT), exc,
        )
        return None
    if source_path not in owners:
        return None
    for path in owner_paths:
        if path in owners:
            return path
    return None


def _listed(
    fs,
    source_path: str,
    unread: Dict[str, Exception],
    partition_index: Optional[int],
    evidence_conn,
    evidence_id: Optional[int],
) -> Dict[str, str]:
    """The suffixes of unread companions that are failed copies, with the error text."""
    if evidence_conn is None or evidence_id is None:
        return {}
    paths = {source_path + suffix: suffix for suffix in unread}
    try:
        states = listed_file_states(
            evidence_conn, evidence_id, partition_index, list(paths),
            directory_evidence=get_ewf_paths_from_evidence_fs(fs) is None,
        )
    except FileListQueryError as exc:
        # Whether the file list has them cannot be told: not left out unseen
        return {
            suffix: f"{unread[suffix]}; the file list could not be checked: {exc}"
            for suffix in unread
        }
    return {
        paths[path]: str(unread[paths[path]])
        for path, state in states.items()
        if state == LISTED
    }


def _record_failure(manifest_data, callbacks, path: str, partition_index, error) -> None:
    if manifest_data is not None and callbacks is not None:
        record_failed_copy(manifest_data, callbacks, path, partition_index, error)
        return
    LOGGER.warning(
        "Failed to copy %s (partition %s): %s",
        log_safe(path, EVIDENCE_TEXT_LIMIT), partition_index, log_safe(error, EVIDENCE_TEXT_LIMIT),
    )
    if manifest_data is not None:
        manifest_data.setdefault("notes", []).append(
            f"Failed to copy {path} (partition {partition_index}): {error}"
        )
        if manifest_data.get("status") == "ok":
            manifest_data["status"] = "partial"


def companion_stored_paths(
    entries: Iterable[Dict[str, Any]], key: str = "companion_files",
) -> Iterator[str]:
    """
    The stored paths of the companion files of manifest entries.

    For ``missing_files``: a companion that a manifest names is read by the
    ingestion like the database. Entries of an earlier version that have no
    ``extracted_path`` (only ``suffix`` and ``size_bytes``) name no file and
    are left out.
    """
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        for companion in entry.get(key) or []:
            if not isinstance(companion, dict) or companion.get("copy_status") != "ok":
                continue
            path = companion.get("extracted_path")
            if path:
                yield path
