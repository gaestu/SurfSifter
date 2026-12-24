"""
Firefox Cache - deleted cache files (#121)

The file list also lists cache files whose name is deleted. SleuthKit
``icat`` reads a file by its metadata record (on NTFS the MFT record), and
the record of a deleted file can still hold its data. This module decides
which deleted rows are read, why the others are not, checks the content of a
recovered file against its name, decides what is ingested from it, and
writes the notes and counts of the run.

Which deleted rows are read
    Only with ``icat`` (an E01/Ex01 image), and only a row that has an
    inode, a file list size that is not 0, and a record that no cache file
    that is not deleted has. The others are listed in the manifest under
    ``skipped_deleted`` with the reason:

    - no inode (or inode 0, see #119): ``icat`` has nothing to read;
    - size 0: SleuthKit had no metadata for the name any more. On NTFS it
      drops the metadata of a deleted name whose sequence number no longer
      matches its MFT record, that is, the record was reused. A cache file
      is never 0 bytes;
    - same partition and inode as a cache file that is not deleted: the
      record belongs to that file (on NTFS, a name left behind by a rename,
      such as ``index.tmp`` → ``index``), so the copy would be that file
      again;
    - ``icat`` cannot be used for the run.

Reused records
    ``icat`` does not check sequence numbers: it reads what the record holds
    now. A record allocated again (fls ``(deleted-realloc)``, kept by the
    File List as ``realloc``) or reused may hold another file. Firefox names
    an entry file after the SHA1 of its key (``CacheFileIOManager::HashToStr``),
    and the key is stored at the end of the file. A recovered file whose name
    has 40 hex characters is checked: the SHA1 of its key must equal its
    name. The result is the entry's ``content_check``:

    - ``match``: the key is the key the name stands for. This covers the key
      only: the body can be in clusters that another file reuses, so it is
      not verified (``body_verified: false``);
    - ``mismatch``: the content is a cache entry of another key, so the
      record holds another file;
    - ``not_a_cache_entry``: the content is no cache entry;
    - ``not_checked``: the name is no entry hash (index, journal, doomed
      files), so the content cannot be checked.

Stored compressed
    The copy of a file that Windows stored compressed is zeros; the row of
    its stream gives the compressed data (``compressed_files``, #254). Both
    entries have ``stored_compressed``.

What is ingested
    Nothing from a file that fails the check, or that was stored compressed
    and does not match (``withheld_from_ingestion``); its copy stays with
    its hashes. No image is carved from a recovered
    file, because its body is not verified. A recovered index or journal is
    not parsed into ``firefox_cache_index``, whose rows cannot be marked as
    coming from a deleted file (``withheld_from_index``), and a recovered
    entry file does not count as the entry file of an index row
    (``has_entry_file``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from core.logging import get_logger
from .compressed_files import STREAM_SUFFIX, deleted_note
from .parser import read_key_sha1

if TYPE_CHECKING:
    # Only for the type hints: the icat strategy imports this module
    from .strategies.base import DiscoveredFile

LOGGER = get_logger("extractors.cache_firefox.deleted_files")

# Why a deleted row is not read (manifest ``skipped_deleted``)
NO_ICAT_DETAIL = (
    "deleted files are read only with SleuthKit icat from an E01/Ex01 "
    "image, and icat cannot be used for this run"
)
DELETED_NO_INODE_REASON = (
    "deleted; the file list has no inode for it, so icat cannot read it"
)
DELETED_SIZE_ZERO_REASON = (
    "deleted; the file list gives size 0: the file system has no metadata for "
    "the file any more (its record was reused or cleared)"
)
DELETED_SAME_RECORD_REASON = (
    "deleted; its record belongs to the cache file {path}, which is not deleted"
)
DELETED_NO_ICAT_REASON = "deleted; " + NO_ICAT_DETAIL

# Note added to the rows ingested from a recovered file
RECOVERED_NOTE = "Recovered from a deleted cache file (body not verified)"

# content_check values
CHECK_MATCH = "match"
CHECK_MISMATCH = "mismatch"
CHECK_NOT_A_CACHE_ENTRY = "not_a_cache_entry"
CHECK_NOT_CHECKED = "not_checked"
CONTENT_CHECKS = (CHECK_MATCH, CHECK_MISMATCH, CHECK_NOT_A_CACHE_ENTRY, CHECK_NOT_CHECKED)

# Artifact types parsed into firefox_cache_index
_INDEX_TYPES = ("cache_index", "cache_journal")

# The name of an entry file: SHA1 of the key as hex
_ENTRY_NAME = re.compile(r"[0-9A-Fa-f]{40}")


@dataclass
class DeletedFileCounts:
    """What the copy did with the deleted files it was given."""
    copied: int = 0
    failed: int = 0
    content_checks: Dict[str, int] = field(default_factory=dict)
    # Copies of files that Windows stored compressed (#254); their stream
    # rows are not counted here
    stored_compressed: int = 0

    def count_copy(self, content_check: str, file: Optional[DiscoveredFile] = None) -> None:
        self.copied += 1
        if (
            file is not None and file.stored_compressed
            and content_check != CHECK_MATCH and not file.path.endswith(STREAM_SUFFIX)
        ):
            self.stored_compressed += 1
        self.content_checks[content_check] = self.content_checks.get(content_check, 0) + 1


def skipped_entry(file: DiscoveredFile, reason: str) -> Dict[str, Any]:
    """The ``skipped_deleted`` entry of a deleted row that is not read."""
    return {
        "logical_path": file.path,
        "partition_index": file.partition_index,
        "inode": file.inode,
        "reason": reason,
    }


def select_deleted(
    deleted: Iterable[DiscoveredFile],
    live: Iterable[DiscoveredFile],
    icat_usable: bool,
) -> Tuple[List[DiscoveredFile], List[Dict[str, Any]]]:
    """
    Split the deleted rows into the ones to read and the ones not read.

    Args:
        deleted: Discovered files with ``deleted`` set
        live: Discovered files that are not deleted
        icat_usable: Whether the run reads with ``icat``

    Returns:
        The files to read, in their order, and one ``skipped_deleted`` entry
        (``skipped_entry``) per file not read, in their order.
    """
    to_read: List[DiscoveredFile] = []
    skipped: List[Dict[str, Any]] = []

    # The first live file of a record names it
    live_records: Dict[Tuple[Optional[int], int], str] = {}
    for f in live:
        if f.inode is not None:
            live_records.setdefault((f.partition_index, f.inode), f.path)

    for f in deleted:
        # A row without an inode cannot be read with or without icat
        if f.inode is None:
            skipped.append(skipped_entry(f, DELETED_NO_INODE_REASON))
        elif not icat_usable:
            skipped.append(skipped_entry(f, DELETED_NO_ICAT_REASON))
        elif f.size_bytes == 0:
            skipped.append(skipped_entry(f, DELETED_SIZE_ZERO_REASON))
        elif (f.partition_index, f.inode) in live_records:
            skipped.append(skipped_entry(
                f,
                DELETED_SAME_RECORD_REASON.format(
                    path=live_records[(f.partition_index, f.inode)]
                ),
            ))
        else:
            to_read.append(f)
    return to_read, skipped


def check_content(copy: Path, source_path: str) -> str:
    """
    Check the copy of a recovered file against its name.

    Only the end of the copy is read (``read_key_sha1``): a reused record
    can hold a file of any size.

    Args:
        copy: The copy in the run folder
        source_path: The path of the file in the evidence

    Returns:
        One of ``CONTENT_CHECKS``
    """
    name = PurePosixPath(source_path.replace("\\", "/")).name
    if not _ENTRY_NAME.fullmatch(name):
        return CHECK_NOT_CHECKED
    key_sha1 = read_key_sha1(copy)
    if key_sha1 is None:
        return CHECK_NOT_A_CACHE_ENTRY
    return CHECK_MATCH if key_sha1 == name.upper() else CHECK_MISMATCH


def withheld_from_ingestion(file_entry: Mapping[str, Any]) -> bool:
    """
    Whether nothing is ingested from a manifest entry.

    True for a recovered file whose content does not belong to its name
    (``mismatch``), is no cache entry, or could not be shown to belong to
    its name although its record is allocated again (``realloc``) or Windows
    stored it compressed (``stored_compressed``).
    Entries of files that are not deleted, and entries of older runs, are
    never withheld.
    """
    if not file_entry.get("deleted"):
        return False
    check = file_entry.get("content_check")
    if check in (CHECK_MISMATCH, CHECK_NOT_A_CACHE_ENTRY):
        return True
    return bool(
        file_entry.get("realloc") or file_entry.get("stored_compressed")
    ) and check != CHECK_MATCH


def withheld_from_index(file_entry: Mapping[str, Any]) -> bool:
    """
    Whether a manifest entry is an index or journal file that is not parsed
    into ``firefox_cache_index``: a recovered one. Its rows would have the
    run, partition and path of the live index, and the table has no column
    to mark them; often it is the old index Firefox replaced.
    """
    return (
        bool(file_entry.get("deleted"))
        and file_entry.get("artifact_type") in _INDEX_TYPES
    )


def record_skipped_deleted(
    skip_record: Dict[str, Any],
    callbacks,
    skipped: Sequence[Dict[str, Any]],
    icat_used: bool,
) -> None:
    """
    Add the deleted rows that are not read to the run's manifest fields:
    ``skipped_deleted`` and a note. That alone does not change the status.
    Without icat, a deleted row with an inode could have been read: the run
    ends partial.
    """
    if not skipped:
        return
    skip_record["skipped_deleted"] = list(skipped)
    if icat_used:
        note = (
            f"{len(skipped)} deleted cache file(s) cannot be recovered; "
            "skipped_deleted gives the reason"
        )
        level = "info"
    else:
        with_inode = sum(1 for e in skipped if e["reason"] == DELETED_NO_ICAT_REASON)
        note = (
            f"{len(skipped)} deleted cache file(s) not recovered; "
            "skipped_deleted gives the reason"
        )
        if with_inode:
            note += (
                f". {with_inode} of them have an inode and could be read, but "
                f"{NO_ICAT_DETAIL}"
            )
        level = "warning" if with_inode else "info"
        if with_inode and skip_record.get("status") == "ok":
            skip_record["status"] = "partial"
    callbacks.on_log(note, level=level)
    LOGGER.info(note)
    skip_record.setdefault("notes", []).append(note)


def record_deleted_results(
    skip_record: Dict[str, Any],
    callbacks,
    discovered: int,
    skipped: int,
    partition_skipped: int,
    counts: DeletedFileCounts,
) -> None:
    """
    Add what happened to the deleted files to the run's manifest fields: a
    note for failed reads (which do not change the status; their entries
    under files have the error and the icat record, #120), one for files
    that were stored compressed (#254), and the ``deleted_files`` block. Nothing when no deleted file was discovered.
    """
    if not discovered:
        return
    if counts.failed:
        note = (
            f"{counts.failed} deleted cache file(s) could not be read with icat; "
            "their entries under files give the error"
        )
        callbacks.on_log(note)
        LOGGER.info(note)
        skip_record.setdefault("notes", []).append(note)
    if counts.stored_compressed:
        note = deleted_note(counts.stored_compressed)
        callbacks.on_log(note, level="warning")
        LOGGER.warning(note)
        skip_record.setdefault("notes", []).append(note)
    skip_record["deleted_files"] = deleted_block(
        discovered=discovered,
        skipped=skipped,
        copied=counts.copied,
        failed=counts.failed,
        checks=counts.content_checks,
        partition_skipped=partition_skipped,
    )


def deleted_block(
    discovered: int,
    skipped: int,
    copied: int,
    failed: int,
    checks: Mapping[str, int],
    partition_skipped: int = 0,
) -> Dict[str, Any]:
    """
    The ``deleted_files`` block of the manifest: counts of the run.

    ``skipped`` counts the rows under ``skipped_deleted``;
    ``partition_skipped`` the deleted files that would have been read but
    are on a partition that is skipped. Those are under ``skipped_files``,
    with the files of that partition that are not deleted, and make the run
    partial as they do.
    """
    return {
        "discovered": discovered,
        "skipped": skipped,
        "partition_skipped": partition_skipped,
        "copied": copied,
        "failed": failed,
        "content_check": {check: checks.get(check, 0) for check in CONTENT_CHECKS},
    }
