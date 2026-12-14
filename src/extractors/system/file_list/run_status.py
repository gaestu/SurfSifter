"""
Outcome of a File List run, from its fls errors and partition records.

Used by the extractor to decide the run status, and by the status row and
the automatic generation to show what manifest.json records.

An fls error means that entries can be missing from the file list, except
on a partition that pytsk3 could not open and that has no entries (for
example the Microsoft reserved partition of a Windows GPT disk, which has
no file system): there is nothing to list. Such an error is still named in
the run log and in manifest.json, but does not make the run partial.

An encrypted or damaged partition that pytsk3 cannot open and that has no
entries is treated the same, although it can hold files. When the partition
has a BitLocker or LUKS signature (``encryption_type`` of the record, from
core.evidence_fs), its reason and the status row name the signature. A
damaged partition, or an encrypted one without such a signature, looks like
a partition without a file system in the records. The status row therefore
names every partition that is not in the file list.

Directory evidence (a folder) is listed by a folder walk, not by fls. Its
manifest.json has ``source: folder_walk`` and, in place of partitions and
fls errors, what the walk left out (``left_out``). A folder or entry that
could not be read, or a name that could not be stored, makes the run partial.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable, List, Optional

from .sleuthkit_utils import first_error_line
from ..._shared.log_text import log_safe

__all__ = [
    "MANIFEST_NAME",
    "ENCRYPTION_SIGNATURE_NAMES",
    "partitions_with_missing_entries",
    "read_manifest",
    "coverage_text",
    "MAX_PARTITIONS_SHOWN",
    "incomplete_text",
    "manifest_incomplete_text",
    "last_run_text",
    "FOLDER_SOURCE",
    "LEFT_OUT_KINDS",
    "INCOMPLETE_KINDS",
    "is_folder_manifest",
    "left_out_text",
    "folder_incomplete_text",
    "incomplete_cause_text",
]

MANIFEST_NAME = "manifest.json"

# "source" of a manifest written by the folder walk (fls: "fls_generation")
FOLDER_SOURCE = "folder_walk"

# Kinds of entries a folder walk leaves out (MountedFS.walk_files), with
# their text: (one, several)
_LEFT_OUT_TEXT = {
    "unreadable": ("folder or entry could not be read", "folders or entries could not be read"),
    "name": ("name is not valid text and could not be stored", "names are not valid text and could not be stored"),
    "link": ("link was not followed", "links were not followed"),
    "special": ("special file was not listed", "special files were not listed"),
}
LEFT_OUT_KINDS = tuple(_LEFT_OUT_TEXT)

# Kinds after which files can be missing from the list (the run is partial).
# A link or a special file is not a file of the evidence folder to list.
INCOMPLETE_KINDS = ("unreadable", "name")

# Names of the signatures that a partition record can carry (encryption_type,
# from core.evidence_fs.detect_volume_encryption); "none" (no signature
# found), "unreadable" (nothing checked) and a record without the key have
# none.
ENCRYPTION_SIGNATURE_NAMES = {"bitlocker": "BitLocker", "luks": "LUKS"}

# Partitions named in the status row and in a dialog; an image can declare
# many partitions. The run log and manifest.json name every one.
MAX_PARTITIONS_SHOWN = 10


def _more(count: int, limit: Optional[int]) -> str:
    """Text for the partitions left out of a list cut at ``limit``."""
    if limit is None or count <= limit:
        return ""
    return f" (and {count - limit} more; see manifest.json)"


def _is_unreadable_and_empty(record: Optional[dict]) -> bool:
    """A partition that pytsk3 could not open and that has no entries."""
    return (
        record is not None
        and record.get("filesystem_readable") is False
        and not record.get("listed")
    )


def partitions_with_missing_entries(
    fls_errors: Iterable[dict], partitions: Iterable[dict]
) -> List[int]:
    """
    Partition numbers on which an fls error means entries can be missing.

    Every partition with an fls error counts, except one that pytsk3 could
    not open and that has no entries. A partition without a record counts.

    Returns:
        The partition numbers in ascending order, each once.
    """
    records = {record.get("index"): record for record in partitions or []}
    missing = {
        err.get("partition")
        for err in fls_errors or []
        if not _is_unreadable_and_empty(records.get(err.get("partition")))
    }
    return sorted(index for index in missing if index is not None)


def read_manifest(output_dir: Path) -> Optional[dict]:
    """manifest.json of the last File List run, or None if there is none or it cannot be read."""
    try:
        data = json.loads((Path(output_dir) / MANIFEST_NAME).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _is_index(value) -> bool:
    """A partition number as manifest.json has it (an int, not a bool)."""
    return isinstance(value, int) and not isinstance(value, bool)


def _list_of_dicts(value) -> List[dict]:
    """The dicts of a list read from manifest.json (anything else is ignored)."""
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, dict)]


def _name(record: dict) -> str:
    """Partition number, with its description if it has one (escaped)."""
    description = log_safe(record.get("description") or "", limit=80)
    index = log_safe(record.get("index"), limit=20)
    return f"{index} ({description})" if description else index


def _signature_name(record: dict) -> Optional[str]:
    """BitLocker or LUKS when the record has that signature, else None."""
    value = record.get("encryption_type")
    return ENCRYPTION_SIGNATURE_NAMES.get(value) if isinstance(value, str) else None


def _not_listed_name(record: dict) -> str:
    """_name() of a partition that is not listed, with its BitLocker or LUKS signature if it has one."""
    signature = _signature_name(record)
    if signature is None:
        return _name(record)
    return f"{_name(record)} [{signature} signature]"


def coverage_text(manifest: dict, limit: Optional[int] = MAX_PARTITIONS_SHOWN) -> Optional[str]:
    """
    How many partitions are in the file list, naming the others.

    Example: "4 of 5 partitions listed; not listed: 2 (Microsoft reserved partition)",
    "...; not listed: 3 (Basic data partition) [BitLocker signature]".
    At most ``limit`` partitions are named (None: all). None when the
    manifest has no partition records (written before #104).
    """
    records = _list_of_dicts(manifest.get("partitions"))
    if not records:
        return None
    listed = [record for record in records if record.get("listed")]
    text = f"{len(listed)} of {len(records)} partitions listed"
    not_listed = [record for record in records if not record.get("listed")]
    if not_listed:
        shown = not_listed if limit is None else not_listed[:limit]
        text += "; not listed: " + ", ".join(_not_listed_name(record) for record in shown)
        text += _more(len(not_listed), limit)
    return text


def incomplete_text(
    incomplete: Iterable[int],
    partitions: Iterable[dict],
    fls_errors: Iterable[dict],
    limit: Optional[int] = None,
) -> str:
    """
    The partitions that make a run partial, with every fls error on them.

    Example: "partition 3 (Basic data partition): deleted pass, exit code 1: Cannot read block".
    Text from the evidence is escaped with log_safe(). At most ``limit``
    partitions are named (None: all, as in the run log). Empty when there
    are none.
    """
    incomplete = list(incomplete or [])
    records = {
        record.get("index"): record
        for record in partitions or []
        if isinstance(record, dict) and _is_index(record.get("index"))
    }
    errors = [err for err in fls_errors or [] if isinstance(err, dict)]
    parts = []
    for index in incomplete if limit is None else incomplete[:limit]:
        details = [
            f"{log_safe(err.get('pass_type'), limit=20)} pass, exit code "
            f"{log_safe(err.get('exit_code'), limit=20)}"
            + (f": {line}" if (line := first_error_line(err.get("stderr"))) else "")
            for err in errors
            if err.get("partition") == index
        ]
        record = records.get(index) or {"index": index}
        parts.append(f"partition {_name(record)}" + (f": {'; '.join(details)}" if details else ""))
    return "; ".join(parts) + _more(len(incomplete), limit)


def manifest_incomplete_text(
    manifest: Optional[dict], limit: Optional[int] = MAX_PARTITIONS_SHOWN
) -> str:
    """incomplete_text() for the partitions that manifest.json names as incomplete."""
    if not manifest:
        return ""
    incomplete = manifest.get("incomplete_partitions")
    return incomplete_text(
        [index for index in incomplete if _is_index(index)] if isinstance(incomplete, list) else [],
        _list_of_dicts(manifest.get("partitions")),
        _list_of_dicts(manifest.get("fls_errors")),
        limit,
    )


def is_folder_manifest(manifest: Optional[dict]) -> bool:
    """True for the manifest.json of a folder walk (directory evidence)."""
    return bool(manifest) and manifest.get("source") == FOLDER_SOURCE


def left_out_text(
    left_out: Optional[dict],
    kinds: Optional[Iterable[str]] = None,
    examples: int = 2,
) -> str:
    """
    What a folder walk left out, per kind, with the first entries named.

    Example: "2 folders or entries could not be read (Users/a: PermissionError:
    Permission denied; ...); 14 links were not followed".
    Paths and error texts come from the folder; they are escaped with
    log_safe(). ``kinds`` limits and orders the kinds (None: all, the ones
    that make a run partial first). Empty when nothing of them was left out.
    """
    if not isinstance(left_out, dict):
        return ""
    parts = []
    for kind in (list(kinds) if kinds is not None else list(_LEFT_OUT_TEXT)):
        record = left_out.get(kind)
        if not isinstance(record, dict):
            continue
        count = record.get("count")
        if not _is_index(count) or count <= 0:
            continue
        one, several = _LEFT_OUT_TEXT.get(kind, (f"{kind} entry left out", f"{kind} entries left out"))
        text = f"{count:,} {one if count == 1 else several}"
        named = []
        for example in _list_of_dicts(record.get("examples"))[:max(0, examples)]:
            name = log_safe(example.get("path") or "", limit=120)
            detail = log_safe(example.get("detail") or "", limit=120)
            if name:
                named.append(f"{name}: {detail}" if detail and kind == "unreadable" else name)
        if named:
            more = "; ..." if count > len(named) else ""
            text += f" ({'; '.join(named)}{more})"
        parts.append(text)
    return "; ".join(parts)


def folder_incomplete_text(manifest: Optional[dict]) -> str:
    """What makes a folder walk partial (unreadable entries, names not stored)."""
    if not manifest:
        return ""
    return left_out_text(manifest.get("left_out"), INCOMPLETE_KINDS)


def incomplete_cause_text(manifest: Optional[dict]) -> str:
    """
    Why the file list of a partial run can lack entries, as the end of a
    sentence: "fls failed on partition 3 (...)" for an image, "2 folders or
    entries could not be read (...)" for a folder.
    """
    if is_folder_manifest(manifest):
        return folder_incomplete_text(manifest) or "a part of the folder could not be listed"
    return "fls failed on " + (manifest_incomplete_text(manifest) or "a partition")


def last_run_text(manifest: dict) -> Optional[str]:
    """
    The outcome of the last run when it was not ok, else None.

    For the status row: "Last generation: partial - fls failed on partition 3 ...",
    "Last generation: cancelled", "Last generation: failed - <error>".
    """
    status = manifest.get("status")
    if status == "partial" and is_folder_manifest(manifest):
        detail = folder_incomplete_text(manifest)
        return "Last generation: partial" + (f" - {detail}" if detail else "")
    if status == "partial":
        detail = manifest_incomplete_text(manifest)
        return "Last generation: partial" + (f" - fls failed on {detail}" if detail else "")
    if status == "cancelled":
        return "Last generation: cancelled - the file list has the entries written before the cancel"
    if status == "error":
        error = log_safe(manifest.get("error") or "unknown error", limit=300)
        return f"Last generation: failed - {error}"
    return None
