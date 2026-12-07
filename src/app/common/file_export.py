"""
Export selected files of the case into a folder the investigator chose.

The **Export Selected** of the Images tab and the **Export** buttons of the
Download tab copy files of the case folder by this one step, so that they
name, count and report their copies in the same way:

- A copy is named by the rule for output names (``core.output_paths``): the
  name goes through ``safe_name`` and stays one name inside the folder; a
  name that a file in the folder or another file of the same export has gets
  a number (``photo.jpg``, ``photo_2.jpg``). No file in the folder is
  replaced, and a copy is created only where no file is.
- The source file is only read. The copy gets its times and permission bits
  as ``shutil.copy2`` gives them. A target that does not take them (a FAT
  stick, some network shares) keeps the copy; the message counts the copies
  whose times could not be set.
- A source that is missing or not a file is not found and named in the
  message. An error while copying stops the export; the copy that was being
  written is removed, the copies written before stay and are counted.
"""
from __future__ import annotations

import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional, Sequence, Tuple

from PySide6.QtWidgets import QMessageBox, QWidget

from app.common.gui_text import plain_text
from core.logging import get_logger
from core.output_paths import OutputNames, OutputPathError, safe_name

__all__ = [
    "ExportItem",
    "ExportResult",
    "export_files",
    "export_message",
    "show_export_result",
]

logger = get_logger(__name__)

# How many files of the export a message names
LISTED_NAMES = 10
# How often a name is searched again when a file appeared at the free name
_MAX_TRIES = 100


@dataclass(frozen=True)
class ExportItem:
    """One selected file.

    Args:
        source: The file in the case folder; None if it could not be found.
        name: The name the copy is to get.
        label: How the file is named in the message (its path in the case).
    """

    source: Optional[Path]
    name: str
    label: str


@dataclass
class ExportResult:
    """What an export did."""

    folder: Path
    total: int
    written: List[Path] = field(default_factory=list)
    renamed: int = 0  # written under another name than the one asked for
    not_found: List[str] = field(default_factory=list)
    error: Optional[str] = None  # the file and the error that stopped the export
    not_tried: int = 0  # files not exported because of the error, that file included
    times_not_set: int = 0  # copies written without the times of their file

    @property
    def complete(self) -> bool:
        return len(self.written) == self.total


def export_files(items: Sequence[ExportItem], folder: Path) -> ExportResult:
    """Copy each item into ``folder`` under a free name."""
    folder = Path(folder)
    result = ExportResult(folder=folder, total=len(items))
    names = OutputNames(folder)
    metadata_errors: List[OSError] = []
    for index, item in enumerate(items):
        source = item.source
        if source is None or not source.is_file():
            result.not_found.append(item.label)
            continue
        asked = item.name or source.name
        wanted = safe_name(asked)
        try:
            target = _copy(source, names, wanted)
        except (OSError, OutputPathError) as exc:
            logger.warning("Export of %s to %s stopped: %s", source, folder, exc)
            result.error = f"{item.label}: {exc}"
            result.not_tried = len(items) - index
            break
        result.written.append(target)
        if target.name != asked:
            result.renamed += 1
        times_kept, metadata_error = _copy_metadata(source, target)
        if not times_kept:
            result.times_not_set += 1
        if metadata_error is not None:
            metadata_errors.append(metadata_error)
    if metadata_errors:
        logger.warning(
            "Export to %s: the times or permission bits of %d copies could not be set: %s",
            folder,
            len(metadata_errors),
            metadata_errors[0],
        )
    return result


def _copy(source: Path, names: OutputNames, wanted: str) -> Path:
    """Copy ``source`` to a new file of a free name; returns its path."""
    for _ in range(_MAX_TRIES):
        target = names.unique(wanted, on_disk=True)
        with source.open("rb") as source_file:
            try:
                # "x": created only where no file is, never over one
                target_file = target.open("xb")
            except FileExistsError:
                # A file came to that name after the check: the next name
                continue
            try:
                with target_file:
                    shutil.copyfileobj(source_file, target_file)
            except BaseException:
                # The copy that was being written is removed, never another file
                try:
                    target.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
        return target
    raise OutputPathError(f"no free output name for {wanted!r}")


def _copy_metadata(source: Path, target: Path) -> Tuple[bool, Optional[OSError]]:
    """
    Times and permission bits of ``source`` on the copy, as ``shutil.copy2`` sets them.

    Returns whether the copy has the times of its file, and the error of a
    step the target refused. ``copystat`` stops at that step: the times are
    then set on their own.
    """
    try:
        shutil.copystat(source, target)
        return True, None
    except OSError as exc:
        try:
            stat = source.stat()
            os.utime(target, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        except OSError:
            return False, exc
        return True, exc


def _count(number: int, singular: str, plural: str) -> str:
    return f"{number} {singular if number == 1 else plural}"


def _was(number: int) -> str:
    return "was" if number == 1 else "were"


def export_message(result: ExportResult, singular: str, plural: str) -> Tuple[str, str]:
    """The title and the text that report an export (``"image"``, ``"images"``)."""
    written = len(result.written)
    parts = []
    if written:
        parts.append(f"Exported {_count(written, singular, plural)} to {result.folder}.")
    else:
        parts.append(f"No {plural} were exported.")
    if result.renamed:
        parts.append(
            f"{result.renamed} of them {_was(result.renamed)} written under another name, "
            "because the name was already taken or is not usable as a file name."
        )
    if result.times_not_set:
        parts.append(f"For {result.times_not_set} of them the file times could not be set.")
    if result.not_found:
        missing = len(result.not_found)
        lines = [f"{_count(missing, singular, plural)} {_was(missing)} not found:"]
        lines.extend(result.not_found[:LISTED_NAMES])
        if missing > LISTED_NAMES:
            lines.append(f"and {missing - LISTED_NAMES} more")
        parts.append("\n".join(lines))
    if result.error:
        parts.append(
            f"Could not copy {result.error}\n"
            f"The export stopped there: {_count(result.not_tried, singular, plural)} "
            f"{_was(result.not_tried)} not exported."
        )
    if result.complete:
        title = "Export Complete"
    elif written:
        title = "Export Incomplete"
    else:
        title = "Export Failed"
    return title, "\n\n".join(parts)


def show_export_result(parent: Optional[QWidget], result: ExportResult, singular: str, plural: str) -> None:
    """Report an export in a message box: a warning unless every file was written."""
    title, text = export_message(result, singular, plural)
    if result.complete:
        QMessageBox.information(parent, title, plain_text(text))
    else:
        QMessageBox.warning(parent, title, plain_text(text))
