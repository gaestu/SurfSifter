"""
Whether the output of an earlier extraction run can be used (issue #96).

A run that ended with ``error`` or ``cancelled`` did not extract what it was
asked to extract. Its output is not reused by **Run All** or the case-wide
run, **Run Extraction** replaces it without asking, and it is not ingested.
Every other ending (``ok``, ``partial``, ``skipped``, no status) keeps the
behaviour it had: the output is reused and can be ingested.

The rule lives here, not in the extractors: callers combine the extractor's
``has_existing_output()`` with the status of the run's manifest.
``mark_run_cancelled`` gives the manifest of a run that **Run All** or the
case-wide run cancelled while it ran the status ``cancelled`` (#177).

Usage:
    from extractors._shared.output_reuse import has_reusable_output, unusable_run_status

    if has_reusable_output(extractor, output_dir):
        ...  # reuse
    elif unusable_run_status(output_dir):
        ...  # the last run ended with error / cancelled: extract again
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

# Manifest statuses whose output is neither reused nor ingested
NOT_REUSED_STATUSES = frozenset({"error", "cancelled"})

MANIFEST_NAME = "manifest.json"

# Name of a run folder: the run id, which starts with the time of the run
# (Safari and Chromium Cache: 20261201T090000_..., Firefox Cache: 20261201_090000...)
_RUN_FOLDER_NAME = re.compile(r"^\d{8}[T_]\d{6}")


def last_run_manifest(output_dir: Path) -> Optional[Path]:
    """
    The ``manifest.json`` of the last run in an output folder, or None.

    Most extractors write ``output_dir/manifest.json``. Some keep one folder
    per run (Safari, Chromium Cache, Firefox Cache); their run folders are
    named by run id, which starts with the time, so the last one by name is
    the last run. A manifest directly in ``output_dir`` comes first. Other
    subfolders are not looked at, so that a copied file named manifest.json
    is never taken for the manifest of a run.
    """
    output_dir = Path(output_dir)
    top_level = output_dir / MANIFEST_NAME
    if top_level.is_file():
        return top_level
    try:
        run_manifests = sorted(
            path for path in output_dir.glob(f"*/{MANIFEST_NAME}")
            if _RUN_FOLDER_NAME.match(path.parent.name) and path.is_file()
        )
    except OSError:
        return None
    return run_manifests[-1] if run_manifests else None


def _read_last_run_manifest(output_dir: Path) -> Optional[Dict[str, Any]]:
    """The last run's manifest, or None if there is none or it cannot be read."""
    manifest_path = last_run_manifest(output_dir)
    if manifest_path is None:
        return None
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return None
    return manifest if isinstance(manifest, dict) else None


def last_run_status(output_dir: Path) -> Optional[str]:
    """
    The ``status`` of the last run's manifest, or None.

    None when there is no manifest, it cannot be read, or it has no status.
    """
    manifest = _read_last_run_manifest(output_dir)
    status = manifest.get("status") if manifest else None
    return status if isinstance(status, str) else None


def last_run_notes(output_dir: Path) -> List[str]:
    """
    The ``notes`` of the last run's manifest, each on one line.

    The notes say why a run ended with an error (for example the database
    error of a file list query). Empty when there are none.
    """
    manifest = _read_last_run_manifest(output_dir)
    notes = manifest.get("notes") if manifest else None
    if not isinstance(notes, list):
        return []
    return [" ".join(note.split()) for note in notes if isinstance(note, str) and note.strip()]


def unusable_run_status(output_dir: Path) -> Optional[str]:
    """
    The status of the last run if its output must not be used, else None.

    Returns ``"error"`` or ``"cancelled"`` when the last run's manifest says
    so. Its output is not reused and not ingested; a new run extracts again.
    """
    status = last_run_status(output_dir)
    return status if status in NOT_REUSED_STATUSES else None


def has_reusable_output(extractor, output_dir: Path) -> bool:
    """
    Whether a new run may reuse the output of an earlier run.

    True when the extractor reports existing output
    (``has_existing_output()``) and the last run did not end with ``error``
    or ``cancelled``. Exceptions of ``has_existing_output()`` are passed on.
    """
    if not extractor.has_existing_output(output_dir):
        return False
    return unusable_run_status(output_dir) is None


@dataclass(frozen=True)
class CancelledMark:
    """
    What ``mark_run_cancelled`` did.

    ``action`` is one of:

    - ``"already_cancelled"``: the manifest said ``cancelled`` already; its
      status was left as it was;
    - ``"rewritten"``: the manifest said ``written_status`` (None: it had no
      status, or one that is not a text) and now says ``cancelled``;
    - ``"written"``: there was no ``manifest.json``; one was written;
    - ``"replaced_unreadable"``: the manifest could not be read; its bytes
      were kept as ``unreadable_copy`` and a new manifest was written.
    """

    path: Path
    action: str
    written_status: Optional[str] = None
    unreadable_copy: Optional[Path] = None


# Ending of the copy of a manifest that could not be read
UNREADABLE_SUFFIX = ".unreadable"


def _free_unreadable_name(manifest_path: Path) -> Path:
    """
    ``manifest.json.unreadable`` beside the manifest, or, if a file of that
    name is there already, the first free ``manifest.json.unreadable.<n>``:
    no file is overwritten.
    """
    candidate = manifest_path.with_name(manifest_path.name + UNREADABLE_SUFFIX)
    number = 1
    while candidate.exists() or candidate.is_symlink():
        candidate = manifest_path.with_name(f"{manifest_path.name}{UNREADABLE_SUFFIX}.{number}")
        number += 1
    return candidate


def mark_run_cancelled(
    output_dir: Path, note: str, *, extractor_name: str, run_id: str,
    error: Optional[str] = None,
) -> CancelledMark:
    """
    Make the manifest of the last run in ``output_dir`` say ``cancelled`` (#177).

    For a run that was cancelled while it ran: its output is then neither
    reused nor ingested, also when the extractor did not see the cancel and
    wrote another status, or wrote no ``manifest.json``. Call it only for a
    folder that holds nothing but the output of that run.

    - A manifest that says ``cancelled`` is left as it is (but for the note
      of ``error``).
    - A manifest with another status keeps everything else; ``status``
      becomes ``cancelled``, ``status_written_by_extractor`` holds the
      status it had (None: it had none), and ``note`` is added to ``notes``
      with that status.
    - Without a ``manifest.json``, a manifest with the extractor name, the
      run id, the status and the note is written to
      ``output_dir/manifest.json``.
    - A manifest that cannot be read or is not a JSON object is renamed to
      ``manifest.json.unreadable`` beside it (``manifest.json.unreadable.1``
      and so on if that name is taken), and such a manifest is written at
      its path; a note says under which name the unreadable one was kept.

    ``error``: the error the extractor ended with after the cancel; a note
    with it is added in each case.

    Returns a ``CancelledMark``. Raises ``OSError`` if the manifest cannot
    be written.
    """
    output_dir = Path(output_dir)
    manifest_path = last_run_manifest(output_dir)
    manifest: Optional[Dict[str, Any]] = None
    unreadable = False
    if manifest_path is not None:
        try:
            loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError):
            loaded = None
        manifest = loaded if isinstance(loaded, dict) else None
        unreadable = manifest is None
    else:
        manifest_path = output_dir / MANIFEST_NAME

    error_note = f"The extractor ended with an error after the cancel: {error}" if error else None
    unreadable_copy: Optional[Path] = None
    if manifest is None:
        notes = [note]
        if unreadable:
            # Renamed only after the new manifest was written to its
            # temporary file (below)
            unreadable_copy = _free_unreadable_name(manifest_path)
            notes.append(
                "The manifest written by the extractor could not be read; "
                f"it was kept as {unreadable_copy.name}"
            )
        manifest = {
            "extractor": extractor_name,
            "run_id": run_id,
            "status": "cancelled",
            "notes": notes,
        }
        mark = CancelledMark(
            manifest_path,
            "replaced_unreadable" if unreadable else "written",
            unreadable_copy=unreadable_copy,
        )
    else:
        notes = manifest.get("notes")
        if not isinstance(notes, list):
            notes = [] if notes is None else [notes]
        manifest["notes"] = notes
        if manifest.get("status") == "cancelled":
            mark = CancelledMark(manifest_path, "already_cancelled", written_status="cancelled")
            if error_note is None:
                return mark
        else:
            written = manifest.get("status")
            notes.append(f"{note} (status written by the extractor: {written!r})")
            manifest["status"] = "cancelled"
            manifest["status_written_by_extractor"] = written
            mark = CancelledMark(
                manifest_path, "rewritten",
                written_status=written if isinstance(written, str) else None,
            )
    if error_note is not None:
        manifest["notes"].append(error_note)

    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = manifest_path.with_name(manifest_path.name + ".cancelled.tmp")
    renamed = False
    try:
        temp_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        if unreadable_copy is not None:
            os.replace(manifest_path, unreadable_copy)
            renamed = True
        os.replace(temp_path, manifest_path)
    except OSError:
        try:
            if renamed and not manifest_path.exists():
                # Put the unreadable manifest back where it was
                os.replace(unreadable_copy, manifest_path)
            temp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return mark


# Longest text of the manifest notes in a message
_NOTES_MAX_CHARS = 500


def unusable_output_message(display_name: str, status: str, notes: Sequence[str] = ()) -> str:
    """
    Why the output of a run is not ingested, for the user.

    ``notes`` are the notes of the run's manifest (``last_run_notes``); they
    are added as the reason, shortened to a few hundred characters, after a
    blank line: a message box takes only its first line into account when it
    decides whether the text is rich text, so a tag in a note is shown as is.
    """
    message = (
        f"The last extraction of {display_name} ended with status '{status}'. "
        "Run the extraction again."
    )
    reason = "; ".join(notes)
    if len(reason) > _NOTES_MAX_CHARS:
        reason = reason[:_NOTES_MAX_CHARS - 3] + "..."
    return f"{message}\n\nReason: {reason}" if reason else message


def not_reused_message(output_dir: Path) -> Optional[str]:
    """
    Start of the log line that says the output of the last run is not reused.

    Names the status, the run id and the number of files of the last run's
    manifest, so that the deletion of the output can be matched with that
    run's records (process_log, statistics). Read it before the output is
    deleted. None when the output is not that of an error or cancelled run.

    Example: ``Output of the last run was not reused (status: cancelled,
    run_id: 20261201_090000_ab12cd34, 3 files)``
    """
    manifest = _read_last_run_manifest(output_dir)
    status = manifest.get("status") if manifest else None
    if not isinstance(status, str) or status not in NOT_REUSED_STATUSES:
        return None
    details = [f"status: {status}"]
    run_id = manifest.get("run_id")
    if isinstance(run_id, str) and run_id:
        details.append(f"run_id: {' '.join(run_id.split())}")
    files = manifest.get("files")
    if isinstance(files, list):
        details.append(f"{len(files)} file{'' if len(files) == 1 else 's'}")
    return f"Output of the last run was not reused ({', '.join(details)})"
