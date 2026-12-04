"""
Whether the output of an earlier extraction run can be used (issue #96).

A run that ended with ``error`` or ``cancelled`` did not extract what it was
asked to extract. Its output is not reused by **Run All** or the case-wide
run, **Run Extraction** replaces it without asking, and it is not ingested.
Every other ending (``ok``, ``partial``, ``skipped``, no status) keeps the
behaviour it had: the output is reused and can be ingested.

The rule lives here, not in the extractors: callers combine the extractor's
``has_existing_output()`` with the status of the run's manifest.

Usage:
    from extractors._shared.output_reuse import has_reusable_output, unusable_run_status

    if has_reusable_output(extractor, output_dir):
        ...  # reuse
    elif unusable_run_status(output_dir):
        ...  # the last run ended with error / cancelled: extract again
"""
from __future__ import annotations

import json
import re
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
