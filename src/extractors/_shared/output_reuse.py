"""
Whether the output of an earlier extraction run can be used (issue #96).

A run that ended with ``error`` or ``cancelled`` did not extract what it was
asked to extract. Its output is not reused by **Run All** or the case-wide
run, **Run Extraction** replaces it without asking, and it is not ingested.
Every other ending (``ok``, ``partial``, ``skipped``, no status) keeps the
behaviour it had: the output can be ingested, and **Run All** and the
case-wide run reuse it unless ``output_reuse_decision`` gives another reason.

A ``manifest.json`` that cannot be read or is not a JSON object has no
status for ``last_run_status``, ``unusable_run_status`` and
``has_reusable_output`` (**Run Extraction**, the unattended run of the
Extraction tab and **Ingest Results** keep their rule). For
``output_reuse_decision`` it is a reason of its own: **Run All** and the
case-wide run do not reuse such output (#214).

The rule lives here, not in the extractors: callers combine the extractor's
``has_existing_output()`` with the status of the run's manifest.
``output_reuse_decision`` is the check of **Run All** and the case-wide run:
it finds the manifest of the last run also in a run folder (#191) and says
why output is not reused. ``mark_run_cancelled`` gives the manifest of a run
that **Run All** or the case-wide run cancelled while it ran the status
``cancelled`` (#177).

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
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .run_id import is_run_id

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
            (
                path for path in output_dir.glob(f"*/{MANIFEST_NAME}")
                if _RUN_FOLDER_NAME.match(path.parent.name) and path.is_file()
            ),
            key=lambda path: run_folder_sort_key(path.parent.name),
        )
    except OSError:
        return None
    return run_manifests[-1] if run_manifests else None


def run_folder_sort_key(name: str) -> Tuple[str, str]:
    """
    The sort key of a run folder: its time without the separator, then the
    name. A folder named by an older id (``20261201_090000``) and one named
    by a newer id (``20261201T100000_...``, #168) sort by their time.
    Every choice of the last run folder uses it.
    """
    return name[:8] + name[9:15], name


def run_manifests_by_time(output_dir: Path) -> List[Path]:
    """
    The ``manifest.json`` files in the subfolders of ``output_dir``, the
    last run last: sorted by ``run_folder_sort_key`` of their folder (#168).
    Every extractor with run folders takes its last run from here.
    """
    return sorted(
        Path(output_dir).glob(f"*/{MANIFEST_NAME}"),
        key=lambda path: run_folder_sort_key(path.parent.name),
    )


def manifest_run_id(output_dir: Path) -> Optional[str]:
    """
    The ``run_id`` of the last run's manifest, or None (issue #168).

    None when there is no manifest, it cannot be read, it is not a JSON
    object, or its run id is not a text in the form of a run id. An
    ingestion belongs to the run whose output it reads: its ``process_log``
    row and its rows take this id.
    """
    manifest = _read_last_run_manifest(output_dir)
    run_id = manifest.get("run_id") if manifest else None
    return run_id if is_run_id(run_id) else None


def _load_manifest(manifest_path: Path) -> Tuple[Any, Optional[BaseException]]:
    """
    The JSON value in ``manifest_path`` and None, or None and the error with
    which reading or parsing it failed (``OSError``, ``ValueError`` such as a
    ``JSONDecodeError`` or ``UnicodeDecodeError``, ``RecursionError``).
    """
    try:
        return json.loads(manifest_path.read_text(encoding="utf-8")), None
    except (OSError, ValueError, RecursionError) as exc:
        return None, exc


def _read_last_run_manifest(output_dir: Path) -> Optional[Dict[str, Any]]:
    """
    The last run's manifest, or None if there is none, it cannot be read, or
    it is not a JSON object.
    """
    manifest_path = last_run_manifest(output_dir)
    if manifest_path is None:
        return None
    manifest, error = _load_manifest(manifest_path)
    if error is not None:
        return None
    return manifest if isinstance(manifest, dict) else None


def last_run_status(output_dir: Path) -> Optional[str]:
    """
    The ``status`` of the last run's manifest, or None.

    None when there is no manifest, it cannot be read, it is not a JSON
    object, or it has no status (a status that is not a text counts as
    none).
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
    or ``cancelled``. A manifest that cannot be read or is not a JSON object
    counts here as one without a status, so it does not make this False
    (``output_reuse_decision`` gives it a reason of its own, #214).
    Exceptions of ``has_existing_output()`` are passed on.
    """
    if not extractor.has_existing_output(output_dir):
        return False
    return unusable_run_status(output_dir) is None


@dataclass(frozen=True)
class ReuseDecision:
    """
    Whether **Run All** or the case-wide run reuses the output of an earlier
    run (``output_reuse_decision``).

    ``reason``: the start of the log line that says why the output is not
    reused (None when it is reused). ``level``: the level of that line in the
    evidence log.
    """

    reuse: bool
    reason: Optional[str] = None
    level: str = "warning"


def _not_reused(detail: str) -> str:
    return f"Output of the last run was not reused ({detail})"


def _one_line(text: str) -> str:
    return " ".join(str(text).split())


def _error_text(error: BaseException) -> str:
    """The type and the text of ``error`` on one line."""
    text = _one_line(str(error))
    return f"{type(error).__name__}: {text}" if text else type(error).__name__


def _json_kind(value: Any) -> str:
    """
    What a JSON value that is not an object is, for the log (``json.loads``
    gives a list, str, bool, int, float or None for it).
    """
    if isinstance(value, list):
        return "a JSON array"
    if isinstance(value, str):
        return "a JSON string"
    if isinstance(value, bool):
        return "a JSON boolean"
    if isinstance(value, (int, float)):
        return "a JSON number"
    return "JSON null"


def _read_decision_manifest(
    output_dir: Path, manifest_path: Path
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """
    The manifest of the last run and None, or None and why it cannot be used
    (#214).

    It cannot be used when it could not be read (reading the file or parsing
    its JSON failed) or when it is JSON but not a JSON object. The line names
    the file (``manifest.json`` or ``<run folder>/manifest.json``). The file
    is read once; ``output_reuse_decision`` takes the status from the
    manifest returned here.
    """
    if manifest_path.parent == output_dir:
        name = MANIFEST_NAME
    else:
        name = f"{_one_line(manifest_path.parent.name)}/{MANIFEST_NAME}"
    manifest, error = _load_manifest(manifest_path)
    if error is not None:
        return None, _not_reused(
            f"the {MANIFEST_NAME} of the last run could not be read: {name}, {_error_text(error)}"
        )
    if not isinstance(manifest, dict):
        return None, _not_reused(
            f"the {MANIFEST_NAME} of the last run is not a JSON object: "
            f"{name} holds {_json_kind(manifest)}"
        )
    return manifest, None


def _run_folder_manifests(output_dir: Path) -> List[Path]:
    """The ``manifest.json`` files of the run folders, the last run last."""
    return [
        path for path in run_manifests_by_time(output_dir)
        if _RUN_FOLDER_NAME.match(path.parent.name) and path.is_file()
    ]


def _other_last_run(output_dir: Path, manifest_path: Path) -> Optional[str]:
    """
    Why ``manifest_path`` may not be the manifest of the last run, or None.

    - A manifest directly in the output folder, and a run folder that holds
      a manifest too: either may be the last run's.
    - A run folder whose name sorts after that of ``manifest_path`` (a
      later run) that holds no ``manifest.json``: it may be a run that ended
      before it wrote one.
    - A ``manifest.json`` in another subfolder whose name sorts after the
      run folder: the extractors with run folders take the manifest of the
      subfolder whose name sorts last.
    """
    if manifest_path.parent == output_dir:
        run_manifests = _run_folder_manifests(output_dir)
        if run_manifests:
            other = run_manifests[-1]
            return _not_reused(
                "more than one manifest.json may be the last run's: "
                f"{MANIFEST_NAME} and {_one_line(other.parent.name)}/{MANIFEST_NAME}"
            )
        return None

    run_folder = manifest_path.parent.name
    later_runs = sorted(
        (
            entry.name for entry in output_dir.iterdir()
            if _RUN_FOLDER_NAME.match(entry.name)
            and run_folder_sort_key(entry.name) > run_folder_sort_key(run_folder)
            and entry.is_dir()
        ),
        key=run_folder_sort_key,
    )
    if later_runs:
        return _not_reused(
            f"the folder named by a run id that sorts last, {_one_line(later_runs[-1])}, "
            f"has no {MANIFEST_NAME}"
        )
    all_manifests = [path for path in run_manifests_by_time(output_dir) if path.is_file()]
    if all_manifests and all_manifests[-1] != manifest_path:
        return _not_reused(
            "more than one manifest.json may be the last run's: "
            f"{_one_line(run_folder)}/{MANIFEST_NAME} and "
            f"{_one_line(all_manifests[-1].parent.name)}/{MANIFEST_NAME}"
        )
    return None


def output_reuse_decision(extractor, output_dir: Path) -> ReuseDecision:
    """
    Whether **Run All** or the case-wide run reuses the output in
    ``output_dir`` (issue #191).

    The output is reused when all of these hold:

    - a manifest of a run is found (``last_run_manifest``: in the output
      folder, or else in the folder named by a run id that sorts last among
      those that have one);
    - that manifest can be read and is a JSON object (#214): a manifest whose
      file cannot be read or whose JSON cannot be parsed, and one that is
      JSON but not an object, are each a reason of their own, and not taken
      for a manifest without a status;
    - that run did not end with ``error`` or ``cancelled`` (#96);
    - it can be taken as the last run (``_other_last_run``): no folder named
      by a run id that sorts after it and has no ``manifest.json``, and no
      other ``manifest.json`` that may be the last run's;
    - the extractor reports existing output (``has_existing_output()``).

    Otherwise ``reason`` says which of these did not hold. Exceptions of
    ``has_existing_output()`` are passed on, and so is an ``OSError`` of
    ``Path.iterdir()`` and ``Path.is_file()`` in ``_other_last_run`` (for
    example of a subfolder that can be listed but not entered) and of
    ``Path.is_file()`` for the manifest in the output folder (an output
    folder that cannot be entered). ``last_run_manifest`` counts an
    ``OSError`` while it looks in the run folders as no manifest.
    ``Path.glob()`` passes no ``PermissionError`` on (Python 3.12): a folder
    that can be entered but not listed counts as one without a manifest, and
    when the output folder has a manifest of its own, its run folders are not
    looked at.
    """
    output_dir = Path(output_dir)
    manifest_path = last_run_manifest(output_dir)
    if manifest_path is None:
        return ReuseDecision(False, _not_reused(f"no {MANIFEST_NAME} of a run was found"))
    manifest, damaged = _read_decision_manifest(output_dir, manifest_path)
    if damaged:
        return ReuseDecision(False, damaged)
    unusable = _status_message(manifest)
    if unusable:
        return ReuseDecision(False, unusable)
    other = _other_last_run(output_dir, manifest_path)
    if other:
        return ReuseDecision(False, other)
    if not extractor.has_existing_output(output_dir):
        return ReuseDecision(
            False, _not_reused("the extractor reports no output it can reuse"), level="info"
        )
    return ReuseDecision(True)


def check_failed_message(error: BaseException) -> str:
    """Start of the log line when the check of ``output_reuse_decision`` failed."""
    return _not_reused(f"the check of the output failed: {_error_text(error)}")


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
      were kept as ``unreadable_copy`` and a new manifest was written;
    - ``"other_run"``: the manifest names another run (``expected_run_id``);
      it was left as it is (``written_status``: its status), #190.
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
    error: Optional[str] = None, expected_run_id: Optional[str] = None,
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

    ``expected_run_id``: for a folder that may still hold the manifest of an
    earlier run (the run from an extractor's own button does not always
    empty it, #190). A manifest whose ``run_id`` is a text other than this
    one is the record of another run: it is left as it is, nothing is
    written, and the mark says ``other_run``.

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
        if (
            expected_run_id is not None
            and manifest is not None
            and isinstance(manifest.get("run_id"), str)
            and manifest["run_id"] != expected_run_id
        ):
            written = manifest.get("status")
            return CancelledMark(
                manifest_path, "other_run",
                written_status=written if isinstance(written, str) else None,
            )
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


def write_error_manifest(
    output_dir: Path, note: str, *, extractor_name: str, run_id: str,
) -> Path:
    """
    Write ``output_dir/manifest.json`` that says ``error`` (#190).

    For an extractor that writes no manifest of its own (bulk_extractor),
    after a run that failed: the output it left is incomplete, so it is
    neither reused nor ingested, and the next run deletes it. The manifest
    has the extractor name, the run id, the status and ``note``. It is
    written to a temporary file first, so a manifest is never left half
    written. Returns its path; raises ``OSError`` if it cannot be written.
    """
    manifest_path = Path(output_dir) / MANIFEST_NAME
    manifest = {
        "extractor": extractor_name,
        "run_id": run_id,
        "status": "error",
        "notes": [note],
    }
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = manifest_path.with_name(manifest_path.name + ".error.tmp")
    try:
        temp_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        os.replace(temp_path, manifest_path)
    except OSError:
        try:
            temp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return manifest_path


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
    return _status_message(_read_last_run_manifest(output_dir))


def _status_message(manifest: Optional[Dict[str, Any]]) -> Optional[str]:
    """``not_reused_message`` for a manifest that was read already (None: none)."""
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
