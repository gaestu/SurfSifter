"""
Chromium Extensions script extraction functions.

This module handles extraction of JavaScript files from extension directories,
including background scripts, service workers, and content scripts.

Extracted from extractor.py
"""
from __future__ import annotations

import hashlib
import os
import re
import stat
from pathlib import Path, PurePosixPath
from typing import (
    Any, Callable, Dict, List, NamedTuple, Optional, Sequence, Set, Tuple, TYPE_CHECKING,
)

from ...._shared.file_list_discovery import LISTED, LISTED_DELETED
from ...._shared.listed_file_copy import remove_partial_output
from ...._shared.listed_file_read import read_listed_file
from ...._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from ._output_names import claim_name, extension_folder_stem, name_key
from ._schemas import PATH_SEPARATOR
from core.logging import get_logger

if TYPE_CHECKING:
    from ....callbacks import ExtractorCallbacks

LOGGER = get_logger("extractors.browser.chromium.extensions.scripts")


# Looks up evidence paths in the file list of the extension's partition:
# path -> LISTED or LISTED_DELETED, a path without a row is left out. Raises
# on a database error (see ``listed_file_states``).
FileListLookup = Callable[[Sequence[str]], Dict[str, str]]

# Identity of a file: (st_dev, st_ino)
FileIdentity = Tuple[int, int]

# Run log: at most this many paths of missing scripts in the line of an
# extension; the run's manifest.json has all of them
MISSING_PATHS_IN_LOG = 5


def extract_extension_scripts(
    evidence_fs,
    ext_info: Dict[str, Any],
    ext_output_dir: Path,
    callbacks: "ExtractorCallbacks",
    refused: Optional[List[str]] = None,
    failed: Optional[List[Dict[str, Any]]] = None,
    missing: Optional[List[Dict[str, Any]]] = None,
    file_list_lookup: Optional[FileListLookup] = None,
) -> List[Dict[str, Any]]:
    """
    Extract JavaScript files referenced in extension manifest.

    Extracts:
    - background.service_worker (Manifest V3)
    - background.scripts[] (Manifest V2)
    - content_scripts[].js[] (all versions)
    - web_accessible_resources/*.js

    Each script the manifest names that was tried ends up in exactly one
    place: the returned list, ``refused``, ``failed`` or ``missing`` (#135).
    After a cancel, the scripts that were not tried yet are in none of them.

    A script that cannot be read is checked: if ``stat()`` finds it as a
    file, or the file list has a row of it that is not deleted, it is on the
    evidence and goes to ``failed``; otherwise it was not found on the
    evidence and goes to ``missing``. A failed file list lookup, or none
    given, makes the scripts that it had to decide failed: they cannot be
    shown to be absent. A script whose copy cannot be written goes to
    ``failed``; a copy that this call created is removed, and only if that
    fails is it named in the entry. A copy never writes over a file that this
    call created; a regular file left by an earlier run into the same folder
    is replaced (see ``_open_new_copy``). Any other error with a script makes it a
    failed copy too, so that no copy is left without a record.

    ``refused``, ``failed`` and ``missing`` get their entries as the scripts
    are handled, so a caller that catches an exception still has them.

    Args:
        evidence_fs: Evidence filesystem interface
        ext_info: Extension info dict with manifest data
        ext_output_dir: Output directory for this extension
        callbacks: Extractor callbacks for progress/logging
        refused: If given, the evidence paths of scripts that were not copied
            because their output path would leave ``ext_output_dir`` or is
            not a valid path are added to it
        failed: If given, scripts that are on the evidence but could not be
            read or copied are added to it: ``relative_path``,
            ``source_path``, ``type``, ``error``, and ``local_path`` for a
            partly written copy that could not be removed
        missing: If given, scripts that were not found on the evidence
            (could not be read and are not in the file list) are added to
            it: ``relative_path``, ``source_path``, ``partition_index``,
            ``type``, ``listed_as_deleted``, ``error`` (of the read)
        file_list_lookup: Looks up evidence paths in the file list of the
            extension's partition; called at most once

    Returns:
        List of extracted script metadata dicts
    """
    extracted = []
    failed_scripts: List[Dict[str, Any]] = failed if failed is not None else []
    missing_scripts: List[Dict[str, Any]] = missing if missing is not None else []
    # Scripts whose read failed and that stat() did not find:
    # (path in the manifest, evidence path, read error)
    unresolved: List[Tuple[str, str, str]] = []

    # Get extension base directory from manifest path
    source_path = ext_info["source_path"]
    ext_base_dir = PATH_SEPARATOR.join(source_path.split(PATH_SEPARATOR)[:-1])

    # Collect all script paths from manifest
    script_paths = _collect_script_paths(ext_info)

    # Output paths used in this extension folder; the manifest copy is there
    used_dests = {name_key("manifest.json")}
    # Files this call created in the extension folder, and the manifest copy:
    # never written over or removed by another script (see _open_new_copy)
    written: Set[FileIdentity] = set()
    manifest_identity = _path_identity(ext_info.get("file_path"))
    if manifest_identity is not None:
        written.add(manifest_identity)

    # Extract each script file
    for script_rel_path in sorted(script_paths):
        if callbacks.is_cancelled():
            break

        dest_rel = _script_dest_rel(ext_output_dir, script_rel_path)
        if dest_rel is None:
            # The manifest names a path outside the extension folder (#115)
            LOGGER.warning("Script path leaves the extension output folder; not copied")
            if refused is not None:
                refused.append(f"{ext_base_dir}{PATH_SEPARATOR}{script_rel_path}")
            continue

        script_full_path = f"{ext_base_dir}{PATH_SEPARATOR}{_in_extension(script_rel_path)}"
        # The copy this script wrote, while it has no entry yet
        created: Optional[Path] = None
        try:
            try:
                # A path the manifest names, without a file list row: read
                # by its path (#227)
                script_read = read_listed_file(evidence_fs, script_full_path)
                script_content = script_read.content
            except Exception as exc:  # noqa: BLE001 - every failure is recorded (#135)
                if _found_by_stat(evidence_fs, script_full_path):
                    failed_scripts.append(
                        _failed_script(script_rel_path, script_full_path, str(exc), ext_info)
                    )
                else:
                    unresolved.append((script_rel_path, script_full_path, str(exc)))
                continue

            # The name is claimed only for a script that was read, so a
            # script that is not there does not take a name (#135)
            script_dest = ext_output_dir / claim_name(
                (dest_rel.parent / dest_rel.stem).as_posix(), used_dests, dest_rel.suffix
            )
            write_failure = _write_copy(script_dest, script_content, written)
            if write_failure is not None:
                failed_scripts.append(
                    _failed_script(script_rel_path, script_full_path, write_failure.error,
                                   ext_info, local_path=write_failure.left_path)
                )
                continue
            created = script_dest

            extracted.append({
                "relative_path": script_rel_path,
                "local_path": str(script_dest),
                "source_path": script_full_path,
                "size_bytes": len(script_content),
                "md5": hashlib.md5(script_content).hexdigest(),
                "sha256": hashlib.sha256(script_content).hexdigest(),
                "type": classify_script_type(script_rel_path, ext_info),
                **script_read.record(),
            })
            created = None
            LOGGER.debug("Extracted script: %s (%d bytes)", script_rel_path, len(script_content))
        except Exception as exc:  # noqa: BLE001 - no copy without a record (#135)
            LOGGER.warning(
                "Script %s of %s could not be processed",
                log_safe(script_rel_path, EVIDENCE_TEXT_LIMIT),
                log_safe(ext_info.get("name", "unknown")),
                exc_info=True,
            )
            error = f"the script could not be processed: {exc}"
            left_path = None
            if created is not None and not remove_partial_output(created):
                left_path = _left_file(created)
                if left_path is not None:
                    error += "; the copy could not be removed"
            failed_scripts.append(
                _failed_script(script_rel_path, script_full_path, error, ext_info,
                               local_path=left_path)
            )

    if unresolved:
        _classify_unresolved(
            unresolved, ext_info, file_list_lookup, failed_scripts, missing_scripts
        )

    if extracted:
        # The name comes from the manifest on the evidence (#135)
        callbacks.on_log(
            f"Extracted {len(extracted)} script(s) for {log_safe(ext_info.get('name', 'unknown'))}",
            "info",
        )

    return extracted


def missing_scripts_log_line(
    ext_info: Dict[str, Any], missing: Sequence[Dict[str, Any]]
) -> str:
    """
    Run log line for the scripts of an extension that were not found on the
    evidence.

    One line per extension, also for hundreds of scripts: the number, at most
    MISSING_PATHS_IN_LOG paths, and where all of them are. Name, id and paths
    come from the evidence and are escaped (#135).
    """
    shown = [str(entry.get("relative_path")) for entry in missing[:MISSING_PATHS_IN_LOG]]
    more = len(missing) - len(shown)
    paths = log_safe(", ".join(shown), EVIDENCE_TEXT_LIMIT)
    if more:
        paths += f" and {more} more"
    return (
        f"{len(missing)} script(s) named in the manifest of "
        f"{log_safe(ext_info.get('name', 'unknown'))} "
        f"({log_safe(ext_info.get('extension_id', 'unknown'))}, "
        f"partition {ext_info.get('partition_index')}) were not found on the evidence "
        f"(could not be read and are not in the file list): {paths}; "
        "see missing_scripts under extensions in the run's manifest.json"
    )


def _found_by_stat(evidence_fs, path: str) -> bool:
    """
    True if ``stat()`` shows that a file that could not be read is there.

    ``FileNotFoundError`` does not prove that it is absent: ``PyEwfTskFS``
    raises it for every path it cannot open. Any other error counts as found:
    the file cannot be shown to be absent. A folder at the path is not the
    script file, so it counts as not found.
    """
    try:
        result = evidence_fs.stat(path)
    except FileNotFoundError:
        return False
    except Exception:  # noqa: BLE001 - see docstring
        return True
    return getattr(result, "is_dir", False) is not True


def _classify_unresolved(
    unresolved: Sequence[Tuple[str, str, str]],
    ext_info: Dict[str, Any],
    file_list_lookup: Optional[FileListLookup],
    failed_scripts: List[Dict[str, Any]],
    missing_scripts: List[Dict[str, Any]],
) -> None:
    """Decide with the file list whether scripts that could not be read are
    on the evidence (failed copy) or were not found (missing)."""
    lookup_error: Optional[str] = None
    states: Dict[str, str] = {}
    if file_list_lookup is None:
        lookup_error = "the file list could not be checked"
    else:
        try:
            states = file_list_lookup([full_path for _, full_path, _ in unresolved])
        except Exception as exc:  # noqa: BLE001 - recorded with each script
            lookup_error = f"the file list could not be checked: {exc}"

    for rel_path, full_path, read_error in unresolved:
        if lookup_error is not None:
            failed_scripts.append(
                _failed_script(rel_path, full_path, f"{read_error}; {lookup_error}", ext_info)
            )
            continue
        state = states.get(full_path)
        if state == LISTED:
            # The name is on the disk, but the file cannot be opened
            failed_scripts.append(_failed_script(rel_path, full_path, read_error, ext_info))
            continue
        missing_scripts.append({
            "relative_path": rel_path,
            "source_path": full_path,
            "partition_index": ext_info.get("partition_index"),
            "type": classify_script_type(rel_path, ext_info),
            "listed_as_deleted": state == LISTED_DELETED,
            "error": read_error,
        })


def _failed_script(
    rel_path: str,
    full_path: str,
    error: str,
    ext_info: Dict[str, Any],
    local_path: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Entry of a script that is on the evidence but was not copied.

    Args:
        rel_path: Path as the manifest gives it
        full_path: Evidence path
        error: Why it was not copied
        ext_info: Extension info dict (for the script type)
        local_path: A partly written copy of it that could not be removed
    """
    entry = {
        "relative_path": rel_path,
        "source_path": full_path,
        "type": classify_script_type(rel_path, ext_info),
        "error": error,
    }
    if local_path is not None:
        entry["local_path"] = local_path
    return entry


class _WriteFailure(NamedTuple):
    """A copy that could not be written."""

    error: str
    # A partly written copy that could not be removed, or None
    left_path: Optional[str]


def _left_file(path: Path) -> Optional[str]:
    """``path`` if a file is left there (never a folder or a link)."""
    try:
        if path.is_file() and not path.is_symlink():
            return str(path)
    except OSError:
        pass
    return None


def _path_identity(path: Any) -> Optional[FileIdentity]:
    """Identity of the regular file at ``path`` (a link is not followed), or
    None."""
    if not path:
        return None
    try:
        info = os.lstat(path)
    except (OSError, ValueError, TypeError):
        return None
    if not stat.S_ISREG(info.st_mode):
        return None
    return (info.st_dev, info.st_ino)


def _open_new_copy(dest: Path, written: Set[FileIdentity]):
    """
    Create the copy file at ``dest`` for writing.

    A file that is there already is replaced only if it is a regular file
    (not a link) that this extension's copies did not create: a leftover of
    an earlier run into the same output folder, for example after a run that
    was stopped before its manifest.json was written. That file is no record
    of this run, and the new copy of the same evidence file takes its place,
    as before #135. A file that this run created at ``dest`` is the copy of
    another script (or the extension's manifest.json): two script paths that
    lead to the same file, for example on a file system that treats two
    spellings as one name. It is never written over, and the second script
    is a failed copy. The check uses the identity of the file (device and
    inode), not the path text: two different paths can name one file.
    Folders, links and anything else are never touched.

    Raises ``FileExistsError`` (or another ``OSError``) if no file was
    created.
    """
    try:
        return open(dest, "xb")
    except FileExistsError:
        identity = _path_identity(dest)
        if identity is None or identity in written:
            raise
    dest.unlink()
    return open(dest, "xb")


def _write_copy(
    dest: Path, content: bytes, written: Set[FileIdentity]
) -> Optional[_WriteFailure]:
    """
    Write the copy of a script to a new file.

    Returns None if it was written. ``written`` holds the identities of the
    files that this extension's copies created; the new file is added. An
    output path that is taken already is a failure and nothing there is
    touched, except a regular file left by an earlier run, which is replaced
    (see ``_open_new_copy``). Only a file that this call created is removed
    after a failed write; if that fails, the failure names it (#135).
    """
    try:
        dest.parent.mkdir(parents=True, exist_ok=True)
        handle = _open_new_copy(dest, written)
    except Exception as exc:  # noqa: BLE001 - nothing was created at dest
        return _WriteFailure(f"the copy could not be written: {exc}", None)
    try:
        with handle:
            # Recorded before the write: a partly written copy that cannot be
            # removed is still this run's file
            info = os.fstat(handle.fileno())
            written.add((info.st_dev, info.st_ino))
            handle.write(content)
    except BaseException as exc:
        removed = remove_partial_output(dest)
        if not isinstance(exc, Exception):
            raise
        error = f"the copy could not be written: {exc}"
        left_path = None if removed else _left_file(dest)
        if left_path is not None:
            error += "; the partly written copy could not be removed"
        return _WriteFailure(error, left_path)
    return None


def _safe_rel_path(script_rel_path: str) -> str:
    """Replace characters that are not allowed in a file name."""
    return re.sub(r'[<>:"|?*]', '_', script_rel_path)


def _in_extension(script_rel_path: str) -> str:
    """Return a manifest script path relative to the extension folder.

    Chrome reads a path with a leading ``/`` relative to the extension folder.
    """
    return script_rel_path.lstrip("/\\")


def _script_dest_rel(ext_output_dir: Path, script_rel_path: str) -> Optional[PurePosixPath]:
    """Return the output path of a script relative to ``ext_output_dir``, or
    None if it is not inside ``ext_output_dir``.

    A path that cannot be resolved (for example with a NUL character) is not
    inside. The caller claims the name with ``claim_name`` once the script is
    read: two script paths that give the same output file (a replaced
    character, or case on Windows and macOS) do not overwrite each other, a
    later one gets a numbered name (#115).
    """
    rel_path = _in_extension(script_rel_path) if isinstance(script_rel_path, str) else ""
    if not rel_path:
        return None
    try:
        base = ext_output_dir.resolve()
        resolved = (ext_output_dir / _safe_rel_path(rel_path)).resolve()
    except (ValueError, OSError):
        return None
    if resolved == base or not resolved.is_relative_to(base):
        return None

    return PurePosixPath(resolved.relative_to(base).as_posix())


def _collect_script_paths(ext_info: Dict[str, Any]) -> set:
    """
    Collect all script paths from extension manifest.

    Args:
        ext_info: Extension info dict with manifest data

    Returns:
        Set of relative script paths
    """
    script_paths: list = []

    # Manifest V3: background.service_worker
    background = ext_info.get("background") or {}
    if isinstance(background, dict):
        service_worker = background.get("service_worker")
        if service_worker:
            script_paths.append(service_worker)

        # Manifest V2: background.scripts[]
        bg_scripts = background.get("scripts", [])
        if isinstance(bg_scripts, list):
            script_paths.extend(bg_scripts)

    # Content scripts (all versions)
    content_scripts = ext_info.get("content_scripts") or []
    if isinstance(content_scripts, list):
        for cs in content_scripts:
            if isinstance(cs, dict):
                js_files = cs.get("js", [])
                if isinstance(js_files, list):
                    script_paths.extend(js_files)

    # Web accessible resources (V2 and V3 formats)
    war = ext_info.get("web_accessible_resources") or []
    if isinstance(war, list):
        for resource in war:
            if isinstance(resource, dict):
                # V3 format: {"resources": [...], "matches": [...]}
                resources = resource.get("resources", [])
                for r in resources if isinstance(resources, list) else []:
                    if isinstance(r, str) and r.endswith('.js'):
                        script_paths.append(r)
            elif isinstance(resource, str) and resource.endswith('.js'):
                # V2 format: simple string list
                script_paths.append(resource)

    # Only text entries are paths; a manifest can hold other values (#115)
    return {path for path in script_paths if isinstance(path, str) and path}


def classify_script_type(script_path: str, ext_info: Dict[str, Any]) -> str:
    """
    Classify a script by its role in the extension.

    The manifest comes from the evidence: values of an unexpected type are
    ignored, as in ``_collect_script_paths`` (#135).

    Args:
        script_path: Relative path to script
        ext_info: Extension info dict with manifest data

    Returns:
        Script type: "service_worker", "background_script", "content_script", or "resource"
    """
    background = ext_info.get("background") or {}

    # Check if it's the service worker
    if isinstance(background, dict):
        if script_path == background.get("service_worker"):
            return "service_worker"
        bg_scripts = background.get("scripts")
        if isinstance(bg_scripts, list) and script_path in bg_scripts:
            return "background_script"

    # Check if it's a content script
    content_scripts = ext_info.get("content_scripts") or []
    if isinstance(content_scripts, list):
        for cs in content_scripts:
            js_files = cs.get("js") if isinstance(cs, dict) else None
            if isinstance(js_files, list) and script_path in js_files:
                return "content_script"

    return "resource"


def extract_extension_manifest(
    evidence_fs,
    ext_info: Dict[str, Any],
    output_dir: Path,
    used_output_names: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """
    Copy extension manifest.json to workspace with hash calculation.

    Args:
        evidence_fs: Evidence filesystem interface (partition of the extension)
        ext_info: Extension info dict, with ``partition_index``
        output_dir: Base output directory
        used_output_names: Output names already used in this run; the name
            of the extension folder is added

    Returns:
        Updated ext_info dict with file_path, md5, sha256, file_size_bytes
        and how the manifest was read (``read_by``, ``stored_as``)
    """
    source_path = ext_info["source_path"]
    browser = ext_info["browser"]
    ext_id = ext_info["extension_id"]
    profile = ext_info.get("profile") or "Default"

    # Extension subdirectory for all files. The name holds the partition and
    # the manifest path, so the same extension on another partition or of
    # another user with the same profile name gets its own folder (#115)
    stem = extension_folder_stem(
        browser, profile, ext_info.get("partition_index"), source_path,
        ext_id, ext_info.get("version"),
    )
    ext_output_dir = output_dir / claim_name(stem, used_output_names)
    ext_output_dir.mkdir(parents=True, exist_ok=True)

    # Copy manifest.json
    manifest_dest = ext_output_dir / "manifest.json"

    # Found by a search of the partition, not by a file list row: read by
    # its path (#227)
    read = read_listed_file(evidence_fs, source_path)
    content = read.content
    manifest_dest.write_bytes(content)

    # Calculate hashes for manifest
    md5 = hashlib.md5(content).hexdigest()
    sha256 = hashlib.sha256(content).hexdigest()

    ext_info["file_path"] = str(manifest_dest)
    ext_info["md5"] = md5
    ext_info["sha256"] = sha256
    ext_info["file_size_bytes"] = len(content)
    ext_info.update(read.record())
    ext_info["_output_dir"] = ext_output_dir  # For script extraction

    return ext_info
