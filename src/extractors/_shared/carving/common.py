"""
Shared utilities for image carving extractors.

This module provides common functionality for:
- Image verification
- File summarization
- Manifest generation
- Path handling
- Run ID generation

Using these helpers allows extractors to remain independent modules while avoiding
code duplication.
"""

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from PIL import Image

from core.hashing import hash_file
from core.image_codecs import ensure_pillow_heif_registered
from core.manifest import validate_image_carving_manifest, ManifestValidationError
from core.logging import get_logger
from ..extracted_paths import stored_path

LOGGER = get_logger("extractors._shared.carving.common")


def verify_image(path: Path) -> Tuple[Optional[bool], Optional[str]]:
    """
    Verify image readability with Pillow (lightweight sanity check).

    Returns:
        Tuple[Optional[bool], Optional[str]]: (is_valid, error_message)
        - (True, None): Valid image
        - (False, error): Invalid image
        - (None, error): File missing
    """
    if not path.exists():
        return None, "file missing"
    try:
        ensure_pillow_heif_registered()
        with Image.open(path) as img:
            img.verify()
        return True, None
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


def get_evidence_context(evidence_fs) -> Dict[str, Any]:
    """
    Extract forensic context from evidence filesystem.

    Handles both PyEwfTskFS (image_handle) and MountedFS (root) attributes.
    """
    context: Dict[str, Any] = {}

    # Try to get E01 metadata
    if hasattr(evidence_fs, "image_handle"):
        try:
            context["image_type"] = "e01"
            # Add more E01 metadata if available
        except Exception:
            pass

    # Get mount point / root
    if hasattr(evidence_fs, "root"):
        context["mount_point"] = str(evidence_fs.root)
    elif hasattr(evidence_fs, "mount_point"):
        mount_point = getattr(evidence_fs, "mount_point", None)
        if isinstance(mount_point, (str, Path)):
            context["mount_point"] = str(mount_point)

    # Get EWF paths
    if hasattr(evidence_fs, "ewf_paths"):
        ewf_paths = getattr(evidence_fs, "ewf_paths", None)
        if isinstance(ewf_paths, (list, tuple)):
            context["ewf_paths"] = [str(p) for p in ewf_paths]

    return context


def summarize_carved_files(
    carved_files: List[Path],
    output_dir: Path,
    audit_index: Optional[Dict[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Build manifest entries and aggregate stats for carved files.

    Args:
        carved_files: List of paths to carved files
        output_dir: Root output directory (for relative paths)
        audit_index: Optional dictionary mapping filenames to audit info (offsets)

    Returns:
        Tuple[List[Dict], Dict]: (file_entries, stats_summary)
    """
    audit_index = audit_index or {}

    stats = {
        "carved_total": len(carved_files),
        "zero_byte": 0,
        "failed_validation": 0,
        "by_type": {},
    }
    entries: List[Dict[str, Any]] = []

    for carved_path in carved_files:
        rel_path = stored_path(carved_path, output_dir)
        size = carved_path.stat().st_size if carved_path.exists() else 0
        file_type = carved_path.suffix.lstrip(".").lower() or None
        stats["by_type"][file_type or "unknown"] = stats["by_type"].get(file_type or "unknown", 0) + 1

        file_warnings: List[str] = []
        file_errors: List[str] = []
        validated: Dict[str, Any] = {}

        if size == 0:
            validated["zero_byte"] = True
            file_warnings.append("zero-byte file")
            stats["zero_byte"] += 1

        try:
            md5 = hash_file(carved_path, alg="md5")
            sha256 = hash_file(carved_path, alg="sha256")
        except Exception as exc:
            md5 = None
            sha256 = None
            file_errors.append(f"hash_error: {exc}")

        pillow_ok, pillow_err = verify_image(carved_path)
        if pillow_ok is not None:
            validated["pillow_ok"] = pillow_ok
        if pillow_ok is False:
            stats["failed_validation"] += 1
            file_warnings.append("image verification failed")
            if pillow_err:
                file_errors.append(pillow_err)

        audit_entry = audit_index.get(carved_path.name)
        audit_offset = audit_entry.get("offset") if audit_entry else None

        file_entry: Dict[str, Any] = {
            "rel_path": rel_path,
            "size": size,
            "md5": md5,
            "sha256": sha256,
            "file_type": file_type,
            "offset": audit_offset,
            "warnings": file_warnings,
            "errors": file_errors,
            "validated": validated if validated else None,
        }
        # Clean up None values
        if file_entry["validated"] is None:
            del file_entry["validated"]

        entries.append(file_entry)

    return entries, stats


def create_manifest(
    extractor_name: str,
    tool_name: str,
    tool_version: Optional[str],
    tool_path: Optional[Path],
    command: List[str],
    run_id: str,
    start_time: datetime,
    end_time: datetime,
    input_info: Dict[str, Any],
    output_dir: Path,
    file_types: Dict[str, Any],
    carved_files: List[Path],
    returncode: int,
    stdout: str,
    stderr: str,
    audit_entries: Optional[List[Dict[str, Any]]] = None,
    tool_calls: Optional[List[Dict[str, Any]]] = None,
    notes: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    """
    Construct and validate a forensic manifest dictionary.

    ``tool_calls`` are the records of the run's external program calls
    (ewfmount, the carver, fusermount) with the ids of their process_log
    rows (#126); ``notes`` say why a row could not be written.

    Returns:
        Dict: The valid manifest data

    Raises:
        ManifestValidationError: If validation fails
    """
    # Summarize files
    audit_index = {entry["name"]: entry for entry in audit_entries} if audit_entries else {}
    carved_file_entries, stats = summarize_carved_files(carved_files, output_dir, audit_index)

    warnings: List[str] = []
    if returncode != 0:
        warnings.append(f"{tool_name} exited with code {returncode}")

    manifest_data: Dict[str, Any] = {
        "schema_version": "1.0.0",
        "run_id": run_id,
        "extractor": extractor_name,
        "tool": {
            "name": tool_name,
            "version": tool_version,
            "path": str(tool_path) if tool_path else None,
            "arguments": [str(part) for part in command],
        },
        "started_at": start_time.isoformat(),
        "completed_at": end_time.isoformat(),
        "input": input_info,
        # Relative to the output folder: the case folder can be moved (#174)
        "output": {
            "root": ".",
            "carved_dir": stored_path(output_dir / "carved", output_dir),
            "manifest_path": stored_path(output_dir / "manifest.json", output_dir),
        },
        "file_types": file_types,
        "stats": stats,
        "warnings": warnings,
        "notes": list(notes or []),
        "process": {
            "command": [str(part) for part in command],
            "returncode": returncode,
            "stdout": stdout,
            "stderr": stderr,
        },
        "carved_files": carved_file_entries,
    }

    if tool_calls:
        manifest_data["tool_calls"] = list(tool_calls)

    if audit_entries:
        manifest_data["audit"] = {"tool": tool_name, "entries": audit_entries}

    # Validate
    validate_image_carving_manifest(manifest_data)

    return manifest_data


# Written by the extraction of bulk_extractor and SwiftBeaver: the run id of
# the output (#168) and the record of the program call (#126)
EXTRACTION_INFO_NAME = "extraction_info.json"


def read_extraction_info(output_dir: Path) -> Dict[str, Any]:
    """``extraction_info.json`` of an output folder; {} when there is none
    or it cannot be read."""
    try:
        data = json.loads((output_dir / EXTRACTION_INFO_NAME).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        if not isinstance(exc, FileNotFoundError):
            LOGGER.warning("Failed to read %s: %s", EXTRACTION_INFO_NAME, exc)
        return {}
    return data if isinstance(data, dict) else {}


def write_extraction_info(output_dir: Path, info: Dict[str, Any]) -> None:
    """Write ``extraction_info.json``; a failure is logged."""
    try:
        text = json.dumps(info, indent=2, default=str)
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / EXTRACTION_INFO_NAME).write_text(text, encoding="utf-8")
    except (OSError, TypeError, ValueError) as exc:
        LOGGER.warning("Failed to write %s: %s", EXTRACTION_INFO_NAME, exc)


def image_manifest_tool_fields(
    tool_name: str,
    tool_call: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, Any], Dict[str, Any], List[str]]:
    """``tool``, the other keys and the notes of an image manifest that is
    made at ingestion, from the record of the tool call the extraction kept
    (``ToolCall.record`` in ``extraction_info.json``, issue #126).

    The other keys are ``process`` and ``tool_calls`` (the record, with the
    id of its process_log row); the caller adds them to the manifest. An
    output without a record (an earlier version) gets neither: ``tool`` has
    no path, version or arguments, and a note says that the call is not
    recorded.
    """
    if not isinstance(tool_call, dict):
        tool = {"name": tool_name, "version": None, "path": None, "arguments": None}
        note = (
            f"The {tool_name} call that made this output is not in extraction_info.json "
            "(output of an earlier version, or of an earlier run of the extractor): its "
            "command, version, exit code and stderr are not recorded here"
        )
        return tool, {}, [note]

    arguments = [str(part) for part in tool_call.get("arguments") or []]
    tool = {
        "name": tool_name,
        "version": tool_call.get("version"),
        "path": tool_call.get("path"),
        "arguments": arguments,
    }
    process: Dict[str, Any] = {"command": arguments}
    exit_code = tool_call.get("exit_code")
    if isinstance(exit_code, int) and not isinstance(exit_code, bool):
        process["returncode"] = exit_code
    process["stderr"] = tool_call.get("stderr") or ""
    return tool, {"process": process, "tool_calls": [tool_call]}, []
