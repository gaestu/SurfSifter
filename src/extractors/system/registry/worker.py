"""
Registry extraction worker logic.

Exports registry hives from evidence to the case workspace.

The hives are found through the file list on every partition of the image and
each one is read from the partition the file list gives for it (#93). The
file list is the only source: without one the run ends with an error (#91),
and no filesystem is searched in its place.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Any, Optional

from core.logging import get_logger
from ...callbacks import ExtractorCallbacks
from ..._shared.file_list_discovery import discover_root_globs, require_file_list
from ..._shared.listed_file_copy import copy_listed_files
from ..._shared.listed_file_read import listed_row, read_record_of
from ..._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from ..._shared.transaction_state import REGISTRY_HIVE, record_copy_state

LOGGER = get_logger("extractors.system.registry.worker")


@dataclass(slots=True)
class RegistryFinding:
    """Registry finding data structure."""
    detector_id: str
    name: str
    value: str
    confidence: str
    provenance: str
    hive: str
    path: str
    extra_json: str | None = None


# Standard registry hives to export. Each pattern starts at the root of a
# partition and is compared without case, segment by segment
# (discover_root_globs): a hive below another folder, such as Windows.old, is
# not matched.
STANDARD_HIVE_PATTERNS = [
    # Machine hives
    "Windows/System32/config/SYSTEM",
    "Windows/System32/config/SOFTWARE",
    "Windows/System32/config/SAM",
    "Windows/System32/config/SECURITY",
    # Legacy Windows (WINNT)
    "WINNT/System32/config/SYSTEM",
    "WINNT/System32/config/SOFTWARE",
    "WINNT/System32/config/SAM",
    "WINNT/System32/config/SECURITY",
    # User hives (modern Windows)
    "Users/*/NTUSER.DAT",
    "Users/*/AppData/Local/Microsoft/Windows/UsrClass.dat",
    # User hives (legacy Windows)
    "Documents and Settings/*/NTUSER.DAT",
    "Documents and Settings/*/Local Settings/Application Data/Microsoft/Windows/UsrClass.dat",
]

# Logical hive type by file name (upper case)
_LOGICAL_HIVES = {
    "SYSTEM": "SYSTEM",
    "SOFTWARE": "SOFTWARE",
    "SAM": "SAM",
    "SECURITY": "SECURITY",
    "NTUSER.DAT": "NTUSER",
    "USRCLASS.DAT": "USRCLASS",
}


def new_manifest(run_id: str, version: str) -> Dict[str, Any]:
    """Manifest of a registry extraction run before any hive is found."""
    return {
        "run_id": run_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "extractor": "registry",
        "version": version,
        "status": "ok",
        "notes": [],
        "hives_scanned": [],
        "extracted_hives": [],
    }


def hive_output_name(source_path: str, partition_index: Optional[int], logical_hive: str) -> str:
    """
    Name of the copy of a hive in the ``hives`` folder.

    The same hive path occurs on several partitions (dual boot, an old
    installation), and every user has an ``NTUSER.DAT``, so the name holds the
    partition and a hash of the source path:
    ``p{partition}_{hive}_{sha256(path)[:8]}.hive``.
    """
    path_hash = hashlib.sha256(source_path.encode("utf-8", "surrogatepass")).hexdigest()[:8]
    return f"p{partition_index}_{logical_hive}_{path_hash}.hive"


def run_registry_extraction(
    evidence_fs,
    output_dir: Path,
    config: Dict[str, Any],
    callbacks: ExtractorCallbacks,
    manifest: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Export the registry hives of every partition from evidence.

    Args:
        evidence_fs: The open evidence filesystem
        output_dir: Directory to write the hives and the manifest to
        config: Run configuration (``evidence_conn``, ``evidence_id``)
        callbacks: Progress callbacks
        manifest: Manifest of the run from ``new_manifest``; it is filled and
            written here

    Returns:
        Dict with run_id, status (``ok``, ``partial``, ``skipped`` or
        ``cancelled``), extracted_hives (count of copied hives), failed_hives
        (count of hives that could not be copied) and hives_scanned

    Raises:
        FileListMissingError: If the evidence has no file list.
        FileListQueryError: If a file_list query fails.
        Nothing is written in both cases; the caller ends the run.
    """
    run_id = manifest["run_id"]

    evidence_conn = config.get("evidence_conn")
    evidence_id = config.get("evidence_id", 1)

    callbacks.on_step("Finding registry hives in the file list")
    count = require_file_list(evidence_conn, evidence_id)
    callbacks.on_log(f"Using file_list for discovery ({count} files indexed)", "info")

    found = discover_root_globs(evidence_conn, evidence_id, STANDARD_HIVE_PATTERNS)

    hives: List[Dict[str, Any]] = []
    for _pattern, match in found:
        logical_hive = _LOGICAL_HIVES.get(match.file_name.upper(), "UNKNOWN")
        local_name = hive_output_name(match.file_path, match.partition_index, logical_hive)
        hives.append({
            "logical_path": match.file_path,
            "partition_index": match.partition_index,
            "inode": match.inode,
            "filename": match.file_name,
            "logical_hive": logical_hive,
            "local_filename": f"hives/{local_name}",
            # The hive is read by the metadata address of its row (#227)
            **listed_row(match),
        })
        callbacks.on_log(
            f"Found {logical_hive} hive on partition {match.partition_index}: "
            f"{log_safe(match.file_path, EVIDENCE_TEXT_LIMIT)}",
            "info",
        )

    manifest["hives_scanned"] = [
        {"path": hive["logical_path"], "partition_index": hive["partition_index"]}
        for hive in hives
    ]

    hives_dir = output_dir / "hives"
    hives_dir.mkdir(parents=True, exist_ok=True)

    cancelled = False
    if not hives and callbacks.is_cancelled():
        # A cancel while the file list was searched (#190); with hives
        # found, the copy loop sees it before the first one
        manifest["status"] = "cancelled"
        manifest["notes"].append("Extraction cancelled by user")
        callbacks.on_log("Extraction cancelled by user", "warning")
    elif not hives:
        manifest["status"] = "skipped"
        manifest["notes"].append("No registry hives found in the file list")
        callbacks.on_log("No registry hives found in the file list", "warning")
        LOGGER.warning("No registry hives found in the file list")
    else:
        partitions = sorted({hive["partition_index"] for hive in hives})
        msg = (
            f"Found {len(hives)} registry hives on partition(s) "
            f"{', '.join(str(p) for p in partitions)}"
        )
        callbacks.on_log(msg, "info")
        LOGGER.info(msg)
        callbacks.on_step(f"Exporting {len(hives)} hives")

        entries, cancelled = copy_listed_files(
            evidence_fs, hives, output_dir, manifest, callbacks,
            artifact="registry hive",
        )
        manifest["extracted_hives"] = [_manifest_entry(entry) for entry in entries]
        # A hive in a dirty state is read without its transaction logs:
        # the manifest has the state of every copy, and the run says so (#176)
        for hive_entry in manifest["extracted_hives"]:
            if hive_entry.get("copy_status") == "ok":
                record_copy_state(
                    hive_entry, output_dir / hive_entry["local_path"], REGISTRY_HIVE,
                    source_path=hive_entry["original_path"],
                    partition_index=hive_entry.get("partition_index"),
                    manifest_data=manifest, callbacks=callbacks,
                )
        if cancelled:
            manifest["status"] = "cancelled"
            manifest["notes"].append("Extraction cancelled by user")

    callbacks.on_log(
        f"Writing manifest with {_count(manifest, 'ok')} exported hives", "info"
    )
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))

    return {
        "run_id": run_id,
        "status": manifest["status"],
        "extracted_hives": _count(manifest, "ok"),
        "failed_hives": _count(manifest, "error"),
        "hives_scanned": manifest["hives_scanned"],
    }


def _count(manifest: Dict[str, Any], copy_status: str) -> int:
    return sum(
        1 for hive in manifest["extracted_hives"] if hive.get("copy_status") == copy_status
    )


def _manifest_entry(entry: Dict[str, Any]) -> Dict[str, Any]:
    """
    Manifest entry of a hive. A hive that could not be copied has no
    ``local_path``, so the ingestion does not look for its file. A copied
    hive has how it was read (``read_by``, and ``stored_as`` for a hive that
    was stored compressed, #227).
    """
    result = {
        "original_path": entry["logical_path"],
        "partition_index": entry.get("partition_index"),
        "inode": entry.get("inode"),
        "filename": entry.get("filename"),
        "logical_hive": entry.get("logical_hive"),
        "copy_status": entry.get("copy_status"),
    }
    if entry.get("copy_status") == "ok":
        result.update({
            "local_path": entry["local_filename"],
            "size": entry.get("size_bytes"),
            "md5": entry.get("md5"),
            "sha256": entry.get("sha256"),
        })
        result.update(read_record_of(entry))
    else:
        result["error_message"] = entry.get("error_message")
    return result
