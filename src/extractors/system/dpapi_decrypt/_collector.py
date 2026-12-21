"""
DPAPI evidence collector — gather DPAPI-related files from evidence image.

Collects, for every partition of the image:
- SYSTEM/SAM/SECURITY registry hives
- DPAPI master key files from each user profile
- Chromium Local State files of every Windows profile root of the Chromium
  browser table (``CHROMIUM_BROWSERS``, #215)

The files are found through the file list and each one is read from the
partition the file list gives for it (#93). A partition is one unit: its
hives, its users, their master keys and their Local State files are kept
together in the manifest and in the output folder, because a master key can
only be unlocked with the hives of its own Windows installation.

The file list is the only source: without one the run ends with an error
(#91), and no filesystem is searched in its place.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from core.logging import get_logger
from ...callbacks import ExtractorCallbacks
from ..._shared.file_list_discovery import discover_root_globs, require_file_list
from ..._shared.listed_file_copy import copy_listed_files, safe_name
from ..._shared.listed_file_read import listed_row, read_record_of
from ..._shared.transaction_state import MANIFEST_KEY, REGISTRY_HIVE, record_copy_state

LOGGER = get_logger("extractors.system.dpapi_decrypt._collector")

# All patterns start at the root of a partition and are compared without
# case, segment by segment (discover_root_globs).

# --- Hive patterns ---

HIVE_PATTERNS: Dict[str, str] = {
    "SYSTEM": "Windows/System32/config/SYSTEM",
    "SAM": "Windows/System32/config/SAM",
    "SECURITY": "Windows/System32/config/SECURITY",
}

# --- DPAPI master key patterns ---
# Users/*/AppData/Roaming/Microsoft/Protect/<SID>/<GUID>  (master key files inside SID dirs)
DPAPI_PROTECT_PATTERN = "Users/*/AppData/Roaming/Microsoft/Protect/*/*"

# GUID regex: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
_GUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)

# --- Chromium Local State paths ---
# A profile root of CHROMIUM_BROWSERS is a Windows root when it starts with
# this folder: the profile folder of a Windows user, which also holds the
# user's DPAPI master keys (DPAPI_PROTECT_PATTERN). The other roots of the
# table are below Users/*/Library (macOS) or home/* (Linux); DPAPI is Windows
# only, so they give no Local State path.
WINDOWS_PROFILE_PREFIX = "users/*/appdata/"


def is_windows_profile_root(root: str) -> bool:
    """True for a profile root of ``CHROMIUM_BROWSERS`` below ``Users/*/AppData``."""
    return root.strip("/").lower().startswith(WINDOWS_PROFILE_PREFIX)


def chromium_local_state_patterns() -> List[Tuple[str, str]]:
    """
    ``(browser key, pattern)`` of the Local State file of every Windows
    profile root of ``CHROMIUM_BROWSERS`` (#215): one pattern per root, so a
    browser with two Windows roots has two and a browser without one has
    none. The browser key is the name the Chromium extractors store in the
    ``browser`` column of their rows.

    The table is imported here and not at module level: the Chromium
    package imports its extractors, and the import of this module stays
    without them.
    """
    from ...browser.chromium._patterns import CHROMIUM_BROWSERS, get_root_relative_patterns

    relative_paths = get_root_relative_patterns("local_state")
    patterns: List[Tuple[str, str]] = []
    seen: set[str] = set()
    for browser, info in CHROMIUM_BROWSERS.items():
        for root in info["profile_roots"]:
            if not is_windows_profile_root(root):
                continue
            # The table has each root with and without a leading "/"
            for relative in relative_paths:
                pattern = f"{root.strip('/')}/{relative}"
                if pattern not in seen:
                    seen.add(pattern)
                    patterns.append((browser, pattern))
    return patterns

ARTIFACT_HIVE = "Registry Hive"
ARTIFACT_MASTER_KEY = "DPAPI Master Key"
ARTIFACT_PREFERRED = "DPAPI Preferred File"
ARTIFACT_LOCAL_STATE = "Chromium Local State"


def new_manifest(run_id: str, version: str) -> Dict[str, Any]:
    """Manifest of a DPAPI collection run before any file is found."""
    from datetime import datetime, timezone

    return {
        "run_id": run_id,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "extractor": "system_dpapi_decrypt",
        "version": version,
        "status": "ok",
        "notes": [],
        "partitions": [],
        "files": [],
    }


def manifest_partitions(manifest: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    The partitions of a manifest, each with ``partition_index``, ``hives``
    and ``users``.

    A manifest written before the files were collected per partition (#93)
    has ``hives`` and ``users`` at the top and no partition number. It is
    returned as one unit with ``partition_index`` None.
    """
    partitions = manifest.get("partitions")
    if isinstance(partitions, list):
        return partitions
    return [{
        "partition_index": None,
        "hives": manifest.get("hives", {}),
        "users": manifest.get("users", []),
    }]


def manifest_stored_paths(manifest: Dict[str, Any]) -> List[Optional[str]]:
    """
    The stored paths of the files the ingestion reads: the SYSTEM, SAM and
    SECURITY hives, the master keys and the Local State files of every
    partition, relative to the output folder (#174).
    """
    paths: List[Optional[str]] = []
    for partition in manifest_partitions(manifest):
        hives = partition.get("hives") or {}
        for hive in ("SYSTEM", "SAM", "SECURITY"):
            if hives.get(hive):
                paths.append(hives[hive].get("local_path"))
        for user in partition.get("users") or []:
            paths.extend(mk.get("local_path") for mk in user.get("master_keys", []))
            paths.extend(cp.get("local_state_path") for cp in user.get("chromium_profiles", []))
    return paths


def collect_dpapi_evidence(
    evidence_fs,
    output_dir: Path,
    manifest: Dict[str, Any],
    config: Dict[str, Any],
    callbacks: ExtractorCallbacks,
) -> Dict[str, int]:
    """Collect the DPAPI-related files of every partition from evidence.

    Fills ``manifest`` (``partitions``, ``files``, ``status``, ``notes``);
    the caller writes it.

    Returns:
        Counts: partitions, users, master_keys, local_states, failed

    Raises:
        FileListMissingError: If the evidence has no file list.
        FileListQueryError: If a file_list query fails.
    """
    evidence_conn = config.get("evidence_conn")
    evidence_id = config.get("evidence_id", 1)

    callbacks.on_step("Finding DPAPI files in the file list")
    count = require_file_list(evidence_conn, evidence_id)
    callbacks.on_log(f"Using file_list for discovery ({count} files indexed)", "info")

    browser_by_pattern = {pattern: browser for browser, pattern in chromium_local_state_patterns()}
    hive_by_pattern = {pattern: name for name, pattern in HIVE_PATTERNS.items()}
    found = discover_root_globs(
        evidence_conn, evidence_id,
        [*HIVE_PATTERNS.values(), DPAPI_PROTECT_PATTERN, *browser_by_pattern],
    )

    files: List[Dict[str, Any]] = []
    # (partition, hive name) already taken
    seen_hives: set[Tuple[int, str]] = set()

    for pattern, match in found:
        partition = match.partition_index
        parts = match.file_path.strip("/").split("/")
        # Folder paths below are written like the paths of the file list
        # (which fls writes with a leading "/")
        root = "/" if match.file_path.startswith("/") else ""
        base = {
            "logical_path": match.file_path,
            "partition_index": partition,
            "inode": match.inode,
            # The file is read by the metadata address of its row (#227)
            **listed_row(match),
        }

        if pattern in hive_by_pattern:
            hive_name = hive_by_pattern[pattern]
            if (partition, hive_name) in seen_hives:
                # Two paths that differ only in case, on a case-sensitive
                # filesystem: one partition has one hive of each kind
                manifest["notes"].append(
                    f"Second {hive_name} hive on partition {partition} not used: {match.file_path}"
                )
                if manifest["status"] == "ok":
                    manifest["status"] = "partial"
                continue
            seen_hives.add((partition, hive_name))
            files.append({
                **base,
                "kind": "hive",
                "hive": hive_name,
                "windows_root": root + parts[0],
                "artifact_type": ARTIFACT_HIVE,
                "local_filename": f"p{partition}/hives/{hive_name}",
            })

        elif pattern == DPAPI_PROTECT_PATTERN:
            # Users/<user>/AppData/Roaming/Microsoft/Protect/<SID>/<file>
            username, sid, filename = parts[1], parts[6], parts[7]
            if not sid.startswith("S-"):
                continue
            if _GUID_RE.match(filename):
                kind, artifact = "master_key", ARTIFACT_MASTER_KEY
                local_name = filename
            elif filename.lower() == "preferred":
                kind, artifact = "preferred", ARTIFACT_PREFERRED
                local_name = "Preferred"
            else:
                continue
            files.append({
                **base,
                "kind": kind,
                "sid": sid,
                "username": username,
                "profile_path": root + "/".join(parts[:2]),
                "guid": filename if kind == "master_key" else None,
                "artifact_type": artifact,
                "local_filename": (
                    f"p{partition}/master_keys/{safe_name(username)}/{safe_name(sid)}/{local_name}"
                ),
            })

        else:
            # Users/<user>/.../Local State
            browser = browser_by_pattern[pattern]
            username = parts[1]
            # Profile root: everything up to "User Data", else the folder
            profile_root = root + "/".join(parts[:-1])
            for index, part in enumerate(parts):
                if part.lower() == "user data":
                    profile_root = root + "/".join(parts[: index + 1])
                    break
            files.append({
                **base,
                "kind": "local_state",
                "browser": browser,
                "username": username,
                "profile_path": root + "/".join(parts[:2]),
                "profile_root": profile_root,
                "artifact_type": ARTIFACT_LOCAL_STATE,
                # The path below Users/, folder by folder: every profile root
                # has a folder path of its own, so two browsers, two roots of
                # one browser and two users each have a copy of their own
                # (#215; the folder "<browser>_<user>" would not: "chrome"
                # with user "beta_x" and "chrome_beta" with user "x"). Paths
                # that the comparison of destinations takes for the same
                # (name_key) get one place: the second is refused, as before
                "local_filename": f"p{partition}/local_state/"
                + "/".join(safe_name(part) for part in parts[1:]),
            })

    cancelled = False
    entries: List[Dict[str, Any]] = []
    if not files and callbacks.is_cancelled():
        # A cancel while the file list was searched (#190); with files
        # found, the copy loop sees it before the first one
        manifest["status"] = "cancelled"
        manifest["notes"].append("Extraction cancelled by user")
        callbacks.on_log("Extraction cancelled by user", "warning")
    elif not files:
        if manifest["status"] == "ok":
            manifest["status"] = "skipped"
        manifest["notes"].append("No DPAPI files found in the file list")
        callbacks.on_log("No DPAPI files found in the file list", "warning")
    else:
        partitions = sorted({file_info["partition_index"] for file_info in files})
        callbacks.on_log(
            f"Found {len(files)} DPAPI file(s) on partition(s) "
            f"{', '.join(str(p) for p in partitions)}",
            "info",
        )
        callbacks.on_step(f"Collecting {len(files)} DPAPI files")
        entries, cancelled = copy_listed_files(
            evidence_fs, files, output_dir, manifest, callbacks,
            artifact="DPAPI file",
        )
        if cancelled:
            manifest["status"] = "cancelled"
            manifest["notes"].append("Extraction cancelled by user")

    # A hive in a dirty state is read without its transaction logs: the
    # manifest has the state of every copy, and the run says so (#176)
    for entry in entries:
        if entry.get("kind") == "hive" and entry.get("copy_status") == "ok":
            record_copy_state(
                entry, output_dir / entry["local_filename"], REGISTRY_HIVE,
                source_path=entry["logical_path"],
                partition_index=entry.get("partition_index"),
                manifest_data=manifest, callbacks=callbacks,
            )

    manifest["files"] = [_file_entry(entry) for entry in entries]
    manifest["partitions"] = _build_partitions(entries)

    users = sum(len(part["users"]) for part in manifest["partitions"])
    master_keys = sum(
        len(user["master_keys"])
        for part in manifest["partitions"] for user in part["users"]
    )
    local_states = sum(
        len(user["chromium_profiles"])
        for part in manifest["partitions"] for user in part["users"]
    )
    failed = sum(1 for entry in entries if entry.get("copy_status") == "error")
    callbacks.on_log(
        f"Collection complete: {len(manifest['partitions'])} partition(s), {users} users, "
        f"{master_keys} master keys, {local_states} Local State files",
        "info",
    )
    return {
        "partitions": len(manifest["partitions"]),
        "users": users,
        "master_keys": master_keys,
        "local_states": local_states,
        "failed": failed,
    }


def _file_entry(entry: Dict[str, Any]) -> Dict[str, Any]:
    """``files`` entry of the manifest (read by the extracted_files audit).
    A copied file has how it was read (``read_by``, and ``stored_as`` for a
    file that was stored compressed, #227)."""
    result = {
        "logical_path": entry["logical_path"],
        "partition_index": entry.get("partition_index"),
        "inode": entry.get("inode"),
        "artifact_type": entry.get("artifact_type"),
        "copy_status": entry.get("copy_status"),
    }
    if entry.get("copy_status") == "ok":
        result.update({
            "local_filename": entry["local_filename"],
            "size_bytes": entry.get("size_bytes"),
            "md5": entry.get("md5"),
            "sha256": entry.get("sha256"),
        })
        result.update(read_record_of(entry))
        if MANIFEST_KEY in entry:
            # A hive: clean or dirty (#176)
            result[MANIFEST_KEY] = entry[MANIFEST_KEY]
    else:
        result["error_message"] = entry.get("error_message")
        result["error"] = entry.get("error_message")
    return result


def _profile_key(profile_path: str) -> str:
    """
    A profile folder for comparing: without case, and without the leading
    ``/`` that a file list path may or may not have.
    """
    return profile_path.strip("/").lower()


def _build_partitions(entries: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Group the copied files by partition: hives, and users with their master
    keys and Local State files. Only files that were copied are listed.
    """
    by_partition: Dict[int, Dict[str, Any]] = {}

    def partition_of(entry: Dict[str, Any]) -> Dict[str, Any]:
        index = entry["partition_index"]
        if index not in by_partition:
            by_partition[index] = {
                "partition_index": index,
                "windows_root": None,
                "hives": {},
                # (profile path, SID) -> user
                "_users": {},
                # profile path -> its first user (owner of its Local State files)
                "_by_profile": {},
            }
        return by_partition[index]

    def user_of(part: Dict[str, Any], entry: Dict[str, Any], sid: str) -> Dict[str, Any]:
        key = (_profile_key(entry["profile_path"]), sid)
        if key not in part["_users"]:
            part["_users"][key] = {
                "sid": sid,
                "username": entry["username"],
                "profile_path": entry["profile_path"],
                "master_keys": [],
                "preferred": None,
                "chromium_profiles": [],
            }
            part["_by_profile"].setdefault(key[0], part["_users"][key])
        return part["_users"][key]

    copied = [entry for entry in entries if entry.get("copy_status") == "ok"]

    # Hives and master keys first, so that a Local State file finds its user
    for entry in copied:
        part = partition_of(entry)
        if entry["kind"] == "hive":
            part["hives"][entry["hive"]] = {
                "local_path": entry["local_filename"],
                "source_path": entry["logical_path"],
                "hash": f"sha256:{entry['sha256']}",
            }
            if MANIFEST_KEY in entry:
                part["hives"][entry["hive"]][MANIFEST_KEY] = entry[MANIFEST_KEY]
            if part["windows_root"] is None:
                part["windows_root"] = entry["windows_root"]
        elif entry["kind"] == "master_key":
            user_of(part, entry, entry["sid"])["master_keys"].append({
                "guid": entry["guid"],
                "local_path": entry["local_filename"],
                "source_path": entry["logical_path"],
                "hash": f"sha256:{entry['sha256']}",
            })
        elif entry["kind"] == "preferred":
            user_of(part, entry, entry["sid"])["preferred"] = {
                "local_path": entry["local_filename"],
                "source_path": entry["logical_path"],
            }

    for entry in copied:
        if entry["kind"] != "local_state":
            continue
        part = partition_of(entry)
        profile = {
            "browser": entry["browser"],
            "profile_root": entry["profile_root"],
            "local_state_path": entry["local_filename"],
            "local_state_source_path": entry["logical_path"],
            "local_state_hash": f"sha256:{entry['sha256']}",
        }
        # Attach to the user of the same partition with the same profile
        # folder (the first SID, if the profile has several)
        owner: Optional[Dict[str, Any]] = part["_by_profile"].get(
            _profile_key(entry["profile_path"])
        )
        if owner is None:
            # No master key of this user was collected: a user without a SID
            owner = user_of(part, entry, f"UNKNOWN-{entry['username']}")
        owner["chromium_profiles"].append(profile)

    result = []
    for index in sorted(by_partition):
        part = by_partition[index]
        users = list(part.pop("_users").values())
        part.pop("_by_profile")
        part["users"] = users
        result.append(part)
    return result
