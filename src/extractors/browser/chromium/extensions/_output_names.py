"""
Chromium Extensions output names.

The copies of one run must not overwrite each other. The same extension or
Preferences file can exist at the same path on two partitions, and under two
users with the same profile name on one partition, so a name holds the
partition and a hash of the evidence path (as Chromium Favicons, #112).
A name is used only once per run: a later one gets a numbered suffix, so even
two paths with the same hash cannot overwrite each other (#115). Names are
compared as a case-insensitive file system without trailing dots and spaces
(Windows, macOS) would compare them.
"""
from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Any, Optional, Set

_UNSAFE = re.compile(r"[^a-zA-Z0-9_-]")
_UNSAFE_VERSION = re.compile(r"[^a-zA-Z0-9._-]")


def _safe(text: str, limit: int) -> str:
    return _UNSAFE.sub("_", text)[:limit]


def _path_hash(evidence_path: str) -> str:
    return hashlib.sha256(evidence_path.encode("utf-8", "surrogatepass")).hexdigest()[:8]


def output_prefix(
    browser: str,
    profile: str,
    partition_index: Optional[int],
    evidence_path: str,
) -> str:
    """Return ``{browser}_{profile}_p{partition}_{hash}`` for one evidence file.

    The partition part is left out when the partition is not known.
    """
    partition_part = f"_p{partition_index}" if partition_index is not None else ""
    return (
        f"{_safe(browser, 32)}_{_safe(profile, 16)}{partition_part}"
        f"_{_path_hash(evidence_path)}"
    )


def safe_version(version: Any) -> str:
    """Return the extension version for an output name."""
    text = "unknown" if version is None or version == "" else str(version)
    return _UNSAFE_VERSION.sub("_", text)[:32]


def extension_folder_stem(
    browser: str,
    profile: str,
    partition_index: Optional[int],
    manifest_path: str,
    extension_id: str,
    version: Any,
) -> str:
    """Return ``{prefix}_{extension id}_{version}`` for an extension folder."""
    prefix = output_prefix(browser, profile, partition_index, manifest_path)
    return f"{prefix}_{_safe(extension_id, 32)}_{safe_version(version)}"


def name_key(name: str) -> str:
    """Return the form in which a file system may compare two names.

    Each part of a relative path (``a/b.js``) is compared on its own.
    """
    return "/".join(part.casefold().rstrip(". ") for part in name.split("/"))


def claim_name(stem: str, used_names: Optional[Set[str]], ending: str = "") -> str:
    """Return ``stem + ending``, or ``stem_2 + ending`` ... if used in this run.

    ``used_names`` holds ``name_key()`` of the names used; the key of the
    returned name is added. Without a set, the name is returned unchanged.
    """
    candidate = f"{stem}{ending}"
    if used_names is None:
        return candidate
    number = 2
    while name_key(candidate) in used_names:
        candidate = f"{stem}_{number}{ending}"
        number += 1
    used_names.add(name_key(candidate))
    return candidate


def relative_output_path(local_path: str, output_dir: Path) -> str:
    """Return the path of a copy relative to the output folder."""
    try:
        return Path(local_path).relative_to(output_dir).as_posix()
    except ValueError:
        return Path(local_path).name
