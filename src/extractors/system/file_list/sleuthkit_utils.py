"""
Helpers for locating bundled SleuthKit binaries.
"""
from __future__ import annotations

import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import List, Optional, Tuple

from core import executable_lookup
from core.subprocess_env import clean_subprocess_env
from extractors._shared.log_text import log_safe

__all__ = [
    "get_sleuthkit_bin",
    "get_sleuthkit_version",
    "first_error_line",
    "NO_STDERR",
    "SLEUTHKIT_REQUIRED_TITLE",
    "SLEUTHKIT_REQUIRED_DETAILS",
]

# Shown wherever a file list cannot be generated because fls is missing
# (File List extractor, automatic generation when evidence is added).
SLEUTHKIT_REQUIRED_TITLE = "SleuthKit (fls) is required"
SLEUTHKIT_REQUIRED_DETAILS = (
    "The file list is generated with SleuthKit fls, and fls was not found "
    "(bundled binaries or PATH).\n"
    "Install SleuthKit:\n"
    "  Linux: apt install sleuthkit\n"
    "  macOS: brew install sleuthkit\n"
    "  Windows: download from sleuthkit.org"
)


# Recorded as the error text of an fls pass that failed without one
NO_STDERR = "(no stderr)"


def first_error_line(text: object, limit: int = 200) -> str:
    """
    First non-empty line of a tool's error output, for a log line or an
    error message ("" if there is none): shortened and escaped with log_safe().
    """
    for line in str(text or "").splitlines():
        line = line.strip()
        if line and line != NO_STDERR:
            return log_safe(line, limit)
    return ""


def _platform_subdir(name: str) -> Tuple[Optional[str], str]:
    system = platform.system()
    machine = platform.machine().lower()

    if system == "Windows":
        return "win64", f"{name}.exe"
    if system == "Linux":
        if machine in ("x86_64", "amd64"):
            return "linux-x86_64", name
        if machine in ("aarch64", "arm64"):
            return "linux-arm64", name
        return None, name
    if system == "Darwin":
        if machine in ("x86_64", "amd64"):
            return "macos-x86_64", name
        if machine in ("arm64", "aarch64"):
            return "macos-arm64", name
        return None, name
    return None, name


def _candidate_vendor_dirs(base_dir: Optional[Path]) -> List[Path]:
    if base_dir is not None:
        return [Path(base_dir) / "vendor" / "sleuthkit"]

    # Only where the binaries are put by the project itself: the unpacked
    # bundle of a build, the source tree otherwise. Never the folder the
    # application was started from, the folder of the executable (a build
    # can be run from a download folder), or in a build a folder derived
    # from this file (above the unpacked bundle is the temporary folder).
    roots: List[Path] = []

    if getattr(sys, "frozen", False):
        meipass = getattr(sys, "_MEIPASS", None)
        if meipass:
            roots.append(Path(meipass))
    else:
        try:
            roots.append(Path(__file__).resolve().parents[4])
        except IndexError:
            pass

    seen = set()
    vendor_dirs: List[Path] = []
    for root in roots:
        vendor_dir = root / "vendor" / "sleuthkit"
        key = str(vendor_dir)
        if key in seen:
            continue
        seen.add(key)
        vendor_dirs.append(vendor_dir)
    return vendor_dirs


def _ensure_executable(path: Path) -> None:
    if platform.system() == "Windows":
        return
    if os.access(path, os.X_OK):
        return
    try:
        path.chmod(path.stat().st_mode | 0o111)
    except OSError:
        pass


def get_sleuthkit_bin(name: str, base_dir: Optional[Path] = None) -> Optional[str]:
    """
    Find SleuthKit binary: bundled first, then system PATH.

    The folder the application was started from is not searched, neither for
    a ``vendor`` folder nor as part of the search path.

    Args:
        name: Binary name without extension (e.g., "fls", "icat")
        base_dir: Optional project root override for tests.

    Returns:
        Full path to binary, or None if not found.
    """
    subdir, binary = _platform_subdir(name)

    if subdir:
        for vendor_dir in _candidate_vendor_dirs(base_dir):
            candidate = vendor_dir / subdir / binary
            if candidate.is_file():
                _ensure_executable(candidate)
                return str(candidate)

    return executable_lookup.find_executable(name)


def get_sleuthkit_version(binary_path: str) -> Optional[str]:
    """
    Return the version line of a SleuthKit binary (``fls -V``).

    SleuthKit tools print "The Sleuth Kit ver X.Y.Z" for ``-V`` and do not
    accept ``--version``.

    Args:
        binary_path: Full path to the binary, as returned by get_sleuthkit_bin().

    Returns:
        First line of the output, or None if the binary could not be run or
        printed nothing.
    """
    try:
        process = subprocess.run(
            [binary_path, "-V"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
            timeout=10,
            env=clean_subprocess_env(),
        )
    except (OSError, subprocess.SubprocessError):
        return None

    output = (process.stdout or "").strip()
    if not output:
        return None
    return output.splitlines()[0].strip()
