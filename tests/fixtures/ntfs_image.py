"""A real NTFS file system as an E01 image, made in the test (issue #224).

``mkntfs`` makes the file system in a file, ``ntfscp`` copies files into its
root folder (neither needs root or a mount), and ``ewfacquirestream`` acquires
it. Tests that use it carry the marker ``e01`` and are skipped where one of
the three programs is missing (``PROGRAMS_MISSING``).

``ntfscp`` compares names with regard to case, so two names that differ only
in case can be put into one folder, as in a case-sensitive folder of Windows.

``ntfscp`` also writes a named data stream (``-N``) and an attribute of
another type (``-a``): ``wof_files`` are put in as Windows stores a file
compressed through WOF (issue #228), with a default stream of zeros, the
stream ``WofCompressedData`` and a ``$REPARSE_POINT`` attribute.
"""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Optional


def find_program(name: str) -> Optional[str]:
    """mkntfs and ntfscp are in an sbin folder, which is not on every search path."""
    return shutil.which(name) or shutil.which(name, path="/usr/sbin:/sbin:/usr/local/sbin")


MKNTFS, NTFSCP, EWFACQUIRESTREAM = find_program("mkntfs"), find_program("ntfscp"), find_program("ewfacquirestream")
PROGRAMS_MISSING = not (MKNTFS and NTFSCP and EWFACQUIRESTREAM)
PROGRAMS_MISSING_REASON = "mkntfs, ntfscp (ntfs-3g) or ewfacquirestream (libewf-tools) is missing"


def make_ntfs_e01(
    folder: Path,
    files: dict[str, bytes],
    megabytes: int = 8,
    wof_files: Optional[dict[str, tuple[int, bytes, bytes]]] = None,
) -> Path:
    """An E01 image of an NTFS file system with ``files`` (name -> content) in its root folder.

    ``wof_files``: name -> (size of the file, ``WofCompressedData`` stream,
    reparse point), see ``tests/fixtures/wof_data.py``.
    """
    raw = folder / "ntfs.raw"
    with open(raw, "wb") as handle:
        handle.truncate(megabytes * 1024 * 1024)
    subprocess.run([MKNTFS, "-F", "-f", "-q", str(raw)], check=True, capture_output=True)
    source = folder / "source.bin"
    for name, content in files.items():
        source.write_bytes(content)
        subprocess.run([NTFSCP, "-q", str(raw), str(source), name], check=True, capture_output=True)
    for name, (size, stream, reparse) in (wof_files or {}).items():
        for content, arguments in (
            (bytes(size), []),
            (stream, ["-N", "WofCompressedData"]),
            (reparse, ["-a", "0xC0"]),
        ):
            source.write_bytes(content)
            subprocess.run(
                [NTFSCP, "-q", *arguments, str(raw), str(source), name], check=True, capture_output=True,
            )
    return acquire_e01(folder, raw)


def acquire_e01(folder: Path, raw: Path) -> Path:
    """Acquire a file that holds a file system as ``disk.E01`` in ``folder`` (no partition table)."""
    subprocess.run(
        [EWFACQUIRESTREAM, "-q", "-t", str(folder / "disk"), "-C", "CASE-1", "-E", "EV-1"],
        input=raw.read_bytes(), check=True, capture_output=True,
    )
    return folder / "disk.E01"


def root_addresses(evidence_fs) -> dict[str, int]:
    """Name -> metadata address of the entries of the root folder of a ``PyEwfTskFS``."""
    return {
        entry.info.name.name.decode("utf-8"): entry.info.meta.addr
        for entry in evidence_fs._fs.open_dir(path="/")
        if entry.info.meta is not None
    }
