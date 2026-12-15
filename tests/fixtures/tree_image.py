"""A folder tree as an E01 image of an ext4 or a FAT file system (issue #225).

``tests/fixtures/ntfs_image`` puts files into the root folder of an NTFS file
system; ``ntfscp`` makes no folders. Here a whole tree is written: ``mke2fs
-d`` fills an ext4 file system from a folder, ``mformat`` and ``mcopy``
(mtools) make and fill a FAT file system. None of them needs root or a mount.
``ewfacquirestream`` acquires the file system as an image without a partition
table.

The Sleuth Kit compares names with regard to case on ext4 and without it on
FAT, as on NTFS; FAT also gives a short name to a long one.

Tests that use it carry the marker ``e01`` and are skipped where a program is
missing (``PROGRAMS_MISSING``).
"""
from __future__ import annotations

import subprocess
from pathlib import Path

from tests.fixtures.ntfs_image import EWFACQUIRESTREAM, acquire_e01, find_program

MKE2FS, MFORMAT, MCOPY = find_program("mke2fs"), find_program("mformat"), find_program("mcopy")
PROGRAMS_MISSING = not (MKE2FS and MFORMAT and MCOPY and EWFACQUIRESTREAM)
PROGRAMS_MISSING_REASON = (
    "mke2fs (e2fsprogs), mformat or mcopy (mtools) or ewfacquirestream (libewf-tools) is missing"
)


def _empty_file(folder: Path, megabytes: int) -> Path:
    raw = folder / "filesystem.raw"
    with open(raw, "wb") as handle:
        handle.truncate(megabytes * 1024 * 1024)
    return raw


def make_ext4_e01(folder: Path, tree: Path, megabytes: int = 16) -> Path:
    """An E01 image of an ext4 file system that holds the content of ``tree``."""
    raw = _empty_file(folder, megabytes)
    subprocess.run(
        [MKE2FS, "-q", "-F", "-t", "ext4", "-d", str(tree), str(raw)],
        check=True, capture_output=True,
    )
    return acquire_e01(folder, raw)


def make_fat_e01(folder: Path, tree: Path, megabytes: int = 16) -> Path:
    """An E01 image of a FAT file system that holds the content of ``tree``."""
    raw = _empty_file(folder, megabytes)
    subprocess.run([MFORMAT, "-i", str(raw), "::"], check=True, capture_output=True)
    for entry in sorted(tree.iterdir()):
        subprocess.run(
            [MCOPY, "-i", str(raw), "-s", "-Q", str(entry), "::"],
            check=True, capture_output=True,
        )
    return acquire_e01(folder, raw)
