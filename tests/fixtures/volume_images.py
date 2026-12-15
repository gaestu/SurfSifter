"""Images without a partition table whose file system cannot be opened (issue #209).

Made in the test, as ``tests/fixtures/ntfs_image``: the bytes of a volume
are written to a file and acquired with ``ewfacquirestream`` as an image
without a partition table, or behind a DOS partition table with one
partition, to compare with a partition of a partition table.

- zeros: no file system and no signature;
- a BitLocker volume header (``-FVE-FS-`` at offset 3, as the tests of #43
  build it) followed by zeros;
- a LUKS1 header made by ``cryptsetup luksFormat`` on a file (no root, no
  device; the lowest iteration count, so it takes no time).

Tests that use it carry the marker ``e01`` and are skipped where a program
is missing.
"""
from __future__ import annotations

import subprocess
import uuid
from pathlib import Path

from tests.fixtures.ntfs_image import EWFACQUIRESTREAM, acquire_e01, find_program

SECTOR = 512
VOLUME_BYTES = 1024 * 1024

# Sector at which the one partition of the partition table starts
PARTITION_START = 2048

EWF_MISSING = EWFACQUIRESTREAM is None
EWF_MISSING_REASON = "ewfacquirestream (libewf-tools) is missing"
CRYPTSETUP = find_program("cryptsetup")
CRYPTSETUP_MISSING = CRYPTSETUP is None
CRYPTSETUP_MISSING_REASON = "cryptsetup is missing"

BITLOCKER_GUID = "4967d63b-2e29-4ad8-8399-f6a339e3d001"


def zero_volume() -> bytes:
    return bytes(VOLUME_BYTES)


def bitlocker_volume() -> bytes:
    """A BitLocker volume header of Windows 7 and later, then zeros."""
    data = bytearray(VOLUME_BYTES)
    data[0:3] = b"\xeb\x58\x90"
    data[3:11] = b"-FVE-FS-"
    data[160:176] = uuid.UUID(BITLOCKER_GUID).bytes_le
    data[510:512] = b"\x55\xaa"
    return bytes(data)


def luks_volume(folder: Path) -> bytes:
    """A LUKS1 volume made by cryptsetup in a file of ``folder``."""
    raw = folder / "luks.raw"
    with open(raw, "wb") as handle:
        handle.truncate(4 * VOLUME_BYTES)
    subprocess.run(
        [CRYPTSETUP, "luksFormat", "--batch-mode", "--type", "luks1",
         "--pbkdf-force-iterations", "1000", "--key-file", "-", str(raw)],
        input=b"passphrase", check=True, capture_output=True,
    )
    return raw.read_bytes()


def with_partition_table(volume: bytes) -> bytes:
    """A disk with a DOS partition table whose one partition holds ``volume``."""
    disk = bytearray(PARTITION_START * SECTOR + len(volume))
    entry = bytearray(16)
    entry[4] = 0x07  # NTFS / exFAT
    entry[8:12] = PARTITION_START.to_bytes(4, "little")
    entry[12:16] = (len(volume) // SECTOR).to_bytes(4, "little")
    disk[446:462] = entry
    disk[510:512] = b"\x55\xaa"
    disk[PARTITION_START * SECTOR:] = volume
    return bytes(disk)


def make_e01(folder: Path, data: bytes) -> Path:
    """``data`` acquired as ``disk.E01`` in ``folder`` (made if missing)."""
    folder.mkdir(parents=True, exist_ok=True)
    raw = folder / "volume.raw"
    raw.write_bytes(data)
    return acquire_e01(folder, raw)
