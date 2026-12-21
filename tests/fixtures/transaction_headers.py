"""
Headers of a registry hive and of an ESE database for tests of their state
(issue #176): clean or dirty, nothing behind the header.

A file made of such a header is enough for what reads the state. A reader
of the content (regipy, pyesedb) cannot open it; a test that needs rows
puts a stand-in in the place of the reader.
"""
from __future__ import annotations

import struct

__all__ = ["hive_header", "ese_header", "ESE_DIRTY_SHUTDOWN", "ESE_CLEAN_SHUTDOWN"]

ESE_DIRTY_SHUTDOWN = 2
ESE_CLEAN_SHUTDOWN = 3


def _xor32(data: bytes) -> int:
    checksum = 0
    for (group,) in struct.iter_unpack("<I", data):
        checksum ^= group
    if checksum == 0xFFFFFFFF:
        return 0xFFFFFFFE
    if checksum == 0:
        return 1
    return checksum


def hive_header(
    primary: int = 7,
    secondary: int = 7,
    *,
    checksum_ok: bool = True,
    file_type: int = 0,
    size: int = 4096,
) -> bytes:
    """
    The base block of a registry hive.

    Args:
        primary: Primary sequence number
        secondary: Secondary sequence number; a clean hive has the same
        checksum_ok: False stores a checksum that is wrong
        file_type: 0 for a primary file; 1, 2 and 6 are transaction logs
        size: Length of the result
    """
    block = bytearray(4096)
    block[0:4] = b"regf"
    struct.pack_into("<II", block, 4, primary, secondary)
    struct.pack_into("<II", block, 20, 1, 5)         # major and minor version
    struct.pack_into("<II", block, 28, file_type, 1)  # file type, file format
    struct.pack_into("<I", block, 36, 0x20)           # root cell offset
    struct.pack_into("<I", block, 40, 4096)           # hive bins data size
    struct.pack_into("<I", block, 44, 1)              # clustering factor
    checksum = _xor32(bytes(block[:508]))
    if not checksum_ok:
        checksum ^= 0x00010000
    struct.pack_into("<I", block, 508, checksum)
    return bytes(block[:size])


def ese_header(state: int = ESE_CLEAN_SHUTDOWN, *, size: int = 4096) -> bytes:
    """The file header of an ESE database with the given database state."""
    page = bytearray(4096)
    page[4:8] = b"\xef\xcd\xab\x89"
    struct.pack_into("<I", page, 8, 0x620)   # file format version
    struct.pack_into("<I", page, 12, 0)      # file type: database
    struct.pack_into("<I", page, 52, state)
    return bytes(page[:size])
