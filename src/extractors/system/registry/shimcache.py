"""
The ``AppCompatCache`` value (Application Compatibility Cache, "ShimCache")
of a SYSTEM hive, read into its entries (#18).

What an entry is: Windows keeps, per program file it looked at for
compatibility, the path of the file and the last modification time of the
file. An entry shows that the file was there; it does not show that the
program was run. The value is written when Windows shuts down.

The layouts, after the sources below (none of them is a description by
Microsoft; where they differ it is said at the layout):

===============================  ==========================================
Windows XP, 32 bit               signature ``0xDEADBEEF``; header of 400
                                 bytes with an LRU array; entries of 552
                                 bytes
Server 2003, Vista, Server 2008  signature ``0xBADC0FFE``; header of 8
                                 bytes; entries of 24 (32 bit) or 32
                                 (64 bit) bytes
Windows 7, Server 2008 R2        signature ``0xBADC0FEE``; header of 128
                                 bytes; entries of 32 (32 bit) or 48
                                 (64 bit) bytes
Windows 8.0, Server 2012         header of 128 bytes; entries that start
                                 with ``00ts``
Windows 8.1, Server 2012 R2      header of 128 bytes; entries that start
                                 with ``10ts``
Windows 10, Windows 11           header of the size its first 4 bytes give
                                 (48, or 52 since the Creators Update);
                                 entries that start with ``10ts``
===============================  ==========================================

Sources:
- https://winreg-kb.readthedocs.io/en/latest/sources/system-keys/Application-compatibility-cache.html
- https://github.com/mandiant/ShimCacheParser (as shipped with regipy:
  ``regipy/plugins/system/external/ShimCacheParser.py``)
- https://github.com/EricZimmerman/AppCompatCacheParser

Not read: the entries of 64-bit Windows XP (the sources give them the
Server 2003 layout, which is read), the data that follows an entry of
Windows 7 and later (Zimmerman reads a tag in it on Windows 10 and 11 as
"executed"; no second source describes it), and entries in the slack of the
value.

This module imports nothing from the package (``parser.py`` imports it).
"""

from __future__ import annotations

import binascii
import struct
from dataclasses import dataclass, field
from typing import List, Optional

SIGNATURE_XP = 0xDEADBEEF
SIGNATURE_2003_VISTA = 0xBADC0FFE
SIGNATURE_WIN7 = 0xBADC0FEE
ENTRY_SIGNATURE_WIN80 = b"00ts"
ENTRY_SIGNATURE_WIN81_10 = b"10ts"

# The bit of the insertion flags that the sources name "executed" (set by
# CSRSS); winreg-kb marks the meaning as not confirmed
INSERT_FLAG_EXECUTED = 0x00000002

LAYOUT_XP = "Windows XP"
LAYOUT_2003_VISTA = "Server 2003 / Vista / Server 2008"
LAYOUT_WIN7 = "Windows 7 / Server 2008 R2"
LAYOUT_WIN80 = "Windows 8.0 / Server 2012"
LAYOUT_WIN81 = "Windows 8.1 / Server 2012 R2"
LAYOUT_WIN10 = "Windows 10 / 11"

_XP_HEADER_SIZE = 400
_XP_ENTRY_SIZE = 552
_XP_PATH_SIZE = 528
_XP_LRU_OFFSET = 16
_WIN8_HEADER_SIZE = 128
_WIN7_HEADER_SIZE = 128
_ENTRY_HEADER_SIZE = 12  # signature, checksum, size of the entry data


@dataclass(slots=True)
class ShimCacheEntry:
    """
    One entry of the cache.

    ``position`` counts the entries in the order of the stored value from 0
    (on Windows XP: the order of the LRU array). ``path`` is the path as
    stored (Windows 7 and earlier store it with the prefix ``\\??\\``).
    ``filetime`` is the last modification time of the file as stored (0 when
    the entry has none, as every entry of a packaged app on Windows 10 and
    11). A field the layout does not have is None.
    """
    position: int
    offset: int
    path: str
    filetime: int
    # True when the bytes of the path (or of the package name) are no valid
    # UTF-16: what cannot be decoded is U+FFFD in the text, and an odd last
    # byte is left out of it. ``path_raw`` and ``package_raw`` then hold the
    # bytes as stored
    path_replaced: bool = False
    path_raw: Optional[bytes] = None
    package_raw: Optional[bytes] = None
    insert_flags: Optional[int] = None
    shim_flags: Optional[int] = None
    file_size: Optional[int] = None
    # Windows XP: "last update time" (FILETIME) and the slot of the entry
    update_filetime: Optional[int] = None
    slot: Optional[int] = None
    # Windows 8.0 and 8.1: the package name, when the entry has one
    package: Optional[str] = None
    # False when the checksum of the entry (Windows 8.0 and later) does not
    # match its data; None where the layout has no checksum
    checksum_ok: Optional[bool] = None

    @property
    def executed_flag(self) -> Optional[bool]:
        """The "executed" bit of the insertion flags; None where the layout
        has no insertion flags."""
        if self.insert_flags is None:
            return None
        return bool(self.insert_flags & INSERT_FLAG_EXECUTED)


@dataclass(slots=True)
class ShimCacheResult:
    """
    The entries of a value. ``layout`` is None when the value has none of
    the known layouts; ``bits`` is 32 or 64 where the layout differs by it
    and the value has an entry to tell. ``problems`` holds, as texts, what is
    in the value and could not be read: with a problem, entries can be
    missing.
    """
    layout: Optional[str] = None
    bits: Optional[int] = None
    entries: List[ShimCacheEntry] = field(default_factory=list)
    problems: List[str] = field(default_factory=list)

    @property
    def layout_text(self) -> Optional[str]:
        """The layout with its bits, as it is stored and shown."""
        if self.layout is None:
            return None
        if self.bits is None:
            return self.layout
        return f"{self.layout} ({self.bits:d} bit)"


def parse_appcompatcache(data: bytes) -> ShimCacheResult:
    """
    The entries of an ``AppCompatCache`` value.

    Never raises for what the value holds: an entry that cannot be read, a
    value that ends early and a layout that is not known are texts in
    ``problems``, and the entries that could be read are kept.
    """
    result = ShimCacheResult()
    data = bytes(data)
    if len(data) < 4:
        result.problems.append(
            f"the value has {len(data):d} bytes, fewer than a signature"
        )
        return result

    first = struct.unpack_from("<I", data, 0)[0]
    try:
        if first == SIGNATURE_XP:
            result.layout = LAYOUT_XP
            _read_xp(data, result)
        elif first == SIGNATURE_2003_VISTA:
            result.layout = LAYOUT_2003_VISTA
            _read_table(data, result, table_start=8, layouts=(_VISTA_32, _VISTA_64))
        elif first == SIGNATURE_WIN7:
            result.layout = LAYOUT_WIN7
            _read_table(
                data, result, table_start=_WIN7_HEADER_SIZE, layouts=(_WIN7_32, _WIN7_64)
            )
        elif (
            first != _WIN8_HEADER_SIZE
            and 0x30 <= first <= len(data) - 4
            and data[first:first + 4] == ENTRY_SIGNATURE_WIN81_10
        ):
            # Before the test for Windows 8: the first entry of a Windows 10
            # value can end at offset 128, so that the second one starts
            # where Windows 8.1 has its first. Windows 8 has 128 as its
            # first number (winreg-kb), Windows 10 the size of its header
            result.layout = LAYOUT_WIN10
            _read_tagged(data, result, start=first, signature=ENTRY_SIGNATURE_WIN81_10, win10=True)
        elif data[_WIN8_HEADER_SIZE:_WIN8_HEADER_SIZE + 4] == ENTRY_SIGNATURE_WIN80:
            result.layout = LAYOUT_WIN80
            _read_tagged(
                data, result, start=_WIN8_HEADER_SIZE, signature=ENTRY_SIGNATURE_WIN80,
                win10=False,
            )
        elif data[_WIN8_HEADER_SIZE:_WIN8_HEADER_SIZE + 4] == ENTRY_SIGNATURE_WIN81_10:
            result.layout = LAYOUT_WIN81
            _read_tagged(
                data, result, start=_WIN8_HEADER_SIZE, signature=ENTRY_SIGNATURE_WIN81_10,
                win10=False,
            )
        elif first == _WIN8_HEADER_SIZE and len(data) == _WIN8_HEADER_SIZE:
            # A header of Windows 8 and nothing after it: a cache without
            # entries, the layout (8.0 or 8.1) cannot be told
            result.layout = "Windows 8.0 / 8.1"
        elif first in (0x30, 0x34) and len(data) == first:
            # The same for Windows 10 and 11
            result.layout = LAYOUT_WIN10
        else:
            result.problems.append(
                f"the layout is not known (the value has {len(data):d} bytes and "
                f"starts with {data[:8].hex()}); no entry was read"
            )
    except struct.error as e:
        # Every read is checked against the length before; kept so that a
        # mistake in a check cannot end the reading of the hive
        result.problems.append(
            f"reading stopped after {len(result.entries):d} entries ({e}); entries "
            f"may be missing"
        )
    return result


def _decode_path(raw: bytes) -> tuple:
    """``(path, replaced)`` of path bytes in UTF-16 little-endian.
    ``replaced`` is True when the bytes are no valid UTF-16: what cannot be
    decoded is U+FFFD in the path, and an odd last byte is left out."""
    odd = len(raw) % 2
    even = raw[:len(raw) - odd]
    try:
        return even.decode("utf-16-le"), bool(odd)
    except UnicodeDecodeError:
        return even.decode("utf-16-le", "replace"), True


# ---------------------------------------------------------------------------
# Windows XP
# ---------------------------------------------------------------------------

def _read_xp(data: bytes, result: ShimCacheResult) -> None:
    """
    Windows XP, 32 bit. Header (400 bytes): signature, number of entries,
    number of entries in the LRU array, 4 bytes unknown, the LRU array of
    4-byte slot numbers. A slot (552 bytes): the path (528 bytes, UTF-16
    with an end character, the rest can hold older data), the last
    modification time, the file size, the last update time.

    The entries are read in the order of the LRU array, as Zimmerman does
    (winreg-kb leaves open which end of the array is the newest). A slot the
    array does not name is read after them: Mandiant's parser reads the slots
    in their order and so gives these too.
    """
    result.bits = 32
    if len(data) < _XP_HEADER_SIZE:
        result.problems.append(
            f"the value has {len(data):d} bytes, fewer than the header of "
            f"{_XP_HEADER_SIZE:d}; no entry was read"
        )
        return
    slot_count, lru_count = struct.unpack_from("<II", data, 4)
    slots_that_fit = (len(data) - _XP_HEADER_SIZE) // _XP_ENTRY_SIZE
    if slot_count > slots_that_fit:
        result.problems.append(
            f"the header counts {slot_count:d} entries and the value has room for "
            f"{slots_that_fit:d}; the others were not read"
        )
        slot_count = slots_that_fit
    lru_room = (_XP_HEADER_SIZE - _XP_LRU_OFFSET) // 4
    if lru_count > lru_room:
        result.problems.append(
            f"the header counts {lru_count:d} entries in the LRU array, which has "
            f"room for {lru_room:d}"
        )
        lru_count = lru_room

    order: List[int] = []
    seen = set()
    for index in range(lru_count):
        slot = struct.unpack_from("<I", data, _XP_LRU_OFFSET + index * 4)[0]
        if slot >= slot_count:
            result.problems.append(
                f"entry {index:d} of the LRU array names slot {slot:d}, which the "
                f"value does not have; no entry was read for it"
            )
            continue
        if slot in seen:
            result.problems.append(
                f"slot {slot:d} is in the LRU array more than once; it was read once"
            )
            continue
        seen.add(slot)
        order.append(slot)
    order.extend(slot for slot in range(slot_count) if slot not in seen)

    for slot in order:
        at = _XP_HEADER_SIZE + slot * _XP_ENTRY_SIZE
        raw_path = data[at:at + _XP_PATH_SIZE]
        end = _utf16_end(raw_path)
        stored_path = raw_path[:end]
        path, replaced = _decode_path(stored_path)
        filetime, file_size, update_filetime = struct.unpack_from(
            "<QQQ", data, at + _XP_PATH_SIZE
        )
        if not path and not filetime and not update_filetime and not file_size:
            # An empty slot (Mandiant and Zimmerman skip every slot without
            # a path; here one that still holds a time or a size is kept)
            continue
        result.entries.append(ShimCacheEntry(
            position=len(result.entries),
            offset=at,
            path=path,
            filetime=filetime,
            path_replaced=replaced,
            path_raw=bytes(stored_path) if replaced else None,
            file_size=file_size,
            update_filetime=update_filetime,
            slot=slot,
        ))


def _utf16_end(raw: bytes) -> int:
    """The offset of the first 2-byte end character at an even offset; the
    length (made even) when there is none."""
    for offset in range(0, len(raw) - 1, 2):
        if raw[offset] == 0 and raw[offset + 1] == 0:
            return offset
    return len(raw) - (len(raw) % 2)


# ---------------------------------------------------------------------------
# Server 2003, Vista, Server 2008, Windows 7, Server 2008 R2: a table
# ---------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class _TableLayout:
    """Where the fields of a table entry are; ``wide`` for 8-byte offsets."""
    bits: int
    entry_size: int
    offset_at: int
    time_at: int
    flags_at: int
    wide: bool


_VISTA_32 = _TableLayout(bits=32, entry_size=24, offset_at=4, time_at=8, flags_at=16, wide=False)
_VISTA_64 = _TableLayout(bits=64, entry_size=32, offset_at=8, time_at=16, flags_at=24, wide=True)
_WIN7_32 = _TableLayout(bits=32, entry_size=32, offset_at=4, time_at=8, flags_at=16, wide=False)
_WIN7_64 = _TableLayout(bits=64, entry_size=48, offset_at=8, time_at=16, flags_at=24, wide=True)


def _path_field(data: bytes, at: int, layout: _TableLayout) -> tuple:
    """``(size, maximum size, offset)`` of the path of the entry at ``at``."""
    size, maximum = struct.unpack_from("<HH", data, at)
    offset = struct.unpack_from("<Q" if layout.wide else "<I", data, at + layout.offset_at)[0]
    return size, maximum, offset


def _plausible(data: bytes, table_start: int, count: int, layout: _TableLayout) -> bool:
    """
    Whether the first entry of the table reads as ``layout``: its path has an
    even size not over the maximum and lies after the table inside the value
    (the test of Zimmerman's parser). A 64-bit entry read as 32 bit has its
    padding as offset (0), a 32-bit entry read as 64 bit its time.
    """
    if count == 0 or table_start + layout.entry_size > len(data):
        return False
    size, maximum, offset = _path_field(data, table_start, layout)
    table_end = table_start + count * layout.entry_size
    return (
        size % 2 == 0
        and maximum >= size
        and offset >= table_end
        and offset + size <= len(data)
    )


def _read_table(data: bytes, result: ShimCacheResult, *, table_start: int, layouts: tuple) -> None:
    """
    A header with the number of entries at offset 4, then a table of
    entries of a fixed size; each names the offset and the size of its path
    in the value.

    Server 2003 keeps the file size where Vista and later keep the insertion
    flags and the shim flags (8 bytes); the signature is the same. As
    Mandiant's parser does: when one entry has more than 3 in the first 4 of
    these bytes, they are read as file sizes, else as flags. Windows 7 has
    flags.
    """
    if len(data) < 8:
        result.problems.append(
            f"the value has {len(data):d} bytes, fewer than the header; no entry was read"
        )
        return
    count = struct.unpack_from("<I", data, 4)[0]
    if count == 0:
        return
    if len(data) < table_start:
        result.problems.append(
            f"the value has {len(data):d} bytes, fewer than the header of "
            f"{table_start:d}; none of the {count:d} entries was read"
        )
        return

    layout_32, layout_64 = layouts
    if _plausible(data, table_start, count, layout_64):
        layout = layout_64
    elif _plausible(data, table_start, count, layout_32):
        layout = layout_32
    else:
        result.problems.append(
            f"the first of the {count:d} entries reads neither as a 32-bit nor as a "
            f"64-bit entry; no entry was read"
        )
        return
    result.bits = layout.bits

    # The table lies inside the value: the path of the first entry, which is
    # inside the value, lies after the table (_plausible)

    words = [
        struct.unpack_from("<II", data, table_start + n * layout.entry_size + layout.flags_at)
        for n in range(count)
    ]
    # Windows 7 has flags; for the older signature see the docstring
    file_sizes = result.layout == LAYOUT_2003_VISTA and any(low > 3 for low, _high in words)

    for n in range(count):
        at = table_start + n * layout.entry_size
        size, _maximum, offset = _path_field(data, at, layout)
        if offset + size > len(data):
            result.problems.append(
                f"the path of entry {n:d} (offset {offset:d}, {size:d} bytes) lies past "
                f"the end of the value ({len(data):d} bytes); the entry was not read"
            )
            continue
        stored_path = data[offset:offset + size]
        path, replaced = _decode_path(stored_path)
        low, high = words[n]
        entry = ShimCacheEntry(
            position=n,
            offset=at,
            path=path,
            filetime=struct.unpack_from("<Q", data, at + layout.time_at)[0],
            path_replaced=replaced,
            path_raw=bytes(stored_path) if replaced else None,
        )
        if file_sizes:
            entry.file_size = low | (high << 32)
        else:
            entry.insert_flags = low
            entry.shim_flags = high
        result.entries.append(entry)


# ---------------------------------------------------------------------------
# Windows 8.0 and later: entries with a signature
# ---------------------------------------------------------------------------

def _read_tagged(
    data: bytes,
    result: ShimCacheResult,
    *,
    start: int,
    signature: bytes,
    win10: bool,
) -> None:
    """
    Entries one after the other from ``start``. Each: the signature, a
    checksum (CRC-32 of the entry data, as Mandiant's parser says; it holds
    for every entry of the hives this was checked on), the size of the entry
    data, then the entry data:

    - Windows 8.0 and 8.1: size of the path, path, size of the package name,
      package name, insertion flags, shim flags, last modification time,
      size of the data, data (Mandiant, Zimmerman and dissect read both so;
      winreg-kb gives Windows 8.0 no package name).
    - Windows 10 and 11: size of the path, path, last modification time,
      size of the data, data.

    Reading stops at an entry whose size reaches past the value or whose
    signature is not there; bytes left over are reported unless they are all
    0.
    """
    position = start
    while position + _ENTRY_HEADER_SIZE <= len(data):
        if data[position:position + 4] != signature:
            break
        checksum, size = struct.unpack_from("<II", data, position + 4)
        body_at = position + _ENTRY_HEADER_SIZE
        if body_at + size > len(data):
            result.problems.append(
                f"entry {len(result.entries):d} at offset {position:d} has {size:d} bytes "
                f"of data and the value ends after {len(data) - body_at:d}; reading "
                f"stopped, the entries after it were not read"
            )
            return
        body = data[body_at:body_at + size]
        entry = _tagged_entry(body, win10)
        if entry is None:
            result.problems.append(
                f"entry {len(result.entries):d} at offset {position:d} ({size:d} bytes of "
                f"data) is too short for its fields; it was not read"
            )
        else:
            entry.position = len(result.entries)
            entry.offset = position
            entry.checksum_ok = (binascii.crc32(body) & 0xFFFFFFFF) == checksum
            if not entry.checksum_ok:
                result.problems.append(
                    f"the checksum of entry {entry.position:d} at offset {position:d} "
                    f"does not match its data; the entry was read as it is"
                )
            result.entries.append(entry)
        position = body_at + size

    rest = data[position:]
    if rest.strip(b"\x00"):
        after = (
            f"after entry {len(result.entries) - 1:d}" if result.entries
            else "where the first entry is looked for"
        )
        result.problems.append(
            f"{len(rest):d} bytes {after} (from offset {position:d}) are no entry; "
            f"entries may be missing"
        )


def _tagged_entry(body: bytes, win10: bool) -> Optional[ShimCacheEntry]:
    """The entry of the entry data ``body``; None when it is too short."""
    at = 0
    if at + 2 > len(body):
        return None
    path_size = struct.unpack_from("<H", body, at)[0]
    at += 2
    if at + path_size > len(body):
        return None
    stored_path = body[at:at + path_size]
    path, replaced = _decode_path(stored_path)
    path_raw = bytes(stored_path) if replaced else None
    at += path_size

    package: Optional[str] = None
    package_raw: Optional[bytes] = None
    insert_flags: Optional[int] = None
    shim_flags: Optional[int] = None
    if not win10:
        if at + 2 > len(body):
            return None
        package_size = struct.unpack_from("<H", body, at)[0]
        at += 2
        if at + package_size > len(body):
            return None
        if package_size:
            stored_package = body[at:at + package_size]
            package, package_replaced = _decode_path(stored_package)
            if package_replaced:
                package_raw = bytes(stored_package)
                replaced = True
        at += package_size
        if at + 8 > len(body):
            return None
        insert_flags, shim_flags = struct.unpack_from("<II", body, at)
        at += 8

    if at + 8 > len(body):
        return None
    filetime = struct.unpack_from("<Q", body, at)[0]
    return ShimCacheEntry(
        position=0,
        offset=0,
        path=path,
        filetime=filetime,
        path_replaced=replaced,
        path_raw=path_raw,
        package_raw=package_raw,
        insert_flags=insert_flags,
        shim_flags=shim_flags,
        package=package,
    )
