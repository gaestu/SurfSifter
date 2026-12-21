"""Made-up registry data for the tests of Registry Reader's AppCompatCache
(#18) and Shellbags (#17) handlers, built after the format descriptions the
readers name (``extractors/system/registry/shimcache.py`` and
``shellbags.py``): values of the ``AppCompatCache`` key in every layout, and
shell items as the numbered values of a ``BagMRU`` key hold them.

Everything is made up: paths, names, times.
"""
from __future__ import annotations

import binascii
import struct
from datetime import datetime
from typing import Iterable, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# AppCompatCache values
# ---------------------------------------------------------------------------

FT_A = 133666049661234567  # 2024-07-28 01:49:26.1234567 UTC
FT_B = 133000000000000000  # 2022-06-18 04:26:40 UTC
FT_A_UTC = "2024-07-28T01:49:26.123456+00:00"
FT_B_UTC = "2022-06-18T04:26:40+00:00"


def utf16(text: str) -> bytes:
    return text.encode("utf-16-le")


def xp_value(
    entries: Sequence[Tuple[str, int, int, int]],
    lru: Optional[Sequence[int]] = None,
    slot_count: Optional[int] = None,
    lru_count: Optional[int] = None,
) -> bytes:
    """
    A Windows XP value. ``entries``: ``(path, last modified, file size, last
    update)`` per slot; ``lru``: the slot numbers in the LRU array (the slots
    in their order when not given).
    """
    lru = list(range(len(entries))) if lru is None else list(lru)
    header = bytearray(400)
    struct.pack_into(
        "<III", header, 0, 0xDEADBEEF,
        len(entries) if slot_count is None else slot_count,
        len(lru) if lru_count is None else lru_count,
    )
    for index, slot in enumerate(lru[:96]):
        struct.pack_into("<I", header, 16 + index * 4, slot)
    body = b""
    for path, modified, size, update in entries:
        raw = utf16(path) + b"\x00\x00"
        # After the end character a slot can hold what an older path left
        raw += b"\x41\x00" * ((528 - len(raw)) // 2)
        body += raw[:528] + struct.pack("<QQQ", modified, size, update)
    return bytes(header) + body


def table_value(
    signature: int,
    entries: Sequence[Tuple[str, int, int, int]],
    *,
    bits: int,
    win7: bool,
    count: Optional[int] = None,
) -> bytes:
    """
    A value of Server 2003 / Vista / Server 2008 (``win7`` false) or of
    Windows 7 / Server 2008 R2. ``entries``: ``(path, last modified, first
    and second 4 bytes of the flags field)``; on Server 2003 the two are the
    file size.
    """
    header_size = 128 if win7 else 8
    if win7:
        entry_size = 32 if bits == 32 else 48
    else:
        entry_size = 24 if bits == 32 else 32
    header = bytearray(header_size)
    struct.pack_into("<II", header, 0, signature, len(entries) if count is None else count)
    strings_at = header_size + len(entries) * entry_size
    table = b""
    strings = b""
    for path, modified, low, high in entries:
        raw = utf16(path)
        offset = strings_at + len(strings)
        if bits == 32:
            entry = struct.pack("<HHIQII", len(raw), len(raw) + 2, offset, modified, low, high)
            if win7:
                entry += struct.pack("<II", 0, 0)  # data size, data offset
        else:
            entry = struct.pack("<HHIQQII", len(raw), len(raw) + 2, 0, offset, modified, low, high)
            if win7:
                entry += struct.pack("<QQ", 0, 0)
        assert len(entry) == entry_size
        table += entry
        strings += raw + b"\x00\x00"
    return bytes(header) + table + strings


def tagged_entry(
    signature: bytes,
    path: str,
    modified: int,
    *,
    win10: bool,
    package: str = "",
    insert_flags: int = 0,
    shim_flags: int = 0,
    data: bytes = b"",
    checksum: Optional[int] = None,
) -> bytes:
    """One entry of Windows 8.0, 8.1 (``win10`` false) or Windows 10 / 11."""
    raw = utf16(path)
    body = struct.pack("<H", len(raw)) + raw
    if not win10:
        raw_package = utf16(package)
        body += struct.pack("<H", len(raw_package)) + raw_package
        body += struct.pack("<II", insert_flags, shim_flags)
    body += struct.pack("<QI", modified, len(data)) + data
    if checksum is None:
        checksum = binascii.crc32(body) & 0xFFFFFFFF
    return signature + struct.pack("<II", checksum, len(body)) + body


def tagged_value(header_size: int, entries: Iterable[bytes]) -> bytes:
    """A value of Windows 8.0 and later: a header that starts with its size,
    then the entries of ``tagged_entry``."""
    header = bytearray(header_size)
    struct.pack_into("<I", header, 0, header_size)
    return bytes(header) + b"".join(entries)


# ---------------------------------------------------------------------------
# Shell items
# ---------------------------------------------------------------------------

# 20D04FE0-3AEA-1069-A2D8-08002B30309D: "My Computer"
MY_COMPUTER_GUID = bytes.fromhex("e04fd020ea3a6910a2d808002b30309d")


def fat_time(moment: Optional[datetime]) -> bytes:
    """A FAT date and time (4 bytes, date first); zero bytes for None."""
    if moment is None:
        return bytes(4)
    date = ((moment.year - 1980) << 9) | (moment.month << 5) | moment.day
    time = (moment.hour << 11) | (moment.minute << 5) | (moment.second // 2)
    return struct.pack("<HH", date, time)


def root_folder_item(guid: bytes = MY_COMPUTER_GUID, sort_index: int = 0x50) -> bytes:
    """A root folder item (class type 0x1F) with a shell folder GUID."""
    return struct.pack("<HBB", 20, 0x1F, sort_index) + guid


def volume_item(name: str = "C:\\") -> bytes:
    """A volume item (class type 0x2F) with the name of a drive."""
    body = name.encode("ascii")
    return struct.pack("<HB", 25, 0x2F) + body + bytes(22 - len(body))


def folder_item(
    name: str,
    modified: Optional[datetime],
    created: Optional[datetime],
    accessed: Optional[datetime],
    short_name: Optional[str] = None,
) -> bytes:
    """
    A file entry item of a folder (class type 0x31) with the extension block
    ``0xBEEF0004`` in its version 9 (Windows 8.1 and later), which holds the
    long name and the creation and access time.
    """
    short = (short_name or name[:8].upper()).encode("ascii") + b"\x00"
    if len(short) % 2:
        short += b"\x00"
    head = struct.pack("<BBI", 0x31, 0, 0) + fat_time(modified) + struct.pack("<H", 0x10) + short
    block_body = (
        struct.pack("<HI", 9, 0xBEEF0004)
        + fat_time(created) + fat_time(accessed)
        + struct.pack("<H", 0x2E)  # identifier
        + struct.pack("<HQQ", 0, 0, 0)  # unknown, file reference, unknown
        + struct.pack("<H", 0)  # size of the localized name
        + struct.pack("<II", 0, 0)  # unknown (version 9), unknown (version 8)
        + utf16(name) + b"\x00\x00"
    )
    block_offset = 2 + len(head)
    block = struct.pack("<H", 2 + len(block_body) + 2) + block_body + struct.pack("<H", block_offset)
    return struct.pack("<H", 2 + len(head) + len(block)) + head + block


def item_list(*items: bytes) -> bytes:
    """The data of a numbered ``BagMRU`` value: the items and the end mark."""
    return b"".join(items) + b"\x00\x00"


def mru_list(*numbers: int) -> bytes:
    """The data of an ``MRUListEx`` value."""
    return b"".join(struct.pack("<I", number) for number in numbers) + b"\xff\xff\xff\xff"


# ---------------------------------------------------------------------------
# The two hives (registry_bam_dam/make_fixture.py writes them with hivex)
# ---------------------------------------------------------------------------

REG_SZ, REG_BINARY, REG_DWORD = "1", "3", "4"


def _key(*names: str) -> Tuple[str, ...]:
    return ("K", *names)


def _value(value_type: str, name: str, data: bytes) -> Tuple[str, ...]:
    return ("V", value_type, name, data.hex())


def spec_lines(spec: List[Tuple[str, ...]]) -> str:
    """The lines of a hive specification for ``fill_from_spec.pl``."""
    return "".join("\t".join(line) + "\n" for line in spec)


# --- shimcache_SYSTEM.hive ---------------------------------------------------

WIN10_PROGRAM = "C:\\Program Files\\Made Up\\tool.exe"
WIN10_PACKAGE = "00000000\t0001000200030004\t0005000600070008\t0009\tMadeUp.App_1a2b3c4d5e6f7"
WIN10_SECOND = "C:\\Windows\\System32\\cmd.exe"
WIN7_FIRST = "\\??\\C:\\Windows\\system32\\notepad.exe"
WIN7_SECOND = "\\??\\D:\\setup.exe"
XP_FIRST = "C:\\WINDOWS\\system32\\calc.exe"
XP_SECOND = "C:\\Documents and Settings\\Example\\tool.exe"


def win10_cache_value() -> bytes:
    """Windows 10 since the Creators Update: a program, a packaged app
    (no time), a second program."""
    signature = b"10ts"
    return tagged_value(0x34, [
        tagged_entry(signature, WIN10_PROGRAM, FT_A, win10=True, data=b"\x01\x02\x03\x04"),
        tagged_entry(signature, WIN10_PACKAGE, 0, win10=True),
        tagged_entry(signature, WIN10_SECOND, FT_B, win10=True),
    ])


def win7_cache_value() -> bytes:
    """Windows 7, 64 bit: the first entry with the "executed" bit."""
    return table_value(
        0xBADC0FEE, [(WIN7_FIRST, FT_A, 0x2, 0x0), (WIN7_SECOND, FT_B, 0x0, 0x1)],
        bits=64, win7=True,
    )


def xp_cache_value() -> bytes:
    """Windows XP: two slots, the second one first in the LRU array."""
    return xp_value(
        [(XP_FIRST, FT_B, 114688, FT_A), (XP_SECOND, FT_A, 2048, FT_B)], lru=[1, 0],
    )


_SESSION_MANAGER = ("Control", "Session Manager")


def shimcache_hive_spec() -> List[Tuple[str, ...]]:
    """
    A SYSTEM hive with the cache of several control sets:

    - ``ControlSet001``: Windows 10 / 11 (``win10_cache_value``)
    - ``ControlSet002``: Windows 7, 64 bit (``win7_cache_value``)
    - ``ControlSet003``: Windows XP, in the key ``AppCompatibility``
    - ``ControlSet004``: the value is a text, not binary data
    - ``ControlSet005``: the key without the value
    - ``ControlSet006``: binary data of no known layout
    - ``Select``: a key that is no control set, with a value
    """
    return [
        _key("ControlSet001", *_SESSION_MANAGER, "AppCompatCache"),
        _value(REG_BINARY, "AppCompatCache", win10_cache_value()),
        _value(REG_DWORD, "CacheMainSdb", struct.pack("<I", 1)),
        _key("ControlSet002", *_SESSION_MANAGER, "AppCompatCache"),
        _value(REG_BINARY, "AppCompatCache", win7_cache_value()),
        _key("ControlSet003", *_SESSION_MANAGER, "AppCompatibility"),
        _value(REG_BINARY, "AppCompatCache", xp_cache_value()),
        _key("ControlSet004", *_SESSION_MANAGER, "AppCompatCache"),
        _value(REG_SZ, "AppCompatCache", utf16("no cache") + b"\x00\x00"),
        _key("ControlSet005", *_SESSION_MANAGER, "AppCompatCache"),
        _value(REG_DWORD, "CacheMainSdb", struct.pack("<I", 1)),
        _key("ControlSet006", *_SESSION_MANAGER, "AppCompatCache"),
        _value(REG_BINARY, "AppCompatCache", bytes(range(1, 65))),
        _key("Select", *_SESSION_MANAGER, "AppCompatCache"),
        _value(REG_BINARY, "AppCompatCache", win10_cache_value()),
    ]


# --- shellbags_USER.hive -----------------------------------------------------

USRCLASS_BAGS = ("Local Settings", "Software", "Microsoft", "Windows", "Shell", "BagMRU")
USRCLASS_NOROAM_BAGS = ("Local Settings", "Software", "Microsoft", "Windows", "ShellNoRoam", "BagMRU")
NTUSER_BAGS = ("Software", "Microsoft", "Windows", "Shell", "BagMRU")

ITEM_MODIFIED = datetime(2021, 3, 4, 10, 20, 30)
ITEM_CREATED = datetime(2020, 1, 2, 3, 4, 6)
ITEM_ACCESSED = datetime(2022, 5, 6, 7, 8, 10)
ITEM_MODIFIED_UTC = "2021-03-04T10:20:30+00:00"
ITEM_CREATED_UTC = "2020-01-02T03:04:06+00:00"
ITEM_ACCESSED_UTC = "2022-05-06T07:08:10+00:00"
PICTURES = "Holiday Pictures 2021"
UNREADABLE_ITEM = bytes(range(40, 120))


def _folder(name: str) -> bytes:
    return item_list(folder_item(name, ITEM_MODIFIED, ITEM_CREATED, ITEM_ACCESSED))


def shellbags_hive_spec() -> List[Tuple[str, ...]]:
    """
    A hive with the BagMRU keys of a ``UsrClass.dat`` and of an
    ``NTUSER.DAT`` side by side (the tests hand each rule the same file).

    Below ``Local Settings\\...\\Shell\\BagMRU``:

    - ``0`` "My Computer" (root folder), ``1`` a drive ``D:\\`` at the top,
      ``3`` a value of 2 bytes without an item (kept in the value record);
      ``MRUListEx`` 1, 0
    - ``0\\0`` the drive ``C:\\``
    - ``0\\0\\0`` the folder ``Users``, ``0\\0\\1`` the folder
      ``Holiday Pictures 2021``, ``0\\0\\2`` bytes that are no shell item;
      ``MRUListEx`` 1, 0, 2
    - ``0\\0\\1\\0`` the folder ``Day 1``: a value without a subkey
    - ``0\\0\\2\\0`` the folder ``Below`` under the unreadable item
    - ``0\\0\\7`` a subkey without a value, ``0\\0\\7\\0`` the folder
      ``Orphan`` below it

    Below ``...\\ShellNoRoam\\BagMRU``: ``0`` the drive ``E:\\``. Below the
    ``BagMRU`` of ``NTUSER.DAT``: ``0`` "My Computer".
    """
    top = USRCLASS_BAGS
    return [
        _key(*top),
        _value(REG_BINARY, "MRUListEx", mru_list(1, 0)),
        _value(REG_BINARY, "NodeSlots", bytes(8)),
        _value(REG_BINARY, "0", item_list(root_folder_item())),
        _value(REG_BINARY, "1", item_list(volume_item("D:\\"))),
        _value(REG_BINARY, "3", item_list()),
        _key(*top, "0"),
        _value(REG_DWORD, "NodeSlot", struct.pack("<I", 1)),
        _value(REG_BINARY, "MRUListEx", mru_list(0)),
        _value(REG_BINARY, "0", item_list(volume_item("C:\\"))),
        _key(*top, "1"),
        _key(*top, "3"),
        _key(*top, "0", "0"),
        _value(REG_DWORD, "NodeSlot", struct.pack("<I", 2)),
        _value(REG_BINARY, "MRUListEx", mru_list(1, 0, 2)),
        _value(REG_BINARY, "0", _folder("Users")),
        _value(REG_BINARY, "1", _folder(PICTURES)),
        _value(REG_BINARY, "2", UNREADABLE_ITEM),
        _key(*top, "0", "0", "0"),
        _value(REG_DWORD, "NodeSlot", struct.pack("<I", 3)),
        _value(REG_BINARY, "MRUListEx", mru_list()),
        _key(*top, "0", "0", "1"),
        _value(REG_DWORD, "NodeSlot", struct.pack("<I", 4)),
        _value(REG_BINARY, "MRUListEx", mru_list(0)),
        _value(REG_BINARY, "0", _folder("Day 1")),
        _key(*top, "0", "0", "2"),
        _value(REG_BINARY, "0", _folder("Below")),
        _key(*top, "0", "0", "2", "0"),
        _key(*top, "0", "0", "7"),
        _value(REG_DWORD, "NodeSlot", struct.pack("<I", 9)),
        _value(REG_BINARY, "0", _folder("Orphan")),
        _key(*top, "0", "0", "7", "0"),
        _key(*USRCLASS_NOROAM_BAGS),
        _value(REG_BINARY, "0", item_list(volume_item("E:\\"))),
        _key(*USRCLASS_NOROAM_BAGS, "0"),
        _key(*NTUSER_BAGS),
        _value(REG_BINARY, "0", item_list(root_folder_item())),
        _key(*NTUSER_BAGS, "0"),
    ]
