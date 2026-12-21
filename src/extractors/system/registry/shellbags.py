"""
The shell items of one value of a ``BagMRU`` key (Shellbags, #17).

The Windows shell keeps, per user, a tree of keys below ``BagMRU``: every
key stands for a folder (or another item of the shell: a drive, a Control
Panel page, a network place, a ZIP file opened as a folder) that was shown
in an Explorer window (after the literature also in the Open or Save dialog
of a program), or that lies on the path to such a folder.
The numbered values of a key (``0``, ``1``, ...) each hold the shell item of
one child, and the subkey of the same name is that child.

The item is decoded by libfwsi (``pyfwsi``) through the code of regipy's
shellbags plugin, which gives the kind of an item and its part of the path
(with regipy's table of known folder GUIDs); the property store of a "users
property view" item is read with libfwps (``pyfwps``). Only the two static
functions of the plugin are used, not its walk of the keys: the walk is in
``parser.py``.

The times of a folder item are FAT times (2 seconds apart) that Windows
stores in UTC (libfwsi documentation: "Windows Shell Item format"); a time
whose stored number is 0 is no time.

This module imports nothing from the package (``parser.py`` imports it).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, List, Optional, Tuple

# The code page for names an item stores in a 1-byte form: regipy's default
DEFAULT_CODEPAGE = "cp1252"

# What regipy's plugin calls an item it has no branch for
UNKNOWN_TYPE = "unknown"


class ShellItemsUnavailable(Exception):
    """libfwsi, libfwps or regipy's shellbags plugin cannot be imported: no
    shell item can be decoded. The text says which import failed."""


class ShellItemError(Exception):
    """The bytes of a value could not be read as a list of shell items."""


@dataclass(slots=True)
class ShellItem:
    """
    One shell item.

    ``segment`` is the item's part of the path, ``shell_type`` the kind as
    regipy's plugin names it (``Directory``, ``Volume``, ``Root Folder``,
    ``Network Location``, ``Control Panel Category``, ``Control Panel Item``,
    ``Users Property View`` or ``unknown``), ``item_class`` the name of the
    libfwsi class. ``named`` is False when the item has no name that could be
    read (the segment is then ``<UNKNOWN: 0x..>`` with the class type).
    The times are in UTC; None when the item has none or its time cannot be
    read. ``modified_fat``, ``created_fat`` and ``accessed_fat`` are the
    stored numbers of the times as libfwsi hands them over (a FAT date and
    time, 32 bit; 0 is no time), None when the item keeps no such time.
    ``notes`` holds what of the item could not be read.
    """
    segment: str
    shell_type: str
    item_class: str
    class_type: Optional[int]
    named: bool
    modified: Optional[datetime] = None
    created: Optional[datetime] = None
    accessed: Optional[datetime] = None
    modified_fat: Optional[int] = None
    created_fat: Optional[int] = None
    accessed_fat: Optional[int] = None
    parsing_path: Optional[str] = None
    location_description: Optional[str] = None
    notes: List[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _Decoder:
    pyfwsi: Any
    type_of: Callable[[Any], str]
    segment_of: Callable[[Any], Tuple[Any, Any, Any]]


_decoder: Optional[_Decoder] = None


def _load() -> _Decoder:
    """The libraries, imported once; ``ShellItemsUnavailable`` when one is
    missing."""
    global _decoder
    if _decoder is not None:
        return _decoder
    try:
        import pyfwps  # noqa: F401  (regipy's plugin imports it per item)
        import pyfwsi
        from regipy.plugins.usrclass.shellbags_usrclass import ShellBagUsrclassPlugin
    except Exception as e:
        raise ShellItemsUnavailable(f"{type(e).__name__}: {e}") from e

    # Both are static methods; the second takes the plugin as its first
    # argument and uses only static methods of it, so the class stands in for
    # an instance. The plugin of NTUSER.DAT has the same two functions
    # without the branch for a known folder identifier
    plugin = ShellBagUsrclassPlugin
    try:
        type_of = plugin._get_shell_item_type
        segment_function = plugin._parse_shell_item_path_segment
    except AttributeError as e:
        raise ShellItemsUnavailable(
            f"regipy's shellbags plugin has no such function ({e})"
        ) from e
    _decoder = _Decoder(
        pyfwsi=pyfwsi,
        type_of=type_of,
        segment_of=lambda item: segment_function(plugin, item),
    )
    return _decoder


def check_available() -> None:
    """Raises ``ShellItemsUnavailable`` when shell items cannot be decoded."""
    _load()


def decode_shell_items(data: bytes, codepage: str = DEFAULT_CODEPAGE) -> List[ShellItem]:
    """
    The shell items of the data of one numbered ``BagMRU`` value, in their
    order (Explorer writes one item per value).

    Raises:
        ShellItemsUnavailable: the libraries are not there
        ShellItemError: libfwsi cannot read the bytes as a list of items
    """
    decoder = _load()
    try:
        item_list = decoder.pyfwsi.item_list()
        item_list.copy_from_byte_stream(bytes(data), ascii_codepage=codepage)
        raw_items = list(item_list.items)
    except Exception as e:
        raise ShellItemError(f"{type(e).__name__}: {e}") from e
    return [_decode_item(decoder, raw_item) for raw_item in raw_items]


def _decode_item(decoder: _Decoder, raw_item: Any) -> ShellItem:
    notes: List[str] = []

    try:
        class_type: Optional[int] = int(raw_item.class_type)
    except Exception as e:
        class_type = None
        notes.append(f"class type not read ({type(e).__name__}: {e})")

    try:
        shell_type = str(decoder.type_of(raw_item))
    except Exception as e:
        shell_type = UNKNOWN_TYPE
        notes.append(f"kind not read ({type(e).__name__}: {e})")

    segment: Optional[str] = None
    parsing_path: Optional[str] = None
    description: Optional[str] = None
    try:
        raw_segment, raw_parsing_path, raw_description = decoder.segment_of(raw_item)
        segment = _text(raw_segment)
        parsing_path = _text(raw_parsing_path)
        description = _text(raw_description)
    except Exception as e:
        notes.append(f"name not read ({type(e).__name__}: {e})")

    unknown = "<UNKNOWN: 0x{0:02x}>".format(class_type if class_type is not None else 0)
    named = bool(segment) and segment != unknown
    if not segment:
        # regipy's text for an item without a name it can read
        segment = unknown

    item = ShellItem(
        segment=segment,
        shell_type=shell_type,
        item_class=type(raw_item).__name__,
        class_type=class_type,
        named=named,
        parsing_path=parsing_path or None,
        location_description=description or None,
        notes=notes,
    )

    if isinstance(raw_item, decoder.pyfwsi.file_entry):
        item.modified, item.modified_fat = _fat_time(raw_item, "modification", notes)
        try:
            blocks = list(raw_item.extension_blocks)
        except Exception as e:
            blocks = []
            notes.append(f"extension blocks not read ({type(e).__name__}: {e})")
        for block in blocks:
            if isinstance(block, decoder.pyfwsi.file_entry_extension):
                item.created, item.created_fat = _fat_time(block, "creation", notes)
                item.accessed, item.accessed_fat = _fat_time(block, "access", notes)
    return item


def _text(value: Any) -> Optional[str]:
    if value is None:
        return None
    return value if isinstance(value, str) else str(value)


def _fat_time(source: Any, name: str, notes: List[str]) -> Tuple[Optional[datetime], Optional[int]]:
    """
    The ``name`` time of a file entry or of its extension block: the time in
    UTC and the stored number. The time is None when the stored number is 0
    (no time). A number libfwsi cannot read as a date gives no time and a
    note; the number is kept.
    """
    stored: Optional[int] = None
    try:
        number = getattr(source, f"get_{name}_time_as_integer")()
        if isinstance(number, int) and not isinstance(number, bool):
            stored = number
        if number == 0:
            return None, stored
        value = getattr(source, f"get_{name}_time")()
    except Exception as e:
        notes.append(f"{name} time not read ({type(e).__name__}: {e})")
        return None, stored
    if not isinstance(value, datetime):
        notes.append(f"{name} time not read (libfwsi gave {type(value).__name__})")
        return None, stored
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc), stored
    return value.astimezone(timezone.utc), stored


def join_path(parent: str, segment: str) -> str:
    """``segment`` below ``parent``: joined with one ``\\`` (a drive item is
    named ``C:\\`` and brings its own)."""
    if not parent:
        return segment
    if parent.endswith("\\"):
        return parent + segment
    return f"{parent}\\{segment}"


def mru_positions(data: Any) -> Optional[List[int]]:
    """
    The numbers of an ``MRUListEx`` value in their order: 4-byte numbers,
    the most recently used first, ended by ``0xFFFFFFFF``. None when the data
    is not bytes.
    """
    if not isinstance(data, (bytes, bytearray)):
        return None
    numbers: List[int] = []
    for offset in range(0, len(data) - 3, 4):
        number = int.from_bytes(data[offset:offset + 4], "little")
        if number == 0xFFFFFFFF:
            break
        numbers.append(number)
    return numbers
