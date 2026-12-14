"""
Names of registry keys and values as the hive stores them (#213).

A hive stores a key name or a value name either in a 1-byte form (the flag
``KEY_COMP_NAME`` of the key record, ``VALUE_COMP_NAME`` of the value record)
or as UTF-16LE. regipy decodes the 1-byte form as ASCII and puts U+FFFD for
every byte above 0x7F, so ``Jörg`` and ``Jürg`` both arrive as ``J�rg``.

Here the 1-byte form is decoded as Latin-1: each byte is the character of the
same number (0xE4 is ``ä``, 0x80 is U+0080). The sources for this are the
kernel source of Windows Server 2003 (Windows Research Kernel, ``cmname.c``:
``CmpCopyName`` stores a name in the 1-byte form when no character is above
U+00FF and keeps the low byte, ``CmpCopyCompressedName`` widens each byte to
the character of the same number) and the format description of Maxim
Suhanov ("an extended ASCII string means a string made from UTF-16LE
characters with codes less than 256 by removing the null byte … from each
character"). A name in the UTF-16 form, and an empty value name, keep what
regipy gives. Which form a name has is decided by the flag, as regipy does;
the version of the hive is not looked at.

- ``key_name(key)``: the name of a key read from the bytes of its record,
  which regipy keeps on every key it hands over.
- ``iter_named_values(key, **kwargs)``: the values of ``key.iter_values``,
  each with its name read from its value record. regipy hands over no bytes
  of a value name, so the key's list of value records is read here in step
  with regipy: each time regipy hands over a value, the next entry of the
  list and the record it points to are read (and the records after it that
  regipy skips, up to the next one it does not skip), and the value is
  paired with that record. Only the record of the current pair is kept, and
  nothing is read that regipy has not read before. The pair is checked: the
  name regipy gave must be the record's name decoded the way regipy decodes
  it, and the data type regipy gives the value (when it gives one) must be
  the record's. When the check fails, or an entry or a record cannot be
  read, the value keeps regipy's name, and so do the values after it, which
  are then handed on without any read here. The position of the hive's
  stream is put back after each read, also when the read raises.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterator, Optional, Tuple

from core.logging import get_logger

LOGGER = get_logger("extractors.system.registry.names")

# Data type of a value record that regipy 5.2.0 skips without handing it over
# (``NKRecord.iter_values``: "Skip this unknown data type")
_TYPE_SKIPPED_BY_REGIPY = 0x200000

# regipy's name of the value without a name
_DEFAULT_VALUE_NAME = "(default)"


def _flag(flags: Any, name: str) -> bool:
    return bool(getattr(flags, name, False))


def key_name(key) -> str:
    """
    The name of ``key``: a name in the 1-byte form decoded as Latin-1, any
    other name as regipy gives it (``key.name``).

    Only a key that carries the bytes of its name (``header.key_name_string``,
    as regipy's key records do) is read here; any other object gives
    ``key.name``, and so does a key whose header cannot be read. What
    ``key.name`` raises is raised.
    """
    try:
        header = getattr(key, "header", None)
        raw = getattr(header, "key_name_string", None)
        if isinstance(raw, (bytes, bytearray)) and _flag(getattr(header, "flags", None), "KEY_COMP_NAME"):
            return bytes(raw).decode("latin-1")
    except Exception as e:
        LOGGER.debug("Name of a key could not be read from its record: %s", e)
    return key.name


@dataclass(frozen=True, slots=True)
class _ValueRecord:
    """A value record of the key's list: its name read right, its name as
    regipy decodes it, and its data type as regipy gives it."""
    name: str
    regipy_name: str
    regipy_type: str
    skipped_by_regipy: bool


def _regipy_type(data_type: Any) -> str:
    """The data type as regipy's ``Value.value_type`` gives it, as text."""
    number = int(data_type)
    if number > 0xFFFF0000:
        # regipy: a DEVPROP type is given as the type of its low 16 bits
        from construct import Int32ul
        from regipy.structs import VALUE_TYPE_ENUM

        return str(VALUE_TYPE_ENUM.parse(Int32ul.build(number & 0xFFFF)))
    return str(data_type)


def _read_record(stream, list_start: int, index: int) -> _ValueRecord:
    """
    The value record that entry ``index`` of a key's value list points to:
    one offset and one record are read, as regipy reads them. Raises when the
    entry or the record cannot be read (regipy stops there too). The caller
    puts the stream's position back.
    """
    from construct import Int32ul
    from regipy.structs import REGF_HEADER_SIZE, VALUE_KEY

    stream.seek(list_start + 4 * index)
    offset = Int32ul.parse_stream(stream)
    stream.seek(REGF_HEADER_SIZE + 4 + offset)
    vk = VALUE_KEY.parse_stream(stream)
    raw = bytes(vk.name)
    if vk.name_size == 0:
        name = regipy_name = _DEFAULT_VALUE_NAME
    elif _flag(vk.flags, "VALUE_COMP_NAME"):
        name = raw.decode("latin-1")
        regipy_name = raw.decode("ascii", errors="replace")
    else:
        name = regipy_name = raw.decode("utf-16-le", errors="replace")
    return _ValueRecord(
        name=name,
        regipy_name=regipy_name,
        regipy_type=_regipy_type(vk.data_type),
        skipped_by_regipy=int(vk.data_type) == _TYPE_SKIPPED_BY_REGIPY,
    )


class _RecordReader:
    """
    Reads a key's list of value records one entry at a time, in the order
    regipy reads it, and keeps nothing of the records it has handed on.
    """

    def __init__(self, stream, list_start: int, count: int):
        self._stream = stream
        self._list_start = list_start
        self._count = count
        self._index = 0

    def next_record(self) -> Optional[_ValueRecord]:
        """
        The next record that regipy does not skip, after the records it
        skips; None when the list has no more entries, or when the stream's
        position, an entry or a record cannot be read.

        The stream's position is put back, also when reading raises. When
        putting it back raises, that is raised: regipy would go on reading
        from a place that is not its own and hand over wrong values.
        """
        try:
            position = self._stream.tell()
        except Exception as e:
            LOGGER.debug("Value names of a key not read: the stream's position cannot be read: %s", e)
            return None
        try:
            try:
                while self._index < self._count:
                    index = self._index
                    self._index += 1
                    record = _read_record(self._stream, self._list_start, index)
                    if not record.skipped_by_regipy:
                        return record
                return None
            except Exception as e:
                LOGGER.debug("Value names of a key could not be read from its records: %s", e)
                return None
        finally:
            self._stream.seek(position)


def _record_reader(key) -> Optional[_RecordReader]:
    """A reader of the value list of ``key``; None when the key is no regipy
    key record (it has no stream, no number of values or no list offset) or
    these cannot be read."""
    try:
        from regipy.structs import REGF_HEADER_SIZE

        header = getattr(key, "header", None)
        stream = getattr(key, "_stream", None)
        count = getattr(key, "values_count", None)
        list_offset = getattr(header, "values_list_offset", None)
        if (
            stream is None
            or not isinstance(count, int) or isinstance(count, bool)
            or not isinstance(list_offset, int) or isinstance(list_offset, bool)
        ):
            return None
        return _RecordReader(stream, REGF_HEADER_SIZE + 4 + list_offset, count)
    except Exception as e:
        LOGGER.debug("Value names of a key not read: %s", e)
        return None


def _pair_holds(record: _ValueRecord, value) -> bool:
    """Whether ``value`` is the value of ``record``; False also when the
    value's name or type cannot be read."""
    try:
        if record.regipy_name != getattr(value, "name", None):
            return False
        value_type = getattr(value, "value_type", None)
        return value_type is None or str(value_type) == record.regipy_type
    except Exception:
        return False


def iter_named_values(key, **kwargs) -> Iterator[Tuple[Any, str]]:
    """
    ``(value, name)`` for each value that ``key.iter_values(**kwargs)``
    hands over, in its order. ``name`` is the name read from the value's
    record when the pair is checked (see the module); otherwise regipy's name
    (``value.name``), for this value and every one after it. The record of a
    value is read after regipy has handed the value over. What
    ``key.iter_values`` raises is raised here, after the values it handed
    over before; the read of the records raises nothing of its own, except
    when the stream's position cannot be put back (see
    ``_RecordReader.next_record``).
    """
    reader = _record_reader(key)
    for value in key.iter_values(**kwargs):
        name = getattr(value, "name", None)
        if reader is not None:
            record = reader.next_record()
            if record is not None and _pair_holds(record, value):
                name = record.name
            else:
                # No pair, or nothing more can be read: no name is taken from
                # a record any more, and nothing more is read for this key
                reader = None
        yield value, name
