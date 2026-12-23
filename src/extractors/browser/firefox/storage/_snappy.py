"""
Values that Firefox compressed with Snappy.

Firefox stores a value of more than 16 bytes in raw Snappy form, without a
frame and without a checksum (dom/localstorage/SnappyUtils.cpp): the size of
the text as a varint, then elements that either hold bytes or copy bytes that
were already written.

``ccl_simplesnappy`` decompresses. It takes the elements as they come and
compares the size at the end, and it does not refuse a copy from before the
start of the text. So the elements are gone through here first: what they
make must be the size the value gives, and that size is counted against the
limit of the file before anything is decompressed.
"""
from __future__ import annotations

import io

import ccl_simplesnappy

from extractors._shared.unread_parts import TextLimit

__all__ = ["decompress"]

# The size is a varint of 32 bits
_SIZE_BYTES = 5


def decompress(data: bytes, limit: TextLimit) -> bytes:
    """
    The bytes of a compressed value.

    Raises:
        ValueError: The value is damaged, or the file gives more text than
            ``limit`` allows
    """
    limit.take_size(_size(data))
    return ccl_simplesnappy.decompress(io.BytesIO(data))


def _size(data: bytes) -> int:
    """The size of the decompressed bytes, counted from the elements."""
    given, position = _given_size(data)
    end = len(data)
    made = 0
    while position < end:
        tag = data[position]
        position += 1
        kind = tag & 3
        if kind == 0:  # bytes that follow
            length = (tag >> 2) + 1
            if length > 60:
                width = length - 60
                length = int.from_bytes(data[position:position + width], "little") + 1
                position += width
            position += length
        else:  # a copy
            width = (1, 2, 4)[kind - 1]
            offset = int.from_bytes(data[position:position + width], "little")
            position += width
            length = (tag >> 2) + 1
            if kind == 1:
                length = ((tag >> 2) & 7) + 4
                offset |= (tag & 0xE0) << 3
            if not 0 < offset <= made:
                raise ValueError("the compressed value is damaged: it copies from outside of the text")
        made += length
    if position > end:
        raise ValueError("the compressed value is damaged: it ends too early")
    if made != given:
        raise ValueError(f"the compressed value is damaged: it gives {made} bytes, not {given}")
    return made


def _given_size(data: bytes) -> tuple[int, int]:
    """The size the value gives, and where its elements start."""
    size = 0
    for index, byte in enumerate(data[:_SIZE_BYTES]):
        size |= (byte & 0x7F) << (7 * index)
        if byte < 0x80:
            return size, index + 1
    raise ValueError("the compressed value is damaged: it gives no size")
