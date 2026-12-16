"""Files as Windows stores them compressed through WOF, for tests (issue #228).

``core.wof`` describes the layout. Windows itself is not at hand, so the
compressed chunks are made here: ``xpress_literals`` writes LZXPRESS Huffman
(MS-XCA) with literals only, which ``pyfwnt`` decompresses as it decompresses
the chunks Windows writes. With literals only, a chunk is shorter than its
content only if the content has few different byte values (``compressible``):
each value gets a code of ``n`` bits for at most ``2**n`` values. A chunk that
would not be shorter is stored as it is, as Windows stores it.
"""
from __future__ import annotations

import struct
from typing import Callable, Optional

from core.wof import IO_REPARSE_TAG_WOF

# NTFS attribute types, as The Sleuth Kit gives them
NTFS_DATA = 0x80
NTFS_REPARSE_POINT = 0xC0

CHUNK_SIZES = {0: 4096, 1: 32768, 2: 8192, 3: 16384}


def reparse_point(
    algorithm: int = 0,
    provider: int = 2,
    *,
    tag: int = IO_REPARSE_TAG_WOF,
    wof_version: int = 1,
    provider_version: int = 1,
) -> bytes:
    """The content of the ``$REPARSE_POINT`` attribute of a WOF file."""
    return struct.pack("<IHH", tag, 16, 0) + struct.pack(
        "<IIII", wof_version, provider, provider_version, algorithm
    )


def compressible(size: int, header: bytes = b"\x89PNG\r\n\x1a\n") -> bytes:
    """Content of ``size`` bytes with few byte values, after ``header``."""
    body = bytes((number * 7 + number // 13) % 16 for number in range(max(0, size - len(header))))
    return (header + body)[:size]


def xpress_literals(data: bytes) -> bytes:
    """LZXPRESS Huffman of ``data`` with a literal for every byte (no matches).

    The code is complete: ``2**n`` symbols of ``n`` bits, the values of
    ``data`` and, to fill up, values that do not occur. Codes of one length
    are given in the order of the symbols (canonical Huffman, MS-XCA 2.1).
    """
    used = sorted(set(data)) or [0]
    bits = max(1, (len(used) - 1).bit_length())
    fill = [value for value in range(256) if value not in used][: (1 << bits) - len(used)]
    symbols = sorted(used + fill)
    lengths = [0] * 512
    for value in symbols:
        lengths[value] = bits
    code = {value: number for number, value in enumerate(symbols)}
    table = bytes(lengths[2 * i] | (lengths[2 * i + 1] << 4) for i in range(256))
    stream = "".join(format(code[value], f"0{bits}b") for value in data)
    stream += "0" * (-len(stream) % 16)
    words = b"".join(
        int(stream[i:i + 16], 2).to_bytes(2, "little") for i in range(0, len(stream), 16)
    )
    # The decoder reads ahead by 32 bits
    return table + words + bytes(4)


def wof_stream(
    content: bytes,
    algorithm: int = 0,
    compress: Optional[Callable[[bytes], bytes]] = None,
) -> bytes:
    """The ``WofCompressedData`` stream of ``content``.

    ``compress`` makes one chunk (default: ``xpress_literals``); a chunk whose
    result is not shorter than the chunk is stored as it is.
    """
    compress = compress or xpress_literals
    chunk_size = CHUNK_SIZES[algorithm]
    entry = "<Q" if len(content) > 0xFFFFFFFF else "<I"
    stored = []
    for start in range(0, len(content), chunk_size):
        chunk = content[start:start + chunk_size]
        packed = compress(chunk)
        stored.append(packed if len(packed) < len(chunk) else chunk)
    table = b""
    offset = 0
    for chunk in stored[:-1]:
        offset += len(chunk)
        table += struct.pack(entry, offset)
    return table + b"".join(stored)
