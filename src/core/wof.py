"""
Files that Windows stores compressed through the Windows Overlay Filter (WOF).

Windows 10 and later can keep a file compressed on NTFS: CompactOS,
``compact /exe``, and the apps of the Microsoft Store under
``Program Files/WindowsApps`` (#228). Such a file has

- a reparse point with the tag ``IO_REPARSE_TAG_WOF`` (0x80000017), whose
  data names the provider and the compression algorithm;
- an empty default data stream: it is sparse, has the size of the file and
  reads as zeros. The Sleuth Kit reads this stream;
- the compressed content in the named data stream ``WofCompressedData``.

Layout of the ``$REPARSE_POINT`` attribute (all values little-endian)::

    0   tag (0x80000017)
    4   length of the reparse data (2 bytes), 2 bytes reserved
    8   WOF version (1)
    12  provider: 1 a WIM file (WIMBoot), 2 the file itself
    16  version of the file provider (1)
    20  algorithm: 0 XPRESS4K, 1 LZX, 2 XPRESS8K, 3 XPRESS16K

Layout of ``WofCompressedData``: the content of the file is cut into chunks of
the chunk size of the algorithm (4096, 32768, 8192 or 16384 bytes); the last
chunk holds the rest. The stream starts with a table with one entry for each
chunk but the first: the offset at which that chunk starts, counted from the
end of the table. An entry has 4 bytes, 8 for a file over 4 GiB. The first
chunk starts right after the table, the last one ends at the end of the
stream. A chunk whose stored size is its size is stored as it is; every other
chunk is compressed on its own: XPRESS with LZXPRESS Huffman (MS-XCA), LZX with
LZX of a 32 KiB window and the E8 translation of WIM files.

Sources: libfsntfs (``libfsntfs_reparse_point_values.c``,
``libfsntfs_compressed_data_handle.c``) and wimlib (``wof.h``), both read for
this module. The decompression is that of libfwnt (``pyfwnt``), the library
libfsntfs uses for it.

Every value of the reparse point and of the stream comes from the evidence:
every bound is checked, and data that does not fit raises ``WofError``. No
content is made up: a chunk that does not decompress to its size is an error.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Dict, Iterator, Optional

IO_REPARSE_TAG_WOF = 0x80000017
WOF_STREAM_NAME = "WofCompressedData"

_WOF_VERSION = 1
_PROVIDER_WIM = 1
_PROVIDER_FILE = 2
_FILE_PROVIDER_VERSION = 1
# Header of the reparse point (tag, length, reserved) and the 16 bytes of WOF
_REPARSE_HEADER_SIZE = 8
_WOF_DATA_SIZE = 16
# Entries of the chunk table read at once: bounds the memory a table takes
_TABLE_ENTRIES_PER_READ = 8192


class WofError(Exception):
    """The content of a WOF file cannot be read; the text says why."""


@dataclass(frozen=True)
class WofAlgorithm:
    """A compression algorithm of the WOF file provider."""

    number: int
    name: str
    chunk_size: int

    @property
    def stored_as(self) -> str:
        """How the file was stored, as manifests write it (``wof_xpress4k``)."""
        return f"wof_{self.name.lower()}"


ALGORITHMS: Dict[int, WofAlgorithm] = {
    0: WofAlgorithm(0, "XPRESS4K", 4096),
    1: WofAlgorithm(1, "LZX", 32768),
    2: WofAlgorithm(2, "XPRESS8K", 8192),
    3: WofAlgorithm(3, "XPRESS16K", 16384),
}
_LZX = 1


def _uint32(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset:offset + 4], "little")


def _reparse_tag(reparse_point: bytes) -> Optional[int]:
    """The tag of a ``$REPARSE_POINT`` attribute, or None if it is too short."""
    if len(reparse_point) < 4:
        return None
    return _uint32(reparse_point, 0)


def wof_algorithm(reparse_point: bytes) -> Optional[WofAlgorithm]:
    """
    The algorithm of a file that WOF stores compressed.

    Args:
        reparse_point: Content of the ``$REPARSE_POINT`` attribute

    Returns:
        None if the reparse point is not one of WOF (another tag, such as a
        junction or a cloud file).

    Raises:
        WofError: a WOF reparse point whose content cannot be read from the
            file itself: too short, another version, the provider of a WIM
            file (the content is in a WIM file, not in this file system), or
            an algorithm that is not known.
    """
    if _reparse_tag(reparse_point) != IO_REPARSE_TAG_WOF:
        return None
    end = _REPARSE_HEADER_SIZE + _WOF_DATA_SIZE
    declared = int.from_bytes(reparse_point[4:6], "little")
    if len(reparse_point) < end or declared < _WOF_DATA_SIZE:
        raise WofError(
            f"the WOF reparse point is too short ({len(reparse_point)} bytes, "
            f"{declared} bytes of reparse data)"
        )
    wof_version = _uint32(reparse_point, 8)
    provider = _uint32(reparse_point, 12)
    provider_version = _uint32(reparse_point, 16)
    number = _uint32(reparse_point, 20)
    if wof_version != _WOF_VERSION:
        raise WofError(f"the WOF reparse point has version {wof_version}, which is not known")
    if provider == _PROVIDER_WIM:
        raise WofError(
            "the file is stored in a WIM file (WIMBoot), not in this file system"
        )
    if provider != _PROVIDER_FILE:
        raise WofError(f"the WOF reparse point names provider {provider}, which is not known")
    if provider_version != _FILE_PROVIDER_VERSION:
        raise WofError(
            f"the WOF file provider has version {provider_version}, which is not known"
        )
    algorithm = ALGORITHMS.get(number)
    if algorithm is None:
        raise WofError(f"the WOF compression algorithm {number} is not known")
    return algorithm


def _read_exactly(read: Callable[[int, int], bytes], offset: int, length: int, what: str) -> bytes:
    """``length`` bytes from ``offset`` of the stream, or WofError."""
    parts = []
    done = 0
    while done < length:
        part = read(offset + done, length - done)
        if not part:
            raise WofError(
                f"the {WOF_STREAM_NAME} stream ends at {offset + done:d} bytes "
                f"while reading {what}"
            )
        parts.append(part)
        done += len(part)
    data = b"".join(parts)
    return data[:length]


def _decompress(algorithm: WofAlgorithm, data: bytes, size: int) -> bytes:
    try:
        import pyfwnt
    except ImportError as exc:
        raise WofError(
            "libfwnt-python (pyfwnt), which decompresses WOF files, is not installed"
        ) from exc
    if algorithm.number == _LZX:
        decompress = pyfwnt.lzx_decompress
    else:
        decompress = pyfwnt.lzxpress_huffman_decompress
    return decompress(data, size)


def wof_chunks(
    read: Callable[[int, int], bytes],
    stream_size: int,
    size: int,
    algorithm: WofAlgorithm,
) -> Iterator[bytes]:
    """
    Yield the content of a WOF file, one chunk of the algorithm at a time.

    Args:
        read: ``read(offset, length)`` reads from the ``WofCompressedData``
            stream; it may return fewer bytes, and empty bytes at its end
        stream_size: Size of the ``WofCompressedData`` stream
        size: Size of the file (of its default data stream)
        algorithm: From ``wof_algorithm``

    Raises:
        WofError: while the chunks are read, if the chunk table does not fit
            the stream, the stream ends early, or a chunk does not decompress
            to its size. The chunks yielded before are correct.
    """
    if size < 0 or stream_size < 0:
        raise WofError(f"negative size (file {size:d}, stream {stream_size:d})")
    if size == 0:
        if stream_size:
            raise WofError(f"an empty file has a {WOF_STREAM_NAME} stream of {stream_size:d} bytes")
        return
    chunk_size = algorithm.chunk_size
    count = -(-size // chunk_size)
    entry_size = 8 if size > 0xFFFFFFFF else 4
    table_size = (count - 1) * entry_size
    if table_size > stream_size:
        raise WofError(
            f"the chunk table of {count:d} chunks ({table_size:d} bytes) does not fit "
            f"the {WOF_STREAM_NAME} stream of {stream_size:d} bytes"
        )
    data_size = stream_size - table_size

    entries: list = []
    first_entry = 0  # index of entries[0] in the table

    def chunk_start(index: int) -> int:
        """Offset of chunk ``index`` after the table; ``count`` gives the end."""
        nonlocal entries, first_entry
        if index == 0:
            return 0
        if index == count:
            return data_size
        position = index - 1
        if not first_entry <= position < first_entry + len(entries):
            number = min(_TABLE_ENTRIES_PER_READ, count - 1 - position)
            raw = _read_exactly(read, position * entry_size, number * entry_size, "the chunk table")
            entries = [
                int.from_bytes(raw[i:i + entry_size], "little")
                for i in range(0, len(raw), entry_size)
            ]
            first_entry = position
        return entries[position - first_entry]

    start = chunk_start(0)
    for index in range(count):
        end = chunk_start(index + 1)
        expected = min(chunk_size, size - index * chunk_size)
        stored = end - start
        if end > data_size or stored <= 0 or stored > expected:
            raise WofError(
                f"chunk {index:d} of {count:d} has a stored size of {stored:d} bytes "
                f"(from {start:d} to {end:d} of {data_size:d}) for {expected:d} bytes "
                f"of content"
            )
        data = _read_exactly(read, table_size + start, stored, f"chunk {index:d}")
        if stored == expected:
            yield data
        else:
            try:
                content = _decompress(algorithm, data, expected)
            except WofError:
                raise
            except Exception as exc:
                raise WofError(
                    f"chunk {index:d} of {count:d} could not be decompressed "
                    f"({algorithm.name}: {type(exc).__name__}: {exc})"
                ) from exc
            if len(content) != expected:
                raise WofError(
                    f"chunk {index:d} of {count:d} decompressed to {len(content):d} bytes "
                    f"instead of {expected:d} ({algorithm.name})"
                )
            yield content
        start = end
