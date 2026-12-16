"""Files that Windows stores compressed through WOF (issue #228).

Filesystem Images skipped such files as sparse: their default data stream
reads as zeros, the content is in the stream ``WofCompressedData``. On three
images with Windows 10 and 11 about 500 pictures per image were skipped so.
``core.wof`` reads the reparse point and decompresses the stream chunk by
chunk; here with chunks made by ``tests/fixtures/wof_data.py`` and
decompressed by ``pyfwnt``. The read from an entry of The Sleuth Kit is in
``test_evidence_fs_listed_read.py``, a real NTFS image in
``test_evidence_fs_listed_read_ntfs_image.py``.
"""
from __future__ import annotations

import re
import struct

import pytest

import core.wof
from core.wof import ALGORITHMS, WofError, wof_algorithm, wof_chunks
from tests.fixtures.wof_data import (
    CHUNK_SIZES,
    compressible,
    reparse_point,
    wof_stream,
    xpress_literals,
)

pyfwnt = pytest.importorskip("pyfwnt")


def reader(stream: bytes, reads: list | None = None, limit: int | None = None):
    """``read(offset, length)`` of a stream; ``limit`` returns at most that many bytes per call."""
    def read(offset: int, length: int) -> bytes:
        if reads is not None:
            reads.append((offset, length))
        if limit is not None:
            length = min(length, limit)
        return stream[offset:offset + length]
    return read


def decompress(stream: bytes, size: int, algorithm: int = 0, **arguments) -> list[bytes]:
    return list(wof_chunks(reader(stream, **arguments), len(stream), size, ALGORITHMS[algorithm]))


class TestReparsePoint:
    @pytest.mark.parametrize(
        "number, name, chunk_size",
        [(0, "XPRESS4K", 4096), (1, "LZX", 32768), (2, "XPRESS8K", 8192), (3, "XPRESS16K", 16384)],
    )
    def test_algorithm_of_a_wof_file(self, number, name, chunk_size):
        algorithm = wof_algorithm(reparse_point(number))

        assert (algorithm.number, algorithm.name, algorithm.chunk_size) == (number, name, chunk_size)
        assert algorithm.stored_as == f"wof_{name.lower()}"

    @pytest.mark.parametrize(
        "data",
        [
            reparse_point(tag=0xA0000003),  # a junction
            reparse_point(tag=0x9000001A),  # a cloud file of OneDrive
            b"",
            b"\x17\x00",
        ],
        ids=["junction", "cloud-file", "empty", "too-short-for-a-tag"],
    )
    def test_other_reparse_points_are_not_wof(self, data):
        assert wof_algorithm(data) is None

    @pytest.mark.parametrize(
        "data, reason",
        [
            (reparse_point(provider=1), "stored in a WIM file (WIMBoot)"),
            (reparse_point(provider=3), "provider 3, which is not known"),
            (reparse_point(algorithm=4), "algorithm 4 is not known"),
            (reparse_point(wof_version=2), "version 2, which is not known"),
            (reparse_point(provider_version=2), "file provider has version 2"),
            (reparse_point()[:20], "too short (20 bytes"),
            (struct.pack("<IHH", 0x80000017, 8, 0) + bytes(16), "8 bytes of reparse data"),
        ],
        ids=["wim", "provider", "algorithm", "wof-version", "provider-version", "short", "length"],
    )
    def test_wof_reparse_point_that_cannot_be_read(self, data, reason):
        with pytest.raises(WofError, match=re.escape(reason)):
            wof_algorithm(data)


class TestChunks:
    @pytest.mark.parametrize("number", [0, 2, 3], ids=["XPRESS4K", "XPRESS8K", "XPRESS16K"])
    def test_content_is_decompressed_chunk_by_chunk(self, number):
        chunk_size = CHUNK_SIZES[number]
        content = compressible(2 * chunk_size + 1000)

        chunks = decompress(wof_stream(content, number), len(content), number)

        assert [len(chunk) for chunk in chunks] == [chunk_size, chunk_size, 1000]
        assert b"".join(chunks) == content

    def test_chunk_stored_as_it_is_is_not_decompressed(self, monkeypatch):
        """A chunk whose stored size is its size: the second one, of bytes that do not compress."""
        content = compressible(4096) + bytes(range(256)) * 16 + compressible(3000)
        stream = wof_stream(content)
        calls = []
        original = pyfwnt.lzxpress_huffman_decompress
        monkeypatch.setattr(
            pyfwnt, "lzxpress_huffman_decompress",
            lambda data, size: calls.append(size) or original(data, size),
        )

        assert b"".join(decompress(stream, len(content))) == content
        assert calls == [4096, 3000]

    def test_lzx_chunks_are_decompressed_with_lzx(self, monkeypatch):
        content = compressible(32768 + 100)
        calls = []

        def lzx(data, size):
            calls.append((data, size))
            return b"L" * size

        monkeypatch.setattr(pyfwnt, "lzx_decompress", lzx)
        stream = wof_stream(content, 1, compress=lambda chunk: b"packed %d" % len(chunk))

        assert decompress(stream, len(content), 1) == [b"L" * 32768, b"L" * 100]
        assert calls == [(b"packed 32768", 32768), (b"packed 100", 100)]

    def test_single_chunk_has_no_table(self):
        content = compressible(3000)
        stream = xpress_literals(content)

        assert decompress(stream, len(content)) == [content]

    def test_empty_file(self):
        assert decompress(b"", 0) == []

    def test_short_reads_are_continued(self):
        content = compressible(3 * 4096)

        assert b"".join(decompress(wof_stream(content), len(content), limit=7)) == content

    def test_file_over_4_gib_has_entries_of_8_bytes(self, monkeypatch):
        """The table is read in parts, not at once; only the first chunks are read here."""
        size = 2**32 + 1
        count = -(-size // 32768)
        table_size = (count - 1) * 8
        per_chunk = 10

        def read(offset, length):
            reads.append((offset, length))
            if offset < table_size:
                first = offset // 8
                return b"".join(
                    struct.pack("<Q", (first + number + 1) * per_chunk) for number in range(length // 8)
                )
            return b"c" * length

        reads = []
        monkeypatch.setattr(pyfwnt, "lzx_decompress", lambda data, length: b"x" * length)
        chunks = wof_chunks(read, table_size + count * per_chunk, size, ALGORITHMS[1])
        for _ in range(8194):
            assert next(chunks) == b"x" * 32768

        table_reads = [entry for entry in reads if entry[0] < table_size]
        assert table_reads == [(0, 8192 * 8), (8192 * 8, 8192 * 8)]
        assert (table_size, per_chunk) in reads  # chunk 0 right after the table


class TestDamagedStream:
    def test_table_that_does_not_fit_the_stream(self):
        with pytest.raises(WofError, match="chunk table of 3 chunks"):
            decompress(b"\x00" * 7, 3 * 4096)

    def test_offsets_that_go_back(self):
        content = compressible(3 * 4096)
        stream = bytearray(wof_stream(content))
        stream[4:8] = struct.pack("<I", 1)  # chunk 2 starts before chunk 1 ends

        with pytest.raises(WofError, match="chunk 1 of 3 has a stored size of"):
            decompress(bytes(stream), len(content))

    def test_chunk_stored_larger_than_its_size(self):
        stream = struct.pack("<I", 5000) + b"a" * 5000 + b"b" * 10

        with pytest.raises(WofError, match="chunk 0 of 2 has a stored size of 5000 bytes"):
            decompress(stream, 4096 + 10)

    def test_stream_that_ends_early(self):
        content = compressible(2 * 4096)
        stream = wof_stream(content)

        def read(offset, length):
            return stream[offset:min(offset + length, len(stream) - 100)]

        with pytest.raises(WofError, match="ends at .* while reading chunk 1"):
            list(wof_chunks(read, len(stream), len(content), ALGORITHMS[0]))

    def test_chunk_that_does_not_decompress(self):
        stream = struct.pack("<I", 100) + b"\xff" * 100 + b"\x00" * 50

        chunks = wof_chunks(reader(stream), len(stream), 4096 + 60, ALGORITHMS[0])
        with pytest.raises(WofError, match=r"chunk 0 of 2 could not be decompressed \(XPRESS4K: OSError"):
            next(chunks)

    def test_chunk_that_decompresses_to_another_size(self, monkeypatch):
        monkeypatch.setattr(pyfwnt, "lzxpress_huffman_decompress", lambda data, size: b"x" * (size - 1))
        content = compressible(4096)

        with pytest.raises(WofError, match="decompressed to 4095 bytes instead of 4096"):
            decompress(wof_stream(content), len(content))

    def test_empty_file_with_a_stream(self):
        with pytest.raises(WofError, match="an empty file has a WofCompressedData stream of 3 bytes"):
            decompress(b"abc", 0)

    def test_chunks_before_the_fault_are_given(self):
        content = compressible(2 * 4096)
        stream = bytearray(wof_stream(content))
        second = 4 + struct.unpack("<I", stream[:4])[0]
        # Every code length 15: the Huffman table of chunk 1 cannot be built
        stream[second:second + 256] = b"\xff" * 256

        chunks = wof_chunks(reader(bytes(stream)), len(stream), len(content), ALGORITHMS[0])
        assert next(chunks) == content[:4096]
        with pytest.raises(WofError):
            next(chunks)

    def test_missing_library_is_a_wof_error(self, monkeypatch):
        monkeypatch.setitem(__import__("sys").modules, "pyfwnt", None)
        content = compressible(4096)

        with pytest.raises(WofError, match="libfwnt-python .* is not installed"):
            decompress(wof_stream(content), len(content))


def test_module_names_the_stream_and_tag():
    assert core.wof.WOF_STREAM_NAME == "WofCompressedData"
    assert core.wof.IO_REPARSE_TAG_WOF == 0x80000017
