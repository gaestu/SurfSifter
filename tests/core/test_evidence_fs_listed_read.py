"""A file of the file list is read by its metadata address or by its path (issue #224).

``PyEwfTskFS.open_for_stream`` resolves the path, and The Sleuth Kit reads
every folder on the path for that. Below a folder with tens of thousands of
entries (``Windows/WinSxS``) one file took seconds. ``open_listed_for_stream``
opens the entry at the metadata address of the file list row instead, but only
when that entry is proven to be the listed file: an allocated regular file on
NTFS, of the listed size, that has the file name of the path among the names
of its ``$FILE_NAME`` attributes. In every other case the file is read by its
path, as before.

Here The Sleuth Kit is a stand-in (no image); the same on an image made by
``mkntfs`` is in ``tests/core/test_evidence_fs_listed_read_ntfs_image.py``.

A file that Windows stores compressed through WOF (issue #228) reads as zeros
from its default data stream. Both ways read it from its stream
``WofCompressedData`` and decompress it, and the chunks say so
(``stored_as``). ``open_for_stream`` of the other extractors is unchanged.
The decompression itself is tested in ``tests/core/test_wof.py``.
"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Optional

import pytest

from core.evidence_fs import (
    READ_BY_METADATA_ADDRESS,
    READ_BY_PATH,
    ListedChunks,
    MountedFS,
    PyEwfTskFS,
    listed_stored_as,
)
from core.wof import WofError
from tests.fixtures.wof_data import (
    NTFS_DATA,
    NTFS_REPARSE_POINT,
    compressible,
    reparse_point,
    wof_stream,
)

NTFS, EXT = 1, 8
REG, DIR = 1, 2
ALLOC, UNALLOC = 1, 2
FILE_NAME, DATA = 48, 128

PYTSK3 = SimpleNamespace(
    TSK_FS_TYPE_NTFS=NTFS,
    TSK_FS_META_TYPE_REG=REG,
    TSK_FS_META_TYPE_DIR=DIR,
    TSK_FS_META_FLAG_ALLOC=ALLOC,
    TSK_FS_ATTR_TYPE_NTFS_FNAME=FILE_NAME,
)


def file_name_attribute(name: str, namespace: int = 1) -> bytes:
    """A ``$FILE_NAME`` attribute: 64 bytes, length in characters, namespace, UTF-16LE name."""
    encoded = name.encode("utf-16-le")
    return bytes(64) + bytes([len(encoded) // 2, namespace]) + encoded


class Entry:
    """What ``FS_Info.open`` and ``FS_Info.open_meta`` return."""

    def __init__(
        self,
        data: bytes,
        names: list[str],
        *,
        meta_type: int = REG,
        flags: int = ALLOC | 4,
        size: Optional[int] = None,
        raw_names: Optional[list[bytes]] = None,
        has_meta: bool = True,
    ) -> None:
        self.data = data
        self._name_attributes = raw_names if raw_names is not None else [file_name_attribute(n) for n in names]
        meta = SimpleNamespace(type=meta_type, flags=flags, size=len(data) if size is None else size)
        self.info = SimpleNamespace(meta=meta if has_meta else None)

    def __iter__(self):
        yield SimpleNamespace(info=SimpleNamespace(type=16, id=0, size=48))
        for number, raw in enumerate(self._name_attributes):
            yield SimpleNamespace(info=SimpleNamespace(type=FILE_NAME, id=10 + number, size=len(raw)))
        yield SimpleNamespace(info=SimpleNamespace(type=DATA, id=2, size=len(self.data)))

    def read_random(self, offset: int, size: int, attribute_type=None, attribute_id=None) -> bytes:
        if attribute_type is None:
            return self.data[offset:offset + size]
        assert attribute_type == FILE_NAME
        return self._name_attributes[attribute_id - 10][offset:offset + size]


class Tsk:
    """The calls of ``pytsk3.FS_Info`` that the two reads use; it records them."""

    def __init__(self, by_path: dict[str, Entry], by_address: dict[int, Entry], ftype: int = NTFS) -> None:
        self.by_path = by_path
        self.by_address = by_address
        self.info = SimpleNamespace(ftype=ftype)
        self.opened_paths: list[str] = []
        self.opened_addresses: list[int] = []

    def open(self, path: str):
        self.opened_paths.append(path)
        if path not in self.by_path:
            raise IOError(f"not found: {path}")
        return self.by_path[path]

    def open_meta(self, inode: int):
        self.opened_addresses.append(inode)
        if inode not in self.by_address:
            raise IOError(f"no entry {inode}")
        return self.by_address[inode]


PHOTO = "/Windows/WinSxS/component/photo.jpg"
PHOTO_DATA = b"\xff\xd8\xff\xe0" + bytes(range(256)) * 20
OTHER_DATA = b"\x89PNG" + b"o" * (len(PHOTO_DATA) - 4)  # same size, another file


def image(**entries_by_address: Entry) -> tuple[PyEwfTskFS, Tsk]:
    """A partition with PHOTO at address 64; further entries by keyword ``a<address>``."""
    photo = Entry(PHOTO_DATA, ["photo.jpg", "PHOTO~1.JPG"])
    by_address = {64: photo}
    by_address.update({int(key[1:]): entry for key, entry in entries_by_address.items()})
    tsk = Tsk({PHOTO: photo}, by_address)
    fs = object.__new__(PyEwfTskFS)
    fs._fs = tsk
    fs._pytsk3 = PYTSK3
    return fs, tsk


def read(fs, path=PHOTO, **arguments) -> tuple[str, bytes]:
    read_by, chunks = fs.open_listed_for_stream(path, **arguments)
    return read_by, b"".join(chunks)


class TestReadByMetadataAddress:
    def test_listed_file_is_read_by_its_address_and_no_path_is_resolved(self):
        fs, tsk = image()

        read_by, content = read(fs, metadata_address=64, size=len(PHOTO_DATA))

        assert read_by == READ_BY_METADATA_ADDRESS == "metadata_address"
        assert content == PHOTO_DATA
        assert tsk.opened_addresses == [64]
        assert tsk.opened_paths == []  # no folder is read

    def test_content_is_the_content_of_the_read_by_path(self):
        fs, _ = image()

        assert read(fs, metadata_address=64, size=len(PHOTO_DATA))[1] == b"".join(fs.open_for_stream(PHOTO))

    def test_chunks_have_the_chunk_size(self):
        fs, _ = image()

        _, chunks = fs.open_listed_for_stream(
            PHOTO, metadata_address=64, size=len(PHOTO_DATA), chunk_size=1000,
        )

        assert [len(chunk) for chunk in chunks] == [1000] * 5 + [124]

    def test_path_without_leading_slash(self):
        fs, tsk = image()

        read_by, content = read(fs, PHOTO.lstrip("/"), metadata_address=64, size=len(PHOTO_DATA))

        assert (read_by, content, tsk.opened_paths) == (READ_BY_METADATA_ADDRESS, PHOTO_DATA, [])

    @pytest.mark.parametrize("listed_name", ["photo.jpg", "PHOTO~1.JPG", "hard link.jpg"])
    def test_every_name_of_the_entry_is_accepted(self, listed_name):
        """The long name, the short name and the name of a hard link are names of one entry."""
        entry = Entry(PHOTO_DATA, ["photo.jpg", "PHOTO~1.JPG", "hard link.jpg"])
        fs, tsk = image(a70=entry)
        tsk.by_path[f"/Users/alice/{listed_name}"] = entry

        read_by, content = read(fs, f"/Users/alice/{listed_name}", metadata_address=70, size=len(PHOTO_DATA))

        assert (read_by, content) == (READ_BY_METADATA_ADDRESS, PHOTO_DATA)

    def test_empty_file(self):
        entry = Entry(b"", ["empty.png"])
        fs, tsk = image(a71=entry)

        read_by, content = read(fs, "/empty.png", metadata_address=71, size=0)

        assert (read_by, content, tsk.opened_paths) == (READ_BY_METADATA_ADDRESS, b"", [])


class TestReadByPath:
    """Whenever the entry at the address is not proven to be the listed file."""

    def assert_read_by_path(self, fs, tsk, **arguments):
        read_by, content = read(fs, **arguments)
        assert read_by == READ_BY_PATH == "path"
        assert content == PHOTO_DATA
        assert tsk.opened_paths == [PHOTO]

    @pytest.mark.parametrize("address", [None, 0, -1, True, "64", 64.0])
    def test_no_usable_address(self, address):
        """0 is ``$MFT`` on NTFS (#119); a text or a float is not an address."""
        fs, tsk = image(a0=Entry(PHOTO_DATA, ["photo.jpg"]), a1=Entry(PHOTO_DATA, ["photo.jpg"]))

        self.assert_read_by_path(fs, tsk, metadata_address=address, size=len(PHOTO_DATA))
        assert tsk.opened_addresses == []

    @pytest.mark.parametrize("size", [None, -1, True, str(len(PHOTO_DATA))])
    def test_no_usable_size(self, size):
        fs, tsk = image()

        self.assert_read_by_path(fs, tsk, metadata_address=64, size=size)
        assert tsk.opened_addresses == []

    def test_without_arguments(self):
        fs, tsk = image()

        self.assert_read_by_path(fs, tsk)

    def test_size_of_the_entry_is_not_the_listed_size(self):
        fs, tsk = image()

        self.assert_read_by_path(fs, tsk, metadata_address=64, size=len(PHOTO_DATA) + 1)

    def test_entry_has_another_name(self):
        """The address of another file of the same size: its content must not be copied."""
        fs, tsk = image(a65=Entry(OTHER_DATA, ["other.png"]))

        self.assert_read_by_path(fs, tsk, metadata_address=65, size=len(OTHER_DATA))

    def test_name_differs_in_case(self):
        fs, tsk = image(a65=Entry(OTHER_DATA, ["Photo.jpg"]))

        self.assert_read_by_path(fs, tsk, metadata_address=65, size=len(OTHER_DATA))

    def test_entry_is_a_folder(self):
        fs, tsk = image(a65=Entry(PHOTO_DATA, ["photo.jpg"], meta_type=DIR))

        self.assert_read_by_path(fs, tsk, metadata_address=65, size=len(PHOTO_DATA))

    def test_entry_is_not_allocated(self):
        """A deleted entry whose number was the number of the file once."""
        fs, tsk = image(a65=Entry(PHOTO_DATA, ["photo.jpg"], flags=UNALLOC | 4))

        self.assert_read_by_path(fs, tsk, metadata_address=65, size=len(PHOTO_DATA))

    def test_entry_has_no_metadata(self):
        fs, tsk = image(a65=Entry(PHOTO_DATA, ["photo.jpg"], has_meta=False))

        self.assert_read_by_path(fs, tsk, metadata_address=65, size=len(PHOTO_DATA))

    def test_address_cannot_be_opened(self):
        fs, tsk = image()

        self.assert_read_by_path(fs, tsk, metadata_address=999, size=len(PHOTO_DATA))
        assert tsk.opened_addresses == [999]

    def test_first_error_of_the_check_is_a_warning_and_the_next_ones_are_not(self, caplog):
        """A fault that sends every file to the read by path must not stay unseen."""
        fs, tsk = image()

        with caplog.at_level("DEBUG", logger="surfsifter.core.evidence_fs"):
            for _ in range(3):
                assert read(fs, metadata_address=999, size=len(PHOTO_DATA)) == (READ_BY_PATH, PHOTO_DATA)

        records = [r for r in caplog.records if "could not be opened or checked" in r.getMessage()]
        assert [r.levelname for r in records] == ["WARNING", "DEBUG", "DEBUG"]

    def test_guard_that_does_not_hold_is_no_warning(self, caplog):
        fs, tsk = image(a65=Entry(OTHER_DATA, ["other.png"]))

        with caplog.at_level("DEBUG", logger="surfsifter.core.evidence_fs"):
            read(fs, metadata_address=65, size=len(OTHER_DATA))

        assert caplog.records == []

    def test_file_system_is_not_ntfs(self):
        """Another file system keeps no name in the entry, so the name cannot be checked."""
        fs, tsk = image()
        tsk.info.ftype = EXT

        self.assert_read_by_path(fs, tsk, metadata_address=64, size=len(PHOTO_DATA))
        assert tsk.opened_addresses == []

    def test_file_system_type_cannot_be_read(self):
        fs, tsk = image()
        del tsk.info.ftype

        self.assert_read_by_path(fs, tsk, metadata_address=64, size=len(PHOTO_DATA))

    @pytest.mark.parametrize("raw_name", [
        pytest.param(b"", id="empty attribute"),
        pytest.param(bytes(64) + bytes([9, 1]) + "photo".encode("utf-16-le"), id="name shorter than its length"),
        pytest.param(bytes(64) + bytes([1, 1]) + b"\x00\xd8", id="name is not UTF-16"),
    ])
    def test_file_name_attribute_cannot_be_read(self, raw_name):
        fs, tsk = image(a65=Entry(PHOTO_DATA, [], raw_names=[raw_name]))

        self.assert_read_by_path(fs, tsk, metadata_address=65, size=len(PHOTO_DATA))

    def test_entry_without_a_file_name_attribute(self):
        fs, tsk = image(a65=Entry(PHOTO_DATA, []))

        self.assert_read_by_path(fs, tsk, metadata_address=65, size=len(PHOTO_DATA))

    def test_row_of_an_alternate_data_stream(self):
        """``name:stream`` has the address of the file; it is read as before."""
        stream_path = f"{PHOTO}:Zone.Identifier"
        fs, tsk = image()
        tsk.by_path[stream_path] = tsk.by_path[PHOTO]

        read_by, content = read(fs, stream_path, metadata_address=64, size=len(PHOTO_DATA))

        assert (read_by, content) == (READ_BY_PATH, PHOTO_DATA)
        assert tsk.opened_paths == [stream_path]

    def test_error_of_the_read_by_path_is_raised_while_reading(self):
        fs, _ = image()

        read_by, chunks = fs.open_listed_for_stream("/missing.jpg", metadata_address=999, size=10)

        assert read_by == READ_BY_PATH
        with pytest.raises(FileNotFoundError):
            list(chunks)


class TestFolderEvidence:
    def test_folder_is_read_by_path_whatever_the_address(self, tmp_path):
        (tmp_path / "img").mkdir()
        (tmp_path / "img" / "a.jpg").write_bytes(PHOTO_DATA)
        inode = (tmp_path / "img" / "a.jpg").stat().st_ino

        read_by, content = read(MountedFS(tmp_path), "img/a.jpg", metadata_address=inode, size=len(PHOTO_DATA))

        assert (read_by, content) == (READ_BY_PATH, PHOTO_DATA)

    def test_missing_file_is_an_error_while_reading(self, tmp_path):
        read_by, chunks = MountedFS(tmp_path).open_listed_for_stream("img/a.jpg", metadata_address=5, size=1)

        assert read_by == READ_BY_PATH
        with pytest.raises(FileNotFoundError):
            list(chunks)


class WofEntry(Entry):
    """An entry that WOF stores compressed: an empty default stream, a reparse
    point and the stream ``WofCompressedData``, as Windows writes them."""

    def __init__(
        self,
        content: bytes,
        names: list[str],
        *,
        reparse: Optional[bytes] = None,
        stream: Optional[bytes] = None,
        stream_name: bytes = b"WofCompressedData",
    ) -> None:
        # The default data stream is sparse: zeros of the size of the file
        super().__init__(bytes(len(content)), names)
        self.reparse = reparse_point() if reparse is None else reparse
        self.stream = wof_stream(content) if stream is None else stream
        self.stream_name = stream_name
        self.attribute_reads: list[tuple] = []

    def __iter__(self):
        yield from super().__iter__()
        if self.stream_name is not None:
            yield SimpleNamespace(info=SimpleNamespace(
                type=NTFS_DATA, id=4, size=len(self.stream), name=self.stream_name,
            ))
        yield SimpleNamespace(info=SimpleNamespace(type=NTFS_REPARSE_POINT, id=5, size=len(self.reparse), name=None))

    def read_random(self, offset: int, size: int, attribute_type=None, attribute_id=None) -> bytes:
        if attribute_type in (NTFS_DATA, NTFS_REPARSE_POINT):
            self.attribute_reads.append((attribute_type, attribute_id))
            source = self.stream if attribute_type == NTFS_DATA else self.reparse
            assert attribute_id == (4 if attribute_type == NTFS_DATA else 5)
            return source[offset:offset + size]
        return super().read_random(offset, size, attribute_type, attribute_id)


WOF_CONTENT = compressible(3 * 4096 + 500)
WOF_PATH = "/Program Files/WindowsApps/app/Assets/logo.png"


def wof_image(entry: WofEntry, ftype: int = NTFS) -> tuple[PyEwfTskFS, Tsk]:
    fs, tsk = image(a70=entry)
    tsk.by_path[WOF_PATH] = entry
    tsk.info = SimpleNamespace(ftype=ftype)
    return fs, tsk


class TestWofCompressedFile:
    @pytest.mark.parametrize(
        "address, read_by",
        [(70, READ_BY_METADATA_ADDRESS), (None, READ_BY_PATH)],
        ids=["by-address", "by-path"],
    )
    def test_content_is_decompressed_from_the_stream(self, address, read_by):
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"]))

        way, chunks = fs.open_listed_for_stream(WOF_PATH, metadata_address=address, size=len(WOF_CONTENT))

        assert isinstance(chunks, ListedChunks)
        assert listed_stored_as(chunks) is None  # nothing is read before the first chunk
        assert (way, b"".join(chunks)) == (read_by, WOF_CONTENT)
        assert listed_stored_as(chunks) == "wof_xpress4k"

    def test_file_that_is_not_compressed_is_read_as_before(self):
        fs, _ = image()

        _, chunks = fs.open_listed_for_stream(PHOTO, metadata_address=64, size=len(PHOTO_DATA))

        assert b"".join(chunks) == PHOTO_DATA
        assert listed_stored_as(chunks) is None

    def test_other_reparse_point_is_read_as_before(self):
        """A cloud file of OneDrive: its default stream is read, as before."""
        entry = WofEntry(WOF_CONTENT, ["logo.png"], reparse=reparse_point(tag=0x9000001A))
        fs, _ = wof_image(entry)

        _, chunks = fs.open_listed_for_stream(WOF_PATH, metadata_address=70, size=len(WOF_CONTENT))

        assert b"".join(chunks) == bytes(len(WOF_CONTENT))
        assert listed_stored_as(chunks) is None
        assert entry.attribute_reads == [(NTFS_REPARSE_POINT, 5)]

    def test_file_system_that_is_not_ntfs_has_no_wof(self):
        entry = WofEntry(WOF_CONTENT, ["logo.png"])
        fs, _ = wof_image(entry, ftype=EXT)

        _, chunks = fs.open_listed_for_stream(WOF_PATH, size=len(WOF_CONTENT))

        assert b"".join(chunks) == bytes(len(WOF_CONTENT))
        assert entry.attribute_reads == []

    @pytest.mark.parametrize(
        "arguments, reason",
        [
            ({"stream_name": None}, "WOF reparse point but no WofCompressedData stream"),
            ({"stream_name": b"wofcompresseddata"}, "no WofCompressedData stream"),
            ({"reparse": reparse_point(provider=1)}, "stored in a WIM file"),
            ({"reparse": reparse_point(algorithm=9)}, "algorithm 9 is not known"),
            ({"stream": b"\x00" * 10}, "chunk table of 4 chunks"),
        ],
        ids=["no-stream", "other-stream-name", "wim", "algorithm", "damaged-stream"],
    )
    @pytest.mark.parametrize("address", [70, None], ids=["by-address", "by-path"])
    def test_wof_file_that_cannot_be_read_raises_before_any_chunk(self, arguments, reason, address):
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"], **arguments))

        _, chunks = fs.open_listed_for_stream(WOF_PATH, metadata_address=address, size=len(WOF_CONTENT))

        with pytest.raises(WofError, match=reason):
            next(iter(chunks))

    def test_open_for_stream_of_the_other_extractors_is_unchanged(self):
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"]))

        assert b"".join(fs.open_for_stream(WOF_PATH)) == bytes(len(WOF_CONTENT))

    def test_chunks_of_another_implementation_have_no_stored_as(self, tmp_path):
        (tmp_path / "a.jpg").write_bytes(PHOTO_DATA)

        _, chunks = MountedFS(tmp_path).open_listed_for_stream("a.jpg")

        assert listed_stored_as(chunks) is None
        assert listed_stored_as(iter([b"x"])) is None
