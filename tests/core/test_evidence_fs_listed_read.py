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
(``stored_as``). ``open_for_stream``, ``open_for_read`` and ``read_file`` read
such a file in the same way (issue #237).
The decompression itself is tested in ``tests/core/test_wof.py``.

A row of an alternate data stream (``name:stream``, issue #227) is read as
that stream, by its metadata address and by its path, also by ``open_for_read``,
``open_for_stream`` and ``stat``. The Sleuth Kit opens the entry of ``name``
for such a path; read without the attribute it gave the content of the file
itself.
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
        streams: Optional[list[tuple[str, bytes]]] = None,
    ) -> None:
        self.data = data
        # Named ``$DATA`` attributes (alternate data streams), ids from 20 on
        self.streams = streams or []
        self.stream_reads: list[int] = []
        self._name_attributes = raw_names if raw_names is not None else [file_name_attribute(n) for n in names]
        meta = SimpleNamespace(type=meta_type, flags=flags, size=len(data) if size is None else size)
        self.info = SimpleNamespace(meta=meta if has_meta else None)

    def __iter__(self):
        yield SimpleNamespace(info=SimpleNamespace(type=16, id=0, size=48))
        for number, raw in enumerate(self._name_attributes):
            yield SimpleNamespace(info=SimpleNamespace(type=FILE_NAME, id=10 + number, size=len(raw)))
        yield SimpleNamespace(info=SimpleNamespace(type=DATA, id=2, size=len(self.data)))
        for number, (name, content) in enumerate(self.streams):
            yield SimpleNamespace(info=SimpleNamespace(
                type=DATA, id=20 + number, size=len(content), name=name.encode("utf-8"),
            ))

    def read_random(self, offset: int, size: int, attribute_type=None, attribute_id=None) -> bytes:
        if attribute_type is None:
            return self.data[offset:offset + size]
        if attribute_type == DATA and attribute_id >= 20:
            self.stream_reads.append(attribute_id)
            return self.streams[attribute_id - 20][1][offset:offset + size]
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

    def test_error_of_the_read_by_path_is_raised_while_reading(self):
        fs, _ = image()

        read_by, chunks = fs.open_listed_for_stream("/missing.jpg", metadata_address=999, size=10)

        assert read_by == READ_BY_PATH
        with pytest.raises(FileNotFoundError):
            list(chunks)


ZONE = b"[ZoneTransfer]\r\nZoneId=3\r\n" + b"z" * 7000   # another size than PHOTO_DATA
HIDDEN = b"\xff\xd8\xff\xe0" + b"h" * 3000
STREAM_PATH = f"{PHOTO}:Zone.Identifier"


def stream_image(streams=None, names=None, ftype: int = NTFS) -> tuple[PyEwfTskFS, Tsk, Entry]:
    """PHOTO at address 64 with named streams. The Sleuth Kit opens the entry
    of the file for every path ``PHOTO:<stream>``, as it does on an image."""
    entry = Entry(
        PHOTO_DATA, names or ["photo.jpg", "PHOTO~1.JPG"],
        streams=[("Zone.Identifier", ZONE), ("x.jpg", HIDDEN)] if streams is None else streams,
    )
    tsk = Tsk({PHOTO: entry}, {64: entry}, ftype=ftype)
    for name, _ in entry.streams:
        tsk.by_path[f"{PHOTO}:{name}"] = entry
    fs = object.__new__(PyEwfTskFS)
    fs._fs = tsk
    fs._pytsk3 = PYTSK3
    return fs, tsk, entry


class TestRowOfAnAlternateDataStream:
    """``name:stream`` gives the bytes of the stream, never those of the file (#227)."""

    def test_by_its_address_the_stream_is_read_and_no_path_is_resolved(self):
        fs, tsk, entry = stream_image()

        read_by, content = read(fs, STREAM_PATH, metadata_address=64, size=len(ZONE))

        assert (read_by, content) == (READ_BY_METADATA_ADDRESS, ZONE)
        assert tsk.opened_paths == []
        assert set(entry.stream_reads) == {20}

    def test_second_stream_of_the_entry(self):
        fs, _, _ = stream_image()

        assert read(fs, f"{PHOTO}:x.jpg", metadata_address=64, size=len(HIDDEN)) == (
            READ_BY_METADATA_ADDRESS, HIDDEN,
        )

    def test_by_its_path_the_stream_is_read(self):
        fs, tsk, _ = stream_image()

        read_by, content = read(fs, STREAM_PATH)

        assert (read_by, content) == (READ_BY_PATH, ZONE)
        assert tsk.opened_paths == [STREAM_PATH]

    def test_stream_is_read_in_chunks(self):
        fs, _, _ = stream_image()

        for arguments in ({}, {"metadata_address": 64, "size": len(ZONE)}):
            _, chunks = fs.open_listed_for_stream(STREAM_PATH, chunk_size=1000, **arguments)
            sizes = [len(chunk) for chunk in chunks]
            assert sizes == [1000] * (len(ZONE) // 1000) + [len(ZONE) % 1000]

    @pytest.mark.parametrize(
        "arguments",
        [
            {"metadata_address": 64, "size": len(PHOTO_DATA)},   # the size of the file itself
            {"metadata_address": 64, "size": len(ZONE) + 1},
            {"metadata_address": 0, "size": len(ZONE)},
            {"metadata_address": None, "size": len(ZONE)},
        ],
        ids=["size-of-the-file", "another-size", "address-0", "no-address"],
    )
    def test_address_that_is_not_proven_leads_to_the_stream_by_path(self, arguments):
        fs, tsk, _ = stream_image()

        assert read(fs, STREAM_PATH, **arguments) == (READ_BY_PATH, ZONE)
        assert tsk.opened_paths == [STREAM_PATH]

    def test_entry_of_another_file_at_the_address_leads_to_the_stream_by_path(self):
        fs, tsk, _ = stream_image()
        tsk.by_address[65] = Entry(OTHER_DATA, ["other.png"], streams=[("Zone.Identifier", ZONE)])

        assert read(fs, STREAM_PATH, metadata_address=65, size=len(ZONE)) == (READ_BY_PATH, ZONE)

    def test_by_address_the_name_of_the_stream_must_be_written_the_same_way(self):
        fs, tsk, _ = stream_image()
        other_case = f"{PHOTO}:zone.identifier"
        tsk.by_path[other_case] = tsk.by_path[PHOTO]

        # By path the name is compared without case, as The Sleuth Kit and NTFS do
        assert read(fs, other_case, metadata_address=64, size=len(ZONE)) == (READ_BY_PATH, ZONE)

    def test_stream_the_entry_does_not_have_is_an_error_and_not_the_file(self):
        fs, tsk, _ = stream_image()
        missing = f"{PHOTO}:gone"
        tsk.by_path[missing] = tsk.by_path[PHOTO]

        read_by, chunks = fs.open_listed_for_stream(missing, metadata_address=64, size=len(PHOTO_DATA))

        assert read_by == READ_BY_PATH
        with pytest.raises(FileNotFoundError, match="no data stream named 'gone'"):
            list(chunks)

    def test_two_streams_that_differ_only_in_case_are_told_apart_by_the_written_name(self):
        fs, tsk, _ = stream_image(streams=[("Note", b"upper" * 10), ("note", b"lower" * 11)])

        assert read(fs, f"{PHOTO}:note") == (READ_BY_PATH, b"lower" * 11)
        assert read(fs, f"{PHOTO}:Note", metadata_address=64, size=50) == (
            READ_BY_METADATA_ADDRESS, b"upper" * 10,
        )
        tsk.by_path[f"{PHOTO}:NOTE"] = tsk.by_path[PHOTO]
        with pytest.raises(FileNotFoundError):
            read(fs, f"{PHOTO}:NOTE")

    def test_name_with_a_colon_of_its_own_is_the_file(self):
        """A POSIX name can hold a colon: the last part is then a name of the entry."""
        path = "/home/user/col:on.txt"
        entry = Entry(b"a name with a colon", ["col:on.txt"], streams=[("on.txt", b"a stream")])
        tsk = Tsk({path: entry}, {70: entry})
        fs = object.__new__(PyEwfTskFS)
        fs._fs, fs._pytsk3 = tsk, PYTSK3

        assert read(fs, path, metadata_address=70, size=19) == (READ_BY_METADATA_ADDRESS, b"a name with a colon")
        assert read(fs, path) == (READ_BY_PATH, b"a name with a colon")
        assert b"".join(fs.open_for_stream(path)) == b"a name with a colon"

    def test_empty_stream(self):
        fs, _, _ = stream_image(streams=[("empty", b"")])

        assert read(fs, f"{PHOTO}:empty", metadata_address=64, size=0) == (READ_BY_METADATA_ADDRESS, b"")
        assert read(fs, f"{PHOTO}:empty") == (READ_BY_PATH, b"")
        assert fs.open_for_read(f"{PHOTO}:empty").read() == b""

    def test_stream_is_not_decompressed_and_has_no_stored_as(self):
        """The stream ``WofCompressedData`` of a WOF file, listed as a row of its own."""
        content = compressible(3 * 4096 + 500)
        entry = WofEntry(content, ["logo.png"])
        fs, tsk = wof_image(entry)
        tsk.by_path[f"{WOF_PATH}:WofCompressedData"] = entry

        for arguments in ({}, {"metadata_address": 70, "size": len(entry.stream)}):
            _, chunks = fs.open_listed_for_stream(f"{WOF_PATH}:WofCompressedData", **arguments)
            assert b"".join(chunks) == entry.stream
            assert listed_stored_as(chunks) is None

    def test_other_read_methods_give_the_stream(self):
        fs, _, _ = stream_image()

        assert fs.open_for_read(STREAM_PATH).read() == ZONE
        assert fs.read_file(STREAM_PATH) == ZONE
        assert b"".join(fs.open_for_stream(STREAM_PATH)) == ZONE
        assert fs.read_file(PHOTO) == PHOTO_DATA

    def test_other_read_methods_raise_for_a_stream_the_entry_does_not_have(self):
        fs, tsk, _ = stream_image()
        tsk.by_path[f"{PHOTO}:gone"] = tsk.by_path[PHOTO]

        with pytest.raises(FileNotFoundError):
            fs.open_for_read(f"{PHOTO}:gone")
        with pytest.raises(FileNotFoundError):
            list(fs.open_for_stream(f"{PHOTO}:gone"))
        with pytest.raises(FileNotFoundError):
            fs.stat(f"{PHOTO}:gone")

    def test_stat_gives_the_size_of_the_stream(self):
        fs, _, entry = stream_image()
        entry.info.meta.mtime = entry.info.meta.atime = entry.info.meta.ctime = entry.info.meta.crtime = 0
        entry.info.meta.addr = 64

        assert fs.stat(STREAM_PATH).size_bytes == len(ZONE)
        assert fs.stat(PHOTO).size_bytes == len(PHOTO_DATA)

    def test_file_system_that_is_not_ntfs_has_no_streams(self):
        """There a colon is a character of the name, and the path names the file."""
        fs, _, _ = stream_image(ftype=EXT)

        assert read(fs, STREAM_PATH, metadata_address=64, size=len(ZONE)) == (READ_BY_PATH, PHOTO_DATA)
        assert fs.read_file(STREAM_PATH) == PHOTO_DATA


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


# WOF files whose content cannot be read: what is wrong, and the reason
UNREADABLE = [
    ({"stream_name": None}, "WOF reparse point but no WofCompressedData stream"),
    ({"stream_name": b"wofcompresseddata"}, "no WofCompressedData stream"),
    ({"reparse": reparse_point(provider=1)}, "stored in a WIM file"),
    ({"reparse": reparse_point(algorithm=9)}, "algorithm 9 is not known"),
    ({"stream": b"\x00" * 10}, "chunk table of 4 chunks"),
]
UNREADABLE_IDS = ["no-stream", "other-stream-name", "wim", "algorithm", "damaged-stream"]

# The read methods that take a path only (issue #237)
READ_METHODS = {
    "open_for_stream": lambda fs, path: b"".join(fs.open_for_stream(path)),
    "open_for_read": lambda fs, path: fs.open_for_read(path).read(),
    "read_file": lambda fs, path: fs.read_file(path),
}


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

    @pytest.mark.parametrize("arguments, reason", UNREADABLE, ids=UNREADABLE_IDS)
    @pytest.mark.parametrize("address", [70, None], ids=["by-address", "by-path"])
    def test_wof_file_that_cannot_be_read_raises_before_any_chunk(self, arguments, reason, address):
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"], **arguments))

        _, chunks = fs.open_listed_for_stream(WOF_PATH, metadata_address=address, size=len(WOF_CONTENT))

        with pytest.raises(WofError, match=reason):
            next(iter(chunks))

    @pytest.mark.parametrize("method", list(READ_METHODS))
    def test_other_read_methods_give_the_decompressed_content(self, method):
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"]))

        assert READ_METHODS[method](fs, WOF_PATH) == WOF_CONTENT

    @pytest.mark.parametrize("method", list(READ_METHODS))
    @pytest.mark.parametrize("arguments, reason", UNREADABLE, ids=UNREADABLE_IDS)
    def test_other_read_methods_raise_for_a_wof_file_that_cannot_be_read(self, method, arguments, reason):
        """An error, never the zeros of the default data."""
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"], **arguments))

        with pytest.raises(WofError, match=reason):
            READ_METHODS[method](fs, WOF_PATH)

    @pytest.mark.parametrize("method", list(READ_METHODS))
    def test_other_read_methods_with_a_damaged_later_chunk(self, method):
        """The first chunk is right, the last one is cut off: no part of the
        content is returned as the file."""
        stream = wof_stream(WOF_CONTENT)[:-10]
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"], stream=stream))

        with pytest.raises(WofError):
            READ_METHODS[method](fs, WOF_PATH)

    @pytest.mark.parametrize("method", list(READ_METHODS))
    @pytest.mark.parametrize(
        "ftype, reparse",
        [(NTFS, reparse_point(tag=0x9000001A)), (EXT, reparse_point())],
        ids=["cloud-file", "not-ntfs"],
    )
    def test_other_read_methods_give_the_default_data_of_every_other_file(self, method, ftype, reparse):
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"], reparse=reparse), ftype=ftype)

        assert READ_METHODS[method](fs, WOF_PATH) == bytes(len(WOF_CONTENT))

    @pytest.mark.parametrize("method", list(READ_METHODS))
    def test_other_read_methods_give_the_compressed_stream_by_its_path(self, method):
        entry = WofEntry(WOF_CONTENT, ["logo.png"])
        fs, tsk = wof_image(entry)
        tsk.by_path[f"{WOF_PATH}:WofCompressedData"] = entry

        assert READ_METHODS[method](fs, f"{WOF_PATH}:WofCompressedData") == entry.stream

    @pytest.mark.parametrize("method", list(READ_METHODS))
    def test_other_read_methods_with_an_empty_wof_file(self, method):
        fs, _ = wof_image(WofEntry(b"", ["logo.png"], stream=b""))

        assert READ_METHODS[method](fs, WOF_PATH) == b""

    def test_open_for_stream_says_how_the_file_was_stored(self):
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"]))

        chunks = fs.open_for_stream(WOF_PATH)

        assert listed_stored_as(chunks) is None
        assert b"".join(chunks) == WOF_CONTENT
        assert listed_stored_as(chunks) == "wof_xpress4k"

    def test_open_for_stream_raises_while_the_chunks_are_read(self):
        """As before: a path that cannot be opened is no error of the call."""
        fs, _ = wof_image(WofEntry(WOF_CONTENT, ["logo.png"]))

        chunks = fs.open_for_stream("/gone.png")

        with pytest.raises(FileNotFoundError):
            next(chunks)

    def test_stat_gives_the_size_of_the_decompressed_content(self):
        entry = WofEntry(WOF_CONTENT, ["logo.png"])
        fs, _ = wof_image(entry)
        entry.info.meta.mtime = entry.info.meta.atime = entry.info.meta.ctime = entry.info.meta.crtime = 0
        entry.info.meta.addr = 70

        assert fs.stat(WOF_PATH).size_bytes == len(fs.read_file(WOF_PATH)) == len(WOF_CONTENT)

    def test_chunks_of_another_implementation_have_no_stored_as(self, tmp_path):
        (tmp_path / "a.jpg").write_bytes(PHOTO_DATA)

        _, chunks = MountedFS(tmp_path).open_listed_for_stream("a.jpg")

        assert listed_stored_as(chunks) is None
        assert listed_stored_as(iter([b"x"])) is None


class TestListedMetadataAddress:
    """Which address of a file list row a read may use (issues #224, #227)."""

    @pytest.mark.parametrize(
        "inode, expected",
        [("4711-128-2", 4711), ("4711", 4711), (4711, 4711), ("65-128-4", 65), ("1", 1)],
    )
    def test_row_of_fls_with_a_partition_number(self, inode, expected):
        from core.evidence_fs import listed_metadata_address

        assert listed_metadata_address(inode, "fls", 2, deleted=False) == expected
        assert listed_metadata_address(inode, "fls", 0, deleted=False) == expected

    @pytest.mark.parametrize("source", [None, "", "ftk", "encase", "generic", "folder", "FLS", "fls "])
    def test_row_that_fls_did_not_write(self, source):
        from core.evidence_fs import listed_metadata_address

        assert listed_metadata_address("4711-128-2", source, 2, deleted=False) is None

    @pytest.mark.parametrize("partition", [None, -1, -2, "2", 2.0, True])
    def test_row_without_a_partition_number(self, partition):
        from core.evidence_fs import listed_metadata_address

        assert listed_metadata_address("4711-128-2", "fls", partition, deleted=False) is None

    @pytest.mark.parametrize(
        "inode",
        [None, 0, "0", "0-128-1", -5, "-5", "", "abc", "x-128-2", " 64", "6_4", "64.0", 64.0, True, "٦٤"],
    )
    def test_row_without_an_address_above_0(self, inode):
        from core.evidence_fs import listed_metadata_address

        assert listed_metadata_address(inode, "fls", 2, deleted=False) is None

    @pytest.mark.parametrize("deleted", [True, 1])
    def test_row_of_a_deleted_file(self, deleted):
        """The entry of a deleted name that is allocated again belongs to
        another file, which can pass the checks of the read (#227)."""
        from core.evidence_fs import listed_metadata_address

        assert listed_metadata_address("4711-128-2", "fls", 2, deleted=deleted) is None

    @pytest.mark.parametrize("deleted", [False, 0, None])
    def test_row_that_is_not_deleted(self, deleted):
        from core.evidence_fs import listed_metadata_address

        assert listed_metadata_address("4711-128-2", "fls", 2, deleted=deleted) == 4711


def with_times(entry: Entry, address: int, mtime: int) -> Entry:
    """Give the metadata of a stand-in entry what ``stat`` reads."""
    meta = entry.info.meta
    meta.addr, meta.mtime, meta.crtime, meta.atime, meta.ctime = address, mtime, mtime - 10, 0, 0
    return entry


class TestStatOfAListedFile:
    """``stat_listed`` gives the metadata of the entry that the read of the
    same row reads (#227): the times recorded for a file are its own."""

    def twins(self) -> tuple[PyEwfTskFS, Tsk]:
        """PHOTO at 64, and at 65 a file whose name differs only in case; by
        its path The Sleuth Kit gives the entry at 64 for both."""
        fs, tsk = image(a65=with_times(Entry(OTHER_DATA, ["PHOTO.JPG"]), 65, 2000))
        with_times(tsk.by_address[64], 64, 1000)
        tsk.by_path[PHOTO.replace("photo.jpg", "PHOTO.JPG")] = tsk.by_address[64]
        return fs, tsk

    def test_entry_at_the_address_of_the_row(self):
        fs, tsk = self.twins()
        twin_path = PHOTO.replace("photo.jpg", "PHOTO.JPG")

        own = fs.stat_listed(twin_path, metadata_address=65, size=len(OTHER_DATA))

        assert (own.inode, own.mtime_epoch, own.crtime_epoch) == (65, 2000.0, 1990.0)
        assert own.size_bytes == len(OTHER_DATA)
        assert own.is_file is True
        assert tsk.opened_paths == []
        # By its path, the twin has the times of the other file
        assert fs.stat(twin_path).inode == 64

    @pytest.mark.parametrize(
        "arguments",
        [{}, {"metadata_address": 65}, {"metadata_address": 65, "size": 1}, {"metadata_address": 99, "size": 5}],
        ids=["no_row", "no_size", "other_size", "no_such_entry"],
    )
    def test_row_that_is_not_proven_gives_the_entry_of_the_path(self, arguments):
        fs, _ = self.twins()

        assert fs.stat_listed(PHOTO, **arguments).inode == 64

    def test_row_of_a_stream_has_the_size_of_the_stream_and_the_times_of_the_file(self):
        fs, tsk, entry = stream_image()
        with_times(entry, 64, 1000)

        listed = fs.stat_listed(STREAM_PATH, metadata_address=64, size=len(ZONE))

        assert (listed.size_bytes, listed.inode, listed.mtime_epoch) == (len(ZONE), 64, 1000.0)
        assert tsk.opened_paths == []

    def test_missing_file_is_an_error(self):
        fs, _ = image()

        with pytest.raises(FileNotFoundError):
            fs.stat_listed("/gone.jpg", metadata_address=99, size=5)

    def test_folder_evidence_takes_the_path(self, tmp_path):
        (tmp_path / "a.jpg").write_bytes(PHOTO_DATA)

        listed = MountedFS(tmp_path).stat_listed("a.jpg", metadata_address=5, size=len(PHOTO_DATA))

        assert listed.size_bytes == len(PHOTO_DATA)


def test_every_caller_of_the_address_rule_says_whether_its_row_is_deleted():
    """``deleted`` has no default: a caller that left it out would read a
    deleted row by the address of an entry that can belong to another file."""
    from core.evidence_fs import listed_metadata_address

    with pytest.raises(TypeError):
        listed_metadata_address("4711-128-2", "fls", 2)

