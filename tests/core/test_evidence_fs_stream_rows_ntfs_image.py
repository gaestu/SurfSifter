"""Stream rows and names that differ only in case on a real NTFS image (issue #227).

The file list has a row of its own for an alternate data stream of a file
(``pic.jpg:Zone.Identifier``). Read by its path, The Sleuth Kit opens the
entry of the file, and the read gave the content of the file itself under the
path of the stream. Two names of one folder that differ only in case are one
file for a read by path.

Here an NTFS file system is made with ``mkntfs``, filled with ``ntfscp`` and
acquired with ``ewfacquirestream``, and read with pyewf and pytsk3, so what a
path opens is what The Sleuth Kit opens. The guards with a stand-in are in
``tests/core/test_evidence_fs_listed_read.py``.

Marker ``e01``: no CI job runs it. The default command of AGENTS.md runs
it; it is skipped where one of the three programs is missing.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from core.evidence_fs import READ_BY_METADATA_ADDRESS, READ_BY_PATH, PyEwfTskFS
from tests.fixtures.ntfs_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    listed_rows,
    make_ntfs_e01,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]

JPEG = b"\xff\xd8\xff\xe0"
FILES = {
    "pic.jpg": JPEG + b"P" * 5000,
    "notes.txt": b"plain notes " * 50,
    # Not resident, several chunks of 64 KB, with a stream that is as large
    "large.bin": bytes(range(256)) * 600,
    # Resident in the MFT entry, as its stream
    "small.txt": b"tiny",
    # Two names that differ only in case, of the same size
    "twin.jpg": JPEG + b"lower" * 800,
    "TWIN.jpg": JPEG + b"UPPER" * 800,
    # A name that has a colon itself (a POSIX name)
    "col:on.txt": b"a name with a colon",
}
STREAMS = {
    "pic.jpg": {"Zone.Identifier": b"[ZoneTransfer]\r\nZoneId=3\r\n" + b"z" * 6978},
    "notes.txt": {"x.jpg": JPEG + b"S" * 3000, "second": b"another stream of the same file"},
    "large.bin": {"big": bytes(reversed(range(256))) * 700},
    "small.txt": {"s": b"tiny stream"},
}
# path of the row -> its content
CONTENT = dict(FILES)
CONTENT.update({
    f"{name}:{stream}": content for name, named in STREAMS.items() for stream, content in named.items()
})
STREAM_ROWS = sorted(path for path in CONTENT if path not in FILES)


@pytest.fixture(scope="module")
def e01(tmp_path_factory) -> Path:
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_streams"), FILES, streams=STREAMS)


@pytest.fixture
def fs(e01):
    evidence_fs = PyEwfTskFS([e01])
    yield evidence_fs
    evidence_fs.close()


def read(fs, path, **arguments) -> tuple[str, bytes]:
    read_by, chunks = fs.open_listed_for_stream(path, **arguments)
    return read_by, b"".join(chunks)


def test_the_image_lists_every_stream_as_a_row_of_its_own(fs):
    rows = listed_rows(fs)

    assert set(rows) == set(CONTENT)
    for path, content in CONTENT.items():
        assert rows[path][1] == len(content), path
    # A stream row has the address of its file
    assert rows["pic.jpg:Zone.Identifier"][0] == rows["pic.jpg"][0]


class TestRowOfAStream:
    @pytest.mark.parametrize("path", STREAM_ROWS)
    def test_by_its_address_it_gives_the_bytes_of_the_stream(self, fs, path):
        address, size = listed_rows(fs)[path]

        assert read(fs, path, metadata_address=address, size=size) == (
            READ_BY_METADATA_ADDRESS, CONTENT[path],
        )

    @pytest.mark.parametrize("path", STREAM_ROWS)
    def test_by_its_path_it_gives_the_bytes_of_the_stream(self, fs, path):
        """A row without a metadata address, as in a case of an older version."""
        assert read(fs, path) == (READ_BY_PATH, CONTENT[path])

    @pytest.mark.parametrize("path", STREAM_ROWS)
    def test_every_read_method_gives_the_bytes_of_the_stream(self, fs, path):
        file_content = FILES[path.split(":", 1)[0]]

        for content in (
            fs.read_file(path),
            fs.open_for_read(path).read(),
            b"".join(fs.open_for_stream(path)),
        ):
            assert content == CONTENT[path]
            assert content != file_content
        assert fs.stat(path).size_bytes == len(CONTENT[path])

    def test_the_file_itself_is_read_as_before(self, fs):
        rows = listed_rows(fs)

        for name in STREAMS:
            address, size = rows[name]
            assert read(fs, name, metadata_address=address, size=size) == (
                READ_BY_METADATA_ADDRESS, FILES[name],
            )
            assert read(fs, name) == (READ_BY_PATH, FILES[name])
            assert fs.read_file(name) == FILES[name]

    def test_a_stream_row_with_the_size_of_the_file_is_not_read_by_address(self, fs):
        address, file_size = listed_rows(fs)["pic.jpg"]

        assert read(fs, "pic.jpg:Zone.Identifier", metadata_address=address, size=file_size) == (
            READ_BY_PATH, CONTENT["pic.jpg:Zone.Identifier"],
        )

    def test_a_stream_the_file_does_not_have_is_an_error(self, fs):
        address, size = listed_rows(fs)["pic.jpg"]

        read_by, chunks = fs.open_listed_for_stream(
            "pic.jpg:nosuchstream", metadata_address=address, size=size,
        )
        assert read_by == READ_BY_PATH
        with pytest.raises(FileNotFoundError):
            list(chunks)
        with pytest.raises(OSError):
            fs.read_file("pic.jpg:nosuchstream")


class TestNamesThatDifferOnlyInCase:
    def test_by_address_each_row_gives_its_own_content(self, fs):
        rows = listed_rows(fs)

        contents = {}
        for name in ("twin.jpg", "TWIN.jpg"):
            address, size = rows[name]
            read_by, contents[name] = read(fs, name, metadata_address=address, size=size)
            assert read_by == READ_BY_METADATA_ADDRESS
        assert contents == {name: FILES[name] for name in contents}
        assert contents["twin.jpg"] != contents["TWIN.jpg"]

    def test_by_path_both_rows_give_one_file(self, fs):
        """What the read by path does, and why a row with an address is not read so."""
        assert fs.read_file("twin.jpg") == fs.read_file("TWIN.jpg")

    def test_stat_of_each_row_is_that_of_its_own_entry(self, fs):
        """``stat`` by path gives one entry for both names; ``stat_listed``
        gives the entry of the row, whose content the read by address gives."""
        rows = listed_rows(fs)

        listed = {
            name: fs.stat_listed(name, metadata_address=rows[name][0], size=rows[name][1])
            for name in ("twin.jpg", "TWIN.jpg")
        }

        assert {name: stat.inode for name, stat in listed.items()} == {
            name: rows[name][0] for name in listed
        }
        assert fs.stat("twin.jpg").inode == fs.stat("TWIN.jpg").inode

    def test_stat_of_a_stream_row_has_the_size_of_the_stream(self, fs):
        address, size = listed_rows(fs)["pic.jpg:Zone.Identifier"]

        listed = fs.stat_listed("pic.jpg:Zone.Identifier", metadata_address=address, size=size)

        assert (listed.size_bytes, listed.inode) == (len(STREAMS["pic.jpg"]["Zone.Identifier"]), address)


class TestNameWithAColon:
    def test_by_address_it_gives_the_file(self, fs):
        address, size = listed_rows(fs)["col:on.txt"]

        assert read(fs, "col:on.txt", metadata_address=address, size=size) == (
            READ_BY_METADATA_ADDRESS, FILES["col:on.txt"],
        )

    def test_by_path_it_cannot_be_opened(self, fs):
        """The Sleuth Kit cuts the name at the colon; no other file is given for it."""
        with pytest.raises(OSError):
            fs.read_file("col:on.txt")
        _, chunks = fs.open_listed_for_stream("col:on.txt")
        with pytest.raises(FileNotFoundError):
            list(chunks)
