"""``read_listed_file`` and ``open_listed_file``: the one read of a listed file (issue #227).

Every extractor reads a file of the evidence through these two, with the file
list row of the file. They hand the metadata address and the size of the row
to ``EvidenceFS.open_listed_for_stream`` (#224), which decides how the file is
read, and give back how it was read for the manifest entry of the file.

What the file system does with the address is tested in
``tests/core/test_evidence_fs_listed_read.py`` (stand-in) and on real NTFS
images (``tests/core/test_evidence_fs_stream_rows_ntfs_image.py``).
"""
from __future__ import annotations

import pytest

from core.evidence_fs import READ_BY_METADATA_ADDRESS, READ_BY_PATH, ListedChunks, MountedFS
from extractors._shared.file_list_discovery import FileListMatch
from extractors._shared.listed_file_read import (
    LISTED_ADDRESS_KEY,
    LISTED_SIZE_KEY,
    ListedFile,
    ListedRead,
    listed_row,
    open_listed_file,
    read_listed_file,
    read_record_of,
    stat_listed_file,
)

PATH = "/Users/alice/AppData/Local/Google/Chrome/User Data/Default/History"
CONTENT = b"SQLite format 3\x00" + bytes(range(256)) * 10


class RecordingFS:
    """An evidence file system that records what the listed read is given.

    It reads by metadata address when it is given an address and a size, as
    a file system does that could prove the entry; ``stored_as`` is what its
    chunks say about a compressed file.
    """

    def __init__(self, content: bytes = CONTENT, stored_as=None, error=None) -> None:
        self.content = content
        self.stored_as = stored_as
        self.error = error
        self.calls: list[dict] = []
        self.read_started = False

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        self.calls.append({
            "path": path, "metadata_address": metadata_address, "size": size, "chunk_size": chunk_size,
        })

        def read(listed):
            self.read_started = True
            if self.error is not None:
                raise self.error
            listed.stored_as = self.stored_as
            for start in range(0, len(self.content), chunk_size):
                yield self.content[start:start + chunk_size]

        by_address = metadata_address is not None and size is not None
        return (READ_BY_METADATA_ADDRESS if by_address else READ_BY_PATH), ListedChunks(read)


def match(**changes) -> FileListMatch:
    values = dict(
        file_path=PATH, file_name="History", partition_index=2, inode=4711,
        size_bytes=len(CONTENT), listed_address=4711,
    )
    values.update(changes)
    return FileListMatch(**values)


class TestListedRow:
    def test_keys_are_the_usable_address_and_the_size_of_the_row(self):
        assert listed_row(match()) == {"listed_address": 4711, "listed_size": len(CONTENT)}
        assert (LISTED_ADDRESS_KEY, LISTED_SIZE_KEY) == ("listed_address", "listed_size")

    def test_inode_of_a_row_without_a_usable_address_is_not_taken(self):
        """``inode`` is there for every row; only ``listed_address`` may be read by."""
        assert listed_row(match(listed_address=None)) == {
            "listed_address": None, "listed_size": len(CONTENT),
        }

    def test_to_dict_of_a_match_has_the_keys(self):
        as_dict = match().to_dict()

        assert {key: as_dict[key] for key in (LISTED_ADDRESS_KEY, LISTED_SIZE_KEY)} == listed_row(match())


class TestTheRowReachesTheFileSystem:
    @pytest.mark.parametrize(
        "row",
        [match(), listed_row(match()), {"logical_path": PATH, "browser": "chrome", **listed_row(match())}],
        ids=["match", "listed_row", "dict-of-the-extractor"],
    )
    def test_address_and_size_of_the_row_are_handed_on(self, row):
        fs = RecordingFS()

        read = read_listed_file(fs, PATH, row)

        assert fs.calls == [
            {"path": PATH, "metadata_address": 4711, "size": len(CONTENT), "chunk_size": 65536},
        ]
        assert (read.content, read.read_by) == (CONTENT, READ_BY_METADATA_ADDRESS)

    @pytest.mark.parametrize(
        "row",
        [
            None,
            {},
            {"logical_path": PATH, "inode": 4711, "size_bytes": len(CONTENT)},
            {"listed_address": 4711},
            {"listed_address": 4711, "listed_size": None},
            {"listed_address": None, "listed_size": 10},
            {"listed_address": "4711", "listed_size": 10},
            {"listed_address": True, "listed_size": 10},
            {"listed_address": 4711, "listed_size": 10.0},
            match(listed_address=None),
            match(size_bytes=None),
            object(),
        ],
        ids=[
            "no-row", "empty-dict", "inode-and-size_bytes-only", "no-size", "size-none", "address-none",
            "address-text", "address-bool", "size-float", "match-without-address", "match-without-size",
            "another-object",
        ],
    )
    def test_row_without_a_usable_address_and_size_is_read_by_path(self, row):
        """Neither value is handed on when one is missing, and ``inode`` is never the address."""
        fs = RecordingFS()

        read = read_listed_file(fs, PATH, row)

        assert (fs.calls[0]["metadata_address"], fs.calls[0]["size"]) == (None, None)
        assert (read.content, read.read_by) == (CONTENT, READ_BY_PATH)


class TestReadListedFile:
    def test_record_names_how_the_file_was_read(self):
        assert read_listed_file(RecordingFS(), PATH, match()).record() == {"read_by": "metadata_address"}
        assert read_listed_file(RecordingFS(), PATH).record() == {"read_by": "path"}

    def test_record_names_the_compression_of_a_file_that_was_stored_compressed(self):
        read = read_listed_file(RecordingFS(stored_as="wof_xpress4k"), PATH, match())

        assert read.stored_as == "wof_xpress4k"
        assert read.record() == {"read_by": "metadata_address", "stored_as": "wof_xpress4k"}

    def test_empty_file(self):
        read = read_listed_file(RecordingFS(content=b""), PATH, match(size_bytes=0))

        assert read == ListedRead(b"", READ_BY_METADATA_ADDRESS, None)

    def test_error_of_the_read_is_raised(self):
        with pytest.raises(FileNotFoundError, match="gone"):
            read_listed_file(RecordingFS(error=FileNotFoundError("gone")), PATH, match())


class TestOpenListedFile:
    def test_nothing_is_read_before_the_first_chunk(self):
        fs = RecordingFS()

        listed = open_listed_file(fs, PATH, match(), chunk_size=1000)

        assert isinstance(listed, ListedFile)
        assert listed.read_by == READ_BY_METADATA_ADDRESS
        assert fs.read_started is False
        chunks = list(listed.chunks)
        assert b"".join(chunks) == CONTENT
        assert [len(chunk) for chunk in chunks[:-1]] == [1000] * (len(chunks) - 1)
        assert fs.calls[0]["chunk_size"] == 1000

    def test_error_of_the_read_is_raised_while_the_chunks_are_read(self):
        listed = open_listed_file(RecordingFS(error=OSError("read error")), PATH)

        with pytest.raises(OSError, match="read error"):
            next(iter(listed.chunks))

    def test_record_after_the_chunks_names_the_compression(self):
        listed = open_listed_file(RecordingFS(stored_as="wof_lzx"), PATH, match())

        assert listed.stored_as is None   # not known before the first chunk
        list(listed.chunks)
        assert listed.record() == {"read_by": "metadata_address", "stored_as": "wof_lzx"}


class TestFolderEvidence:
    """A folder reads by path whatever the row says; the extractor does not ask."""

    def test_file_is_read_by_path(self, tmp_path):
        (tmp_path / "History").write_bytes(CONTENT)

        read = read_listed_file(MountedFS(tmp_path), "/History", match())

        assert read == ListedRead(CONTENT, READ_BY_PATH, None)
        assert read.record() == {"read_by": "path"}

    def test_missing_file_is_an_error(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            read_listed_file(MountedFS(tmp_path), "/History", match())

        listed = open_listed_file(MountedFS(tmp_path), "/History", match())
        with pytest.raises(FileNotFoundError):
            list(listed.chunks)


class TestStatListedFile:
    """The times and the size of a file come from the entry its content is
    read from: the same row goes to ``EvidenceFS.stat_listed``."""

    class StatFS:
        def __init__(self) -> None:
            self.calls: list[tuple] = []

        def stat_listed(self, path, *, metadata_address=None, size=None):
            self.calls.append((path, metadata_address, size))
            return "the stat"

    @pytest.mark.parametrize(
        "row",
        [
            FileListMatch(PATH, "History", 2, inode=4711, size_bytes=2576, listed_address=4711),
            {LISTED_ADDRESS_KEY: 4711, LISTED_SIZE_KEY: 2576, "size_bytes": 1},
        ],
        ids=["match", "dict"],
    )
    def test_address_and_size_of_the_row_are_handed_on(self, row):
        fs = self.StatFS()

        assert stat_listed_file(fs, PATH, row) == "the stat"
        assert fs.calls == [(PATH, 4711, 2576)]

    @pytest.mark.parametrize(
        "row",
        [None, {}, FileListMatch(PATH, "History", 2, inode=4711, size_bytes=2576)],
        ids=["none", "empty", "no_usable_address"],
    )
    def test_row_without_a_usable_address_is_asked_by_path(self, row):
        fs = self.StatFS()

        stat_listed_file(fs, PATH, row)

        assert fs.calls == [(PATH, None, None)]

    def test_folder_evidence(self, tmp_path):
        (tmp_path / "History").write_bytes(CONTENT)

        stat = stat_listed_file(MountedFS(tmp_path), "History", {LISTED_ADDRESS_KEY: 5, LISTED_SIZE_KEY: 9})

        assert stat.size_bytes == len(CONTENT)


class TestReadRecordOf:
    def test_keys_of_the_record_that_an_entry_has(self):
        entry = {"md5": "x", "read_by": READ_BY_PATH, "stored_as": "wof_xpress4k", "size_bytes": 3}

        assert read_record_of(entry) == {"read_by": READ_BY_PATH, "stored_as": "wof_xpress4k"}

    def test_entry_of_a_failed_copy_has_none(self):
        assert read_record_of({"copy_status": "error"}) == {}
