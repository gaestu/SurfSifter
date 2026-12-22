"""The read by metadata address on a real NTFS image (issue #224).

``tests/core/test_evidence_fs_listed_read.py`` checks the guards with a
stand-in for The Sleuth Kit. Here an NTFS file system is made with ``mkntfs``,
filled with ``ntfscp`` and acquired with ``ewfacquirestream``, and read with
pyewf and pytsk3: the entries, their ``$FILE_NAME`` attributes and the bytes
are those of the libraries.

Files that Windows stores compressed through WOF (issue #228) are put in by
``ntfscp`` as Windows stores them: The Sleuth Kit reads their default stream as
zeros, the listed read and every other read of ``PyEwfTskFS`` (issue #237) give
the content decompressed from the stream ``WofCompressedData``.

Marker ``e01``: no CI job runs it. The default command of AGENTS.md runs
it; it is skipped where one of the three programs is missing.
"""
from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from core.evidence_fs import READ_BY_METADATA_ADDRESS, READ_BY_PATH, PyEwfTskFS, listed_stored_as
from core.wof import WofError
from extractors.media.filesystem_images.parallel_extractor import ExtractionTask, ParallelExtractor
from tests.fixtures.ntfs_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    make_ntfs_e01,
    root_addresses as addresses,
)
from tests.fixtures.wof_data import compressible, reparse_point, wof_stream

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]

JPEG = b"\xff\xd8\xff\xe0"
# name -> content. "twin a.jpg" and "twin b.jpg" have the same size.
FILES = {
    "Photo One.jpg": JPEG + bytes(range(256)) * 300,   # not resident, several chunks of 64 KB
    "small.png": b"\x89PNG\r\n\x1a\n" + b"s" * 200,     # resident in the MFT entry
    "twin a.jpg": JPEG + b"a" * 5000,
    "twin b.jpg": JPEG + b"b" * 5000,
    "Grüße 写真.jpg": JPEG + b"u" * 3000,
}
# Two names of one folder that differ only in case, with the same size (a
# case-sensitive folder, as WSL makes them)
CASE_FILES = {
    "case.jpg": JPEG + b"lower" * 1000,
    "CASE.jpg": JPEG + b"UPPER" * 1000,
}


# name -> (algorithm, content): files that WOF stores compressed
WOF_FILES = {
    "logo xpress4k.png": (0, compressible(3 * 4096 + 500)),
    "logo xpress16k.png": (3, compressible(2 * 16384 + 7)),
}
# A file of WIMBoot: its content is in a WIM file, not in this file system
WIM_FILE = "wimboot.png"


@pytest.fixture(scope="module")
def e01(tmp_path_factory) -> Path:
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    pytest.importorskip("pyfwnt")
    wof_files = {
        name: (len(content), wof_stream(content, algorithm), reparse_point(algorithm))
        for name, (algorithm, content) in WOF_FILES.items()
    }
    content = compressible(5000)
    wof_files[WIM_FILE] = (len(content), wof_stream(content), reparse_point(provider=1))
    return make_ntfs_e01(
        tmp_path_factory.mktemp("ntfs_image"), {**FILES, **CASE_FILES}, wof_files=wof_files,
    )


@pytest.fixture
def fs(e01):
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    yield evidence_fs
    evidence_fs.close()


def read(fs, path: str, **arguments) -> tuple[str, bytes]:
    read_by, chunks = fs.open_listed_for_stream(path, **arguments)
    return read_by, b"".join(chunks)


@pytest.mark.parametrize("name", list(FILES))
def test_file_is_read_by_its_address_with_the_bytes_of_the_read_by_path(fs, name):
    address = addresses(fs)[name]

    read_by, content = read(fs, f"/{name}", metadata_address=address, size=len(FILES[name]))

    assert read_by == READ_BY_METADATA_ADDRESS
    assert content == FILES[name]
    assert content == b"".join(fs.open_for_stream(f"/{name}"))


def test_address_of_another_file_of_the_same_size_is_not_used(fs):
    """The name check: without it "twin a.jpg" would get the content of "twin b.jpg"."""
    address_of_b = addresses(fs)["twin b.jpg"]

    read_by, content = read(fs, "/twin a.jpg", metadata_address=address_of_b, size=len(FILES["twin a.jpg"]))

    assert (read_by, content) == (READ_BY_PATH, FILES["twin a.jpg"])


def test_names_that_differ_only_in_case_are_read_from_their_own_entries(fs):
    """The one place where the two reads differ, and the read by address is the right one.

    The Sleuth Kit resolves a path without regard to case and takes the
    first entry of the folder, so the read by path gives both rows the
    content of one file.
    """
    listed = addresses(fs)
    assert listed["case.jpg"] != listed["CASE.jpg"]

    by_address = {
        name: read(fs, f"/{name}", metadata_address=listed[name], size=len(content))
        for name, content in CASE_FILES.items()
    }
    by_path = {name: b"".join(fs.open_for_stream(f"/{name}")) for name in CASE_FILES}

    assert by_address == {name: (READ_BY_METADATA_ADDRESS, content) for name, content in CASE_FILES.items()}
    assert by_path["case.jpg"] == by_path["CASE.jpg"]  # what the read by path gave both rows


@pytest.mark.parametrize("case", ["$MFT (address 0)", "the root folder", "an address beyond the last entry", "another size"])
def test_entries_that_are_not_the_listed_file(fs, case):
    name = "Photo One.jpg"
    listed = addresses(fs)
    address, size = {
        "$MFT (address 0)": (0, len(FILES[name])),
        "the root folder": (listed["."], len(FILES[name])),
        "an address beyond the last entry": (10_000_000, len(FILES[name])),
        "another size": (listed[name], len(FILES[name]) - 1),
    }[case]

    read_by, content = read(fs, f"/{name}", metadata_address=address, size=size)

    assert (read_by, content) == (READ_BY_PATH, FILES[name])


class TestFilesystemImagesCopy:
    """The copy of Filesystem Images on the image, by address and by path."""

    def copy(self, e01, fs, output_dir: Path, **arguments):
        listed = addresses(fs)
        tasks = [
            ExtractionTask(
                fs_path=name, filename=name, size_bytes=len(content),
                mtime_epoch=None, crtime_epoch=None, atime_epoch=None, ctime_epoch=None,
                inode=listed[name],
            )
            for name, content in FILES.items()
        ]
        extractor = ParallelExtractor(
            ewf_paths=[e01], partition_index=0, output_dir=output_dir, max_workers=1, **arguments,
        )
        return extractor.extract_all(tasks)

    def test_hashes_are_the_same_by_address_and_by_path(self, e01, fs, tmp_path):
        by_address = self.copy(
            e01, fs, tmp_path / "by_address", metadata_address_of=lambda task: task.inode,
        )
        by_path = self.copy(e01, fs, tmp_path / "by_path")  # the default: every task by its path

        assert {r.read_by for r in by_address.results} == {READ_BY_METADATA_ADDRESS}
        assert {r.read_by for r in by_path.results} == {READ_BY_PATH}
        expected = {
            name: (hashlib.md5(content).hexdigest(), hashlib.sha256(content).hexdigest(), len(content))
            for name, content in FILES.items()
        }
        for summary in (by_address, by_path):
            assert summary.error_count == 0
            assert {
                r.task.fs_path: (r.md5, r.sha256, r.actual_bytes) for r in summary.results
            } == expected
        for result in by_address.results:
            copied = tmp_path / "by_address" / "extracted" / result.rel_path
            assert copied.read_bytes() == FILES[result.task.fs_path]


@pytest.mark.parametrize("name", list(WOF_FILES))
@pytest.mark.parametrize("by_address", [True, False], ids=["by-address", "by-path"])
def test_wof_file_is_read_decompressed(fs, name, by_address):
    algorithm, expected = WOF_FILES[name]
    address = addresses(fs)[name] if by_address else None

    read_by, chunks = fs.open_listed_for_stream(f"/{name}", metadata_address=address, size=len(expected))

    assert read_by == (READ_BY_METADATA_ADDRESS if by_address else READ_BY_PATH)
    assert b"".join(chunks) == expected
    assert listed_stored_as(chunks) == ("wof_xpress4k" if algorithm == 0 else "wof_xpress16k")


def test_the_sleuth_kit_reads_a_wof_file_as_zeros(fs):
    """What the check of #228 found: the default stream of the entry."""
    _, expected = WOF_FILES["logo xpress4k.png"]

    entry = fs._fs.open(path="/logo xpress4k.png")

    assert entry.read_random(0, entry.info.meta.size) == bytes(len(expected))


# The read methods that take a path only (issue #237)
READ_METHODS = {
    "open_for_stream": lambda fs, path: b"".join(fs.open_for_stream(path)),
    "open_for_read": lambda fs, path: fs.open_for_read(path).read(),
    "read_file": lambda fs, path: fs.read_file(path),
}


@pytest.mark.parametrize("name", list(WOF_FILES))
@pytest.mark.parametrize("method", list(READ_METHODS))
def test_every_read_method_decompresses_a_wof_file(fs, method, name):
    _, expected = WOF_FILES[name]

    assert READ_METHODS[method](fs, f"/{name}") == expected
    assert fs.stat(f"/{name}").size_bytes == len(expected)


@pytest.mark.parametrize("method", list(READ_METHODS))
def test_every_read_method_reads_other_files_as_before(fs, method):
    for name, content in FILES.items():
        assert READ_METHODS[method](fs, f"/{name}") == content, name


@pytest.mark.parametrize("method", list(READ_METHODS))
def test_every_read_method_raises_for_a_file_of_wimboot(fs, method):
    with pytest.raises(WofError, match="stored in a WIM file"):
        READ_METHODS[method](fs, f"/{WIM_FILE}")


def test_file_of_wimboot_is_an_error(fs):
    _, chunks = fs.open_listed_for_stream(f"/{WIM_FILE}", metadata_address=addresses(fs)[WIM_FILE], size=5000)

    with pytest.raises(WofError, match="stored in a WIM file"):
        b"".join(chunks)
