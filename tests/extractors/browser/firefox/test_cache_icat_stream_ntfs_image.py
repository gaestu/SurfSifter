"""Firefox Cache: ``icat`` reads a named stream by the address of its row (issue #227).

A real NTFS image is made with ``mkntfs``, ``ntfscp`` and
``ewfacquirestream``, and the ``icat`` call of the strategy is run on it
with what ``DiscoveredFile.icat_address`` gives for a row as ``fls`` lists
it: the number of the MFT entry for a file, and
``<MFT entry>-<attribute type>-<attribute id>`` for the row of an alternate
data stream. With the number of the entry alone, ``icat`` gives the content
of the file itself for the row of its stream.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import pytest

from core.evidence_fs import PyEwfTskFS
from extractors.browser.firefox.cache.strategies import IcatExtractionStrategy
from extractors.browser.firefox.cache.strategies.base import DiscoveredFile
from extractors.system.file_list.sleuthkit_utils import get_sleuthkit_bin
from tests.fixtures.ntfs_image import PROGRAMS_MISSING, PROGRAMS_MISSING_REASON, make_ntfs_e01

ICAT = get_sleuthkit_bin("icat")

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
    pytest.mark.skipif(ICAT is None, reason="icat (SleuthKit) is not installed"),
]

NAME = "0123456789ABCDEF0123456789ABCDEF01234567"
ENTRY_CONTENT = b"the cache entry itself " * 300
STREAM_CONTENT = b"[ZoneTransfer]\r\nZoneId=3\r\n" + b"z" * 5000


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(
        tmp_path_factory.mktemp("ntfs_icat_stream"),
        {NAME: ENTRY_CONTENT},
        streams={NAME: {"Zone.Identifier": STREAM_CONTENT}},
    )


@pytest.fixture(scope="module")
def fls_inodes(e01) -> dict[str, str]:
    """Path -> the inode column as ``fls`` writes it, for the file and its stream."""
    fs = PyEwfTskFS([e01], partition_index=0)
    try:
        address = fs.stat(NAME).inode
        inodes = {}
        for attribute in fs._fs.open_meta(inode=address):
            info = attribute.info
            if int(info.type) != 0x80:
                continue
            name = info.name.decode("utf-8") if info.name else None
            path = f"{NAME}:{name}" if name and name != "$Data" else NAME
            inodes[path] = f"{address}-128-{int(info.id)}"
        return inodes
    finally:
        fs.close()


def icat(e01, tmp_path, path: str, listed_inode: str) -> bytes:
    file = DiscoveredFile(
        path=path, partition_index=0, inode=int(listed_inode.split("-")[0]), listed_inode=listed_inode,
    )
    strategy = IcatExtractionStrategy()
    strategy._icat_path = ICAT
    output = tmp_path / "copy"

    result = strategy._run_icat_single(str(e01), file.icat_address, output)

    assert result.success, result
    return output.read_bytes()


def test_row_of_the_stream_gives_the_bytes_of_the_stream(e01, fls_inodes, tmp_path):
    stream_row = f"{NAME}:Zone.Identifier"
    assert set(fls_inodes) == {NAME, stream_row}

    content = icat(e01, tmp_path, stream_row, fls_inodes[stream_row])

    assert content == STREAM_CONTENT
    assert content != ENTRY_CONTENT


def test_row_of_the_file_gives_the_file(e01, fls_inodes, tmp_path):
    assert icat(e01, tmp_path, NAME, fls_inodes[NAME]) == ENTRY_CONTENT


def test_the_entry_number_alone_gives_the_file_for_the_stream_row(e01, fls_inodes, tmp_path):
    """What icat did for the row of the stream before: the fault."""
    strategy = IcatExtractionStrategy()
    strategy._icat_path = ICAT
    output = tmp_path / "copy"

    strategy._run_icat_single(str(e01), int(fls_inodes[NAME].split("-")[0]), output)

    assert output.read_bytes() == ENTRY_CONTENT
