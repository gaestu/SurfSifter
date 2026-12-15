"""The entry of a real image without a partition table, and its errors (issue #209).

``list_ewf_partitions`` gives an image without a partition table one entry
(index 0). Its size is the media size of the image, and
``filesystem_readable`` says whether pytsk3 could open a file system at the
start of the image, as for a partition of a partition table. When no file
system can be opened, the three errors of ``PyEwfTskFS`` (partition 0 asked
for, a partition from 1 on asked for, auto-detection) name a BitLocker or a
LUKS signature at the start of the image.

The images are made in the test (``tests/fixtures/ntfs_image``,
``tests/fixtures/tree_image``, ``tests/fixtures/volume_images``) and read
with pyewf and pytsk3. Marker ``e01``; skipped where a program is missing.
The same with stand-ins for pyewf and pytsk3:
``test_volume_encryption_detection.py``.
"""
from __future__ import annotations

import pytest

from core.evidence_fs import PyEwfTskFS, list_ewf_partitions, open_ewf_partition
from tests.fixtures import ntfs_image, tree_image, volume_images
from tests.fixtures.volume_images import (
    bitlocker_volume,
    luks_volume,
    make_e01,
    with_partition_table,
    zero_volume,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(volume_images.EWF_MISSING, reason=volume_images.EWF_MISSING_REASON),
]

ENTRY_KEYS = {
    "index", "addr", "offset", "length", "block_size", "description",
    "filesystem_readable", "encryption_type", "root_file_count",
}

BITLOCKER_TEXT = "The image has a BitLocker signature at its start. SurfSifter cannot decrypt BitLocker volumes."
LUKS_TEXT = "The image has a LUKS signature at its start. SurfSifter cannot decrypt LUKS volumes."
PARTITION_TEXT = {
    "bitlocker": "The partition has a BitLocker signature. SurfSifter cannot decrypt BitLocker volumes.",
    "luks": "The partition has a LUKS signature. SurfSifter cannot decrypt LUKS volumes.",
    "none": "The partition may be encrypted, corrupted, or in an unsupported format.",
}

# The end of each error for an image without a signature: the text before #209
NO_SIGNATURE_END = {
    0: "\nThe image may contain a partition table. Try auto-detection (partition_index=-1).",
    2: "\nThe image may be corrupted or in an unsupported format.",
    -1: (
        "\nThe image is neither a direct filesystem nor a partitioned disk. "
        "It may be corrupted or in an unsupported format."
    ),
}


def _signature_end(text: str) -> dict:
    return {
        0: f"\n{text}",
        2: f"\n{text}",
        -1: f"\nThe image is neither a direct filesystem nor a partitioned disk.\n{text}",
    }


def _volume(kind: str, folder) -> bytes:
    if kind == "luks":
        if volume_images.CRYPTSETUP_MISSING:
            pytest.skip(volume_images.CRYPTSETUP_MISSING_REASON)
        return luks_volume(folder)
    return {"zero": zero_volume, "bitlocker": bitlocker_volume}[kind]()


@pytest.fixture(autouse=True)
def _libraries():
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")


# ---------------------------------------------------------------------------
# A readable file system: listed (with its size) and read as before
# ---------------------------------------------------------------------------

def _ntfs_image(folder):
    if ntfs_image.PROGRAMS_MISSING:
        pytest.skip(ntfs_image.PROGRAMS_MISSING_REASON)
    return ntfs_image.make_ntfs_e01(folder, {"note.txt": b"ntfs content"}, megabytes=8), "/note.txt", b"ntfs content"


def _ext4_image(folder):
    if tree_image.PROGRAMS_MISSING:
        pytest.skip(tree_image.PROGRAMS_MISSING_REASON)
    tree = folder / "tree"
    (tree / "home").mkdir(parents=True)
    (tree / "home" / "note.txt").write_bytes(b"ext4 content")
    return tree_image.make_ext4_e01(folder, tree, megabytes=8), "/home/note.txt", b"ext4 content"


@pytest.mark.parametrize("make_image", [_ntfs_image, _ext4_image], ids=["ntfs", "ext4"])
def test_readable_volume_image_is_listed_with_its_size_and_read_as_before(tmp_path, make_image):
    image, path, content = make_image(tmp_path)

    (only,) = list_ewf_partitions([image])

    assert set(only) == ENTRY_KEYS
    assert only == {
        "index": 0,
        "addr": 0,
        "offset": 0,
        "length": 8 * 1024 * 1024,  # before #209: 0
        "block_size": 4096,
        "description": "Direct Filesystem",
        "filesystem_readable": True,
        "encryption_type": "none",
        "root_file_count": None,
    }
    # Opened as partition 0 by auto-detection and by its index, as before
    for requested in (-1, 0):
        fs = open_ewf_partition([image], partition_index=requested)
        try:
            assert fs.partition_index == 0
            assert fs.read_file(path) == content
        finally:
            fs.close()


# ---------------------------------------------------------------------------
# A file system that cannot be opened
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("kind", "encryption_type"),
    [("zero", "none"), ("bitlocker", "bitlocker"), ("luks", "luks")],
)
def test_volume_image_whose_file_system_cannot_be_opened(tmp_path, kind, encryption_type):
    volume = _volume(kind, tmp_path)
    image = make_e01(tmp_path / "image", volume)

    (only,) = list_ewf_partitions([image])

    assert only == {
        "index": 0,
        "addr": 0,
        "offset": 0,
        "length": len(volume),
        "block_size": 512,
        "description": "Direct Filesystem",
        "filesystem_readable": False,  # before #209: always True
        "encryption_type": encryption_type,
        "root_file_count": None,
    }


@pytest.mark.parametrize("partition_index", [0, 2, -1], ids=["direct", "index-2", "auto"])
@pytest.mark.parametrize(
    ("kind", "expected_end"),
    [
        ("zero", NO_SIGNATURE_END),
        ("bitlocker", _signature_end(BITLOCKER_TEXT)),
        ("luks", _signature_end(LUKS_TEXT)),
    ],
    ids=["zero", "bitlocker", "luks"],
)
def test_errors_of_a_volume_image_name_the_signature(tmp_path, kind, expected_end, partition_index):
    image = make_e01(tmp_path / "image", _volume(kind, tmp_path))

    with pytest.raises(RuntimeError) as raised:
        PyEwfTskFS([image], partition_index=partition_index)

    message = str(raised.value)
    assert message.startswith("Unable to open E01 image")
    # The reason of pytsk3 stays in the error
    assert "Unable to open the image as a filesystem at offset: 0x00000000" in message
    assert message.endswith(expected_end[partition_index])
    if kind != "zero":
        assert "partition table" not in message
        assert "corrupted" not in message


@pytest.mark.parametrize("kind", ["zero", "bitlocker", "luks"])
def test_volume_image_and_a_partition_of_a_table_in_the_same_state_agree(tmp_path, kind):
    """The entry and the partition give the same readable flag and signature, and both errors name it."""
    volume = _volume(kind, tmp_path)
    volume_image = make_e01(tmp_path / "volume", volume)
    disk_image = make_e01(tmp_path / "disk", with_partition_table(volume))

    (entry,) = list_ewf_partitions([volume_image])
    (partition,) = list_ewf_partitions([disk_image])

    assert partition["index"] == 1
    assert partition["offset"] == volume_images.PARTITION_START * volume_images.SECTOR
    assert (entry["filesystem_readable"], entry["encryption_type"], entry["length"]) == (
        partition["filesystem_readable"], partition["encryption_type"], partition["length"],
    )
    assert entry["filesystem_readable"] is False

    # Auto-detection, what opening an evidence of the case does
    with pytest.raises(RuntimeError) as volume_error:
        PyEwfTskFS([volume_image], partition_index=-1)
    with pytest.raises(RuntimeError) as disk_error:
        PyEwfTskFS([disk_image], partition_index=-1)

    signature = partition["encryption_type"]
    assert str(disk_error.value).endswith("\n" + PARTITION_TEXT[signature])
    if signature == "none":
        assert str(volume_error.value).endswith(NO_SIGNATURE_END[-1])
    else:
        assert str(volume_error.value).endswith(
            {"bitlocker": BITLOCKER_TEXT, "luks": LUKS_TEXT}[signature]
        )
