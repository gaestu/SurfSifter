"""BitLocker and LUKS signatures of a partition (issue #43, detection only).

``detect_volume_encryption`` reads the first 512 bytes of a volume through
the open pyewf handle; ``list_ewf_partitions`` gives every partition its
``encryption_type``, and ``PyEwfTskFS`` names a signature when the partition
it was asked to open has one and cannot be opened.

No test opens an image: pyewf and pytsk3 are replaced by small stand-ins
over a byte buffer.
"""
from __future__ import annotations

import sys
import uuid
from types import ModuleType, SimpleNamespace

import pytest

from core.evidence_fs import PyEwfTskFS, detect_volume_encryption, list_ewf_partitions

SECTOR = 512
BITLOCKER_GUID = "4967d63b-2e29-4ad8-8399-f6a339e3d001"


# ---------------------------------------------------------------------------
# Volume headers
# ---------------------------------------------------------------------------

def _sector(**fields: bytes) -> bytes:
    """512 bytes with the given bytes at offsets ``at_<n>``, and 0x55 0xAA at the end."""
    data = bytearray(SECTOR)
    for name, value in fields.items():
        offset = int(name.removeprefix("at_"))
        data[offset:offset + len(value)] = value
    data[510:512] = b"\x55\xaa"
    return bytes(data)


def bitlocker_header() -> bytes:
    """Volume header of BitLocker Windows 7 and later (libbde: "-FVE-FS-" at 3, GUID at 160)."""
    return _sector(
        at_0=b"\xeb\x58\x90",
        at_3=b"-FVE-FS-",
        at_82=b"FAT32   ",
        at_160=uuid.UUID(BITLOCKER_GUID).bytes_le,
    )


def bitlocker_vista_header() -> bytes:
    """Volume header of BitLocker Windows Vista ("-FVE-FS-" at 3, NTFS-like)."""
    return _sector(at_0=b"\xeb\x52\x90", at_3=b"-FVE-FS-")


def bitlocker_to_go_header() -> bytes:
    """BitLocker To Go on a FAT volume (libbde: "MSWIN4.1" at 3, GUID at 424)."""
    return _sector(
        at_0=b"\xeb\x58\x90",
        at_3=b"MSWIN4.1",
        at_82=b"FAT32   ",
        at_424=uuid.UUID(BITLOCKER_GUID).bytes_le,
    )


def fat32_header() -> bytes:
    """An ordinary FAT32 boot sector with the OEM id MSWIN4.1."""
    return _sector(at_0=b"\xeb\x58\x90", at_3=b"MSWIN4.1", at_82=b"FAT32   ")


def luks_header(version: int = 1) -> bytes:
    return _sector(at_0=b"LUKS\xba\xbe", at_6=version.to_bytes(2, "big"))


def ntfs_header() -> bytes:
    return _sector(at_0=b"\xeb\x52\x90", at_3=b"NTFS    ")


# ---------------------------------------------------------------------------
# A pyewf handle over a byte buffer
# ---------------------------------------------------------------------------

class FakeHandle:
    """
    The calls of a pyewf handle that the code uses; it has no write.

    After ``close`` it reads nothing: ``seek`` and ``read`` raise, and
    ``get_media_size`` gives 0 (what list_ewf_partitions records for an image
    without a partition table, which asks for it after the close).
    """

    def __init__(self, data: bytes = b"", short_read: int | None = None, read_error: Exception | None = None):
        self.data = bytes(data)
        self.position = 0
        self.short_read = short_read
        self.read_error = read_error
        self.reads: list[tuple[int, int]] = []
        self.opened: list[str] | None = None
        self.closed = False

    def open(self, paths):
        self.opened = list(paths)

    def seek(self, offset, whence=0):
        if self.closed:
            raise IOError("pyewf_handle_seek_offset: invalid handle - missing file IO pool.")
        self.position = offset

    def read(self, size):
        if self.closed:
            raise IOError("pyewf_handle_read_buffer: invalid handle - missing file IO pool.")
        if self.read_error is not None:
            raise self.read_error
        self.reads.append((self.position, size))
        if self.short_read is not None:
            size = min(size, self.short_read)
        chunk = self.data[self.position:self.position + size]
        self.position += len(chunk)
        return chunk

    def get_media_size(self):
        return 0 if self.closed else len(self.data)

    def close(self):
        self.closed = True


def _image(*volumes: tuple[int, bytes], size_sectors: int = 64) -> bytes:
    data = bytearray(size_sectors * SECTOR)
    for sector, header in volumes:
        data[sector * SECTOR:sector * SECTOR + len(header)] = header
    return bytes(data)


# ---------------------------------------------------------------------------
# detect_volume_encryption
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (bitlocker_header(), "bitlocker"),
        (bitlocker_vista_header(), "bitlocker"),
        (bitlocker_to_go_header(), "bitlocker"),
        (luks_header(1), "luks"),
        (luks_header(2), "luks"),
        (ntfs_header(), "none"),
        (fat32_header(), "none"),
        (bytes(SECTOR), "none"),
    ],
    ids=["bitlocker", "bitlocker-vista", "bitlocker-to-go", "luks1", "luks2", "ntfs", "fat32-mswin41", "zeros"],
)
def test_signature_at_the_partition_offset(header, expected):
    offset = 8 * SECTOR
    handle = FakeHandle(_image((8, header)))

    assert detect_volume_encryption(handle, offset) == expected
    assert handle.reads == [(offset, SECTOR)]


def test_the_header_is_read_at_the_partition_offset_only():
    """A signature at another offset of the image is not the partition's."""
    handle = FakeHandle(_image((0, luks_header()), (8, bitlocker_header())))

    assert detect_volume_encryption(handle, 16 * SECTOR) == "none"
    assert detect_volume_encryption(handle, 8 * SECTOR) == "bitlocker"
    assert detect_volume_encryption(handle, 0) == "luks"


def test_bitlocker_identifier_is_the_guid_in_stored_byte_order():
    """The constant is GUID 4967d63b-... as Windows stores it (libbde's bde_identifier)."""
    import core.evidence_fs as evidence_fs

    assert evidence_fs._BITLOCKER_IDENTIFIER == uuid.UUID(BITLOCKER_GUID).bytes_le


def test_to_go_needs_the_guid_at_offset_424():
    """MSWIN4.1 with the GUID at another offset (160, the Windows 7 place) is no To Go header."""
    header = _sector(at_0=b"\xeb\x58\x90", at_3=b"MSWIN4.1", at_160=uuid.UUID(BITLOCKER_GUID).bytes_le)

    assert detect_volume_encryption(FakeHandle(header), 0) == "none"


def test_to_go_needs_the_oem_id():
    """The GUID at 424 without MSWIN4.1 at 3 is not taken as To Go."""
    header = _sector(at_3=b"MSDOS5.0", at_424=uuid.UUID(BITLOCKER_GUID).bytes_le)

    assert detect_volume_encryption(FakeHandle(header), 0) == "none"


def test_short_read_gives_unreadable(caplog):
    """Nothing was checked: not "none", which says that no signature was found."""
    handle = FakeHandle(bitlocker_header(), short_read=100)

    with caplog.at_level("DEBUG", logger="surfsifter"):
        assert detect_volume_encryption(handle, 0) == "unreadable"
    assert "short read" in caplog.text


def test_read_at_the_end_of_the_image_gives_unreadable():
    handle = FakeHandle(_image((0, luks_header()), size_sectors=2))

    assert detect_volume_encryption(handle, 2 * SECTOR - 6) == "unreadable"


def test_empty_read_past_the_end_of_the_media_gives_unreadable(caplog):
    """pyewf gives 0 bytes without an error past the end (a partition beyond a truncated image)."""
    handle = FakeHandle(_image((0, luks_header()), size_sectors=2))

    with caplog.at_level("DEBUG", logger="surfsifter"):
        assert detect_volume_encryption(handle, 100 * SECTOR) == "unreadable"
    assert handle.reads == [(100 * SECTOR, SECTOR)]
    assert "short read of the volume header (0 bytes)" in caplog.text


def test_read_that_raises_gives_unreadable(caplog):
    handle = FakeHandle(bitlocker_header(), read_error=OSError("read error in segment"))

    with caplog.at_level("DEBUG", logger="surfsifter"):
        assert detect_volume_encryption(handle, 0) == "unreadable"
    assert "read error in segment" in caplog.text


def test_seek_that_raises_gives_unreadable():
    class SeekFails(FakeHandle):
        def seek(self, offset, whence=0):
            raise IOError("offset beyond the media")

    assert detect_volume_encryption(SeekFails(bitlocker_header()), 10**12) == "unreadable"


def test_closed_handle_gives_unreadable():
    handle = FakeHandle(bitlocker_header())
    handle.close()

    assert detect_volume_encryption(handle, 0) == "unreadable"


# ---------------------------------------------------------------------------
# pytsk3 and pyewf stand-ins for list_ewf_partitions and PyEwfTskFS
# ---------------------------------------------------------------------------

ALLOC, UNALLOC = 1, 2


def _fake_modules(monkeypatch, image: bytes, *, partitions, readable_offsets):
    """
    Put stand-ins of pyewf and pytsk3 into sys.modules.

    ``partitions``: (sector, length in sectors, description, flags) per slot,
    or None for an image without a partition table. ``readable_offsets``:
    byte offsets at which FS_Info opens a file system.
    """
    handles: list[FakeHandle] = []

    pyewf = ModuleType("pyewf")

    def make_handle():
        handle = FakeHandle(image)
        handles.append(handle)
        return handle

    pyewf.handle = make_handle

    pytsk3 = ModuleType("pytsk3")
    pytsk3.TSK_IMG_TYPE_EXTERNAL = 99
    pytsk3.TSK_VS_PART_FLAG_ALLOC = ALLOC

    class Img_Info:
        def __init__(self, url="", type=None):
            pass

    class Volume_Info:
        def __init__(self, img_info):
            if partitions is None:
                raise OSError("Unable to open volume system")
            self.info = SimpleNamespace(block_size=SECTOR)
            self._parts = [
                SimpleNamespace(addr=addr, start=start, len=length, desc=desc.encode(), flags=flags)
                for addr, (start, length, desc, flags) in enumerate(partitions)
            ]

        def __iter__(self):
            return iter(self._parts)

    def FS_Info(img_info, offset=0):
        if offset not in readable_offsets:
            raise OSError(f"Unable to open file system at {offset}: Cannot determine file system type")
        return SimpleNamespace(
            info=SimpleNamespace(block_size=4096, ftype=0x04),
            open_dir=lambda path: [],
        )

    pytsk3.Img_Info = Img_Info
    pytsk3.Volume_Info = Volume_Info
    pytsk3.FS_Info = FS_Info

    monkeypatch.setitem(sys.modules, "pyewf", pyewf)
    monkeypatch.setitem(sys.modules, "pytsk3", pytsk3)
    return handles


def _by_index(partitions):
    return {part["index"]: part for part in partitions}


def test_every_allocated_partition_gets_encryption_type(monkeypatch, tmp_path):
    image = _image(
        (2, fat32_header()),
        (10, bitlocker_header()),
        (20, luks_header(2)),
        (30, bitlocker_to_go_header()),
        (40, ntfs_header()),
    )
    handles = _fake_modules(
        monkeypatch,
        image,
        partitions=[
            (0, 1, "Primary Table (#0)", UNALLOC),
            (2, 8, "EFI system partition", ALLOC),
            (10, 10, "Basic data partition", ALLOC),
            (20, 10, "Linux filesystem", ALLOC),
            (30, 10, "Basic data partition", ALLOC),
            (40, 10, "Basic data partition", ALLOC),
        ],
        # The To Go volume is readable as FAT and still checked
        readable_offsets={2 * SECTOR, 30 * SECTOR, 40 * SECTOR},
    )

    partitions = _by_index(list_ewf_partitions([tmp_path / "image.E01"]))

    assert {index: (part["filesystem_readable"], part["encryption_type"]) for index, part in partitions.items()} == {
        1: (True, "none"),
        2: (False, "bitlocker"),
        3: (False, "luks"),
        4: (True, "bitlocker"),
        5: (True, "none"),
    }
    # Nothing else of the dicts changed
    assert set(partitions[2]) == {
        "index", "addr", "offset", "length", "block_size", "description",
        "filesystem_readable", "encryption_type", "root_file_count",
    }
    assert partitions[2]["offset"] == 10 * SECTOR
    (handle,) = handles
    assert handle.closed is True
    assert (10 * SECTOR, SECTOR) in handle.reads


def test_image_without_partition_table_is_checked_at_offset_zero(monkeypatch, tmp_path):
    handles = _fake_modules(
        monkeypatch,
        _image((0, bitlocker_header())),
        partitions=None,
        readable_offsets=set(),
    )

    (only,) = list_ewf_partitions([tmp_path / "volume.E01"])

    assert only["index"] == 0
    assert only["description"] == "Direct Filesystem"
    assert only["filesystem_readable"] is True  # as before: not changed by the check
    assert only["encryption_type"] == "bitlocker"
    assert (0, SECTOR) in handles[0].reads


def test_image_without_partition_table_and_without_signature(monkeypatch, tmp_path):
    _fake_modules(monkeypatch, _image((0, ntfs_header())), partitions=None, readable_offsets={0})

    (only,) = list_ewf_partitions([tmp_path / "volume.E01"])

    assert only["encryption_type"] == "none"


def test_failing_read_does_not_fail_the_listing(monkeypatch, tmp_path):
    handles = _fake_modules(
        monkeypatch,
        _image((10, bitlocker_header())),
        partitions=[(10, 10, "Basic data partition", ALLOC)],
        readable_offsets=set(),
    )

    def failing_read(self, size):
        raise OSError("checksum error in chunk")

    monkeypatch.setattr(FakeHandle, "read", failing_read)

    (only,) = list_ewf_partitions([tmp_path / "image.E01"])

    assert only["encryption_type"] == "unreadable"
    assert only["filesystem_readable"] is False
    assert handles[0].closed is True


def test_partition_past_the_end_of_a_truncated_image_is_unreadable(monkeypatch, tmp_path):
    """The table places partition 2 behind the end of the media: 0 bytes are read, nothing is checked."""
    _fake_modules(
        monkeypatch,
        _image((2, ntfs_header()), size_sectors=16),
        partitions=[(2, 8, "Basic data partition", ALLOC), (40, 10, "Basic data partition", ALLOC)],
        readable_offsets={2 * SECTOR},
    )

    partitions = _by_index(list_ewf_partitions([tmp_path / "truncated.E01"]))

    assert (partitions[1]["encryption_type"], partitions[2]["encryption_type"]) == ("none", "unreadable")


# ---------------------------------------------------------------------------
# The error of PyEwfTskFS when the partition cannot be opened
# ---------------------------------------------------------------------------

UNKNOWN_CAUSE = "The partition may be encrypted, corrupted, or in an unsupported format."


@pytest.mark.parametrize(
    ("header", "cause"),
    [
        (bitlocker_header(), "The partition has a BitLocker signature. SurfSifter cannot decrypt BitLocker volumes."),
        (luks_header(), "The partition has a LUKS signature. SurfSifter cannot decrypt LUKS volumes."),
        (bytes(SECTOR), UNKNOWN_CAUSE),
    ],
    ids=["bitlocker", "luks", "no-signature"],
)
def test_error_of_a_partition_that_cannot_be_opened_names_the_signature(monkeypatch, tmp_path, header, cause):
    _fake_modules(
        monkeypatch,
        _image((10, header)),
        partitions=[(2, 8, "EFI system partition", ALLOC), (10, 10, "Basic data partition", ALLOC)],
        readable_offsets={2 * SECTOR},
    )

    with pytest.raises(RuntimeError) as raised:
        PyEwfTskFS([tmp_path / "image.E01"], partition_index=2)

    message = str(raised.value)
    assert message.startswith(f"Unable to open filesystem on partition 1 at offset {10 * SECTOR}: ")
    assert message.endswith("\n" + cause)
    if cause != UNKNOWN_CAUSE:
        assert UNKNOWN_CAUSE not in message
        assert "recovery key" not in message
