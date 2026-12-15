"""Identity of an EWF image and the check of Relink Image (issue #41).

An evidence names its image by an absolute path, which is gone after the
image or the case was moved. Relink Image stores a new path only after the
selected image passed a check: what the case recorded about the image is
compared with it, and its media data are hashed and compared with the
hashes stored in it. A value that differs refuses the relink, and so does a
check that could compare nothing.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from pathlib import Path
from typing import Dict, Optional

import pytest

from core import ewf_identity
from core.ewf_identity import (
    BASIS_SELF,
    BYTES_PER_SECTOR,
    DIFFERS,
    FIRST_SEGMENT_SIZE,
    HEADER_VALUES,
    MATCH,
    MEDIA_SIZE,
    NOT_COMPARED,
    PARTITION_TABLE,
    HashCancelled,
    check_relink,
    computed_hash_name,
    hash_media_of_handle,
    identity_from_handle,
    identity_json,
    parse_identity,
    stored_hash_name,
)

DATA = bytes(range(256)) * 64  # 16 KiB, 32 sectors
MD5 = hashlib.md5(DATA).hexdigest()
SHA1 = hashlib.sha1(DATA).hexdigest()
HEADERS = {
    "case_number": "CASE-1",
    "evidence_number": "EV-7",
    "examiner_name": "examiner",
    "acquiry_date": "Fri Dec 11 17:47:16 2026",
    "system_date": "Fri Dec 11 17:47:16 2026",
}
PARTITIONS = [
    {"index": 1, "offset": 1048576, "length": 1073741824, "description": "NTFS / exFAT (0x07)",
     "filesystem_readable": True, "encryption_type": "none", "root_file_count": 12},
]


class FakeHandle:
    """The methods of a pyewf handle that the module uses."""

    def __init__(
        self,
        data: bytes = DATA,
        *,
        hashes: Optional[Dict[str, str]] = None,
        headers: Optional[Dict[str, str]] = None,
        short_read_at: Optional[int] = None,
        hash_error: bool = False,
    ) -> None:
        self.data = data
        self.hashes = {"MD5": MD5.upper(), "SHA1": SHA1} if hashes is None else hashes
        self.headers = dict(HEADERS) if headers is None else headers
        self.short_read_at = short_read_at
        self.hash_error = hash_error
        self.reads = []

    def get_media_size(self) -> int:
        return len(self.data)

    def get_bytes_per_sector(self) -> int:
        return 512

    def get_number_of_sectors(self) -> int:
        return len(self.data) // 512

    def get_hash_values(self) -> Dict[str, str]:
        if self.hash_error:
            raise OSError("no hash section")
        return dict(self.hashes)

    def get_header_values(self) -> Dict[str, str]:
        return dict(self.headers)

    def read_buffer_at_offset(self, size: int, offset: int) -> bytes:
        self.reads.append((offset, size))
        if self.short_read_at is not None and offset >= self.short_read_at:
            return b""
        return self.data[offset:offset + size]


def _identity(handle: Optional[FakeHandle] = None) -> dict:
    return identity_from_handle(handle or FakeHandle(), segment_count=2)


def _check(**overrides):
    """check_relink of an image that is the recorded one, with overrides."""
    arguments = dict(
        recorded_size=4096,
        recorded_partition_info=json.dumps(PARTITIONS),
        recorded_identity=_identity(),
        found_size=4096,
        found_partitions=PARTITIONS,
        found_identity=_identity(),
        computed_hashes={"MD5": MD5, "SHA1": SHA1},
    )
    arguments.update(overrides)
    return check_relink(**arguments)


def _status(check, name: str) -> str:
    return next(c.status for c in check.comparisons if c.name == name)


def _against_record(algorithm: str) -> str:
    return f"{computed_hash_name(algorithm)} against the acquisition hash recorded for the evidence"


def _integrity(algorithm: str) -> str:
    return f"{computed_hash_name(algorithm)} against the hash stored in the selected image (integrity of the copy)"


# ---------------------------------------------------------------------------
# Reading the image
# ---------------------------------------------------------------------------


def test_identity_record_of_an_image():
    record = _identity()
    assert record == {
        "version": ewf_identity.IDENTITY_VERSION,
        "media_size": len(DATA),
        "bytes_per_sector": 512,
        "number_of_sectors": len(DATA) // 512,
        "segment_count": 2,
        "stored_hashes": {"MD5": MD5, "SHA1": SHA1},  # lower case
        "headers": dict(sorted(HEADERS.items())),
    }


def test_identity_record_keeps_only_the_hashes_the_image_has():
    assert _identity(FakeHandle(hashes={"MD5": MD5}))["stored_hashes"] == {"MD5": MD5}
    assert _identity(FakeHandle(hashes={}))["stored_hashes"] == {}
    assert _identity(FakeHandle(hash_error=True))["stored_hashes"] == {}


def test_identity_json_is_stable():
    assert identity_json(_identity()) == identity_json(_identity())
    assert parse_identity(identity_json(_identity())) == _identity()


@pytest.mark.parametrize("stored", [None, "", "not json", "[1, 2]", json.dumps({"media_size": 1})])
def test_a_record_that_cannot_be_used_counts_as_none(stored):
    assert parse_identity(stored) is None


def test_hash_of_the_media_data(monkeypatch):
    monkeypatch.setattr(ewf_identity, "HASH_READ_SIZE", 5000)  # several reads, the last one short
    handle = FakeHandle()
    progress = []
    assert hash_media_of_handle(handle, progress=lambda done, total: progress.append((done, total))) == {
        "MD5": MD5,
        "SHA1": SHA1,
    }
    assert [offset for offset, _size in handle.reads] == [0, 5000, 10000, 15000]
    assert progress[-1] == (len(DATA), len(DATA))


def test_hash_can_be_cancelled(monkeypatch):
    monkeypatch.setattr(ewf_identity, "HASH_READ_SIZE", 4096)
    handle = FakeHandle()
    with pytest.raises(HashCancelled):
        hash_media_of_handle(handle, cancelled=lambda: len(handle.reads) >= 2)
    assert len(handle.reads) == 2


def test_hash_of_an_image_that_ends_early_is_an_error(monkeypatch):
    monkeypatch.setattr(ewf_identity, "HASH_READ_SIZE", 4096)
    with pytest.raises(OSError, match="past byte 8,192"):
        hash_media_of_handle(FakeHandle(short_read_at=8192))


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------


def test_the_same_image_passes():
    check = _check()
    assert check.passed
    assert check.differences == []
    assert check.refusal_reason() == ""
    assert {c.name for c in check.matches} >= {
        FIRST_SEGMENT_SIZE, PARTITION_TABLE, MEDIA_SIZE, BYTES_PER_SECTOR, HEADER_VALUES,
        stored_hash_name("MD5"), stored_hash_name("SHA1"),
        f"{computed_hash_name('MD5')} against the hash stored in the selected image (integrity of the copy)",
        f"{computed_hash_name('SHA1')} against the hash stored in the selected image (integrity of the copy)",
    }
    # The record to store: the selected image with its computed hashes
    assert check.identity["computed_hashes"] == {"MD5": MD5, "SHA1": SHA1}
    assert check.identity["stored_hashes"] == {"MD5": MD5, "SHA1": SHA1}


def test_another_acquisition_hash_is_refused():
    other = _identity(FakeHandle(hashes={"MD5": "0" * 32, "SHA1": "1" * 40}))
    check = _check(found_identity=other)
    assert not check.passed
    assert _status(check, stored_hash_name("MD5")) == DIFFERS
    assert _status(check, stored_hash_name("SHA1")) == DIFFERS
    assert check.refusal_reason() == "The selected image differs from the image of the evidence."


def test_a_damaged_copy_is_refused():
    """The media data do not give the hashes stored in the image."""
    check = _check(recorded_identity=None, computed_hashes={"MD5": "f" * 32, "SHA1": SHA1})
    assert not check.passed
    assert check.refusal_reason().endswith("the copy is damaged.")
    check = _check(computed_hashes={"MD5": "f" * 32, "SHA1": SHA1})
    assert not check.passed
    assert _status(check, _against_record("MD5")) == DIFFERS
    assert _status(check, f"{computed_hash_name('MD5')} against the hash stored in the selected image (integrity of the copy)") == DIFFERS
    assert _status(check, f"{computed_hash_name('SHA1')} against the hash stored in the selected image (integrity of the copy)") == MATCH


@pytest.mark.parametrize(
    "overrides, name",
    [
        ({"found_size": 4097}, FIRST_SEGMENT_SIZE),
        ({"found_partitions": [dict(PARTITIONS[0], length=2048)]}, PARTITION_TABLE),
        ({"found_partitions": PARTITIONS * 2}, PARTITION_TABLE),
    ],
)
def test_a_value_that_differs_is_refused(overrides, name):
    check = _check(**overrides)
    assert not check.passed
    assert [c.name for c in check.differences] == [name]


def test_the_partition_description_is_shown_not_compared():
    """It is pytsk3's text for the type, which another version can write otherwise."""
    check = _check(found_partitions=[dict(PARTITIONS[0], description="NTFS (0x07)")])
    assert check.passed
    comparison = next(c for c in check.comparisons if c.name == PARTITION_TABLE)
    assert comparison.status == MATCH
    assert comparison.found.startswith("NTFS (0x07) at 1048576")


def test_stored_hashes_the_selected_image_lacks_differ():
    """A copy keeps the hashes stored in the image; one without them is another image."""
    check = _check(found_identity=_identity(FakeHandle(hashes={})))
    assert not check.passed
    difference = next(c for c in check.differences if c.name == stored_hash_name("MD5"))
    assert (difference.recorded, difference.found) == (MD5, "(none)")


def test_computed_hashes_are_compared_with_the_recorded_acquisition_hash():
    """Also when the selected image stores no hash."""
    no_hashes = _identity(FakeHandle(hashes={}))
    check = _check(found_identity=no_hashes, computed_hashes={"MD5": "c" * 32, "SHA1": "d" * 40})
    assert not check.passed
    assert _status(check, _against_record("MD5")) == DIFFERS
    assert _status(check, _against_record("SHA1")) == DIFFERS


def test_the_integrity_of_the_copy_alone_does_not_pass():
    """Nothing of the record compared: the image's own hashes say nothing about which image it is."""
    check = _check(recorded_size=None, recorded_partition_info=None, recorded_identity=None)
    assert not check.passed
    assert [c.name for c in check.matches] == [_integrity("MD5"), _integrity("SHA1")]
    assert all(c.basis == BASIS_SELF for c in check.matches)
    assert check.refusal_reason().startswith("Nothing that the case recorded")


def test_values_are_cut_for_the_screen():
    long_value = "x" * 1000
    found = _identity(FakeHandle(headers=dict(HEADERS, notes=long_value)))
    check = _check(found_identity=found)
    line = next(c for c in check.differences if c.name == HEADER_VALUES).line(100)
    assert "… (" in line and "more characters)" in line
    assert len(line) < 400
    assert long_value in next(c for c in check.differences if c.name == HEADER_VALUES).line()


def test_another_media_size_is_refused():
    found = dict(_identity(), media_size=len(DATA) + 512, number_of_sectors=len(DATA) // 512 + 1)
    check = _check(found_identity=found)
    assert {c.name for c in check.differences} >= {MEDIA_SIZE}


def test_a_header_value_that_differs_is_refused():
    found = _identity(FakeHandle(headers=dict(HEADERS, evidence_number="EV-8")))
    check = _check(found_identity=found)
    assert not check.passed
    difference = next(c for c in check.differences if c.name == HEADER_VALUES)
    assert difference.recorded == "evidence_number=EV-7"
    assert difference.found == "evidence_number=EV-8"


def test_dates_are_not_compared():
    """libewf gives them in the local time zone of the workstation."""
    found = _identity(FakeHandle(headers=dict(
        HEADERS, acquiry_date="Fri Dec 11 12:47:16 2026", system_date="Fri Dec 11 12:47:16 2026"
    )))
    check = _check(found_identity=found)
    assert check.passed
    assert _status(check, HEADER_VALUES) == MATCH


def test_partition_values_beyond_place_and_type_are_not_compared():
    """Partition info stored before the encryption check has no encryption_type."""
    old = [{k: v for k, v in PARTITIONS[0].items() if k != "encryption_type"}]
    check = _check(recorded_partition_info=json.dumps(old),
                   found_partitions=[dict(PARTITIONS[0], root_file_count=99)])
    assert check.passed
    assert _status(check, PARTITION_TABLE) == MATCH


def test_an_evidence_added_before_the_record_compares_what_exists():
    check = _check(recorded_identity=None)
    assert check.passed
    assert _status(check, FIRST_SEGMENT_SIZE) == MATCH
    assert _status(check, PARTITION_TABLE) == MATCH
    for name in (MEDIA_SIZE, BYTES_PER_SECTOR, HEADER_VALUES, stored_hash_name("MD5")):
        assert _status(check, name) == NOT_COMPARED
    # The copy is intact: the computed hashes give the hashes stored in it
    assert _status(check, f"{computed_hash_name('MD5')} against the hash stored in the selected image (integrity of the copy)") == MATCH
    reasons = {c.reason for c in check.not_compared}
    assert "the evidence was added before the image record existed" in reasons
    # After the relink the evidence has the full record
    assert check.identity["media_size"] == len(DATA)


def test_an_evidence_added_before_the_record_with_other_partitions_is_refused():
    check = _check(recorded_identity=None, found_partitions=[dict(PARTITIONS[0], offset=0)])
    assert not check.passed


def test_partitions_that_could_not_be_read_are_not_compared():
    check = _check(found_partitions=None, partition_error="Unable to open volume")
    assert check.passed
    comparison = next(c for c in check.comparisons if c.name == PARTITION_TABLE)
    assert comparison.status == NOT_COMPARED
    assert "Unable to open volume" in comparison.reason


# ---------------------------------------------------------------------------
# The entry of an image without a partition table (issue #209)
# ---------------------------------------------------------------------------

# The entry as list_ewf_partitions stored it before #209: length 0 and
# always readable (encryption_type since #43; partition info stored before
# that has none)
STORED_VOLUME_ENTRY = {
    "index": 0, "addr": 0, "offset": 0, "length": 0, "block_size": 4096,
    "description": "Direct Filesystem", "filesystem_readable": True,
    "encryption_type": "none", "root_file_count": None,
}
STORED_VOLUME_ENTRY_BEFORE_43 = {k: v for k, v in STORED_VOLUME_ENTRY.items() if k != "encryption_type"}
# The same image detected since #209: its media size, and whether its file
# system could be opened
DETECTED_VOLUME_ENTRY = dict(STORED_VOLUME_ENTRY, length=len(DATA))

RECORDED_SIZE_0 = "Direct Filesystem at 0 (recorded size 0)"
PLACE_ONLY = "Direct Filesystem at 0; the size is not compared, the recorded size is 0"


def _partition_comparison(check):
    return next(c for c in check.comparisons if c.name == PARTITION_TABLE)


@pytest.mark.parametrize("stored", [STORED_VOLUME_ENTRY, STORED_VOLUME_ENTRY_BEFORE_43], ids=["43", "before-43"])
@pytest.mark.parametrize("readable", [True, False], ids=["readable", "not-readable"])
def test_volume_entry_with_recorded_size_0_passes_against_the_new_detection(stored, readable):
    """A recorded size of 0 is not compared: the place of the entry is."""
    check = _check(
        recorded_partition_info=json.dumps([stored]),
        found_partitions=[dict(DETECTED_VOLUME_ENTRY, filesystem_readable=readable)],
    )

    assert check.passed
    comparison = _partition_comparison(check)
    assert (comparison.status, comparison.recorded, comparison.found) == (MATCH, RECORDED_SIZE_0, PLACE_ONLY)
    assert comparison.basis == "record"
    # line(), summary() and details() say what was compared
    assert comparison.line() == f"Partition table: same ({PLACE_ONLY})"
    assert f"Partition table ({PLACE_ONLY})" in check.summary()
    assert "bytes" not in check.summary()
    (logged,) = [c for c in check.details()["comparisons"] if c["name"] == PARTITION_TABLE]
    assert (logged["recorded"], logged["found"]) == (RECORDED_SIZE_0, PLACE_ONLY)
    # The media size is compared on its own line
    assert _status(check, MEDIA_SIZE) == MATCH


def test_volume_entry_with_recorded_size_0_counts_as_a_compared_value_as_before():
    """
    Without an image record only the first segment size and the partitions
    are compared; the match of the place counts as a value of the record, as
    0 against 0 did before #209.
    """
    check = _check(
        recorded_identity=None,
        recorded_partition_info=json.dumps([STORED_VOLUME_ENTRY]),
        found_partitions=[DETECTED_VOLUME_ENTRY],
    )
    assert check.passed
    assert _partition_comparison(check) in check.record_matches


@pytest.mark.parametrize(
    "found",
    [
        PARTITIONS,  # an image with a partition table
        [DETECTED_VOLUME_ENTRY, dict(DETECTED_VOLUME_ENTRY, index=1)],  # two entries
        # A FAT volume that pytsk3 takes for a DOS partition table: index 1 at offset 0
        [{"index": 1, "addr": 1, "offset": 0, "length": 8773632, "block_size": 512,
          "description": "DOS FAT12 (0x01)", "filesystem_readable": True,
          "encryption_type": "none", "root_file_count": 4}],
        [dict(DETECTED_VOLUME_ENTRY, offset=512)],
        [],
    ],
    ids=["partition-table", "two-entries", "fat-as-dos-table", "other-offset", "none"],
)
def test_volume_entry_with_recorded_size_0_against_other_partitions_differs(found):
    check = _check(recorded_partition_info=json.dumps([STORED_VOLUME_ENTRY]), found_partitions=found)

    assert not check.passed
    comparison = _partition_comparison(check)
    assert (comparison.status, comparison.recorded) == (DIFFERS, RECORDED_SIZE_0)
    assert comparison.line().startswith(f"Partition table: recorded {RECORDED_SIZE_0}, selected image ")
    assert comparison.line() in check.summary()
    (logged,) = [c for c in check.details()["comparisons"] if c["name"] == PARTITION_TABLE]
    assert (logged["status"], logged["recorded"]) == (DIFFERS, RECORDED_SIZE_0)


def test_image_whose_media_size_is_0_against_itself_matches_on_the_place():
    """The other source of a recorded size 0: an image whose media size is 0."""
    empty = [dict(STORED_VOLUME_ENTRY, filesystem_readable=False)]
    check = _check(recorded_partition_info=json.dumps(empty), found_partitions=empty)
    comparison = _partition_comparison(check)
    assert (comparison.status, comparison.found) == (MATCH, PLACE_ONLY)


def test_volume_entry_with_a_size_is_compared_with_its_size():
    """A recorded size other than 0 is compared as every partition's is."""
    stored = [dict(STORED_VOLUME_ENTRY, length=len(DATA))]

    same = _check(recorded_partition_info=json.dumps(stored), found_partitions=[DETECTED_VOLUME_ENTRY])
    assert same.passed
    assert _partition_comparison(same).line() == "Partition table: same (Direct Filesystem at 0 (16384 bytes))"

    other = _check(
        recorded_partition_info=json.dumps(stored),
        found_partitions=[dict(DETECTED_VOLUME_ENTRY, length=len(DATA) - 512)],
    )
    assert not other.passed
    assert _partition_comparison(other).status == DIFFERS


def test_a_partition_of_a_table_with_length_0_is_compared_as_before():
    """Only for the one Direct Filesystem entry at offset 0 is a recorded size 0 not compared."""
    stored = [dict(PARTITIONS[0], length=0)]
    check = _check(recorded_partition_info=json.dumps(stored), found_partitions=PARTITIONS)
    assert _partition_comparison(check).status == DIFFERS


def test_nothing_compared_is_refused():
    no_hashes = _identity(FakeHandle(hashes={}))
    check = _check(
        recorded_size=None,
        recorded_partition_info=None,
        recorded_identity=None,
        found_identity=no_hashes,
    )
    assert not check.passed
    assert check.matches == []
    assert check.refusal_reason().startswith("Nothing that the case recorded")
    # Its computed hashes are said, so that they are in the log
    assert MD5 in check.summary()


def test_image_without_stored_hashes_is_decided_by_the_other_values():
    no_hashes = _identity(FakeHandle(hashes={}))
    check = _check(recorded_identity=no_hashes, found_identity=no_hashes)
    assert check.passed
    assert _status(check, computed_hash_name("MD5")) == NOT_COMPARED
    assert _status(check, stored_hash_name("MD5")) == NOT_COMPARED
    assert check.identity["computed_hashes"] == {"MD5": MD5, "SHA1": SHA1}


def test_hashes_of_an_earlier_relink_are_compared():
    no_hashes = _identity(FakeHandle(hashes={}))
    earlier = dict(no_hashes, computed_hashes={"MD5": MD5, "SHA1": SHA1})
    assert _check(recorded_identity=earlier, found_identity=no_hashes).passed
    other = dict(no_hashes, computed_hashes={"MD5": "a" * 32, "SHA1": SHA1})
    check = _check(recorded_identity=other, found_identity=no_hashes)
    assert not check.passed
    assert [c.name for c in check.differences] == [
        f"{computed_hash_name('MD5')} against the earlier relink value"
    ]
    assert check.refusal_reason() == "The selected image differs from the image of the evidence."


def test_summary_and_details_name_every_comparison():
    check = _check(found_size=1)
    summary = check.summary()
    assert "\n" not in summary
    assert summary.startswith("differs: Size of the first segment file: recorded 4,096, selected image 1")
    details = check.details()
    assert details["passed"] is False
    assert len(details["comparisons"]) == len(check.comparisons)
    assert details["computed_hashes"] == {"MD5": MD5, "SHA1": SHA1}


# ---------------------------------------------------------------------------
# A real image
# ---------------------------------------------------------------------------


@pytest.mark.e01
@pytest.mark.skipif(shutil.which("ewfacquirestream") is None, reason="ewfacquirestream (libewf-tools) is missing")
def test_a_moved_copy_of_a_real_image_passes_and_another_image_is_refused(tmp_path):
    """Images made by ewfacquirestream: a copy of one passes, the other differs."""
    pytest.importorskip("pyewf")

    def acquire(folder: Path, data: bytes, evidence_number: str) -> Path:
        folder.mkdir()
        subprocess.run(
            ["ewfacquirestream", "-q", "-t", str(folder / "disk"), "-C", "CASE-1",
             "-E", evidence_number, "-d", "sha1"],
            input=data, check=True, capture_output=True,
        )
        return folder / "disk.E01"

    data = bytes(range(256)) * 8192  # 2 MiB, whole sectors
    original = acquire(tmp_path / "original", data, "EV-1")
    other = acquire(tmp_path / "other", data[::-1], "EV-2")
    moved = tmp_path / "moved" / "disk.E01"
    moved.parent.mkdir()
    shutil.copyfile(original, moved)

    recorded = ewf_identity.read_ewf_identity([original])
    assert recorded["stored_hashes"] == {
        "MD5": hashlib.md5(data).hexdigest(), "SHA1": hashlib.sha1(data).hexdigest()
    }

    def check(path: Path):
        return check_relink(
            recorded_size=original.stat().st_size,
            recorded_partition_info=None,
            recorded_identity=recorded,
            found_size=path.stat().st_size,
            found_partitions=None,
            found_identity=ewf_identity.read_ewf_identity([path]),
            computed_hashes=ewf_identity.hash_ewf_media([path]),
        )

    assert check(moved).passed
    refused = check(other)
    assert not refused.passed
    assert {stored_hash_name("MD5"), HEADER_VALUES} <= {c.name for c in refused.differences}


@pytest.mark.e01
@pytest.mark.skipif(shutil.which("ewfacquirestream") is None, reason="ewfacquirestream (libewf-tools) is missing")
@pytest.mark.parametrize("volume", ["ntfs", "zero"])
def test_a_moved_volume_image_added_before_209_passes_with_the_new_detection(tmp_path, volume):
    """
    An image without a partition table whose partition info was stored as
    list_ewf_partitions stored it before #209 (length 0, readable) passes
    against the real detection of its moved copy (the media size; for the
    zero volume also not readable).
    """
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    from core.evidence_fs import list_ewf_partitions
    from tests.fixtures import ntfs_image, volume_images

    if volume == "ntfs":
        if ntfs_image.PROGRAMS_MISSING:
            pytest.skip(ntfs_image.PROGRAMS_MISSING_REASON)
        (tmp_path / "original").mkdir()
        original = ntfs_image.make_ntfs_e01(tmp_path / "original", {"a.txt": b"a"})
        block_size = 4096
    else:
        original = volume_images.make_e01(tmp_path / "original", volume_images.zero_volume())
        block_size = 512
    stored = [dict(STORED_VOLUME_ENTRY, block_size=block_size)]
    moved = tmp_path / "moved" / "disk.E01"
    moved.parent.mkdir()
    shutil.copyfile(original, moved)

    found_partitions = list_ewf_partitions([moved])
    assert found_partitions[0]["length"] > 0

    check = check_relink(
        recorded_size=original.stat().st_size,
        recorded_partition_info=json.dumps(stored),
        recorded_identity=ewf_identity.read_ewf_identity([original]),
        found_size=moved.stat().st_size,
        found_partitions=found_partitions,
        found_identity=ewf_identity.read_ewf_identity([moved]),
        computed_hashes=ewf_identity.hash_ewf_media([moved]),
    )

    assert check.passed, check.summary()
    assert _partition_comparison(check).found == PLACE_ONLY
    assert _status(check, MEDIA_SIZE) == MATCH
