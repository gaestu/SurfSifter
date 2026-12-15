"""File List on a real image without a partition table (issue #209).

The one entry of such an image (index 0) says whether pytsk3 could open its
file system. File List (the generator, called directly; in an extraction
File List is not run on such an image) treats an entry whose file system
cannot be opened as it treats such a partition of a partition table:
``fls`` is run on it, its
record has ``filesystem_readable`` false and the reason says that pytsk3
could not open a file system (with the signature first, if there is one),
and its ``fls`` error does not count as missing entries
(``partitions_with_missing_entries``). With no other partition, the
generation fails ("No partition of the image could be listed"), as for a
disk whose only partition cannot be opened. Before #209 the entry was always
readable: its reason did not say so, and its ``fls`` error counted.

An image with a readable file system is listed as before.

The images are made in the test and listed with the real ``fls``. Marker
``e01``; skipped where a program is missing.
"""
from __future__ import annotations

import shutil

import pytest

from extractors.system.file_list.run_status import partitions_with_missing_entries
from extractors.system.file_list.sleuthkit_generator import NO_PARTITION_LISTED, SleuthKitFileListGenerator
from tests.fixtures import ntfs_image, volume_images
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
    pytest.mark.skipif(shutil.which("fls") is None, reason="fls (sleuthkit) is missing"),
]


@pytest.fixture(autouse=True)
def _libraries():
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")


def _generate(case_factory, image, label):
    context = case_factory(evidence_label=label)
    conn = context.manager.get_evidence_conn(context.evidence_id, context.evidence_label)
    try:
        result = SleuthKitFileListGenerator(conn, context.evidence_id, [image]).generate()
        rows = [tuple(row) for row in conn.execute(
            "SELECT partition_index, file_path FROM file_list WHERE evidence_id = ?",
            (context.evidence_id,),
        )]
    finally:
        conn.close()
        context.case_conn.close()
    return result, rows


def _volume(kind, folder):
    if kind == "luks":
        if volume_images.CRYPTSETUP_MISSING:
            pytest.skip(volume_images.CRYPTSETUP_MISSING_REASON)
        return luks_volume(folder)
    return {"zero": zero_volume, "bitlocker": bitlocker_volume}[kind]()


@pytest.mark.parametrize(
    ("kind", "reason_start"),
    [
        ("zero", "pytsk3 could not open a file system on the partition; fls failed ("),
        ("bitlocker", "the partition has a BitLocker signature; pytsk3 could not open a file system on the partition; fls failed ("),
        ("luks", "the partition has a LUKS signature; pytsk3 could not open a file system on the partition; fls failed ("),
    ],
    ids=["zero", "bitlocker", "luks"],
)
def test_volume_image_that_cannot_be_opened_is_treated_as_such_a_partition_of_a_table(
    tmp_path, case_factory, kind, reason_start
):
    volume = _volume(kind, tmp_path)
    volume_image = make_e01(tmp_path / "volume", volume)
    disk_image = make_e01(tmp_path / "disk", with_partition_table(volume))

    outcomes = {
        "volume": _generate(case_factory, volume_image, "VOLUME"),
        "disk": _generate(case_factory, disk_image, "DISK"),
    }

    records = {}
    for name, (result, rows) in outcomes.items():
        assert rows == []
        assert result.success is False
        assert result.error_message.startswith(f"{NO_PARTITION_LISTED}. Partition ")
        (record,) = result.partitions
        records[name] = record
        assert record["reason"].startswith(reason_start), record["reason"]
        # Both passes ran and failed; the error does not count as missing entries
        assert [error["pass_type"] for error in result.fls_errors] == ["allocated", "deleted"]
        assert partitions_with_missing_entries(result.fls_errors, result.partitions) == []

    compared = ("filesystem_readable", "encryption_type", "listed", "completed", "fls_failed", "entries", "length")
    assert {key: records["volume"][key] for key in compared} == {key: records["disk"][key] for key in compared}
    assert records["volume"]["filesystem_readable"] is False
    assert (records["volume"]["index"], records["disk"]["index"]) == (0, 1)


def test_readable_volume_image_is_listed_as_before(tmp_path, case_factory):
    if ntfs_image.PROGRAMS_MISSING:
        pytest.skip(ntfs_image.PROGRAMS_MISSING_REASON)
    image = ntfs_image.make_ntfs_e01(tmp_path, {"note.txt": b"content"}, megabytes=8)

    result, rows = _generate(case_factory, image, "NTFS")

    assert result.success is True
    assert result.fls_errors == []
    (record,) = result.partitions
    assert (record["index"], record["offset"], record["filesystem_readable"], record["listed"]) == (0, 0, True, True)
    assert record["length"] == 8 * 1024 * 1024
    assert record["reason"] is None
    assert (0, "/note.txt") in rows
    assert {partition_index for partition_index, _path in rows} == {0}
