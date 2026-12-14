"""File list generation: one partition detection, every partition tried (issue #104).

``SleuthKitFileListGenerator`` detects the partitions with pytsk3
(``list_ewf_partitions``), the numbering ``PyEwfTskFS`` uses to open a
partition, and runs ``fls`` on every one of them:

- the rows carry the partition numbers of the detection, also for an image
  without a partition table (number 0);
- ``fls`` is also run on a partition on which pytsk3 found no file system;
- the result has one record per partition, with the reason when the file list
  has no entry for it; a repeated run keeps a partition listed;
- the generation fails when no partition has entries and ``fls`` failed on at
  least one, when the detection fails and when it finds no partition;
- the result names the ``fls`` that ran (path, version) and the detection;
- the run log gets the ``fls`` that is used, the detected partitions and every
  ``fls`` command;
- cancelling from the progress callback raises ``GenerationCancelled`` (an
  ``InterruptedError``) with the result up to then; after a cancellation or
  an error in the middle, every detected partition still has a record.

No test opens an image or calls the real ``fls``: the detection is replaced,
and ``fls`` is a script that prints bodyfile lines (``tests.fixtures.fake_fls``).
"""
from __future__ import annotations

import shlex
import sqlite3
import sys
from pathlib import Path

import pytest

import extractors.system.file_list.sleuthkit_generator as generator_module
from extractors.system.file_list.sleuthkit_generator import (
    GenerationCancelled,
    NO_PARTITION_LISTED,
    PARTITION_DETECTION_METHOD,
    REALLOC_METADATA,
    GenerationResult,
    SleuthKitFileListGenerator,
)
from extractors._shared.file_list_discovery import discover_from_file_list
from extractors._shared.log_text import log_safe
from extractors.system.file_list.sleuthkit_utils import get_sleuthkit_version
from tests.fixtures.fake_fls import FAKE_FLS_VERSION, FakeFls, bodyfile_line, partition

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the fake fls is a shell script")

EWF_PATHS = [Path("/evidence/image.E01"), Path("/evidence/image.E02")]

# Sector offsets of the partitions used below
EFI, RESERVED, WINDOWS, RECOVERY = 2048, 206848, 239616, 973318144


@pytest.fixture
def fake_fls(tmp_path, monkeypatch) -> FakeFls:
    fls = FakeFls(tmp_path / "sleuthkit")
    monkeypatch.setattr(generator_module, "get_sleuthkit_bin", lambda name: str(fls.path))
    return fls


@pytest.fixture
def detected(monkeypatch):
    """Replace the pytsk3 detection; ``detected.partitions`` is what it returns."""

    class Detection:
        partitions: list = []
        error: Exception | None = None
        calls: list = []

    detection = Detection()
    detection.calls = []

    def fake_list_ewf_partitions(ewf_paths):
        detection.calls.append(list(ewf_paths))
        if detection.error is not None:
            raise detection.error
        return detection.partitions

    monkeypatch.setattr(generator_module, "list_ewf_partitions", fake_list_ewf_partitions)
    return detection


@pytest.fixture
def generator(case_context, evidence_db, fake_fls, detected) -> SleuthKitFileListGenerator:
    return SleuthKitFileListGenerator(
        evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id,
        ewf_paths=EWF_PATHS,
    )


def rows_by_partition(conn) -> dict[int, list[str]]:
    rows: dict[int, list[str]] = {}
    for partition_index, file_path in conn.execute(
        "SELECT partition_index, file_path FROM file_list ORDER BY partition_index, file_path"
    ):
        rows.setdefault(partition_index, []).append(file_path)
    return rows


def record(result: GenerationResult, index: int) -> dict:
    (found,) = [part for part in result.partitions if part["index"] == index]
    return found


# ---------------------------------------------------------------------------
# Partition numbers come from the detection
# ---------------------------------------------------------------------------

def test_rows_carry_the_partition_numbers_of_the_detection(generator, fake_fls, detected, evidence_db):
    detected.partitions = [
        partition(1, EFI, "EFI system partition"),
        partition(2, WINDOWS),
        partition(3, RECOVERY),
    ]
    fake_fls.set_listing(EFI, allocated=["/EFI/Boot/bootx64.efi"])
    fake_fls.set_listing(WINDOWS, allocated=["/Users/a/History", "/Users/a/Cookies"], deleted=["/Users/a/old.tmp"])
    fake_fls.set_listing(RECOVERY, allocated=["/Recovery/winre.wim"])

    result = generator.generate()

    assert result.success is True
    assert result.error_message is None
    assert detected.calls == [EWF_PATHS]
    assert rows_by_partition(evidence_db) == {
        1: ["/EFI/Boot/bootx64.efi"],
        2: ["/Users/a/Cookies", "/Users/a/History", "/Users/a/old.tmp"],
        3: ["/Recovery/winre.wim"],
    }
    assert result.total_files == 5
    assert result.partitions_processed == 3
    assert result.partition_stats == {1: 1, 2: 3, 3: 1}
    assert [part["index"] for part in result.partitions] == [1, 2, 3]
    # The deleted pass marks its rows
    assert evidence_db.execute(
        "SELECT deleted FROM file_list WHERE file_path = '/Users/a/old.tmp'"
    ).fetchone()[0] == 1
    # Each partition is listed at its own sector offset, allocated then deleted
    assert fake_fls.sectors_listed() == [EFI, EFI, WINDOWS, WINDOWS, RECOVERY, RECOVERY]


def test_image_without_partition_table_gets_partition_zero(generator, fake_fls, detected, evidence_db):
    detected.partitions = [partition(0, 0, "Direct Filesystem")]
    fake_fls.set_listing(0, allocated=["/home/a/places.sqlite"])

    result = generator.generate()

    assert result.success is True
    assert rows_by_partition(evidence_db) == {0: ["/home/a/places.sqlite"]}
    assert record(result, 0)["listed"] is True
    # No -o for a filesystem at the start of the image
    assert all("-o" not in args for args in fake_fls.calls())
    assert len(fake_fls.calls()) == 2


def test_block_size_of_the_detection_is_passed_to_fls(generator, fake_fls, detected, evidence_db):
    detected.partitions = [partition(1, 256, block_size=4096)]
    fake_fls.set_listing(256, allocated=["/a.txt"])

    result = generator.generate()

    assert result.success is True
    assert record(result, 1)["offset"] == 256 * 4096
    assert record(result, 1)["block_size"] == 4096
    for args in fake_fls.calls():
        assert args[args.index("-b") + 1] == "4096"
        assert args[args.index("-o") + 1] == "256"


def test_deleted_realloc_rows_carry_the_realloc_marker(generator, fake_fls, detected, evidence_db):
    """
    fls marks a deleted name whose record is allocated again
    "(deleted-realloc)". The row is deleted, its path has no marker, and its
    metadata has the realloc marker that the browser extractors read (#121).
    """
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=["/live.txt"])
    # The deleted pass, as fls prints it
    (fake_fls.folder / f"deleted_{EFI}").write_text(
        bodyfile_line("/old.txt", inode="70-128-1", deleted=True) + "\n"
        + bodyfile_line("/reused.txt (deleted-realloc)", inode="71-128-1") + "\n"
    )

    result = generator.generate()

    assert result.success is True
    rows = {
        path: (deleted, metadata) for path, deleted, metadata in evidence_db.execute(
            "SELECT file_path, deleted, metadata FROM file_list"
        )
    }
    assert rows == {
        "/live.txt": (0, None),
        "/old.txt": (1, None),
        "/reused.txt": (1, REALLOC_METADATA),
    }
    matches = discover_from_file_list(
        evidence_db, generator.evidence_id, filename_patterns=["*.txt"], exclude_deleted=False,
    ).get_all_matches()
    assert {(m.file_path, m.deleted, m.realloc) for m in matches} == {
        ("/live.txt", False, False),
        ("/old.txt", True, False),
        ("/reused.txt", True, True),
    }


# ---------------------------------------------------------------------------
# Every partition is tried; a partition without entries has a reason
# ---------------------------------------------------------------------------

def test_fls_runs_on_a_partition_without_recognised_file_system(generator, fake_fls, detected, evidence_db):
    detected.partitions = [
        partition(1, EFI, "EFI system partition"),
        partition(2, RESERVED, "Microsoft reserved partition", readable=False),
        partition(3, WINDOWS),
    ]
    fake_fls.set_listing(EFI, allocated=["/EFI/a.efi"])
    fake_fls.set_failure(RESERVED, exit_code=1, stderr="Possible encryption detected (High entropy (8.00))")
    fake_fls.set_listing(WINDOWS, allocated=["/Windows/notepad.exe"])

    result = generator.generate()

    assert result.success is True
    assert fake_fls.sectors_listed() == [EFI, EFI, RESERVED, RESERVED, WINDOWS, WINDOWS]
    assert rows_by_partition(evidence_db) == {1: ["/EFI/a.efi"], 3: ["/Windows/notepad.exe"]}
    assert result.partitions_processed == 3
    assert result.partition_stats == {1: 1, 2: 0, 3: 1}

    reserved = record(result, 2)
    assert reserved == {
        "index": 2,
        "description": "Microsoft reserved partition",
        "offset": RESERVED * 512,
        "length": 2048 * 512,
        "block_size": 512,
        "filesystem_readable": False,
        "encryption_type": "none",
        "entries_added": 0,
        "entries": 0,
        "listed": False,
        "completed": True,
        "fls_failed": True,
        "reason": (
            "pytsk3 could not open a file system on the partition; fls failed ("
            "allocated pass: exit code 1: Possible encryption detected (High entropy (8.00)); "
            "deleted pass: exit code 1: Possible encryption detected (High entropy (8.00)))"
        ),
    }
    assert result.fls_errors == [
        {
            "partition": 2,
            "pass_type": pass_type,
            "exit_code": 1,
            "stderr": "Possible encryption detected (High entropy (8.00))",
        }
        for pass_type in ("allocated", "deleted")
    ]

    listed = record(result, 1)
    assert listed["filesystem_readable"] is True
    assert listed["entries_added"] == 1
    assert listed["entries"] == 1
    assert listed["listed"] is True
    assert listed["fls_failed"] is False
    assert listed["reason"] is None


@pytest.mark.parametrize(("encryption_type", "name"), [("bitlocker", "BitLocker"), ("luks", "LUKS")])
def test_partition_with_an_encryption_signature_names_it_in_record_and_reason(
    generator, fake_fls, detected, encryption_type, name
):
    """Issue #43: the record carries encryption_type, and the reason names the signature first."""
    detected.partitions = [
        partition(1, EFI, "EFI system partition"),
        partition(2, WINDOWS, readable=False, encryption_type=encryption_type),
    ]
    fake_fls.set_listing(EFI, allocated=["/EFI/a.efi"])
    fake_fls.set_failure(WINDOWS, exit_code=1, stderr="Possible encryption detected (High entropy (8.00))")

    result = generator.generate()

    assert result.success is True
    signed = record(result, 2)
    assert signed["encryption_type"] == encryption_type
    assert signed["listed"] is False
    assert signed["reason"] == (
        f"the partition has a {name} signature; "
        "pytsk3 could not open a file system on the partition; fls failed ("
        "allocated pass: exit code 1: Possible encryption detected (High entropy (8.00)); "
        "deleted pass: exit code 1: Possible encryption detected (High entropy (8.00)))"
    )
    assert record(result, 1)["encryption_type"] == "none"


def test_listed_partition_with_a_signature_keeps_it_in_the_record_without_reason(generator, fake_fls, detected):
    """A BitLocker To Go volume can be readable as FAT: listed, so no reason."""
    detected.partitions = [partition(1, EFI, "FAT32", encryption_type="bitlocker")]
    fake_fls.set_listing(EFI, allocated=["/BitLockerToGo.exe"])

    result = generator.generate()

    only = record(result, 1)
    assert (only["listed"], only["encryption_type"], only["reason"]) == (True, "bitlocker", None)


def test_partition_info_without_encryption_type_gives_none_in_the_record(generator, fake_fls, detected):
    """A detection that gives no encryption_type: the record says so (None), and the reason names no signature."""
    without_key = partition(1, EFI, readable=False)
    del without_key["encryption_type"]
    detected.partitions = [without_key, partition(2, WINDOWS)]
    fake_fls.set_failure(EFI, exit_code=1)
    fake_fls.set_listing(WINDOWS, allocated=["/a.txt"])

    result = generator.generate()

    only = record(result, 1)
    assert only["encryption_type"] is None
    assert "signature" not in only["reason"]


def test_partition_whose_header_could_not_be_read_carries_it_and_names_no_signature(generator, fake_fls, detected):
    """"unreadable": nothing was checked; the record has the value as given, the reason no signature."""
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS, readable=False, encryption_type="unreadable")]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    fake_fls.set_failure(WINDOWS, exit_code=1)

    result = generator.generate()

    unread = record(result, 2)
    assert unread["encryption_type"] == "unreadable"
    assert unread["reason"] == (
        "pytsk3 could not open a file system on the partition; "
        "fls failed (allocated pass: exit code 1; deleted pass: exit code 1)"
    )


def test_readable_partition_on_which_fls_fails_names_only_fls(generator, fake_fls, detected):
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    fake_fls.set_failure(WINDOWS, exit_code=2)  # no error text

    result = generator.generate()

    assert result.success is True
    failed = record(result, 2)
    assert failed["filesystem_readable"] is True
    assert failed["listed"] is False
    assert failed["fls_failed"] is True
    assert failed["reason"] == (
        "fls failed (allocated pass: exit code 2; deleted pass: exit code 2)"
    )
    assert "pytsk3" not in failed["reason"]


def test_partition_on_which_fls_reports_nothing(generator, fake_fls, detected):
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    fake_fls.set_listing(WINDOWS)  # fls succeeds, no lines

    result = generator.generate()

    assert result.success is True
    assert result.fls_errors == []
    empty = record(result, 2)
    assert empty["listed"] is False
    assert empty["fls_failed"] is False
    assert empty["entries"] == 0
    assert empty["reason"] == "fls ran without error and reported no entries"


def test_unreadable_partition_that_fls_can_list_is_listed(generator, fake_fls, detected, evidence_db):
    """The ``fls`` on the system can be a newer SleuthKit than the one in pytsk3."""
    detected.partitions = [partition(1, EFI, readable=False)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])

    result = generator.generate()

    assert result.success is True
    assert rows_by_partition(evidence_db) == {1: ["/a.txt"]}
    only = record(result, 1)
    assert only["filesystem_readable"] is False
    assert only["listed"] is True
    assert only["reason"] is None


def test_repeated_run_adds_no_rows_and_keeps_the_partition_listed(generator, fake_fls, detected, evidence_db):
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=["/a.txt", "/b.txt"])

    first = generator.generate()
    second = generator.generate()

    assert first.total_files == 2
    assert record(first, 1)["entries_added"] == 2

    assert second.success is True
    assert second.total_files == 0
    assert second.partition_stats == {1: 0}
    again = record(second, 1)
    assert again["entries_added"] == 0
    assert again["entries"] == 2
    assert again["listed"] is True
    assert again["reason"] is None
    assert rows_by_partition(evidence_db) == {1: ["/a.txt", "/b.txt"]}


def test_rows_of_another_evidence_do_not_make_a_partition_listed(generator, fake_fls, detected, evidence_db):
    evidence_db.execute(
        "INSERT INTO file_list (evidence_id, file_path, file_name, import_source, "
        "import_timestamp, partition_index) VALUES (?, '/x.txt', 'x.txt', 'fls', '2024-01-01T00:00:00Z', 1)",
        (generator.evidence_id + 1,),
    )
    evidence_db.commit()
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI)
    fake_fls.set_listing(WINDOWS, allocated=["/a.txt"])

    result = generator.generate()

    assert record(result, 1)["entries"] == 0
    assert record(result, 1)["listed"] is False


# ---------------------------------------------------------------------------
# When the generation fails
# ---------------------------------------------------------------------------

def test_fls_failing_on_every_partition_fails_the_generation(generator, fake_fls, detected, evidence_db):
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS, readable=False)]
    fake_fls.set_failure(EFI, exit_code=1, stderr="Cannot determine file system type")
    fake_fls.set_failure(WINDOWS, exit_code=1, stderr="Possible encryption detected")

    result = generator.generate()

    assert result.success is False
    assert result.cancelled is False
    assert result.error_message.startswith(NO_PARTITION_LISTED)
    assert "Partition 1: fls failed (allocated pass: exit code 1: Cannot determine file system type" in result.error_message
    assert "Partition 2: pytsk3 could not open a file system on the partition" in result.error_message
    assert result.total_files == 0
    assert rows_by_partition(evidence_db) == {}
    # The records and the tool are in the result of a failed generation too
    assert [part["listed"] for part in result.partitions] == [False, False]
    assert len(result.fls_errors) == 4
    assert result.tools["fls"]["path"] == str(fake_fls.path)


def test_error_of_a_failed_generation_names_at_most_five_partitions(generator, fake_fls, detected):
    detected.partitions = [partition(index, 1000 * index) for index in range(1, 8)]
    for index in range(1, 8):
        fake_fls.set_failure(1000 * index, stderr="no file system")

    result = generator.generate()

    assert result.success is False
    assert "Partition 5:" in result.error_message
    assert "Partition 6:" not in result.error_message
    assert "(2 more partition(s) not shown.)" in result.error_message
    assert len(result.partitions) == 7


def test_one_partition_failing_while_another_is_listed_succeeds(generator, fake_fls, detected):
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_failure(EFI, stderr="Cannot determine file system type")
    fake_fls.set_listing(WINDOWS, allocated=["/a.txt"])

    result = generator.generate()

    assert result.success is True
    assert result.error_message is None
    assert [part["listed"] for part in result.partitions] == [False, True]
    assert len(result.fls_errors) == 2


def test_failing_partition_next_to_an_empty_one_is_a_failed_generation(generator, fake_fls, detected):
    """Nothing is listed and ``fls`` failed on one partition: no file list, not an empty one."""
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_failure(EFI, stderr="Cannot determine file system type")
    fake_fls.set_listing(WINDOWS)

    result = generator.generate()

    assert result.success is False
    assert result.error_message.startswith(NO_PARTITION_LISTED)
    assert "Partition 1: fls failed" in result.error_message
    assert "Partition 2: fls ran without error and reported no entries" in result.error_message
    assert [part["listed"] for part in result.partitions] == [False, False]


def test_all_partitions_empty_without_fls_error_succeeds(generator, fake_fls, detected):
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI)
    fake_fls.set_listing(WINDOWS)

    result = generator.generate()

    assert result.success is True
    assert result.total_files == 0
    assert result.fls_errors == []
    assert [part["reason"] for part in result.partitions] == [
        "fls ran without error and reported no entries"
    ] * 2


def test_failed_generation_after_an_earlier_listing_keeps_the_partition_listed(
    generator, fake_fls, detected, evidence_db
):
    """Entries of an earlier run stay; the partition is in the file list."""
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    assert generator.generate().success is True

    fake_fls.set_failure(EFI, stderr="read error")
    result = generator.generate()

    assert result.success is True
    only = record(result, 1)
    assert only["listed"] is True
    assert only["fls_failed"] is True
    assert only["entries"] == 1
    assert only["entries_added"] == 0
    assert only["reason"] is None
    assert len(result.fls_errors) == 2
    assert rows_by_partition(evidence_db) == {1: ["/a.txt"]}


def test_failing_detection_fails_the_generation(generator, fake_fls, detected, evidence_db):
    detected.error = OSError("unable to open image")

    result = generator.generate()

    assert result.success is False
    assert result.error_message == "Partition detection failed (OSError: unable to open image)"
    assert result.partitions == []
    assert result.partitions_processed == 0
    assert fake_fls.calls() == []
    assert rows_by_partition(evidence_db) == {}
    # What ran is recorded also then
    assert result.tools == {"fls": {"path": str(fake_fls.path), "version": FAKE_FLS_VERSION}}
    assert result.partition_detection["method"] == PARTITION_DETECTION_METHOD


@pytest.mark.parametrize("nothing", [[], None], ids=["empty_list", "none"])
def test_detection_without_partitions_fails_the_generation(generator, fake_fls, detected, nothing):
    detected.partitions = nothing

    result = generator.generate()

    assert result.success is False
    assert result.error_message == "No partitions were found in the EWF image"
    assert fake_fls.calls() == []


def test_missing_fls_fails_before_the_detection(case_context, evidence_db, detected, monkeypatch):
    monkeypatch.setattr(generator_module, "get_sleuthkit_bin", lambda name: None)
    generator = SleuthKitFileListGenerator(evidence_db, case_context.evidence_id, EWF_PATHS)

    result = generator.generate()

    assert generator.fls_available is False
    assert result.success is False
    assert "fls command not found" in result.error_message
    assert detected.calls == []


def test_indexes_exist_after_a_failed_generation(generator, fake_fls, detected, evidence_db):
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_failure(EFI, stderr="no file system")

    assert generator.generate().success is False

    names = {row[0] for row in evidence_db.execute(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'file_list'"
    )}
    assert set(generator_module.FILE_LIST_INDEXES) <= names
    # The unique key of #159; the former path-only index is gone
    assert "idx_file_list_unique_entry" in names
    assert "idx_file_list_unique_path" not in names


# ---------------------------------------------------------------------------
# A live file and deleted entries with the same path (#159)
# ---------------------------------------------------------------------------

def _listing_with_twins(fake_fls) -> None:
    """The first pass lists deleted names too, in the order of the directory:
    here a deleted entry before the live file of its path. The deleted pass
    lists the deleted entries once more."""
    deleted = [
        bodyfile_line("/Windows/System32/config/SOFTWARE", inode="0", size=0, deleted=True),
        bodyfile_line("/Users/a/Preferences", inode="200-128-1", deleted=True),
        bodyfile_line("/Users/a/Preferences", inode="300-128-1", deleted=True),
    ]
    allocated = deleted[:1] + [
        bodyfile_line("/Windows/System32/config/SOFTWARE", inode="42105-128-3", size=4096),
        bodyfile_line("/Users/a/Preferences", inode="100-128-1"),
    ] + deleted[1:]
    (fake_fls.folder / f"allocated_{WINDOWS}").write_text("".join(f"{line}\n" for line in allocated))
    (fake_fls.folder / f"deleted_{WINDOWS}").write_text("".join(f"{line}\n" for line in deleted))


def test_live_and_deleted_entries_of_one_path_are_all_kept(generator, fake_fls, detected, evidence_db):
    detected.partitions = [partition(2, WINDOWS)]
    _listing_with_twins(fake_fls)

    result = generator.generate()

    assert result.success is True
    rows = evidence_db.execute(
        "SELECT file_path, deleted, inode, size_bytes FROM file_list ORDER BY id"
    ).fetchall()
    # In the order fls listed them; the deleted pass adds nothing
    assert [tuple(row) for row in rows] == [
        ("/Windows/System32/config/SOFTWARE", 1, "0", 0),
        ("/Windows/System32/config/SOFTWARE", 0, "42105-128-3", 4096),
        ("/Users/a/Preferences", 0, "100-128-1", 10),
        ("/Users/a/Preferences", 1, "200-128-1", 10),
        ("/Users/a/Preferences", 1, "300-128-1", 10),
    ]
    assert result.total_files == 5


def test_discovery_gives_the_live_file_and_on_request_every_deleted_entry(
    generator, fake_fls, detected, evidence_db, case_context
):
    detected.partitions = [partition(2, WINDOWS)]
    _listing_with_twins(fake_fls)
    generator.generate()

    live = discover_from_file_list(
        evidence_db, case_context.evidence_id, filename_patterns=["SOFTWARE", "Preferences"],
    )
    assert sorted((m.file_path, m.inode) for m in live.get_all_matches()) == [
        ("/Users/a/Preferences", 100),
        ("/Windows/System32/config/SOFTWARE", 42105),
    ]

    every = discover_from_file_list(
        evidence_db, case_context.evidence_id, filename_patterns=["Preferences"],
        exclude_deleted=False,
    )
    assert sorted((m.deleted, m.inode) for m in every.get_all_matches()) == [
        (False, 100), (True, 200), (True, 300),
    ]


# ---------------------------------------------------------------------------
# What ran is recorded
# ---------------------------------------------------------------------------

def test_result_names_the_fls_that_ran_and_the_detection(generator, fake_fls, detected, monkeypatch):
    monkeypatch.setattr(generator_module, "pytsk3_sleuthkit_version", lambda: "4.14.0")
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])

    result = generator.generate()

    assert result.tools == {"fls": {"path": str(fake_fls.path), "version": FAKE_FLS_VERSION}}
    assert result.partition_detection == {"method": "pytsk3", "sleuthkit_version": "4.14.0"}
    assert PARTITION_DETECTION_METHOD == "pytsk3"


def test_fls_without_version_output_is_recorded_without_version(
    case_context, evidence_db, detected, tmp_path, monkeypatch
):
    silent = FakeFls(tmp_path / "silent", version=None)
    monkeypatch.setattr(generator_module, "get_sleuthkit_bin", lambda name: str(silent.path))
    detected.partitions = [partition(1, EFI)]
    silent.set_listing(EFI, allocated=["/a.txt"])
    messages: list[tuple[str, str]] = []
    generator = SleuthKitFileListGenerator(evidence_db, case_context.evidence_id, EWF_PATHS)

    result = generator.generate(log_callback=lambda message, level: messages.append((level, message)))

    assert result.success is True
    assert result.tools == {"fls": {"path": str(silent.path), "version": None}}
    assert ("info", f"Using fls: {silent.path} (version unknown)") in messages


def test_run_log_gets_the_tool_the_partitions_and_every_fls_command(
    generator, fake_fls, detected, monkeypatch
):
    monkeypatch.setattr(generator_module, "pytsk3_sleuthkit_version", lambda: "4.14.0")
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    fake_fls.set_failure(WINDOWS, stderr="no file system")
    messages: list[tuple[str, str]] = []

    result = generator.generate(log_callback=lambda message, level: messages.append((level, message)))

    assert result.success is True
    texts = [message for _level, message in messages]
    assert texts[0] == f"Using fls: {fake_fls.path} ({FAKE_FLS_VERSION})"
    assert texts[1] == "Detected 2 partition(s) with pytsk3 (The Sleuth Kit 4.14.0): 1, 2"

    image = str(EWF_PATHS[0])
    fls = str(fake_fls.path)
    running = [text for text in texts if text.startswith("Running fls")]
    assert running == [
        "Running fls (allocated) on partition 1: "
        + shlex.join([fls, "-r", "-p", "-m", "/", "-o", str(EFI), image]),
        "Running fls (deleted) on partition 1: "
        + shlex.join([fls, "-r", "-p", "-m", "/", "-d", "-o", str(EFI), image]),
        "Running fls (allocated) on partition 2: "
        + shlex.join([fls, "-r", "-p", "-m", "/", "-o", str(WINDOWS), image]),
        "Running fls (deleted) on partition 2: "
        + shlex.join([fls, "-r", "-p", "-m", "/", "-d", "-o", str(WINDOWS), image]),
    ]
    # The commands in the log are the commands that ran
    assert [shlex.split(text.split(": ", 1)[1])[1:] for text in running] == fake_fls.calls()

    # A pass that ended without error has its exit code and its rows in the
    # log; a failed pass is reported by the caller from fls_errors.
    assert "fls (allocated) on partition 1: exit code 0, 1 entries added" in texts
    assert "fls (deleted) on partition 1: exit code 0, 0 entries added" in texts
    assert not [text for text in texts if text.startswith("fls (") and "partition 2" in text]
    assert {level for level, _message in messages} == {"info"}


def test_command_in_the_run_log_quotes_a_path_with_spaces(case_context, evidence_db, fake_fls, detected):
    image = Path("/evidence/4Dell Latitude CPi.E01")
    detected.partitions = [partition(1, 63)]
    fake_fls.set_listing(63, allocated=["/a.txt"])
    messages: list[str] = []
    generator = SleuthKitFileListGenerator(evidence_db, case_context.evidence_id, [image])

    generator.generate(log_callback=lambda message, level: messages.append(message))

    (first, _second) = [message for message in messages if message.startswith("Running fls")]
    assert first.endswith("'/evidence/4Dell Latitude CPi.E01'")
    assert fake_fls.calls()[0][-1] == str(image)


def test_generation_without_log_callback_runs(generator, fake_fls, detected):
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])

    assert generator.generate().success is True


# ---------------------------------------------------------------------------
# Cancelling
# ---------------------------------------------------------------------------

def test_cancelling_at_the_start_of_a_partition_raises(generator, fake_fls, detected, evidence_db):
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    fake_fls.set_listing(WINDOWS, allocated=["/b.txt"])

    def cancel_at_partition_two(files, partition_index, message):
        if partition_index == 2:
            raise InterruptedError("Cancelled by user")

    with pytest.raises(InterruptedError) as raised:
        generator.generate(progress_callback=cancel_at_partition_two)

    # What was listed before stays; partition 2 was not started
    assert rows_by_partition(evidence_db) == {1: ["/a.txt"]}
    assert fake_fls.sectors_listed() == [EFI, EFI]

    # The result says how far the generation got, for every detected partition
    assert isinstance(raised.value, GenerationCancelled)
    result = raised.value.result
    assert result.success is False and result.cancelled is True
    assert [part["index"] for part in result.partitions] == [1, 2]
    listed, not_started = result.partitions
    assert (listed["listed"], listed["completed"], listed["reason"]) == (True, True, None)
    assert (not_started["listed"], not_started["completed"]) == (False, False)
    assert not_started["entries"] == 0 and not_started["entries_added"] == 0
    assert not_started["reason"] == (
        "the generation stopped before the partition was listed completely (cancelled by the user)"
    )
    assert result.tools["fls"]["path"] == str(fake_fls.path)


def test_cancelling_during_a_pass_raises(generator, fake_fls, detected, evidence_db, monkeypatch):
    monkeypatch.setattr(SleuthKitFileListGenerator, "BATCH_SIZE", 2)
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_listing(EFI, allocated=[f"/file{number}.txt" for number in range(10)])
    seen: list[int] = []

    def cancel_after_first_batch(files, partition_index, message):
        seen.append(files)
        if files >= 2:
            raise InterruptedError("Cancelled by user")

    log: list[tuple[str, str]] = []

    with pytest.raises(GenerationCancelled) as raised:
        generator.generate(
            progress_callback=cancel_after_first_batch,
            log_callback=lambda message, level: log.append((level, message)),
        )

    assert seen == [0, 2]
    assert rows_by_partition(evidence_db) == {1: ["/file0.txt", "/file1.txt"]}
    # The deleted pass was not started
    assert len(fake_fls.calls()) == 1

    # The partition has entries, but it is not complete, and the record says so
    result = raised.value.result
    assert result.total_files == 2
    assert result.partition_stats == {1: 2}
    (interrupted,) = result.partitions
    assert interrupted["listed"] is True
    assert interrupted["completed"] is False
    assert (interrupted["entries"], interrupted["entries_added"]) == (2, 2)
    assert "cancelled by the user" in interrupted["reason"]
    # The interrupted pass has an outcome line in the run log
    assert ("warning", "fls (allocated) on partition 1: terminated after Cancel") in log


def test_error_in_the_middle_still_names_every_partition(generator, fake_fls, detected, evidence_db, monkeypatch):
    """A database error on partition 2 of 3: partitions 2 and 3 are not left out of the result."""
    detected.partitions = [partition(1, EFI), partition(2, RESERVED), partition(3, WINDOWS)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    fake_fls.set_listing(RESERVED, allocated=["/b.txt"])
    fake_fls.set_listing(WINDOWS, allocated=["/c.txt"])
    original = SleuthKitFileListGenerator._insert_batch

    def failing_insert(self, entries, import_timestamp):
        if any(entry.partition_index == 2 for entry in entries):
            raise sqlite3.OperationalError("disk I/O error")
        return original(self, entries, import_timestamp)

    monkeypatch.setattr(SleuthKitFileListGenerator, "_insert_batch", failing_insert)
    log: list[tuple[str, str]] = []

    result = generator.generate(log_callback=lambda message, level: log.append((level, message)))

    assert result.success is False
    assert result.error_message == "disk I/O error"
    assert rows_by_partition(evidence_db) == {1: ["/a.txt"]}
    assert [part["index"] for part in result.partitions] == [1, 2, 3]
    assert [part["completed"] for part in result.partitions] == [True, False, False]
    assert [part["listed"] for part in result.partitions] == [True, False, False]
    for part in result.partitions[1:]:
        assert part["reason"] == (
            "the generation stopped before the partition was listed completely (disk I/O error)"
        )
    # fls was not run on partition 3, and the interrupted pass has an outcome line
    assert WINDOWS not in fake_fls.sectors_listed()
    assert (
        "warning",
        "fls (allocated) on partition 2: terminated after an error (OperationalError: disk I/O error)",
    ) in log


# ---------------------------------------------------------------------------
# get_sleuthkit_version
# ---------------------------------------------------------------------------

def test_sleuthkit_version_is_the_first_line_of_fls_v(tmp_path):
    fls = FakeFls(tmp_path / "sk", version="The Sleuth Kit ver 4.12.1\nsecond line")

    assert get_sleuthkit_version(str(fls.path)) == "The Sleuth Kit ver 4.12.1"
    # -V is not a listing call
    assert fls.calls() == []


def test_sleuthkit_version_is_none_when_nothing_is_printed(tmp_path):
    fls = FakeFls(tmp_path / "sk", version=None)

    assert get_sleuthkit_version(str(fls.path)) is None


def test_sleuthkit_version_is_none_when_the_binary_cannot_be_run(tmp_path):
    not_executable = tmp_path / "fls"
    not_executable.write_text("not a program")

    assert get_sleuthkit_version(str(tmp_path / "missing" / "fls")) is None
    assert get_sleuthkit_version(str(not_executable)) is None


# ---------------------------------------------------------------------------
# log_safe: text from the evidence in a log line
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "text",
    [
        "NTFS / exFAT (0x07)",
        "Basic data partition",
        "Possible encryption detected (High entropy (8.00))",
        "Größe ünd 日本語",
        "",
    ],
)
def test_log_safe_keeps_ordinary_text(text):
    assert log_safe(text) == text


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("EFI\n[file_list] forged line", "EFI\\n[file_list] forged line"),
        ("a\r\tb\x00c\x1b[31m", "a\\r\\tb\\x00c\\x1b[31m"),
        ("line\u2028separator\u2029end", "line\\u2028separator\\u2029end"),
        ("<b>EFI</b><br>", "\\x3cb\\x3eEFI\\x3c/b\\x3e\\x3cbr\\x3e"),
        ("a &lt; b", "a \\x26lt; b"),
        ("C:\\dir", "C:\\\\dir"),
    ],
)
def test_log_safe_escapes_what_could_forge_or_format_a_log_line(text, expected):
    safe = log_safe(text)

    assert safe == expected
    assert "\n" not in safe and "\r" not in safe
    assert "<" not in safe and ">" not in safe and "&" not in safe


def test_log_safe_cuts_long_text():
    assert log_safe("x" * 300) == "x" * 200 + "..."
    assert log_safe("x" * 200) == "x" * 200
    assert log_safe("abcdef", limit=3) == "abc..."


def test_log_safe_accepts_other_types():
    assert log_safe(None) == "None"
    assert log_safe(7) == "7"


def test_fls_error_text_is_escaped_in_the_reason_and_kept_in_fls_errors(generator, fake_fls, detected):
    """The reason goes into log lines and the error message; fls_errors keeps the text of fls."""
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_failure(EFI, stderr="<b>bad</b> & worse")

    result = generator.generate()

    assert result.success is False
    reason = result.partitions[0]["reason"]
    assert "\\x3cb\\x3ebad\\x3c/b\\x3e \\x26 worse" in reason
    assert "<" not in reason and "&" not in reason
    assert "<" not in result.error_message
    assert result.fls_errors[0]["stderr"] == "<b>bad</b> & worse"


def test_failed_pass_is_kept_when_the_next_pass_of_the_partition_stops_the_run(
    generator, fake_fls, detected, evidence_db, monkeypatch
):
    """The allocated pass fails, then the deleted pass raises: the first fls run keeps its outcome."""
    detected.partitions = [partition(1, EFI)]
    fake_fls.set_failure(EFI, stderr="Possible encryption detected")
    original = SleuthKitFileListGenerator._run_fls_pass

    def raising_on_deleted_pass(self, *args, **kwargs):
        if kwargs.get("deleted_only"):
            raise RuntimeError("Permission denied running fls")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(SleuthKitFileListGenerator, "_run_fls_pass", raising_on_deleted_pass)

    result = generator.generate()

    assert result.success is False
    assert result.error_message == "Permission denied running fls"
    assert [(err["partition"], err["pass_type"], err["exit_code"]) for err in result.fls_errors] == [
        (1, "allocated", 1)
    ]
    (record_one,) = result.partitions
    assert record_one["fls_failed"] is True
    assert record_one["completed"] is False
    assert "Permission denied running fls" in record_one["reason"]


def test_exception_without_a_text_does_not_record_unfinished_partitions_as_completed(
    generator, fake_fls, detected, monkeypatch
):
    """``RuntimeError()`` has an empty text; the partitions it stopped are still not completed."""
    detected.partitions = [partition(1, EFI), partition(2, WINDOWS)]
    fake_fls.set_listing(EFI, allocated=["/a.txt"])
    fake_fls.set_listing(WINDOWS, allocated=["/b.txt"])

    def raising(self, *args, **kwargs):
        raise RuntimeError()

    monkeypatch.setattr(SleuthKitFileListGenerator, "_process_partition", raising)

    result = generator.generate()

    assert result.success is False
    assert result.error_message == "RuntimeError"
    assert [part["completed"] for part in result.partitions] == [False, False]
    for part in result.partitions:
        assert part["reason"] == (
            "the generation stopped before the partition was listed completely (RuntimeError)"
        )
