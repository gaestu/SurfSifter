"""Firefox Cache: files of a partition that cannot be read (issue #111).

Firefox Cache opens its own connection to the evidence database and is left
out of ``tests/extractors/test_listed_partition_unavailable.py``. These tests
cover its two ways of reading another partition than the open one:

- With SleuthKit ``icat`` the image is read at the offset of the partition.
  A partition from 1 on whose offset is not known used to be read at offset
  0, the start of the disk. It is skipped: a note, its files under
  ``skipped_files``, status ``partial``; icat is not run for them. Rows
  without a partition number (-1) are read at offset 0, as before.
- Without ``icat`` (sequential and concurrent extraction) the files are read
  by path, one partition after the other: the open partition's from the open
  filesystem, another partition's from a handle of that partition (#92).
  Before #111 the files of other partitions were left out with an info line
  and the run ended ``ok``; #111 listed them under ``skipped_files``. A
  partition that cannot be opened is skipped: a note, ``skipped_files``,
  ``partial``.

A cache file that could not be copied leaves the run ``partial`` (#90): one
note with the count; each file keeps its manifest entry with the error.

icat reads a file by its inode. A file without an inode in the file list is
read by path from its own partition, like the files of a run without icat
(#92; before, only on the open partition, and the others were listed under
``failed_files``, #111). Inode 0 counts as no inode: on NTFS it is ``$MFT``,
which icat used to copy under the cache file's path (#119).
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache.strategies import (
    ConcurrentExtractionStrategy,
    IcatExtractionStrategy,
    SequentialExtractionStrategy,
)
from extractors.browser.firefox.cache.strategies import icat as icat_module
from extractors.browser.firefox.cache.strategies.base import (
    DiscoveredFile,
    ExtractionContext,
    IcatResult,
)
from extractors.browser.firefox.cache.strategies.icat import (
    NO_INODE_REASON,
    UNKNOWN_OFFSET_REASON,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

RUN_ID = "20260101_000000"
CACHE_DIR = (
    "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/"
    "cache2/entries"
)
ENTRY_P1 = f"{CACHE_DIR}/1111111111111111111111111111111111111111"
ENTRY_P2 = f"{CACHE_DIR}/2222222222222222222222222222222222222222"
ENTRY_NO_PARTITION = f"{CACHE_DIR}/3333333333333333333333333333333333333333"

# Sector offset of partition 1 (1 MiB)
PARTITION_1_SECTORS = 2048


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def roots(tmp_path):
    """Folders of partitions 1 and 2, both with every cache entry."""
    result = {}
    for index in (1, 2):
        root = tmp_path / f"partition{index}"
        for path in (ENTRY_P1, ENTRY_P2, ENTRY_NO_PARTITION):
            write_file(root, path.lstrip("/"), f"partition {index}: {path}".encode())
        result[index] = root
    return result


@pytest.fixture
def partition(roots):
    """Open partition 1 of an EWF image."""
    return PartitionFS(roots[1], 1, EWF_PATHS)


@pytest.fixture
def output_dir(case_context):
    evidence_dir = case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent
    return evidence_dir / "cache_firefox"


@pytest.fixture
def handles(monkeypatch, roots):
    """Partitions open from their folders; every handle opened, in order."""
    opened = []

    def fake_open_ewf_partition(ewf_paths, partition_index=-1):
        fs = PartitionFS(roots[partition_index], partition_index, ewf_paths)
        opened.append(fs)
        return fs

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
    return opened


@pytest.fixture
def open_partitions(monkeypatch, roots):
    """Partitions open from their folders; maps partition index -> last handle opened."""
    return patch_open_ewf_partition(monkeypatch, roots)


@pytest.fixture
def broken_partitions(monkeypatch):
    """No partition can be opened; records the partitions asked for."""
    calls = []

    def fake_open_ewf_partition(ewf_paths, partition_index=-1):
        calls.append(partition_index)
        raise RuntimeError("bad superblock")

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
    return calls


OPEN_FAILED_REASON = "the partition could not be opened (RuntimeError: bad superblock)"


@pytest.fixture
def opened(monkeypatch):
    """No partition may be opened: the strategies read the open one or the image."""
    calls = []

    def fake_open_ewf_partition(ewf_paths, partition_index=-1):
        calls.append(partition_index)
        raise AssertionError(f"partition {partition_index} was opened")

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
    return calls


def run(partition, output_dir, case_context, callbacks=None):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
        "hash_mode": "extraction",
    }
    callbacks = callbacks or mock_callbacks()
    ok = CacheFirefoxExtractor().run_extraction(partition, output_dir, config, callbacks)
    manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
    return ok, manifest, callbacks


def copied_content(output_dir, entry) -> bytes:
    return (output_dir / RUN_ID / entry["extracted_path"]).read_bytes()


def finish_status(collector) -> str:
    collector.finish_run.assert_called_once()
    return collector.finish_run.call_args.kwargs["status"]


def assert_skipped(manifest, partition_index, paths, reason) -> None:
    skipped = [e for e in manifest["skipped_files"] if e["partition_index"] == partition_index]
    assert sorted(e["logical_path"] for e in skipped) == sorted(p.lstrip("/") for p in paths)
    assert {e["reason"] for e in skipped} == {reason}
    assert any(
        note == f"Skipped {len(paths)} cache file(s) on partition {partition_index}: {reason}"
        for note in manifest["notes"]
    ), manifest["notes"]


# ---------------------------------------------------------------------------
# icat
# ---------------------------------------------------------------------------


@pytest.fixture
def icat_runs(monkeypatch):
    """icat is available; each run writes the inode and offset it was given."""
    monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
    monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: f"/usr/bin/{name}")
    # No real icat -V in tests (#120)
    monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: "The Sleuth Kit ver 4.12.1")
    runs = []

    def fake_icat(self, e01_path, inode, output_path, offset=0):
        runs.append((str(inode), offset))
        output_path.write_bytes(f"inode {inode} at {offset}".encode())
        return IcatResult(success=True, output_path=output_path, file_size=output_path.stat().st_size)

    monkeypatch.setattr(IcatExtractionStrategy, "_run_icat_single", fake_icat)
    return runs


def list_partitions(monkeypatch, partitions):
    """The partition table of the image, as list_ewf_partitions gives it."""
    if isinstance(partitions, Exception):
        def fake_list(ewf_paths):
            raise partitions
    else:
        def fake_list(ewf_paths):
            return partitions
    monkeypatch.setattr("core.evidence_fs.list_ewf_partitions", fake_list)


class TestIcat:
    def test_partition_without_known_offset_is_skipped(
        self, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, opened, monkeypatch,
    ):
        """Partition 2 is not in the partition table: not read at offset 0."""
        list_partitions(monkeypatch, [{"index": 1, "offset": PARTITION_1_SECTORS * 512}])
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1, inode="101")
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2, inode="202")

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        callbacks.on_error.assert_not_called()
        assert manifest["extraction_mode"] == "icat"
        assert icat_runs == [("101", PARTITION_1_SECTORS)]
        assert manifest["status"] == "partial"
        assert_skipped(manifest, 2, [ENTRY_P2], UNKNOWN_OFFSET_REASON)
        assert [(e["partition_index"], e["success"]) for e in manifest["files"]] == [(1, True)]
        assert finish_status(collector) == "partial"
        assert opened == []
        assert partition.read_paths == []

    def test_open_partition_without_partition_table_is_skipped(
        self, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, opened, monkeypatch,
    ):
        """The partition table cannot be read: the offset of partition 1 is not known either."""
        list_partitions(monkeypatch, RuntimeError("no volume system"))
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1, inode="101")
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2, inode="202")

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        callbacks.on_error.assert_not_called()
        assert icat_runs == []
        assert manifest["status"] == "partial"
        assert_skipped(manifest, 1, [ENTRY_P1], UNKNOWN_OFFSET_REASON)
        assert_skipped(manifest, 2, [ENTRY_P2], UNKNOWN_OFFSET_REASON)
        assert manifest["files"] == []
        assert finish_status(collector) == "partial"

    def test_every_offset_known_is_unchanged(
        self, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, opened, monkeypatch,
    ):
        """Control: each partition is read at its offset, a row without partition at 0."""
        list_partitions(monkeypatch, [
            {"index": 1, "offset": PARTITION_1_SECTORS * 512},
            {"index": 2, "offset": 4096 * 512},
        ])
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1, inode="101")
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2, inode="202")
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_NO_PARTITION, -1, inode="303")

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        assert sorted(icat_runs) == [("101", PARTITION_1_SECTORS), ("202", 4096), ("303", 0)]
        assert manifest["status"] == "ok"
        assert "skipped_files" not in manifest
        assert sorted(e["partition_index"] for e in manifest["files"]) == [-1, 1, 2]
        assert all(e["success"] for e in manifest["files"])
        assert finish_status(collector) == "success"

    def test_failed_icat_copy_is_partial(
        self, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, opened, monkeypatch,
    ):
        """A file that icat cannot copy keeps its entry with the error; the run is partial."""
        list_partitions(monkeypatch, [{"index": 1, "offset": PARTITION_1_SECTORS * 512}])
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1, inode="101")
        monkeypatch.setattr(
            IcatExtractionStrategy, "_run_icat_single",
            lambda self, **kwargs: IcatResult(success=False, error="icat: inode not allocated"),
        )

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert manifest["status"] == "partial"
        assert manifest["total_errors"] == 1
        assert manifest["notes"] == [
            "Failed to copy 1 cache file(s); their entries under files give the error"
        ]
        [entry] = manifest["files"]
        assert entry["success"] is False
        assert entry["error"] == "icat: inode not allocated"
        assert entry["partition_index"] == 1
        assert "skipped_files" not in manifest
        assert finish_status(collector) == "partial"
        collector.report_failed.assert_called_once()
        assert collector.report_failed.call_args.kwargs == {"files": 1}


def add_inode_entries(roots, conn, evidence_id, count, partition_index=1):
    """Cache entries with an inode on a partition, so that icat is selected (> 80 %)."""
    paths = []
    for number in range(count):
        path = f"{CACHE_DIR}/{number:040d}"
        write_file(roots[partition_index], path.lstrip("/"), f"entry {number}".encode())
        add_to_file_list(conn, evidence_id, path, partition_index, inode=str(500 + number))
        paths.append(path)
    return paths


class TestIcatFilesWithoutInode:
    """icat is selected, but some files have no inode in the file list (#111)."""

    def test_file_of_open_partition_is_read_from_the_open_filesystem(
        self, roots, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, opened, monkeypatch,
    ):
        list_partitions(monkeypatch, [{"index": 1, "offset": PARTITION_1_SECTORS * 512}])
        add_inode_entries(roots, evidence_db, case_context.evidence_id, 5)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        assert manifest["extraction_mode"] == "icat"
        assert len(icat_runs) == 5
        # Read through the open partition, not dropped
        assert [Path(p).name for p in partition.read_paths] == [Path(ENTRY_P1).name]
        assert len(manifest["files"]) == 6
        assert all(e["success"] for e in manifest["files"])
        [entry] = [e for e in manifest["files"] if e["source_path"] == ENTRY_P1.lstrip("/")]
        assert entry["partition_index"] == 1
        assert manifest["status"] == "ok"
        assert "failed_files" not in manifest
        assert finish_status(collector) == "success"
        assert opened == []

    def test_file_of_another_partition_is_read_from_that_partition(
        self, roots, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, open_partitions, monkeypatch,
    ):
        """Before #92: listed under failed_files (no inode), not read."""
        list_partitions(monkeypatch, [
            {"index": 1, "offset": PARTITION_1_SECTORS * 512},
            {"index": 2, "offset": 4096 * 512},
        ])
        add_inode_entries(roots, evidence_db, case_context.evidence_id, 5)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        callbacks.on_error.assert_not_called()
        assert manifest["extraction_mode"] == "icat"
        assert len(icat_runs) == 5
        # Read from partition 2, not from the open partition
        assert partition.read_paths == []
        assert list(open_partitions) == [2]
        assert [Path(p).name for p in open_partitions[2].read_paths] == [Path(ENTRY_P2).name]
        assert open_partitions[2].closed is True
        [entry] = [e for e in manifest["files"] if e["source_path"] == ENTRY_P2.lstrip("/")]
        assert entry["success"] is True
        assert entry["partition_index"] == 2
        assert "inode" not in entry
        assert copied_content(output_dir, entry) == f"partition 2: {ENTRY_P2}".encode()
        assert len(manifest["files"]) == 6
        assert manifest["status"] == "ok"
        assert manifest["total_errors"] == 0
        assert "failed_files" not in manifest
        assert "skipped_files" not in manifest
        assert finish_status(collector) == "success"
        collector.report_failed.assert_not_called()

    def test_partition_that_cannot_be_opened_is_skipped(
        self, roots, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, broken_partitions, monkeypatch,
    ):
        list_partitions(monkeypatch, [
            {"index": 1, "offset": PARTITION_1_SECTORS * 512},
            {"index": 2, "offset": 4096 * 512},
        ])
        add_inode_entries(roots, evidence_db, case_context.evidence_id, 5)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        assert len(icat_runs) == 5
        assert broken_partitions == [2]
        assert partition.read_paths == []
        assert manifest["status"] == "partial"
        assert_skipped(manifest, 2, [ENTRY_P2], OPEN_FAILED_REASON)
        assert len(manifest["files"]) == 5
        assert "failed_files" not in manifest
        assert finish_status(collector) == "partial"

    def test_strategy_gives_every_file_without_inode_an_entry(self, tmp_path):
        """Before: no entry; with no inode at all, (0, n) and nothing written."""
        writer = Mock()
        context = ExtractionContext(
            evidence_fs=PartitionFS(tmp_path, 1, EWF_PATHS),
            output_dir=tmp_path,
            run_id=RUN_ID,
            manifest_writer=writer,
        )
        files = [
            DiscoveredFile(path=ENTRY_P1.lstrip("/"), partition_index=1),
            DiscoveredFile(path=ENTRY_P2.lstrip("/"), partition_index=2),
        ]

        assert IcatExtractionStrategy().run(files, context) == (0, 2)

        entries = [c.args[0] for c in writer.append.call_args_list]
        assert [(e["source_path"], e["success"], e["error"]) for e in entries] == [
            (ENTRY_P1.lstrip("/"), False, NO_INODE_REASON),
            (ENTRY_P2.lstrip("/"), False, NO_INODE_REASON),
        ]


# Inode 0 as fls writes it, and in the NTFS form MFT entry-type-id
ZERO_INODES = pytest.mark.parametrize("zero_inode", ["0", "0-128-1"])


class TestIcatInodeZero:
    """A file list row with inode 0 is a file without an inode (#119).

    On NTFS inode 0 is $MFT: icat would copy it under the cache file's path.
    The rows are not deleted, so discovery returns them.
    """

    @ZERO_INODES
    def test_file_of_open_partition_is_read_from_the_open_filesystem(
        self, roots, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, opened, monkeypatch, zero_inode,
    ):
        list_partitions(monkeypatch, [{"index": 1, "offset": PARTITION_1_SECTORS * 512}])
        add_inode_entries(roots, evidence_db, case_context.evidence_id, 5)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1, inode=zero_inode)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        assert manifest["extraction_mode"] == "icat"
        assert len(icat_runs) == 5
        assert "0" not in [inode for inode, _ in icat_runs]
        assert [Path(p).name for p in partition.read_paths] == [Path(ENTRY_P1).name]
        [entry] = [e for e in manifest["files"] if e["source_path"] == ENTRY_P1.lstrip("/")]
        assert entry["success"] is True
        assert entry["partition_index"] == 1
        assert "inode" not in entry
        # The copy is the cache file, not what icat gives for inode 0
        copy = output_dir / RUN_ID / entry["extracted_path"]
        assert copy.read_bytes() == f"partition 1: {ENTRY_P1}".encode()
        assert manifest["status"] == "ok"
        assert finish_status(collector) == "success"
        assert opened == []

    @ZERO_INODES
    def test_file_of_another_partition_is_read_from_that_partition(
        self, roots, partition, output_dir, case_context, evidence_db, collector,
        icat_runs, open_partitions, monkeypatch, zero_inode,
    ):
        list_partitions(monkeypatch, [
            {"index": 1, "offset": PARTITION_1_SECTORS * 512},
            {"index": 2, "offset": 4096 * 512},
        ])
        add_inode_entries(roots, evidence_db, case_context.evidence_id, 5)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2, inode=zero_inode)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        assert len(icat_runs) == 5
        assert "0" not in [inode for inode, _ in icat_runs]
        assert partition.read_paths == []
        assert [Path(p).name for p in open_partitions[2].read_paths] == [Path(ENTRY_P2).name]
        [entry] = [e for e in manifest["files"] if e["source_path"] == ENTRY_P2.lstrip("/")]
        assert entry["success"] is True
        assert entry["partition_index"] == 2
        assert "inode" not in entry
        # The copy is the cache file, not what icat gives for inode 0
        assert copied_content(output_dir, entry) == f"partition 2: {ENTRY_P2}".encode()
        assert manifest["status"] == "ok"
        assert "failed_files" not in manifest
        assert finish_status(collector) == "success"

    def test_strategy_does_not_run_icat_for_inode_zero(self, tmp_path, monkeypatch):
        """The strategy itself never passes inode 0 to icat."""
        runs = []
        monkeypatch.setattr(
            IcatExtractionStrategy, "_run_icat_single",
            lambda self, **kwargs: runs.append(kwargs["inode"]),
        )
        writer = Mock()
        context = ExtractionContext(
            evidence_fs=PartitionFS(tmp_path, 1, EWF_PATHS),
            output_dir=tmp_path,
            run_id=RUN_ID,
            manifest_writer=writer,
        )
        files = [DiscoveredFile(path=ENTRY_P1.lstrip("/"), partition_index=1, inode=0)]

        assert IcatExtractionStrategy().run(files, context) == (0, 1)

        assert runs == []
        [entry] = [c.args[0] for c in writer.append.call_args_list]
        assert entry["error"] == NO_INODE_REASON
        assert "inode" not in entry

    @pytest.mark.parametrize(("inode", "expected"), [(0, None), (-1, None), (1, 1), (None, None)])
    def test_discovered_file_inode(self, inode, expected):
        assert DiscoveredFile(path="entry", inode=inode).inode == expected

    def test_inode_zero_does_not_select_icat(self, tmp_path, monkeypatch):
        """Files with inode 0 count as files without an inode (80 % rule)."""
        monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
        files = [
            DiscoveredFile(path=f"entry{number}", partition_index=1, inode=0)
            for number in range(5)
        ]

        strategy = CacheFirefoxExtractor()._select_strategy(
            PartitionFS(tmp_path, 1, EWF_PATHS), files, worker_count=1,
        )

        assert not isinstance(strategy, IcatExtractionStrategy)


class TestIcatDirectoryEvidence:
    """Directory evidence is never read with icat (#118).

    Only older cases have a file list for a folder (an imported one, removed
    with #103). When its rows had inodes and icat was installed, icat ran on
    the folder as if it were an image, and every copy failed.
    """

    def test_files_with_inodes_are_read_from_the_folder(
        self, tmp_path, output_dir, case_context, evidence_db, collector, icat_runs,
    ):
        root = tmp_path / "folder"
        write_file(root, ENTRY_P1.lstrip("/"), b"cache entry in the folder")
        # An imported file list had no partition number (-1)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, -1, inode="101")

        ok, manifest, callbacks = run(MountedFS(root), output_dir, case_context)

        assert ok is True
        callbacks.on_error.assert_not_called()
        assert icat_runs == []
        assert manifest["extraction_mode"] == "sequential"
        assert manifest["status"] == "ok"
        [entry] = manifest["files"]
        assert entry["success"] is True
        copied = output_dir / RUN_ID / entry["extracted_path"]
        assert copied.read_bytes() == b"cache entry in the folder"
        assert finish_status(collector) == "success"


class TestCalculateOffset:
    @pytest.mark.parametrize(
        ("partition_index", "expected"),
        [(None, 0), (-1, 0), (0, 0), (1, PARTITION_1_SECTORS), (2, None)],
    )
    def test_offsets(self, partition_index, expected):
        strategy = IcatExtractionStrategy()
        assert strategy._calculate_offset(partition_index, {1: PARTITION_1_SECTORS}) == expected


# ---------------------------------------------------------------------------
# Without icat
# ---------------------------------------------------------------------------


@pytest.fixture
def without_icat(monkeypatch):
    """Extraction through the open filesystem (sequential, as the concurrent strategy)."""
    monkeypatch.setattr(
        CacheFirefoxExtractor, "_select_strategy",
        lambda self, evidence_fs, files, worker_count: SequentialExtractionStrategy(),
    )


@pytest.fixture(params=["sequential", "concurrent"])
def path_strategy(request, monkeypatch):
    """Each strategy that reads by path; the name of the one selected."""
    if request.param == "sequential":
        strategy = SequentialExtractionStrategy()
    else:
        strategy = ConcurrentExtractionStrategy(max_workers=2)
    monkeypatch.setattr(
        CacheFirefoxExtractor, "_select_strategy",
        lambda self, evidence_fs, files, worker_count: strategy,
    )
    return request.param


class TestWithoutIcat:
    """Sequential and concurrent extraction read every partition (#92)."""

    def test_files_of_another_partition_are_read(
        self, partition, output_dir, case_context, evidence_db, collector,
        path_strategy, handles,
    ):
        """Before: the file of partition 2 was skipped (#111) or left out (before #111)."""
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        callbacks.on_error.assert_not_called()
        assert manifest["extraction_mode"] == path_strategy
        assert manifest["status"] == "ok"
        assert manifest["total_discovered"] == 2
        assert manifest["total_extracted"] == 2
        assert manifest["total_errors"] == 0
        assert "skipped_files" not in manifest
        assert "notes" not in manifest or manifest["notes"] == []
        by_path = {e["source_path"]: e for e in manifest["files"]}
        assert {p: e["partition_index"] for p, e in by_path.items()} == {
            ENTRY_P1.lstrip("/"): 1,
            ENTRY_P2.lstrip("/"): 2,
        }
        assert all(e["success"] for e in manifest["files"])
        # Each copy is the file of its own partition
        assert copied_content(output_dir, by_path[ENTRY_P1.lstrip("/")]) == (
            f"partition 1: {ENTRY_P1}".encode()
        )
        assert copied_content(output_dir, by_path[ENTRY_P2.lstrip("/")]) == (
            f"partition 2: {ENTRY_P2}".encode()
        )
        # Every handle opened is closed again
        assert handles
        assert all(fs.closed for fs in handles)
        read = {
            Path(path).name: fs.partition_index for fs in handles for path in fs.read_paths
        }
        if path_strategy == "sequential":
            # The open partition is read from the open filesystem, partition 2
            # from a handle of its own
            assert [Path(p).name for p in partition.read_paths] == [Path(ENTRY_P1).name]
            assert [fs.partition_index for fs in handles] == [2]
            assert read == {Path(ENTRY_P2).name: 2}
        else:
            # Each worker reads through a handle of its own, of the partition
            # of the files (two workers per partition, plus the handle that
            # opens partition 2 for the run)
            assert partition.read_paths == []
            assert sorted(fs.partition_index for fs in handles) == [1, 1, 2, 2, 2]
            assert read == {Path(ENTRY_P1).name: 1, Path(ENTRY_P2).name: 2}
        assert finish_status(collector) == "success"

    def test_partition_that_cannot_be_opened_is_skipped(
        self, partition, output_dir, case_context, evidence_db, collector,
        path_strategy, broken_partitions,
    ):
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        callbacks.on_error.assert_not_called()
        assert 2 in broken_partitions
        assert manifest["status"] == "partial"
        assert_skipped(manifest, 2, [ENTRY_P2], OPEN_FAILED_REASON)
        # Never read from the open partition in its place
        assert all(Path(p).name != Path(ENTRY_P2).name for p in partition.read_paths)
        assert [(e["partition_index"], e["success"]) for e in manifest["files"]] == [(1, True)]
        assert manifest["total_errors"] == 0
        assert "failed_files" not in manifest
        assert finish_status(collector) == "partial"

    def test_same_file_on_two_partitions_is_copied_from_both(
        self, roots, partition, output_dir, case_context, evidence_db, collector,
        path_strategy, open_partitions,
    ):
        """Same path and same content on two partitions: two copies, each with its partition."""
        write_file(roots[2], ENTRY_P1.lstrip("/"), f"partition 1: {ENTRY_P1}".encode())
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 2)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        assert manifest["status"] == "ok"
        entries = sorted(manifest["files"], key=lambda e: e["partition_index"])
        assert [(e["partition_index"], e["success"]) for e in entries] == [(1, True), (2, True)]
        assert entries[0]["extracted_path"] != entries[1]["extracted_path"]
        assert entries[0]["sha256"] == entries[1]["sha256"]
        for entry in entries:
            assert copied_content(output_dir, entry) == f"partition 1: {ENTRY_P1}".encode()
        assert finish_status(collector) == "success"

    def test_row_without_partition_number_records_the_partition_read(
        self, roots, partition, output_dir, case_context, evidence_db, collector,
        path_strategy, monkeypatch,
    ):
        """
        An older file list row without a partition number (-1) on an EWF image
        is read from the partition opened for it (chosen automatically, here
        2); the entry has that partition, a note keeps the listed value.
        """
        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            index = 2 if partition_index == -1 else partition_index
            return PartitionFS(roots[index], index, ewf_paths)

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_NO_PARTITION, -1)

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        assert manifest["status"] == "ok"
        [entry] = manifest["files"]
        assert entry["success"] is True
        assert entry["partition_index"] == 2
        assert copied_content(output_dir, entry) == f"partition 2: {ENTRY_NO_PARTITION}".encode()
        assert manifest["notes"] == [
            "1 cache file(s) that the file list gives without a partition number "
            "(partition -1) were read from partition 2, the partition opened for "
            "them; their entries have that partition"
        ]
        assert finish_status(collector) == "success"

    def test_cancel_stops_before_the_next_partition(
        self, partition, output_dir, case_context, evidence_db, collector,
        without_icat, open_partitions,
    ):
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1)
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P2, 2)
        callbacks = mock_callbacks()
        # Cancelled once the file of partition 1 is read
        callbacks.is_cancelled = Mock(side_effect=lambda: bool(partition.read_paths))
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "case_root": case_context.case_dir,
            "case_db_path": case_context.case_db_path,
            "run_id": RUN_ID,
            "hash_mode": "extraction",
        }

        ok = CacheFirefoxExtractor().run_extraction(partition, output_dir, config, callbacks)

        assert ok is False
        assert open_partitions == {}
        run_dir = output_dir / RUN_ID
        assert not (run_dir / "manifest.json").exists()
        partial = json.loads((run_dir / "manifest.partial.json").read_text())
        assert partial["status"] == "cancelled"
        assert partial["notes"][-1] == (
            "Extraction cancelled: 1 of 2 cache file(s) copied before the cancel"
        )
        assert [e["partition_index"] for e in partial["files"]] == [1]
        assert finish_status(collector) == "cancelled"

    def test_open_partition_only_is_unchanged(
        self, partition, output_dir, case_context, evidence_db, collector,
        path_strategy, handles,
    ):
        """Control: the files of the open partition are read, nothing is skipped."""
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_P1, 1, inode="101")

        ok, manifest, callbacks = run(partition, output_dir, case_context)

        assert ok is True
        if path_strategy == "sequential":
            # Read from the open filesystem; no partition is opened
            assert handles == []
            assert [Path(p).name for p in partition.read_paths] == [Path(ENTRY_P1).name]
        else:
            # The workers open handles of the open partition only, and close them
            assert [fs.partition_index for fs in handles] == [1, 1]
            assert all(fs.closed for fs in handles)
        assert manifest["status"] == "ok"
        assert "skipped_files" not in manifest
        assert [(e["partition_index"], e["success"]) for e in manifest["files"]] == [(1, True)]
        assert finish_status(collector) == "success"
