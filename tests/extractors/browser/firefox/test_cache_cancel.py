"""Firefox Cache: a cancel during the copy step (issue #117).

A cancel while the cache files were copied used to end the run with status
``ok``: ``manifest.json`` with ``ok``, statistics ``success``, return value
True. Run All reused that output and Ingest Results ingested it, although
only part of the files had been copied. Such a run now ends like a cancelled
discovery: ``manifest.partial.json`` with ``cancelled`` and a note, no
``manifest.json``, statistics ``cancelled``, return value False (#96 rule).

Two strategies did not stop cleanly on a cancel:

- Concurrent: the workers stopped without emptying the queue, so
  ``work_queue.join()`` (and the feeder on a full queue) waited forever.
- icat: leaving the thread pool waited for every queued icat run, and the
  files of the runs collected after the cancel got no manifest entry.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import has_reusable_output, last_run_manifest
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache.ingestion import CacheIngestionHandler
from extractors.browser.firefox.cache.manifest import ManifestWriter
from extractors.browser.firefox.cache.strategies import (
    WORK_QUEUE_SIZE,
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
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    write_file,
)

RUN_ID = "20260101_000000"
EARLIER_RUN_ID = "20251201_000000"
CACHE_DIR = (
    "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/"
    "cache2/entries"
)
# Sector offset of partition 1 (1 MiB)
PARTITION_1_SECTORS = 2048
# Longest wait for a run: a run that hangs fails the test instead of the suite
RUN_TIMEOUT = 60


def copied_files(run_dir: Path) -> set[str]:
    """Names of the copied files in a run folder: everything but the manifest files."""
    return {p.name for p in run_dir.iterdir() if not p.name.startswith("manifest.")}


def entry_path(number: int) -> str:
    return f"{CACHE_DIR}/{number:040X}"


class CancellingFS(PartitionFS):
    """Open partition (1 by default) of an EWF image that cancels the run after some reads."""

    def __init__(
        self, root: Path, cancel_after_reads: int, unreadable=(), partition_index: int = 1,
    ) -> None:
        super().__init__(root, partition_index, EWF_PATHS)
        self.cancel = threading.Event()
        self._cancel_after_reads = cancel_after_reads
        self._unreadable = {path.lstrip("/") for path in unreadable}
        self._lock = threading.Lock()

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        with self._lock:
            chunks = super().open_for_stream(path, chunk_size)
            if len(self.read_paths) >= self._cancel_after_reads:
                self.cancel.set()
        if path.lstrip("/") in self._unreadable:
            raise OSError("read error")
        return chunks


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def output_dir(case_context):
    evidence_dir = case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent
    return evidence_dir / "cache_firefox"


def add_entries(
    root: Path, conn, evidence_id: int, count: int, partition_index: int = 1,
) -> list[str]:
    """``count`` cache files with different content on a partition, with inodes."""
    paths = []
    for number in range(1, count + 1):
        path = entry_path(number)
        write_file(root, path.lstrip("/"), f"cache entry {number}".encode())
        add_to_file_list(conn, evidence_id, path, partition_index, inode=str(1000 + number))
        paths.append(path)
    return paths


def use_strategy(monkeypatch, strategy) -> None:
    monkeypatch.setattr(
        CacheFirefoxExtractor, "_select_strategy",
        lambda self, evidence_fs, files, worker_count: strategy,
    )


def run_with_timeout(target):
    """Run ``target`` in a thread; fail if it does not end in time."""
    result = {}

    def runner():
        try:
            result["value"] = target()
        except BaseException as exc:  # pragma: no cover - reported below
            result["error"] = exc

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    thread.join(RUN_TIMEOUT)
    assert not thread.is_alive(), "the run did not end after the cancel"
    if "error" in result:
        raise result["error"]
    return result["value"]


def run(evidence_fs, output_dir, case_context, cancel: threading.Event, worker_count=2):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
    }
    callbacks = Mock()
    callbacks.is_cancelled = Mock(side_effect=cancel.is_set)
    # The worker count is a constant of the extractor, no option (#162)
    with patch.object(cache_extractor, "DEFAULT_WORKERS", worker_count):
        ok = run_with_timeout(
            lambda: CacheFirefoxExtractor().run_extraction(evidence_fs, output_dir, config, callbacks)
        )
    return ok, callbacks


def assert_cancelled_run(ok, output_dir, collector, total: int, partition_index: int = 1) -> dict:
    """The checks every cancelled copy must pass; returns the partial manifest."""
    run_dir = output_dir / RUN_ID
    assert ok is False
    assert not (run_dir / "manifest.json").exists()
    partial = json.loads((run_dir / "manifest.partial.json").read_text())
    assert partial["status"] == "cancelled"
    assert partial["partial"] is True

    copied = [entry for entry in partial["files"] if entry["success"]]
    assert 0 < len(copied) < total
    assert partial["notes"][-1] == (
        f"Extraction cancelled: {len(copied)} of {total} cache file(s) copied before the cancel"
    )
    # Every file written to the run folder has its entry, with its hash
    on_disk = copied_files(run_dir)
    assert on_disk == {entry["extracted_path"] for entry in copied}
    for entry in copied:
        assert entry["sha256"]
        assert entry["partition_index"] == partition_index

    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.kwargs["status"] == "cancelled"

    # Not reused by Run All and Run Extraction, not ingested (#96)
    extractor = CacheFirefoxExtractor()
    assert has_reusable_output(extractor, output_dir) is False
    can_ingest, _reason = extractor.can_run_ingestion(output_dir)
    assert can_ingest is False
    return partial


class TestCancelDuringCopy:
    def test_sequential(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        root = tmp_path / "partition1"
        add_entries(root, evidence_db, case_context.evidence_id, 5)
        evidence_fs = CancellingFS(root, cancel_after_reads=2)
        use_strategy(monkeypatch, SequentialExtractionStrategy())

        ok, callbacks = run(evidence_fs, output_dir, case_context, evidence_fs.cancel)

        partial = assert_cancelled_run(ok, output_dir, collector, total=5)
        # The sequential strategy stops before the next file
        assert len(partial["files"]) == 2
        assert len(evidence_fs.read_paths) == 2
        warnings = [c.args[0] for c in callbacks.on_log.call_args_list
                    if c.kwargs.get("level") == "warning"]
        assert partial["notes"][-1] in warnings

    def test_concurrent(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        """More files than the work queue holds: the feeder must not block either."""
        total = WORK_QUEUE_SIZE + 50
        root = tmp_path / "partition1"
        add_entries(root, evidence_db, case_context.evidence_id, total)
        evidence_fs = CancellingFS(root, cancel_after_reads=3)
        use_strategy(monkeypatch, ConcurrentExtractionStrategy(max_workers=4))
        # Every worker reads through the open filesystem
        monkeypatch.setattr(
            ConcurrentExtractionStrategy, "_open_worker_fs",
            lambda self, evidence_fs: (evidence_fs, False),
        )

        ok, _callbacks = run(evidence_fs, output_dir, case_context, evidence_fs.cancel, worker_count=4)

        partial = assert_cancelled_run(ok, output_dir, collector, total=total)
        # Files taken from the queue after the cancel are not read
        assert len(evidence_fs.read_paths) < total
        assert len(partial["files"]) == len(evidence_fs.read_paths)

    def test_icat(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        """
        One icat process at a time; run 2 cancels. A run started after the
        cancel waits until the strategy records an entry after the cancel,
        which it does only after it dropped the queued runs.
        """
        root = tmp_path / "partition1"
        add_entries(root, evidence_db, case_context.evidence_id, 20)
        cancel = threading.Event()
        release = threading.Event()
        runs = []
        monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
        monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: f"/usr/bin/{name}")
        # No real icat -V in tests (#120)
        monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: "The Sleuth Kit ver 4.12.1")
        monkeypatch.setattr(
            "core.evidence_fs.list_ewf_partitions",
            lambda ewf_paths: [{"index": 1, "offset": PARTITION_1_SECTORS * 512}],
        )

        class Writer(ManifestWriter):
            def append(self, entry: dict) -> None:
                super().append(entry)
                if cancel.is_set():
                    release.set()

        monkeypatch.setattr(cache_extractor, "ManifestWriter", Writer)

        def fake_icat(self, e01_path, inode, output_path, offset=0):
            runs.append(str(inode))
            if len(runs) == 2:
                cancel.set()
            elif len(runs) > 2:
                assert release.wait(RUN_TIMEOUT)
            output_path.write_bytes(f"inode {inode}".encode())
            return IcatResult(
                success=True, output_path=output_path, file_size=output_path.stat().st_size
            )

        monkeypatch.setattr(IcatExtractionStrategy, "_run_icat_single", fake_icat)
        evidence_fs = PartitionFS(root, 1, EWF_PATHS)

        ok, _callbacks = run(evidence_fs, output_dir, case_context, cancel, worker_count=1)

        partial = assert_cancelled_run(ok, output_dir, collector, total=20)
        # At most the run that was running when the cancel was seen follows it
        assert 2 <= len(runs) <= 3
        # Every icat run that wrote a file is recorded, no file is read otherwise
        assert sorted(str(e["inode"]) for e in partial["files"]) == sorted(runs)
        assert evidence_fs.read_paths == []

    def test_skipped_and_failed_files_are_kept(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        """The cancelled manifest keeps the notes and lists of skipped and failed files.

        Partition 2 cannot be opened and is read before the open partition 3,
        so its files are skipped before the cancel (#92).
        """
        root = tmp_path / "partition3"
        paths = add_entries(root, evidence_db, case_context.evidence_id, 5, partition_index=3)
        other_partition = entry_path(99)
        add_to_file_list(evidence_db, case_context.evidence_id, other_partition, 2, inode="2099")

        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            raise RuntimeError("bad superblock")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        # The first file cannot be read
        evidence_fs = CancellingFS(
            root, cancel_after_reads=3, unreadable=[paths[0]], partition_index=3,
        )
        use_strategy(monkeypatch, SequentialExtractionStrategy())

        ok, _callbacks = run(evidence_fs, output_dir, case_context, evidence_fs.cancel)

        partial = assert_cancelled_run(ok, output_dir, collector, total=5, partition_index=3)
        assert [e["success"] for e in partial["files"]] == [False, True, True]
        assert partial["files"][0]["source_path"] == paths[0].lstrip("/")
        [skipped] = partial["skipped_files"]
        assert skipped["partition_index"] == 2
        assert skipped["logical_path"] == other_partition.lstrip("/")
        assert skipped["reason"] == (
            "the partition could not be opened (RuntimeError: bad superblock)"
        )
        assert len(partial["notes"]) == 3
        assert "partition 2" in partial["notes"][0]
        assert partial["notes"][1] == (
            "Failed to copy 1 cache file(s); their entries under files give the error"
        )
        collector.report_failed.assert_called_once()
        assert collector.report_failed.call_args.kwargs == {"files": 1}

    def test_earlier_complete_run_stays_the_last_run(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        """The cancelled run does not hide the complete run before it, nor replace it."""
        earlier = output_dir / EARLIER_RUN_ID
        earlier.mkdir(parents=True)
        (earlier / "manifest.json").write_text(json.dumps(
            {"run_id": EARLIER_RUN_ID, "status": "ok", "files": []}
        ))
        root = tmp_path / "partition1"
        add_entries(root, evidence_db, case_context.evidence_id, 5)
        evidence_fs = CancellingFS(root, cancel_after_reads=2)
        use_strategy(monkeypatch, SequentialExtractionStrategy())

        ok, _callbacks = run(evidence_fs, output_dir, case_context, evidence_fs.cancel)

        assert ok is False
        assert last_run_manifest(output_dir) == earlier / "manifest.json"
        assert CacheIngestionHandler(
            extractor_name="cache_firefox", extractor_version="test",
        )._find_latest_manifest(output_dir) == earlier / "manifest.json"

    def test_without_cancel_the_run_is_ok(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        """Control: the same run without a cancel ends ok."""
        root = tmp_path / "partition1"
        add_entries(root, evidence_db, case_context.evidence_id, 5)
        evidence_fs = PartitionFS(root, 1, EWF_PATHS)
        use_strategy(monkeypatch, SequentialExtractionStrategy())

        ok, _callbacks = run(evidence_fs, output_dir, case_context, threading.Event())

        assert ok is True
        manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
        assert manifest["status"] == "ok"
        assert len(manifest["files"]) == 5
        assert collector.finish_run.call_args.kwargs["status"] == "success"


def strategy_context(output_dir: Path, evidence_fs, is_cancelled, manifest_writer=None):
    if manifest_writer is None:
        manifest_writer = ManifestWriter(output_dir, RUN_ID)
        manifest_writer.begin()
    return ExtractionContext(
        evidence_fs=evidence_fs,
        output_dir=output_dir,
        run_id=RUN_ID,
        manifest_writer=manifest_writer,
        is_cancelled_callback=is_cancelled,
        compute_hash=True,
    )


class TestConcurrentStrategyCancel:
    def test_cancel_before_the_start_ends_without_reading(self, tmp_path, monkeypatch):
        """A full queue and workers that stopped used to hang the run."""
        total = WORK_QUEUE_SIZE + 10
        root = tmp_path / "partition1"
        files = []
        for number in range(1, total + 1):
            path = entry_path(number)
            write_file(root, path.lstrip("/"), f"cache entry {number}".encode())
            files.append(DiscoveredFile(path=path.lstrip("/"), partition_index=1))
        evidence_fs = PartitionFS(root, 1, EWF_PATHS)
        monkeypatch.setattr(
            ConcurrentExtractionStrategy, "_open_worker_fs",
            lambda self, evidence_fs: (evidence_fs, False),
        )
        out = tmp_path / "out"
        out.mkdir()
        context = strategy_context(out, evidence_fs, lambda: True)

        result = run_with_timeout(
            lambda: ConcurrentExtractionStrategy(max_workers=4).run(files, context)
        )

        assert result == (0, 0)
        assert evidence_fs.read_paths == []
        assert context.manifest_writer.total_entries == 0


class ReleasingManifestWriter(ManifestWriter):
    """Manifest writer that sets an event when it records an entry."""

    def __init__(self, output_dir: Path, release: threading.Event) -> None:
        super().__init__(output_dir, RUN_ID)
        self._release = release

    def append(self, entry: dict) -> None:
        super().append(entry)
        self._release.set()


class TestIcatStrategyCancel:
    def test_queued_runs_are_dropped_and_running_ones_recorded(self, tmp_path):
        """
        One icat process at a time. Run 1 cancels; run 2 is running then and
        waits until run 1 is recorded, so that runs 3 to 5 are still queued
        when the cancel is seen. Before #117 run 1 was not recorded and runs
        3 to 5 were run.
        """
        total = 5
        files = [
            DiscoveredFile(path=entry_path(n).lstrip("/"), partition_index=1, inode=100 + n)
            for n in range(1, total + 1)
        ]
        out = tmp_path / "out"
        out.mkdir()
        cancel = threading.Event()
        submitted = threading.Event()
        release = threading.Event()
        checks = []

        def is_cancelled():
            # The submission loop checks once per file before submitting it
            checks.append(None)
            if len(checks) == total:
                submitted.set()
            return cancel.is_set()

        writer = ReleasingManifestWriter(out, release)
        writer.begin()
        (tmp_path / "partition1").mkdir()
        evidence_fs = PartitionFS(tmp_path / "partition1", 1, EWF_PATHS)
        context = strategy_context(out, evidence_fs, is_cancelled, writer)
        strategy = IcatExtractionStrategy(max_workers=1)
        strategy._icat_path = "/usr/bin/icat"
        strategy._partition_info = {1: PARTITION_1_SECTORS}
        runs = []

        def fake_icat(e01_path, inode, output_path, offset=0):
            runs.append(inode)
            if inode == 101:
                assert submitted.wait(RUN_TIMEOUT)
                cancel.set()
            else:
                assert release.wait(RUN_TIMEOUT)
            output_path.write_bytes(f"inode {inode}".encode())
            return IcatResult(
                success=True, output_path=output_path, file_size=output_path.stat().st_size
            )

        strategy._run_icat_single = fake_icat

        result = run_with_timeout(lambda: strategy.run(files, context))

        assert runs == [101, 102]
        assert result == (2, 0)
        writer.finalize()
        manifest = json.loads((out / "manifest.json").read_text())
        assert sorted(e["inode"] for e in manifest["files"]) == [101, 102]
        on_disk = copied_files(out)
        assert on_disk == {e["extracted_path"] for e in manifest["files"]}
