"""Firefox Cache: the record of copies that did not end cleanly (issue #125).

1. A failed read left an empty or partly written file in the run folder.
   The sequential strategy left an empty file for a file that was not found;
   the concurrent strategy removed the output on no read error, so a read
   that failed part-way left the bytes copied up to the error. The manifest
   entry of such a file has the error and no ``extracted_path``: the file was
   a copy of nothing that no entry points to. Both strategies now remove it
   with ``remove_partial_output``, which the icat strategy uses too.

2. An exception during the copy wrote ``manifest.partial.json`` with
   ``error`` but without the notes, ``skipped_files`` and ``failed_files``
   collected before the copy, and without the exception. They are now
   written as on a cancel (#117).
"""
from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared import listed_file_copy
from extractors._shared.listed_file_copy import remove_partial_output
from extractors._shared.output_reuse import has_reusable_output
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache.manifest import ManifestWriter
from extractors.browser.firefox.cache.strategies import (
    ConcurrentExtractionStrategy,
    IcatExtractionStrategy,
    SequentialExtractionStrategy,
)
from extractors.browser.firefox.cache.strategies import concurrent as concurrent_module
from extractors.browser.firefox.cache.strategies import icat as icat_module
from extractors.browser.firefox.cache.strategies import sequential as sequential_module
from extractors.browser.firefox.cache.strategies.base import (
    DiscoveredFile,
    ExtractionContext,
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
    write_file,
)

RUN_ID = "20260101_000000"
CACHE_DIR = (
    "Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/"
    "cache2/entries"
)
# A readable, B fails after the first chunk, C is listed but missing
ENTRY_A = f"{CACHE_DIR}/{'A' * 40}"
ENTRY_B = f"{CACHE_DIR}/{'B' * 40}"
ENTRY_C = f"{CACHE_DIR}/{'C' * 40}"
CONTENT_A = b"AA"
CONTENT_B = b"B" * 100
# Bytes of B copied before the read fails
B_COPIED = 11
# Sector offset of partition 1 (1 MiB)
PARTITION_1_SECTORS = 2048


def copied_files(run_dir: Path) -> set[str]:
    """Names of the copied files in a run folder: everything but the manifest files."""
    return {p.name for p in run_dir.iterdir() if not p.name.startswith("manifest.")}


class FailingReadFS(PartitionFS):
    """Open partition 1; the read of ENTRY_B (or of ``failing``) fails after its first chunk."""

    def __init__(self, root: Path, partition_index: int, ewf_paths=None, failing=(ENTRY_B,)) -> None:
        super().__init__(root, partition_index, ewf_paths)
        self.failing = set(failing)

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        if path.lstrip("/") not in self.failing:
            return super().open_for_stream(path, chunk_size)
        self.read_paths.append(path)

        def chunks():
            yield CONTENT_B[:B_COPIED]
            raise OSError("read failed")

        return chunks()


def strategy_context(output_dir: Path, evidence_fs) -> ExtractionContext:
    writer = ManifestWriter(output_dir, RUN_ID)
    writer.begin()
    return ExtractionContext(
        evidence_fs=evidence_fs,
        output_dir=output_dir,
        run_id=RUN_ID,
        manifest_writer=writer,
        compute_hash=True,
    )


@pytest.fixture
def evidence(tmp_path):
    """A and B exist on partition 1, C does not."""
    root = tmp_path / "partition1"
    write_file(root, ENTRY_A, CONTENT_A)
    write_file(root, ENTRY_B, CONTENT_B)
    return FailingReadFS(root, 1, EWF_PATHS)


@pytest.fixture
def out(tmp_path):
    path = tmp_path / "out"
    path.mkdir()
    return path


def run_strategy(name: str, evidence_fs, out: Path, monkeypatch, paths=(ENTRY_A, ENTRY_B, ENTRY_C)) -> tuple:
    if name == "sequential":
        strategy = SequentialExtractionStrategy()
    else:
        strategy = ConcurrentExtractionStrategy(max_workers=2)
        # Every worker reads through the open filesystem
        monkeypatch.setattr(
            ConcurrentExtractionStrategy, "_open_worker_fs",
            lambda self, evidence_fs: (evidence_fs, False),
        )
    files = [
        DiscoveredFile(path=path, partition_index=1)
        for path in paths
    ]
    context = strategy_context(out, evidence_fs)
    result = strategy.run(files, context)
    context.manifest_writer.finalize()
    manifest = json.loads((out / "manifest.json").read_text())
    entries = {e["source_path"]: e for e in manifest["files"]}
    return result, entries


STRATEGIES = ["sequential", "concurrent"]


class TestFailedReadLeavesNoFile:
    @pytest.mark.parametrize("name", STRATEGIES)
    def test_missing_file_and_read_failing_part_way(self, name, evidence, out, monkeypatch):
        result, entries = run_strategy(name, evidence, out, monkeypatch)

        assert result == (1, 2)
        # Before: sequential left C (0 bytes), concurrent B (11 bytes) and C
        assert copied_files(out) == {Path(ENTRY_A).name}
        for path in (ENTRY_B, ENTRY_C):
            entry = entries[path]
            assert entry["success"] is False
            assert entry["error"]
            assert "extracted_path" not in entry
            assert entry["partition_index"] == 1
        assert "read failed" in entries[ENTRY_B]["error"]

    @pytest.mark.parametrize("name", STRATEGIES)
    def test_copied_file_is_unchanged(self, name, evidence, out, monkeypatch):
        _result, entries = run_strategy(name, evidence, out, monkeypatch)

        entry = entries[ENTRY_A]
        assert entry["success"] is True
        assert (out / entry["extracted_path"]).read_bytes() == CONTENT_A
        assert entry["size_bytes"] == len(CONTENT_A)
        assert entry["sha256"] == hashlib.sha256(CONTENT_A).hexdigest()
        assert entry["md5"] == hashlib.md5(CONTENT_A).hexdigest()
        assert entry["partition_index"] == 1
        assert entry["logical_path"] == ENTRY_A

    @pytest.mark.parametrize("name", STRATEGIES)
    def test_error_after_the_copy_leaves_no_file(self, name, evidence, out, monkeypatch):
        """
        An error after the copy also gives an entry without extracted_path.
        A file with the same content is still copied.
        """
        module = sequential_module if name == "sequential" else concurrent_module
        same_as_a = f"{CACHE_DIR}/{'D' * 40}"
        write_file(evidence.root, same_as_a, CONTENT_A)

        def failing_profile(path):
            if path == ENTRY_A:
                raise ValueError("profile failed")
            return None

        monkeypatch.setattr(module, "extract_profile_from_path", failing_profile)

        result, entries = run_strategy(
            name, evidence, out, monkeypatch, paths=(ENTRY_A, ENTRY_B, ENTRY_C, same_as_a),
        )

        assert result == (1, 3)
        assert copied_files(out) == {Path(same_as_a).name}
        assert entries[ENTRY_A]["error"] == "profile failed"
        assert "extracted_path" not in entries[ENTRY_A]
        assert entries[same_as_a]["success"] is True

    @pytest.mark.parametrize("name", STRATEGIES)
    @pytest.mark.parametrize("readable", [True, False])
    def test_name_of_a_run_folder_file_is_not_used(self, name, readable, evidence, out, monkeypatch):
        """
        A cache file named like the manifest part file of the run gets
        another name; a failed read of it does not remove the part file.
        """
        named_like_part = f"{CACHE_DIR}/manifest.part-0001.jsonl"
        write_file(evidence.root, named_like_part, b"cache entry")
        if not readable:
            evidence.failing.add(named_like_part)

        result, entries = run_strategy(
            name, evidence, out, monkeypatch, paths=(ENTRY_A, named_like_part),
        )

        assert result == ((2, 0) if readable else (1, 1))
        # Every entry reached the manifest through the part file
        assert set(entries) == {ENTRY_A, named_like_part}
        entry = entries[named_like_part]
        if readable:
            assert entry["extracted_path"] == "manifest.part-0001.jsonl_1"
            assert (out / entry["extracted_path"]).read_bytes() == b"cache entry"
        else:
            assert "extracted_path" not in entry
            assert not (out / "manifest.part-0001.jsonl_1").exists()


    @pytest.mark.parametrize("name", STRATEGIES)
    @pytest.mark.parametrize("own_name", [
        "manifest.json", "manifest.partial.json", "manifest.part-0002.jsonl", "carved_images",
    ])
    def test_name_the_run_writes_later_is_not_used(self, name, own_name, evidence, out, monkeypatch):
        """
        A cache file named like a file the run writes after the copy (the
        manifest, a further part file, the folder of the carved images):
        the copy used to get that name, and the manifest then replaced it.
        """
        named_like_own = f"{CACHE_DIR}/{own_name}"
        write_file(evidence.root, named_like_own, b"cache entry")

        result, entries = run_strategy(
            name, evidence, out, monkeypatch, paths=(ENTRY_A, named_like_own),
        )

        assert result == (2, 0)
        assert set(entries) == {ENTRY_A, named_like_own}
        entry = entries[named_like_own]
        assert entry["extracted_path"] == f"{own_name}_1"
        assert (out / entry["extracted_path"]).read_bytes() == b"cache entry"
        assert entry["sha256"] == hashlib.sha256(b"cache entry").hexdigest()
        # The manifest of the run is the manifest, not the copy
        assert json.loads((out / "manifest.json").read_text())["files"]


class TestRemovePartialOutput:
    def test_removes_the_file(self, tmp_path):
        path = tmp_path / "partial"
        path.write_bytes(b"x")
        assert remove_partial_output(path) is True
        assert not path.exists()

    def test_missing_file_is_ignored(self, tmp_path):
        assert remove_partial_output(tmp_path / "missing") is True

    def test_failed_removal_is_logged_not_raised(self, tmp_path, monkeypatch):
        logger = Mock()
        # The helper is shared since #135 and logs under its own module
        monkeypatch.setattr(listed_file_copy, "LOGGER", logger)
        # Removing a directory as a file fails with an OSError
        directory = tmp_path / "directory"
        directory.mkdir()

        assert remove_partial_output(directory) is False

        assert directory.exists()
        logger.warning.assert_called_once()
        assert logger.warning.call_args.args[1] == str(directory)


class TestIcatFailureLeavesNoFile:
    """icat uses the same helper (regression for the switch to it)."""

    @pytest.mark.parametrize("failure", ["exit_code", "timeout"])
    def test_partial_output_removed(self, failure, tmp_path, monkeypatch):
        def fake_run(cmd, stdout, stderr, timeout, env):
            stdout.write(b"partial")
            stdout.flush()
            if failure == "timeout":
                raise subprocess.TimeoutExpired(cmd, timeout)
            return subprocess.CompletedProcess(cmd, 1, stderr=b"icat: read error")

        monkeypatch.setattr(icat_module.subprocess, "run", fake_run)
        strategy = IcatExtractionStrategy(max_workers=1)
        strategy._icat_path = "/usr/bin/icat"
        output_path = tmp_path / "entry"

        result = strategy._run_icat_single("/image.E01", 1001, output_path)

        assert result.success is False
        assert not output_path.exists()


# ---------------------------------------------------------------------------
# An exception during the copy
# ---------------------------------------------------------------------------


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


def raising_run(self, files, context):
    """A strategy that records one file, then fails."""
    context.manifest_writer.append(
        {"source_path": files[0].path, "success": False, "error": "first"}
    )
    raise RuntimeError("disk gone")


def run_extraction(evidence_fs, output_dir, case_context):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
        "hash_mode": "extraction",
    }
    callbacks = mock_callbacks()
    ok = CacheFirefoxExtractor().run_extraction(evidence_fs, output_dir, config, callbacks)
    return ok, callbacks


def assert_error_run(ok, output_dir, collector) -> dict:
    """The checks every run with an exception must pass; returns the partial manifest."""
    run_dir = output_dir / RUN_ID
    assert ok is False
    assert not (run_dir / "manifest.json").exists()
    partial = json.loads((run_dir / "manifest.partial.json").read_text())
    assert partial["status"] == "error"
    assert partial["partial"] is True
    assert partial["notes"][-1] == "Extraction failed: RuntimeError: disk gone"
    # The entry written before the exception is kept
    assert [e["error"] for e in partial["files"]] == ["first"]
    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.kwargs["status"] == "error"
    assert has_reusable_output(CacheFirefoxExtractor(), output_dir) is False
    return partial


class TestExceptionDuringCopy:
    def test_skipped_partition_is_kept(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        """
        Sequential: partition 2 cannot be opened and is skipped; the copy of
        the open partition 3, read after it (#92), fails.
        """
        root = tmp_path / "partition3"
        for path in (ENTRY_A, ENTRY_B):
            write_file(root, path, b"entry")
            add_to_file_list(evidence_db, case_context.evidence_id, "/" + path, 3)
        add_to_file_list(evidence_db, case_context.evidence_id, "/" + ENTRY_C, 2)

        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            raise RuntimeError("bad superblock")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        monkeypatch.setattr(
            CacheFirefoxExtractor, "_select_strategy",
            lambda self, evidence_fs, files, worker_count: SequentialExtractionStrategy(),
        )
        monkeypatch.setattr(SequentialExtractionStrategy, "run", raising_run)

        ok, callbacks = run_extraction(
            PartitionFS(root, 3, EWF_PATHS), output_dir, case_context
        )

        partial = assert_error_run(ok, output_dir, collector)
        reason = "the partition could not be opened (RuntimeError: bad superblock)"
        assert partial["skipped_files"] == [{
            "logical_path": ENTRY_C,
            "partition_index": 2,
            "reason": reason,
        }]
        assert partial["notes"] == [
            f"Skipped 1 cache file(s) on partition 2: {reason}",
            "Extraction failed: RuntimeError: disk gone",
        ]
        assert "failed_files" not in partial
        # The run log keeps its error line
        errors = [c.args[0] for c in callbacks.on_log.call_args_list
                  if c.kwargs.get("level") == "error"]
        assert "Extraction error: disk gone" in errors

    def test_skipped_and_failed_files_are_kept(
        self, tmp_path, output_dir, case_context, evidence_db, collector, monkeypatch,
    ):
        """
        icat: partition 3 has no known offset and is skipped before the copy.
        A file of partition 2 without an inode is read by path after the
        icat copy (#92); the exception comes first, so it is not read.
        """
        monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
        monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: f"/usr/bin/{name}")
        # No real icat -V in tests (#120)
        monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: "The Sleuth Kit ver 4.12.1")
        monkeypatch.setattr(
            "core.evidence_fs.list_ewf_partitions",
            lambda ewf_paths: [
                {"index": 1, "offset": PARTITION_1_SECTORS * 512},
                {"index": 2, "offset": 4096 * 512},
            ],
        )
        monkeypatch.setattr(IcatExtractionStrategy, "run", raising_run)
        root = tmp_path / "partition1"
        for number in range(5):
            path = f"/{CACHE_DIR}/{number:040d}"
            write_file(root, path.lstrip("/"), f"entry {number}".encode())
            add_to_file_list(evidence_db, case_context.evidence_id, path, 1, inode=str(500 + number))
        on_partition_3 = f"/{CACHE_DIR}/{'3' * 40}"
        add_to_file_list(evidence_db, case_context.evidence_id, on_partition_3, 3, inode="900")
        without_inode = "/" + ENTRY_C
        add_to_file_list(evidence_db, case_context.evidence_id, without_inode, 2)
        evidence_fs = PartitionFS(root, 1, EWF_PATHS)

        ok, _callbacks = run_extraction(evidence_fs, output_dir, case_context)

        partial = assert_error_run(ok, output_dir, collector)
        assert partial["skipped_files"] == [{
            "logical_path": on_partition_3.lstrip("/"),
            "partition_index": 3,
            "reason": UNKNOWN_OFFSET_REASON,
        }]
        assert "failed_files" not in partial
        assert partial["notes"][:-1] == [
            f"Skipped 1 cache file(s) on partition 3: {UNKNOWN_OFFSET_REASON}",
        ]
        assert evidence_fs.read_paths == []
