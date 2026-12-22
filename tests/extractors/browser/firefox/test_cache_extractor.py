"""Firefox Cache extractor: manifest, discovery, strategies, helpers and ingestion.

Ported from ``tests/gui/extractors/cache/test_cache_firefox_extractor.py``
(issue #80), which tested the extractor before it was split into
``manifest.py``, ``strategies/`` and ``ingestion.py``. The extractor has no
config widget since #162: a run always hashes at extraction.

What is tested elsewhere and not repeated here:

- Reading the files of several partitions, with and without icat, and files
  without an inode (#111): ``test_cache_partitions.py``.
- No file list, or a file list that cannot be read (#91, #97):
  ``test_cache_file_list_errors.py``.
- ``DiscoveredFile``, ``classify_cache_path`` and
  ``get_cache_discovery_patterns``:
  ``tests/extractors/cache/test_cache_firefox_extraction.py``.
"""
from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_marks import REALLOC_METADATA
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache import manifest as manifest_module
from extractors.browser.firefox.cache.manifest import PART_FILE_MAX_ENTRIES, ManifestWriter
from extractors.browser.firefox.cache.strategies import (
    ConcurrentExtractionStrategy,
    IcatExtractionStrategy,
    SequentialExtractionStrategy,
    icat_available,
)
from extractors.browser.firefox.cache.strategies import icat as icat_module
from extractors.browser.firefox.cache.strategies.base import (
    DiscoveredFile,
    ExtractionContext,
    compute_file_hashes,
    extract_profile_from_path,
    stream_copy_with_hash_from_iterator,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

RUN_ID = "20260101_000000"
PROFILE = "abc123.default-release"
CACHE2 = f"/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/{PROFILE}/cache2"
ENTRY_A = f"{CACHE2}/entries/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
ENTRY_B = f"{CACHE2}/entries/BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


# ---------------------------------------------------------------------------
# Manifest writer
# ---------------------------------------------------------------------------


class TestManifestWriter:
    """Entries go to JSONL part files, which finalize() merges into manifest.json."""

    def test_entries_are_written_to_the_first_part_file(self, tmp_path):
        writer = ManifestWriter(tmp_path, RUN_ID)
        writer.begin()

        writer.append({"source_path": "file1", "size_bytes": 100})
        writer.append_batch([{"source_path": "file2"}, {"source_path": "file3"}])
        writer._close_current_part_file()

        part = tmp_path / "manifest.part-0001.jsonl"
        assert [e["source_path"] for e in read_jsonl(part)] == ["file1", "file2", "file3"]
        assert writer.total_entries == 3

    def test_part_file_rotates_after_max_entries(self, tmp_path):
        """A part file holds 10000 entries; the next entry goes to the next part file."""
        assert PART_FILE_MAX_ENTRIES == 10000
        writer = ManifestWriter(tmp_path, RUN_ID)
        writer.begin()

        writer.append_batch([{"source_path": f"file{i}"} for i in range(PART_FILE_MAX_ENTRIES + 1)])
        writer._close_current_part_file()

        assert len(read_jsonl(tmp_path / "manifest.part-0001.jsonl")) == PART_FILE_MAX_ENTRIES
        assert read_jsonl(tmp_path / "manifest.part-0002.jsonl") == [
            {"source_path": f"file{PART_FILE_MAX_ENTRIES}"}
        ]
        assert writer.total_entries == PART_FILE_MAX_ENTRIES + 1

    def test_finalize_merges_part_files_in_order_and_removes_them(self, tmp_path, monkeypatch):
        monkeypatch.setattr(manifest_module, "PART_FILE_MAX_ENTRIES", 2)
        writer = ManifestWriter(tmp_path, RUN_ID)
        writer.begin()
        writer.append_batch([{"source_path": name} for name in ("a", "b", "c", "d", "e")])

        manifest_path = writer.finalize({"status": "ok", "total_extracted": 5})

        assert manifest_path == tmp_path / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        assert [e["source_path"] for e in manifest["files"]] == ["a", "b", "c", "d", "e"]
        assert manifest["entry_count"] == 5
        assert manifest["status"] == "ok"
        assert manifest["total_extracted"] == 5
        assert list(tmp_path.glob("manifest.part-*.jsonl")) == []

    def test_finalize_writes_run_id_and_extractor_version(self, tmp_path):
        writer = ManifestWriter(tmp_path, "custom_run_id_12345", extractor_version="9.8.7")
        writer.begin()
        writer.append({"source_path": "a"})

        manifest = json.loads(writer.finalize().read_text())

        assert manifest["extractor"] == "cache_firefox"
        assert manifest["run_id"] == "custom_run_id_12345"
        assert manifest["extractor_version"] == "9.8.7"

    def test_finalize_without_entries_writes_an_empty_file_list(self, tmp_path):
        writer = ManifestWriter(tmp_path, RUN_ID)
        writer.begin()

        manifest = json.loads(writer.finalize().read_text())

        assert manifest["files"] == []
        assert manifest["entry_count"] == 0

    def test_finalize_reads_part_files_in_number_order(self, tmp_path):
        """Part files are merged by their number, not in the order the folder lists them."""
        (tmp_path / "manifest.part-0003.jsonl").write_text('{"source_path": "c"}\n')
        (tmp_path / "manifest.part-0001.jsonl").write_text('{"source_path": "a"}\n')
        (tmp_path / "manifest.part-0002.jsonl").write_text('{"source_path": "b"}\n')

        manifest = json.loads(ManifestWriter(tmp_path, RUN_ID).finalize().read_text())

        assert [e["source_path"] for e in manifest["files"]] == ["a", "b", "c"]

    def test_finalize_skips_lines_that_are_not_json(self, tmp_path):
        (tmp_path / "manifest.part-0001.jsonl").write_text(
            '{"source_path": "good1"}\n'
            "this is not valid json\n"
            '{"source_path": "good2"}\n'
            '{"incomplete": \n'
            '{"source_path": "good3"}\n'
        )

        manifest = json.loads(ManifestWriter(tmp_path, RUN_ID).finalize().read_text())

        assert [e["source_path"] for e in manifest["files"]] == ["good1", "good2", "good3"]

    def test_write_partial_writes_manifest_partial_and_not_manifest(self, tmp_path):
        """A cancelled run does not write manifest.json: it is not taken for a finished run."""
        writer = ManifestWriter(tmp_path, RUN_ID)
        writer.begin()
        writer.append_batch([{"source_path": "a"}, {"source_path": "b"}])

        path = writer.write_partial("cancelled")

        assert path == tmp_path / "manifest.partial.json"
        assert not (tmp_path / "manifest.json").exists()
        partial = json.loads(path.read_text())
        assert partial["status"] == "cancelled"
        assert partial["partial"] is True
        assert partial["run_id"] == RUN_ID
        assert [e["source_path"] for e in partial["files"]] == ["a", "b"]
        assert partial["entry_count"] == 2
        assert "notes" not in partial

    def test_write_partial_records_why_the_run_ended(self, tmp_path):
        writer = ManifestWriter(tmp_path, RUN_ID)
        writer.begin()

        partial = json.loads(writer.write_partial("error", notes=["no file list"]).read_text())

        assert partial["status"] == "error"
        assert partial["notes"] == ["no file list"]
        assert partial["files"] == []


# ---------------------------------------------------------------------------
# Discovery from the file list
# ---------------------------------------------------------------------------


def add_rows(conn, evidence_id, rows) -> None:
    """Add (path, partition, inode, deleted) rows to the file list."""
    for path, partition_index, inode, deleted in rows:
        add_to_file_list(conn, evidence_id, path, partition_index, inode=inode)
        if deleted:
            conn.execute("UPDATE file_list SET deleted = 1 WHERE file_path = ?", (path,))
    conn.commit()


def discover(evidence_db, evidence_id, callbacks=None):
    return CacheFirefoxExtractor()._discover_from_file_list(
        evidence_db, evidence_id, callbacks or mock_callbacks()
    )


class TestDiscoverFromFileList:
    def test_finds_cache_files_and_gives_their_artifact_type(self, case_context, evidence_db):
        add_rows(evidence_db, case_context.evidence_id, [
            (ENTRY_A, 1, None, 0),
            (ENTRY_B, 1, None, 0),
            (f"{CACHE2}/doomed/CCCCCCCC", 1, None, 0),
            (f"{CACHE2}/index", 1, None, 0),
            ("/Users/alice/Documents/file.txt", 1, None, 0),
        ])

        files, cancelled = discover(evidence_db, case_context.evidence_id)

        assert cancelled is False
        assert sorted((f.path, f.artifact_type) for f in files) == sorted([
            (ENTRY_A.lstrip("/"), "cache_firefox"),
            (ENTRY_B.lstrip("/"), "cache_firefox"),
            (f"{CACHE2}/doomed/CCCCCCCC".lstrip("/"), "cache_doomed"),
            (f"{CACHE2}/index".lstrip("/"), "cache_index"),
        ])

    def test_leading_slash_is_stripped(self, case_context, evidence_db):
        add_rows(evidence_db, case_context.evidence_id, [(ENTRY_A, 1, None, 0)])

        [found], _ = discover(evidence_db, case_context.evidence_id)

        assert found.path == ENTRY_A[1:]

    def test_deleted_files_are_discovered_as_deleted(self, case_context, evidence_db):
        """
        Deleted rows are found too (#121): run_extraction decides which of
        them icat reads. The file carries the deleted flag, the realloc marker
        of the File List and the file list size.
        """
        entry_c = f"{CACHE2}/entries/{'C' * 40}"
        add_rows(evidence_db, case_context.evidence_id, [
            (ENTRY_A, 1, "101", 0),
            (ENTRY_B, 1, "102", 1),
            (entry_c, 1, "103", 1),
        ])
        evidence_db.execute(
            "UPDATE file_list SET size_bytes = 4096 WHERE file_path = ?", (ENTRY_B,)
        )
        evidence_db.execute(
            "UPDATE file_list SET size_bytes = 0, metadata = ? WHERE file_path = ?",
            (REALLOC_METADATA, entry_c),
        )
        evidence_db.commit()

        files, _ = discover(evidence_db, case_context.evidence_id)

        found = {f.path: f for f in files}
        assert set(found) == {p.lstrip("/") for p in (ENTRY_A, ENTRY_B, entry_c)}
        live = found[ENTRY_A.lstrip("/")]
        assert (live.deleted, live.realloc, live.size_bytes) == (False, False, None)
        deleted = found[ENTRY_B.lstrip("/")]
        assert (deleted.deleted, deleted.realloc, deleted.size_bytes) == (True, False, 4096)
        assert deleted.inode == 102
        reallocated = found[entry_c.lstrip("/")]
        assert (reallocated.deleted, reallocated.realloc, reallocated.size_bytes) == (True, True, 0)

    def test_old_deleted_marker_and_file_name_attribute_rows_are_left_out(
        self, case_context, evidence_db,
    ):
        """
        A path that still ends in SleuthKit's " (deleted)" comes from a file
        list of an old import (the File List strips the marker and sets the
        deleted flag); it is not a cache file path. "($FILE_NAME)" rows are
        no cache files either.
        """
        add_rows(evidence_db, case_context.evidence_id, [
            (ENTRY_A, 1, "101", 0),
            (f"{ENTRY_A} ($FILE_NAME)", 1, "102", 0),
            (f"/Windows.old{ENTRY_B} (deleted)", 1, "103", 0),
            (f"{CACHE2}/entries/GGGGGGGG (deleted)", 1, "104", 1),
        ])

        files, _ = discover(evidence_db, case_context.evidence_id)

        assert [f.path for f in files] == [ENTRY_A.lstrip("/")]

    def test_partition_and_inode_are_kept(self, case_context, evidence_db):
        """An NTFS inode gives its MFT record number; a row without inode is kept without one."""
        add_rows(evidence_db, case_context.evidence_id, [
            (ENTRY_A, 2, "292163-128-4", 0),
            (ENTRY_B, 1, None, 0),
            (f"{CACHE2}/entries/CCCCCCCC", 1, "", 0),
        ])

        files, _ = discover(evidence_db, case_context.evidence_id)

        assert sorted((f.path, f.partition_index, f.inode) for f in files) == sorted([
            (ENTRY_A.lstrip("/"), 2, 292163),
            (ENTRY_B.lstrip("/"), 1, None),
            (f"{CACHE2}/entries/CCCCCCCC".lstrip("/"), 1, None),
        ])

    def test_file_list_without_cache_files_finds_nothing(self, case_context, evidence_db):
        files, cancelled = discover(evidence_db, case_context.evidence_id)

        assert files == []
        assert cancelled is False

    def test_cancel_stops_discovery(self, case_context, evidence_db):
        add_rows(evidence_db, case_context.evidence_id, [
            (f"{CACHE2}/entries/{n:040d}", 1, str(1000 + n), 0) for n in range(100)
        ])
        callbacks = mock_callbacks()
        checks = iter([False])
        callbacks.is_cancelled = Mock(side_effect=lambda: next(checks, True))

        files, cancelled = discover(evidence_db, case_context.evidence_id, callbacks)

        assert cancelled is True
        assert len(files) == 1


# ---------------------------------------------------------------------------
# Strategy selection
# ---------------------------------------------------------------------------


def with_inodes(count: int, without: int = 0) -> list[DiscoveredFile]:
    files = [DiscoveredFile(path=f"cache2/entries/{n:040d}", partition_index=1, inode=100 + n)
             for n in range(count)]
    files += [DiscoveredFile(path=f"cache2/entries/X{n:039d}", partition_index=1)
              for n in range(without)]
    return files


@pytest.fixture
def icat_present(monkeypatch):
    def set_present(present: bool) -> None:
        binary = "/usr/bin/icat" if present else None
        monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: binary)
        monkeypatch.setattr(cache_extractor, "icat_available", lambda: present)
    return set_present


class TestSelectStrategy:
    def test_icat_for_an_image_whose_files_have_inodes(self, tmp_path, icat_present):
        icat_present(True)

        strategy = CacheFirefoxExtractor()._select_strategy(
            PartitionFS(tmp_path, 1, EWF_PATHS), with_inodes(9, without=1), 4
        )

        assert isinstance(strategy, IcatExtractionStrategy)

    def test_concurrent_without_icat(self, tmp_path, icat_present):
        icat_present(False)

        strategy = CacheFirefoxExtractor()._select_strategy(
            PartitionFS(tmp_path, 1, EWF_PATHS), with_inodes(10), 4
        )

        assert isinstance(strategy, ConcurrentExtractionStrategy)

    def test_concurrent_when_no_more_than_80_percent_have_inodes(self, tmp_path, icat_present):
        """icat needs inodes for more than 80 % of the files."""
        icat_present(True)

        strategy = CacheFirefoxExtractor()._select_strategy(
            PartitionFS(tmp_path, 1, EWF_PATHS), with_inodes(8, without=2), 4
        )

        assert isinstance(strategy, ConcurrentExtractionStrategy)

    def test_sequential_for_directory_evidence(self, tmp_path, icat_present):
        icat_present(True)

        strategy = CacheFirefoxExtractor()._select_strategy(
            MountedFS(tmp_path), with_inodes(0, without=10), 4
        )

        assert isinstance(strategy, SequentialExtractionStrategy)

    def test_sequential_for_directory_evidence_whose_files_have_inodes(
        self, tmp_path, icat_present,
    ):
        """A folder is never read with icat, even with inodes (#118).

        ``MountedFS.source_path`` is the folder; icat used to run on it as if
        it were an image, and every copy failed.
        """
        icat_present(True)

        strategy = CacheFirefoxExtractor()._select_strategy(
            MountedFS(tmp_path), with_inodes(10), 4
        )

        assert isinstance(strategy, SequentialExtractionStrategy)

    @pytest.mark.parametrize("present", [True, False])
    def test_sequential_for_directory_evidence_named_like_an_image(
        self, tmp_path, icat_present, present,
    ):
        """A folder named ``case.E01`` gets neither icat nor the concurrent
        strategy, which would try to open it as an image (#118)."""
        icat_present(present)
        folder = tmp_path / "case.E01"
        folder.mkdir()

        strategy = CacheFirefoxExtractor()._select_strategy(
            MountedFS(folder), with_inodes(10), 4
        )

        assert isinstance(strategy, SequentialExtractionStrategy)


class TestIcatCanRun:
    """``IcatExtractionStrategy.can_run`` accepts EWF images only (#118)."""

    @staticmethod
    def context(evidence_fs, tmp_path):
        return ExtractionContext(
            evidence_fs=evidence_fs,
            output_dir=tmp_path,
            run_id=RUN_ID,
            manifest_writer=ManifestWriter(tmp_path, RUN_ID),
        )

    def test_image_with_ewf_paths(self, tmp_path, icat_present):
        icat_present(True)

        fs = PartitionFS(tmp_path, 1, EWF_PATHS)
        assert IcatExtractionStrategy().can_run(self.context(fs, tmp_path)) is True

    def test_e01_source_path_without_ewf_paths(self, tmp_path, icat_present):
        """Same rule as ``get_ewf_paths_from_evidence_fs``: an .E01 source path is an image."""
        icat_present(True)
        fs = Mock(spec=["source_path"], source_path=tmp_path / "image.E01")

        assert IcatExtractionStrategy().can_run(self.context(fs, tmp_path)) is True

    def test_directory_evidence(self, tmp_path, icat_present):
        icat_present(True)
        fs = MountedFS(tmp_path)
        assert fs.source_path  # The folder: it alone used to be enough

        assert IcatExtractionStrategy().can_run(self.context(fs, tmp_path)) is False

    def test_directory_evidence_named_like_an_image(self, tmp_path, icat_present):
        """A folder named ``case.E01`` is still a folder."""
        icat_present(True)
        folder = tmp_path / "case.E01"
        folder.mkdir()

        fs = MountedFS(folder)
        assert IcatExtractionStrategy().can_run(self.context(fs, tmp_path)) is False

    def test_image_without_icat(self, tmp_path, icat_present):
        icat_present(False)

        fs = PartitionFS(tmp_path, 1, EWF_PATHS)
        assert IcatExtractionStrategy().can_run(self.context(fs, tmp_path)) is False


# ---------------------------------------------------------------------------
# icat
# ---------------------------------------------------------------------------


class TestIcatAvailable:
    @pytest.mark.parametrize(("binary", "expected"), [("/usr/bin/icat", True), (None, False)])
    def test_follows_the_sleuthkit_lookup(self, monkeypatch, binary, expected):
        monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: binary)

        assert icat_available() is expected


@pytest.fixture
def icat_strategy():
    strategy = IcatExtractionStrategy()
    strategy._icat_path = "/usr/bin/icat"
    return strategy


def fake_subprocess_run(monkeypatch, returncode=0, output=b"", error=b"", raises=None):
    """Replace subprocess.run in the icat strategy: icat writes ``output``, then
    ends with ``returncode`` and ``error`` or raises ``raises``.

    Returns the list of commands run.
    """
    commands = []

    def run(cmd, **kwargs):
        commands.append(cmd)
        kwargs["stdout"].write(output)
        if raises is not None:
            raise raises
        return subprocess.CompletedProcess(cmd, returncode, stderr=error)

    monkeypatch.setattr(icat_module.subprocess, "run", run)
    return commands


class TestRunIcatSingle:
    def test_command_without_offset(self, icat_strategy, tmp_path, monkeypatch):
        commands = fake_subprocess_run(monkeypatch, output=b"cache entry")
        output = tmp_path / "file.bin"

        result = icat_strategy._run_icat_single("/path/to/image.E01", 292163, output)

        assert commands == [["/usr/bin/icat", "/path/to/image.E01", "292163"]]
        assert result.success is True
        assert result.output_path == output
        assert result.file_size == len(b"cache entry")
        assert output.read_bytes() == b"cache entry"

    def test_command_with_partition_offset_in_sectors(self, icat_strategy, tmp_path, monkeypatch):
        commands = fake_subprocess_run(monkeypatch)

        icat_strategy._run_icat_single("/path/to/image.E01", 292163, tmp_path / "f", offset=2048)

        assert commands == [["/usr/bin/icat", "-o", "2048", "/path/to/image.E01", "292163"]]

    def test_failure_gives_the_error_and_removes_the_output(
        self, icat_strategy, tmp_path, monkeypatch,
    ):
        fake_subprocess_run(
            monkeypatch, returncode=1, output=b"partial", error=b"icat: error opening image",
        )
        output = tmp_path / "file.bin"

        result = icat_strategy._run_icat_single("/path/to/image.E01", 292163, output)

        assert result.success is False
        assert result.error == "icat: error opening image"
        assert not output.exists()

    def test_timeout_gives_an_error_and_removes_the_output(
        self, icat_strategy, tmp_path, monkeypatch,
    ):
        fake_subprocess_run(
            monkeypatch, output=b"partial", raises=subprocess.TimeoutExpired("icat", 60),
        )
        output = tmp_path / "file.bin"

        result = icat_strategy._run_icat_single("/path/to/image.E01", 292163, output)

        assert result.success is False
        assert result.error == "timeout"
        assert not output.exists()


class TestPartitionOffsets:
    """Byte offsets from the partition table are converted to sectors (see
    test_cache_partitions.py for runs that use them)."""

    def test_without_partition_table_the_filesystem_at_the_start_is_read_at_offset_zero(
        self, tmp_path, monkeypatch,
    ):
        def fail(ewf_paths):
            raise RuntimeError("no volume system")

        monkeypatch.setattr("core.evidence_fs.list_ewf_partitions", fail)

        offsets = IcatExtractionStrategy().partition_offsets(PartitionFS(tmp_path, 0, EWF_PATHS))

        assert offsets == {0: 0}


# ---------------------------------------------------------------------------
# Copy and hash helpers
# ---------------------------------------------------------------------------


class TestStreamCopyFromIterator:
    def test_copies_and_hashes_the_chunks(self, tmp_path):
        dest = tmp_path / "output.bin"

        size, md5, sha256 = stream_copy_with_hash_from_iterator(
            iter([b"Hello ", b"World", b"!"]), dest
        )

        assert size == 12
        assert dest.read_bytes() == b"Hello World!"
        assert md5 == hashlib.md5(b"Hello World!").hexdigest()
        assert sha256 == hashlib.sha256(b"Hello World!").hexdigest()

    def test_without_hashing(self, tmp_path):
        dest = tmp_path / "output.bin"

        size, md5, sha256 = stream_copy_with_hash_from_iterator(
            iter([b"test data"]), dest, compute_hash=False
        )

        assert (size, md5, sha256) == (9, None, None)
        assert dest.read_bytes() == b"test data"

    def test_empty_input_gives_an_empty_file_with_hashes(self, tmp_path):
        dest = tmp_path / "output.bin"

        size, md5, sha256 = stream_copy_with_hash_from_iterator(iter([]), dest)

        assert size == 0
        assert dest.read_bytes() == b""
        assert md5 == hashlib.md5(b"").hexdigest()
        assert sha256 == hashlib.sha256(b"").hexdigest()

    def test_large_chunks(self, tmp_path):
        dest = tmp_path / "output.bin"
        chunk = b"X" * (1024 * 1024)

        size, _, _ = stream_copy_with_hash_from_iterator(iter([chunk, chunk]), dest)

        assert size == 2 * 1024 * 1024
        assert dest.stat().st_size == 2 * 1024 * 1024


class TestComputeFileHashes:
    def test_md5_and_sha256(self, tmp_path):
        content = b"Hello, World! This is a test file for hashing."
        path = tmp_path / "test.bin"
        path.write_bytes(content)

        assert compute_file_hashes(path) == (
            hashlib.md5(content).hexdigest(),
            hashlib.sha256(content).hexdigest(),
        )

    def test_missing_file_raises(self, tmp_path):
        """The icat strategy records the error in the file's manifest entry."""
        with pytest.raises(OSError):
            compute_file_hashes(tmp_path / "missing.bin")


class TestExtractProfileFromPath:
    @pytest.mark.parametrize(("path", "expected"), [
        ("Users/Alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default/cache2/entries/1F2E3D4C",
         "abc123.default"),
        ("home/user/.mozilla/firefox/xyz789.default-release/cache2/entries/AABBCCDD",
         "xyz789.default-release"),
        ("Users/Alice/Documents/cache2/entries/AABBCCDD", None),
    ])
    def test_profile_folder(self, path, expected):
        assert extract_profile_from_path(path) == expected


# ---------------------------------------------------------------------------
# Extraction run
# ---------------------------------------------------------------------------


class TestRunExtraction:
    def test_manifest_has_run_id_version_and_entry_details(
        self, tmp_path, case_context, evidence_db, collector, monkeypatch,
    ):
        """The manifest carries the run id of the config and the extractor's version."""
        monkeypatch.setattr(
            CacheFirefoxExtractor, "_select_strategy",
            lambda self, evidence_fs, files, worker_count: SequentialExtractionStrategy(),
        )
        root = tmp_path / "partition1"
        write_file(root, ENTRY_A.lstrip("/"), b"cache entry A")
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_A, 1, inode="101")
        output_dir = case_context.manager.evidence_db_path(
            case_context.evidence_id, case_context.evidence_label
        ).parent / "cache_firefox"
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "case_root": case_context.case_dir,
            "case_db_path": case_context.case_db_path,
            "run_id": RUN_ID,
        }
        extractor = CacheFirefoxExtractor()

        ok = extractor.run_extraction(
            PartitionFS(root, 1, EWF_PATHS), output_dir, config, mock_callbacks()
        )

        assert ok is True
        run_dir = output_dir / RUN_ID
        manifest = json.loads((run_dir / "manifest.json").read_text())
        assert manifest["run_id"] == RUN_ID
        assert manifest["extractor_version"] == extractor.metadata.version
        assert manifest["status"] == "ok"
        assert manifest["hash_mode"] == "extraction"
        [entry] = manifest["files"]
        assert entry["source_path"] == ENTRY_A.lstrip("/")
        assert entry["artifact_type"] == "cache_firefox"
        assert entry["md5"] == hashlib.md5(b"cache entry A").hexdigest()
        assert (run_dir / entry["extracted_path"]).read_bytes() == b"cache entry A"
        # The part files were merged and removed
        assert list(run_dir.glob("manifest.part-*")) == []

    @pytest.mark.parametrize("options", [
        {"hash_mode": "ingestion", "worker_count": 1},
        {"hash_mode": "disabled", "worker_count": 16},
    ], ids=["ingestion", "disabled"])
    def test_hash_is_computed_at_extraction_whatever_the_config_says(
        self, options, tmp_path, case_context, evidence_db, collector, monkeypatch,
    ):
        """No option switches the hash off or defers it (#162). The keys of
        the removed Configure dialog are passed to prove that they are
        ignored."""
        monkeypatch.setattr(
            CacheFirefoxExtractor, "_select_strategy",
            lambda self, evidence_fs, files, worker_count: SequentialExtractionStrategy(),
        )
        root = tmp_path / "partition1"
        write_file(root, ENTRY_A.lstrip("/"), b"cache entry A")
        add_to_file_list(evidence_db, case_context.evidence_id, ENTRY_A, 1, inode="101")
        output_dir = tmp_path / "cache_firefox"
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "case_root": case_context.case_dir,
            "case_db_path": case_context.case_db_path,
            "run_id": RUN_ID,
            **options,
        }

        ok = CacheFirefoxExtractor().run_extraction(
            PartitionFS(root, 1, EWF_PATHS), output_dir, config, mock_callbacks()
        )

        assert ok is True
        manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
        assert manifest["hash_mode"] == "extraction"
        [entry] = manifest["files"]
        assert entry["md5"] == hashlib.md5(b"cache entry A").hexdigest()
        assert entry["sha256"] == hashlib.sha256(b"cache entry A").hexdigest()


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------


def write_run(output_dir: Path, manifest: dict, run_id: str = "run1") -> None:
    run_dir = output_dir / run_id
    run_dir.mkdir(parents=True)
    (run_dir / "manifest.json").write_text(json.dumps(manifest))


class TestCanRunIngestion:
    def test_no_manifest(self, tmp_path):
        can_run, reason = CacheFirefoxExtractor().can_run_ingestion(tmp_path)

        assert can_run is False
        assert "No extraction manifests found" in reason

    @pytest.mark.parametrize("status", ["ok", "partial", None])
    def test_finished_run_can_be_ingested(self, tmp_path, status):
        """A partial run (#79) has copied files to ingest; no status is an older ok run."""
        manifest = {"run_id": "run1", "files": []}
        if status is not None:
            manifest["status"] = status
        write_run(tmp_path, manifest)

        assert CacheFirefoxExtractor().can_run_ingestion(tmp_path) == (True, "")

    @pytest.mark.parametrize("status", ["cancelled", "error", "in_progress"])
    def test_unfinished_run_cannot_be_ingested(self, tmp_path, status):
        write_run(tmp_path, {"status": status, "run_id": "run1", "files": []})

        can_run, reason = CacheFirefoxExtractor().can_run_ingestion(tmp_path)

        assert can_run is False
        assert f"'{status}'" in reason


class TestIngestionSkipsSupportingFiles:
    def test_doomed_and_trash_files_are_counted_not_parsed(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        """Only cache_firefox entries are parsed as cache entries."""
        files = []
        for artifact_type, name in (("cache_doomed", "DOOMED1"), ("cache_trash", "TRASH1")):
            files.append({
                "source_path": f"{CACHE2.lstrip('/')}/{artifact_type[6:]}/{name}",
                "extracted_path": name,
                "success": True,
                "artifact_type": artifact_type,
            })
        write_run(tmp_path, {"status": "ok", "run_id": "run1", "files": files})
        for entry in files:
            # Not a cache2 entry: parsing it would fail
            (tmp_path / "run1" / entry["extracted_path"]).write_bytes(b"not a cache entry")
        callbacks = mock_callbacks()

        stats = CacheFirefoxExtractor().run_ingestion(
            tmp_path, evidence_db, case_context.evidence_id, {}, callbacks,
        ).counts

        assert stats["supporting_files_skipped"] == 2
        assert stats["entries_parsed"] == 0
        assert stats["doomed_entries"] == 1
        assert stats["trash_entries"] == 1
        assert stats["errors"] == []


class TestIngestionOfDeferredHashes:
    def test_run_of_an_earlier_version_with_hash_mode_ingestion_gets_its_hashes(
        self, tmp_path, case_context, evidence_db, collector,
    ):
        """An output of a version that had "During Ingestion" (before #162):
        the ingestion computes the hashes and writes them to the manifest."""
        content = b"supporting file of an earlier run"
        entry = {
            "source_path": f"{CACHE2.lstrip('/')}/doomed/DOOMED1",
            "extracted_path": "DOOMED1",
            "success": True,
            "artifact_type": "cache_doomed",
        }
        write_run(tmp_path, {"status": "ok", "run_id": "run1", "hash_mode": "ingestion", "files": [entry]})
        (tmp_path / "run1" / "DOOMED1").write_bytes(content)

        CacheFirefoxExtractor().run_ingestion(
            tmp_path, evidence_db, case_context.evidence_id, {}, mock_callbacks(),
        )

        manifest = json.loads((tmp_path / "run1" / "manifest.json").read_text())
        assert manifest["hash_mode"] == "extraction"
        [hashed] = manifest["files"]
        assert hashed["md5"] == hashlib.md5(content).hexdigest()
        assert hashed["sha256"] == hashlib.sha256(content).hexdigest()


# ---------------------------------------------------------------------------
# Patterns
# ---------------------------------------------------------------------------


class TestCachePatterns:
    """Cache patterns of the Firefox family in ``extractors.browser.firefox._patterns``."""

    def test_cache_patterns_find_cache2_entries_without_duplicates(self):
        from extractors.browser.firefox._patterns import get_all_patterns

        patterns = get_all_patterns("cache")

        assert any("cache2/entries" in p for p in patterns)
        assert len(patterns) == len(set(patterns))

    def test_cache_patterns_cover_windows_linux_macos_and_tor(self):
        from extractors.browser.firefox._patterns import get_all_patterns

        patterns = " ".join(get_all_patterns("cache"))

        assert "AppData" in patterns
        assert ".mozilla" in patterns or ".local/share" in patterns
        assert "Library" in patterns
        assert "Tor Browser" in patterns or "tor-browser" in patterns

    def test_firefox_family_browsers(self):
        from extractors.browser.firefox._patterns import FIREFOX_BROWSERS

        assert {"firefox", "firefox_esr", "tor"} <= set(FIREFOX_BROWSERS)

    def test_firefox_esr_is_a_label_without_patterns(self):
        """firefox_esr has no roots of its own; a search for it uses the roots of firefox (#136)."""
        from extractors.browser.firefox._patterns import FIREFOX_BROWSERS, get_patterns

        assert FIREFOX_BROWSERS["firefox_esr"]["profile_roots"] == []
        assert FIREFOX_BROWSERS["firefox_esr"]["cache_roots"] == []
        assert get_patterns("firefox_esr", "cache") == get_patterns("firefox", "cache")

    def test_doomed_files_are_their_own_artifact(self):
        """doomed/ is not in the entry patterns; it has its own artifact type (cache_doomed)."""
        from extractors.browser.firefox._patterns import FIREFOX_ARTIFACTS

        assert not any("doomed" in p for p in FIREFOX_ARTIFACTS["cache"])
        assert any("cache2/doomed" in p for p in FIREFOX_ARTIFACTS["cache_doomed"])
