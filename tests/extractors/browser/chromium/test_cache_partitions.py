"""Chromium Cache: which partitions are opened, for the disk cache and for CacheStorage.

The partitions to open come from the file list. Before #88, only the disk
cache was looked up there, so with only Service Worker CacheStorage selected
the extractor searched the open partition only.

The file list is the only source (#91): without a match no partition is
opened or searched, and without a file list the lookup raises.
"""

from __future__ import annotations

import fnmatch
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import FileListMissingError, FileListQueryError
from extractors.browser.chromium._patterns import get_all_browsers
from extractors.browser.chromium.cache import extractor as cache_module
from extractors.browser.chromium.cache._discovery import (
    CACHE_STORAGE_FILE_LIST_NAMES,
    CACHE_STORAGE_FILE_PATTERNS,
)
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
DISK_CACHE_DIR = f"{CHROME}/Cache/Cache_Data"
# Service Worker/CacheStorage/{origin hash}/{cache id}/{files}
STORAGE_CACHE_DIR = f"{CHROME}/Service Worker/CacheStorage/0a1b2c3d4e5f/7f6e5d4c-cache"
STORAGE_FILES = ("index", "0123456789abcdef_0")


@pytest.fixture
def callbacks():
    return mock_callbacks()


@pytest.fixture
def roots(tmp_path):
    """Directories of partitions 1 and 2."""
    return make_partition_roots(tmp_path)


@pytest.fixture
def opened_partitions(monkeypatch, roots):
    """Replace open_ewf_partition; the dict maps partition index -> opened filesystem."""
    return patch_open_ewf_partition(monkeypatch, roots)


def add_files(conn, evidence_id, root, directory, names, partition_index):
    """Create files on a partition and list them in the file list."""
    for name in names:
        write_file(root, f"{directory}/{name}", b"cache " + name.encode())
        add_to_file_list(conn, evidence_id, f"/{directory}/{name}", partition_index)


def discover(conn, evidence_id, *, disk, storage, browsers=("chrome",)):
    return CacheSimpleExtractor()._discover_cache_partitions(
        evidence_conn=conn,
        evidence_id=evidence_id,
        browsers=list(browsers),
        include_disk_cache=disk,
        include_cache_storage=storage,
    )


class TestDiscoverCachePartitions:
    """_discover_cache_partitions() with the disk cache, CacheStorage or both."""

    def test_cache_storage_only_on_second_partition(self, evidence_db, case_context):
        """The case of #88: before, [None] (the open partition)."""
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 2)

        assert discover(evidence_db, case_context.evidence_id, disk=False, storage=True) == [2]

    @pytest.mark.parametrize(
        "name", ["f_000001", "data_1", "0123456789abcdef_0", "0123456789abcdef_1", "0123456789abcdef_s"]
    )
    def test_cache_storage_files_without_index_are_found(self, name, evidence_db, case_context):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/{name}", 2)

        assert discover(evidence_db, case_context.evidence_id, disk=False, storage=True) == [2]

    @pytest.mark.parametrize("path", [
        "0a1b2c3d4e5f/index.txt",
        "0a1b2c3d4e5f/7f6e5d4c-cache/index-dir/the-real-index",
    ])
    def test_files_the_scan_does_not_extract_do_not_count(self, path, evidence_db, case_context):
        add_to_file_list(
            evidence_db, case_context.evidence_id, f"/{CHROME}/Service Worker/CacheStorage/{path}", 2
        )

        assert discover(evidence_db, case_context.evidence_id, disk=False, storage=True) == []

    def test_both_kinds_give_both_partitions(self, evidence_db, case_context):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{DISK_CACHE_DIR}/index", 1)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 2)

        assert discover(evidence_db, case_context.evidence_id, disk=True, storage=True) == [1, 2]

    def test_disk_cache_only_ignores_cache_storage(self, evidence_db, case_context, monkeypatch):
        """Unchanged: without CacheStorage selected its files do not select a partition."""
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 2)

        def no_query(*args, **kwargs):
            raise AssertionError("no CacheStorage query expected")

        monkeypatch.setattr(cache_module, "discover_from_file_list", no_query)

        assert discover(evidence_db, case_context.evidence_id, disk=True, storage=False) == []

    def test_disk_cache_only_is_unchanged(self, evidence_db, case_context):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{DISK_CACHE_DIR}/index", 2)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 1)

        assert discover(evidence_db, case_context.evidence_id, disk=True, storage=False) == [2]

    def test_cache_storage_only_does_not_search_disk_cache(self, evidence_db, case_context):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{DISK_CACHE_DIR}/index", 2)

        assert discover(evidence_db, case_context.evidence_id, disk=False, storage=True) == []

    def test_default_argument_does_not_search_cache_storage(self, evidence_db, case_context):
        """Callers that do not pass include_cache_storage keep the old behaviour."""
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 2)

        partitions = CacheSimpleExtractor()._discover_cache_partitions(
            evidence_conn=evidence_db,
            evidence_id=case_context.evidence_id,
            browsers=["chrome"],
            include_disk_cache=True,
        )

        assert partitions == []

    def test_cache_storage_with_all_browsers(self, evidence_db, case_context):
        opera = "Users/alice/AppData/Roaming/Opera Software/Opera Stable/Service Worker/CacheStorage/ab/cd"
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{opera}/index", 2)

        partitions = discover(
            evidence_db, case_context.evidence_id, disk=False, storage=True, browsers=get_all_browsers()
        )

        assert partitions == [2]

    def test_cache_storage_with_all_browsers_and_no_match(self, evidence_db, case_context):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{CHROME}/History", 2)

        partitions = discover(
            evidence_db, case_context.evidence_id, disk=False, storage=True, browsers=get_all_browsers()
        )

        assert partitions == []

    def test_unselected_browser_is_not_searched(self, evidence_db, case_context):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 2)

        assert discover(evidence_db, case_context.evidence_id, disk=False, storage=True, browsers=["edge"]) == []

    def test_deleted_files_are_ignored(self, evidence_db, case_context):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 2)
        evidence_db.execute("UPDATE file_list SET deleted = 1")
        evidence_db.commit()

        assert discover(evidence_db, case_context.evidence_id, disk=False, storage=True) == []

    @pytest.mark.parametrize("with_connection", [True, False], ids=["empty-file-list", "no-connection"])
    def test_without_file_list_raises(self, with_connection, evidence_db, case_context):
        """Not [None] (the open partition), which the run then searched (#91)."""
        conn = evidence_db if with_connection else None

        with pytest.raises(FileListMissingError):
            discover(conn, case_context.evidence_id, disk=True, storage=True)

    def test_failed_cache_storage_query_raises(self, evidence_db, case_context, monkeypatch):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{STORAGE_CACHE_DIR}/index", 2)
        monkeypatch.setattr(
            cache_module, "discover_from_file_list",
            Mock(side_effect=FileListQueryError("database is locked")),
        )

        with pytest.raises(FileListQueryError, match="database is locked"):
            discover(evidence_db, case_context.evidence_id, disk=True, storage=True)


class TestFileListNamesMatchTheScan:
    """The file list lookup and the CacheStorage scan look for the same files."""

    def test_every_scanned_file_is_looked_up(self):
        assert len(CACHE_STORAGE_FILE_LIST_NAMES) == len(CACHE_STORAGE_FILE_PATTERNS)
        for scan_pattern, list_name in zip(CACHE_STORAGE_FILE_PATTERNS, CACHE_STORAGE_FILE_LIST_NAMES):
            assert "[" not in list_name, "file list name patterns have no character classes"
            assert fnmatch.fnmatchcase(scan_pattern.replace("[0-9a-f]", "a"), list_name)

    def test_extractor_uses_the_shared_names(self):
        assert cache_module.CACHE_STORAGE_FILE_LIST_NAMES is CACHE_STORAGE_FILE_LIST_NAMES


class TestCacheStorageRun:
    """run_extraction() with only Service Worker CacheStorage selected."""

    def config(self, evidence_db, case_context, **extra):
        return {
            "evidence_conn": evidence_db,
            "evidence_id": case_context.evidence_id,
            "browsers": ["chrome"],
            "include_disk_cache": False,
            "include_cache_storage": True,
            **extra,
        }

    def test_cache_storage_on_second_partition_is_extracted(
        self, roots, tmp_path, callbacks, evidence_db, case_context, opened_partitions, monkeypatch
    ):
        add_files(evidence_db, case_context.evidence_id, roots[2], STORAGE_CACHE_DIR, STORAGE_FILES, 2)
        handed_over = []

        def fake_concurrent(self, evidence_fs, files_to_extract, *args, **kwargs):
            handed_over.append((
                evidence_fs.partition_index,
                sorted((f["path"], d["cache_type"]) for f, d in files_to_extract),
            ))

        monkeypatch.setattr(CacheSimpleExtractor, "_run_concurrent_extraction", fake_concurrent)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok = CacheSimpleExtractor().run_extraction(
            fs, tmp_path / "output", self.config(evidence_db, case_context), callbacks
        )

        assert ok is True
        assert list(opened_partitions) == [2]
        assert fs.scanned_patterns == [], "the open partition has no cache in the file list"
        assert handed_over == [(2, [
            (f"{STORAGE_CACHE_DIR}/{name}", "cache_storage") for name in sorted(STORAGE_FILES)
        ])]

    def test_both_kinds_on_different_partitions_are_extracted(
        self, roots, tmp_path, callbacks, evidence_db, case_context, opened_partitions, monkeypatch
    ):
        add_files(evidence_db, case_context.evidence_id, roots[1], DISK_CACHE_DIR, ("index", "f_000001"), 1)
        add_files(evidence_db, case_context.evidence_id, roots[2], STORAGE_CACHE_DIR, STORAGE_FILES, 2)
        handed_over = {}

        def fake_concurrent(self, evidence_fs, files_to_extract, *args, **kwargs):
            handed_over[evidence_fs.partition_index] = {d["cache_type"] for _, d in files_to_extract}

        monkeypatch.setattr(CacheSimpleExtractor, "_run_concurrent_extraction", fake_concurrent)

        ok = CacheSimpleExtractor().run_extraction(
            PartitionFS(roots[1], 1, EWF_PATHS), tmp_path / "output",
            self.config(evidence_db, case_context, include_disk_cache=True), callbacks,
        )

        assert ok is True
        # The open partition is searched on the open filesystem (#111)
        assert sorted(opened_partitions) == [2]
        assert handed_over == {1: {"disk_cache"}, 2: {"cache_storage"}}

    def test_failed_cache_storage_query_ends_the_run_with_error(
        self, roots, tmp_path, callbacks, evidence_db, case_context, monkeypatch
    ):
        # CacheStorage is on the open partition: a search would find it.
        add_files(evidence_db, case_context.evidence_id, roots[1], STORAGE_CACHE_DIR, STORAGE_FILES, 1)
        monkeypatch.setattr(
            cache_module, "discover_from_file_list",
            Mock(side_effect=FileListQueryError("database is locked")),
        )
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
        output_dir = tmp_path / "output"

        ok = CacheSimpleExtractor().run_extraction(
            fs, output_dir, self.config(evidence_db, case_context), callbacks
        )

        assert ok is False
        manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
        assert manifest["status"] == "error"
        assert manifest["files"] == []
        assert "(database error): database is locked" in manifest["notes"][0]
        assert fs.scanned_patterns == []


# ---------------------------------------------------------------------------
# Files that are not copied (#111)
# ---------------------------------------------------------------------------

DISK_CACHE_FILES = ("index", "f_000001")


class FailingReadFS(PartitionFS):
    """A partition on which f_000001 cannot be read."""

    def open_for_read(self, path: str):
        if path.endswith("f_000001"):
            raise OSError("read error")
        return super().open_for_read(path)


class TestFilesNotCopied:
    """Every cache file that is not copied has a named record (#111)."""

    @pytest.fixture
    def collector(self, monkeypatch):
        recorder = Mock()
        monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
        return recorder

    def config(self, evidence_db, case_context):
        return {
            "evidence_conn": evidence_db,
            "evidence_id": case_context.evidence_id,
            "browsers": ["chrome"],
            "worker_count": 2,
            "resume_enabled": False,
        }

    def run(self, fs, tmp_path, evidence_db, case_context, callbacks):
        output_dir = tmp_path / "output"
        ok = CacheSimpleExtractor().run_extraction(
            fs, output_dir, self.config(evidence_db, case_context), callbacks
        )
        manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
        return ok, manifest

    def test_partition_no_worker_can_open_is_skipped(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector, monkeypatch
    ):
        """Before: the files were only counted as failed, with a run log line."""
        add_files(evidence_db, case_context.evidence_id, roots[2], DISK_CACHE_DIR, DISK_CACHE_FILES, 2)
        opens = []

        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            # The search for the cache folder opens it; the workers cannot
            opens.append(partition_index)
            if len(opens) > 1:
                raise RuntimeError("bad sector")
            return PartitionFS(roots[partition_index], partition_index, ewf_paths)

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)

        ok, manifest = self.run(
            PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context, callbacks
        )

        reason = "the partition could not be opened (RuntimeError: bad sector)"
        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["files"] == []
        assert sorted(e["logical_path"] for e in manifest["skipped_files"]) == sorted(
            f"{DISK_CACHE_DIR}/{name}" for name in DISK_CACHE_FILES
        )
        assert {(e["partition_index"], e["reason"]) for e in manifest["skipped_files"]} == {(2, reason)}
        assert manifest["notes"] == [f"Skipped 2 cache file(s) on partition 2: {reason}"]
        # Not read, so not failed
        assert manifest["statistics"]["cache_files_failed"] == 0
        assert "failed_files" not in manifest
        collector.report_failed.assert_not_called()
        assert collector.finish_run.call_args.kwargs["status"] == "partial"

    def test_failed_copy_of_concurrent_extraction_is_named(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector, monkeypatch
    ):
        """Before: only the count, and the file only in the application log."""
        add_files(evidence_db, case_context.evidence_id, roots[2], DISK_CACHE_DIR, DISK_CACHE_FILES, 2)
        patch_open_ewf_partition(monkeypatch, roots, fs_class=FailingReadFS)

        ok, manifest = self.run(
            PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context, callbacks
        )

        self.assert_one_failed(ok, manifest, collector, partition_index=2)

    def test_failed_copy_of_sequential_extraction_is_named(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector
    ):
        """Directory evidence is copied sequentially. Before: only the count."""
        add_files(evidence_db, case_context.evidence_id, roots[1], DISK_CACHE_DIR, DISK_CACHE_FILES, 1)

        ok, manifest = self.run(
            FailingReadFS(roots[1], 1), tmp_path, evidence_db, case_context, callbacks
        )

        self.assert_one_failed(ok, manifest, collector, partition_index=1)
        callbacks.on_error.assert_not_called()

    @staticmethod
    def assert_one_failed(ok, manifest, collector, partition_index):
        assert ok is True
        assert manifest["status"] == "partial"
        assert [Path(e["source_path"]).name for e in manifest["files"]] == ["index"]
        assert manifest["failed_files"] == [{
            "logical_path": f"{DISK_CACHE_DIR}/f_000001",
            "partition_index": partition_index,
            "reason": "read error",
        }]
        # One note for the partition; the old count note is gone
        assert manifest["notes"] == [
            f"Failed to copy 1 cache file(s) on partition {partition_index}: "
            "the error of each file is listed under failed_files"
        ]
        assert manifest["statistics"]["cache_files_failed"] == 1
        collector.report_failed.assert_called_once()
        assert collector.report_failed.call_args.kwargs == {"files": 1}
        assert collector.finish_run.call_args.kwargs["status"] == "partial"

    def test_resumed_run_counts_its_own_failures(
        self, roots, tmp_path, callbacks, evidence_db, case_context, collector, monkeypatch
    ):
        """A file that failed before is tried again; the old count is not kept."""
        add_files(evidence_db, case_context.evidence_id, roots[2], DISK_CACHE_DIR, DISK_CACHE_FILES, 2)
        patch_open_ewf_partition(monkeypatch, roots)
        run_dir = tmp_path / "output" / "20260101T000000_resumed"
        run_dir.mkdir(parents=True)
        index_path = f"{DISK_CACHE_DIR}/index"
        (run_dir / "manifest.partial.json").write_text(json.dumps({
            "run_id": run_dir.name,
            "status": "in_progress",
            "hash_mode": "extraction",
            "files": [{"source_path": index_path, "partition_index": 2}],
            "statistics": {
                "cache_files_discovered": 2, "cache_files_copied": 1,
                "cache_files_skipped": 0, "cache_files_failed": 1, "bytes_copied": 5,
            },
        }))
        monkeypatch.setattr(
            CacheSimpleExtractor, "_prompt_resume_action",
            lambda self, info: cache_module.ResumeAction.CONTINUE,
        )
        config = {**self.config(evidence_db, case_context), "resume_enabled": True}

        ok = CacheSimpleExtractor().run_extraction(
            PartitionFS(roots[1], 1, EWF_PATHS), tmp_path / "output", config, callbacks
        )

        manifest = json.loads((run_dir / "manifest.json").read_text())
        assert ok is True
        assert manifest["status"] == "ok"
        # The file already copied is not copied again
        assert [Path(e["source_path"]).name for e in manifest["files"]] == ["index", "f_000001"]
        assert manifest["statistics"]["cache_files_failed"] == 0
        assert manifest["statistics"]["cache_files_skipped"] == 1
        assert "failed_files" not in manifest
        assert not (run_dir / "manifest.partial.json").exists()
        collector.report_failed.assert_not_called()


# ---------------------------------------------------------------------------
# Embedded Chromium root on a partition of an E01 image (#129)
# ---------------------------------------------------------------------------

EMBEDDED_PROFILE = "ProgramData/SomeApp/User Data/Default"
EMBEDDED_CACHE_DIR = f"{EMBEDDED_PROFILE}/Cache/Cache_Data"


class TestEmbeddedRootRun:
    """Chromium Cache copies only the cache files of an embedded root, not its
    History, Cookies or Local Storage (#129)."""

    def test_only_cache_files_of_the_embedded_root_are_copied(
        self, roots, tmp_path, callbacks, evidence_db, case_context, opened_partitions
    ):
        conn, evidence_id = evidence_db, case_context.evidence_id
        # Two signals (Cookies, History) make the folder an embedded root.
        # Listed without the leading "/" of fls: the stand-in for the
        # partition globs like MountedFS, which does not take it.
        for path in [
            "ProgramData/SomeApp/User Data/Local State",
            f"{EMBEDDED_PROFILE}/History",
            f"{EMBEDDED_PROFILE}/Preferences",
            f"{EMBEDDED_PROFILE}/Network/Cookies",
            f"{EMBEDDED_PROFILE}/Local Storage/leveldb/000003.log",
            f"{EMBEDDED_PROFILE}/Local Storage/leveldb/CURRENT",
        ] + [f"{EMBEDDED_CACHE_DIR}/{name}" for name in DISK_CACHE_FILES]:
            write_file(roots[2], path, b"content of " + path.encode())
            add_to_file_list(conn, evidence_id, path, 2)
        output_dir = tmp_path / "output"

        ok = CacheSimpleExtractor().run_extraction(
            PartitionFS(roots[1], 1, EWF_PATHS), output_dir,
            {
                "evidence_conn": conn,
                "evidence_id": evidence_id,
                "browsers": ["chrome"],
                "worker_count": 2,
                "resume_enabled": False,
            },
            callbacks,
        )

        manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
        assert ok is True
        assert manifest["status"] == "ok"
        assert sorted(entry["logical_path"] for entry in manifest["files"]) == sorted(
            f"{EMBEDDED_CACHE_DIR}/{name}" for name in DISK_CACHE_FILES
        )
        assert {entry["browser"] for entry in manifest["files"]} == {"chromium_embedded"}
        assert {entry["partition_index"] for entry in manifest["files"]} == {2}
        assert manifest["statistics"]["cache_files_discovered"] == len(DISK_CACHE_FILES)
        assert manifest["statistics"]["cache_files_copied"] == len(DISK_CACHE_FILES)
        recorded = conn.execute(
            "SELECT source_path FROM extracted_files "
            "WHERE extractor_name = 'cache_simple' AND run_id = ?",
            (manifest["run_id"],),
        ).fetchall()
        assert sorted(path.lstrip("/") for (path,) in recorded) == sorted(
            f"{EMBEDDED_CACHE_DIR}/{name}" for name in DISK_CACHE_FILES
        )
