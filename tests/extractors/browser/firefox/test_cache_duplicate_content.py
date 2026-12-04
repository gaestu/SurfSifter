"""Firefox Cache: a cache file with the same content as another (issue #128).

Without ``icat`` (sequential and concurrent extraction, and the files
without an inode in an ``icat`` run, which are read by path) a cache file
whose SHA-256 was the same as that of a file already copied from the same
partition was not copied: its entry had ``Duplicate content (SHA256)``, it
counted as a failed copy, and the run ended ``partial``. ``icat`` has no
such check and copied every file, so the same files gave ``ok`` with
``icat`` and ``partial`` without it.

In cache2 two files with the same content are separate cache entries (the
same URL in two profiles, or a file in a doomed or trash folder). Every
file is now copied in every mode, with its own path, inode and partition.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache.manifest import ManifestWriter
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
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

RUN_ID = "20260101_000000"
PROFILES = "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles"
PROFILE_A = f"{PROFILES}/abc123.default-release"
PROFILE_B = f"{PROFILES}/xyz789.default"
NAME = "0123456789ABCDEF0123456789ABCDEF01234567"
# The same cache entry in two profiles, and one other entry
SAME_A = f"{PROFILE_A}/cache2/entries/{NAME}"
SAME_B = f"{PROFILE_B}/cache2/entries/{NAME}"
OTHER = f"{PROFILE_A}/cache2/entries/{'B' * 40}"
SAME_CONTENT = b"same cache entry"
OTHER_CONTENT = b"other cache entry"
CONTENT = {SAME_A: SAME_CONTENT, SAME_B: SAME_CONTENT, OTHER: OTHER_CONTENT}
INODES = {SAME_A: "101", SAME_B: "102", OTHER: "103"}

# Sector offset of partition 1 (1 MiB)
PARTITION_1_SECTORS = 2048
MODES = ["sequential", "concurrent", "icat"]


def copied_files(run_dir: Path) -> set[str]:
    """Names of the copied files in a run folder: everything but the manifest files."""
    return {p.name for p in run_dir.iterdir() if not p.name.startswith("manifest.")}


@pytest.fixture
def root(tmp_path):
    """Folder of partition 1 with the three cache files."""
    path = tmp_path / "partition1"
    for source, content in CONTENT.items():
        write_file(path, source.lstrip("/"), content)
    return path


@pytest.fixture
def partition(root):
    """Open partition 1 of an EWF image."""
    return PartitionFS(root, 1, EWF_PATHS)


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


@pytest.fixture
def handles(monkeypatch, root):
    """Partition 1 opens from its folder (concurrent workers open their own handle)."""
    opened = []

    def fake_open_ewf_partition(ewf_paths, partition_index=-1):
        assert partition_index == 1
        fs = PartitionFS(root, partition_index, ewf_paths)
        opened.append(fs)
        return fs

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
    return opened


def use_mode(mode: str, monkeypatch, root: Path) -> list:
    """Select the strategy of ``mode``; for icat, the inodes icat was run for."""
    if mode == "icat":
        return fake_icat(monkeypatch, root)
    strategy = (
        SequentialExtractionStrategy() if mode == "sequential"
        else ConcurrentExtractionStrategy(max_workers=2)
    )
    monkeypatch.setattr(
        CacheFirefoxExtractor, "_select_strategy",
        lambda self, evidence_fs, files, worker_count: strategy,
    )
    return []


def fake_icat(monkeypatch, root: Path, inodes=INODES) -> list:
    """icat is available and copies the file of the inode (``inodes``: path -> inode) from the partition folder."""
    monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
    monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: f"/usr/bin/{name}")
    # No real icat -V in tests (#120)
    monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: "The Sleuth Kit ver 4.12.1")
    monkeypatch.setattr(
        "core.evidence_fs.list_ewf_partitions",
        lambda ewf_paths: [{"index": 1, "offset": PARTITION_1_SECTORS * 512}],
    )
    by_inode = {inode: path for path, inode in inodes.items()}
    runs = []

    def run_icat(self, e01_path, inode, output_path, offset=0):
        runs.append(str(inode))
        output_path.write_bytes((root / by_inode[str(inode)].lstrip("/")).read_bytes())
        return IcatResult(success=True, output_path=output_path, file_size=output_path.stat().st_size)

    monkeypatch.setattr(IcatExtractionStrategy, "_run_icat_single", run_icat)
    return runs


def run(partition, output_dir, case_context, evidence_db):
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
        "hash_mode": "extraction",
        "evidence_conn": evidence_db,
    }
    callbacks = mock_callbacks()
    ok = CacheFirefoxExtractor().run_extraction(partition, output_dir, config, callbacks)
    manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
    return ok, manifest, callbacks


def list_files(evidence_db, case_context, with_inodes=True) -> None:
    for path in CONTENT:
        add_to_file_list(
            evidence_db, case_context.evidence_id, path, 1,
            inode=INODES[path] if with_inodes else None,
        )


def assert_every_file_copied(manifest, output_dir) -> dict:
    """Each file has a successful entry and a copy of its own; returns entries by path."""
    entries = {e["source_path"]: e for e in manifest["files"]}
    assert set(entries) == {p.lstrip("/") for p in CONTENT}
    for path, content in CONTENT.items():
        entry = entries[path.lstrip("/")]
        assert entry["success"] is True, entry
        assert entry["copy_status"] == "ok"
        assert "error" not in entry
        assert entry["partition_index"] == 1
        assert entry["sha256"] == hashlib.sha256(content).hexdigest()
        assert (output_dir / RUN_ID / entry["extracted_path"]).read_bytes() == content
    same_a, same_b = entries[SAME_A.lstrip("/")], entries[SAME_B.lstrip("/")]
    assert same_a["extracted_path"] != same_b["extracted_path"]
    assert copied_files(output_dir / RUN_ID) == {e["extracted_path"] for e in entries.values()}
    return entries


def assert_ok_run(ok, manifest, callbacks, collector) -> None:
    assert ok is True
    callbacks.on_error.assert_not_called()
    assert manifest["status"] == "ok"
    assert manifest["total_extracted"] == len(CONTENT)
    assert manifest["total_errors"] == 0
    assert "failed_files" not in manifest
    assert not any("Failed to copy" in note for note in manifest.get("notes", []))
    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.kwargs["status"] == "success"
    collector.report_failed.assert_not_called()


# ---------------------------------------------------------------------------
# The strategies that read by path
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["sequential", "concurrent"])
def test_strategy_copies_a_file_with_the_same_content(name, partition, tmp_path, monkeypatch):
    """Before: (2, 1); the second file had ``Duplicate content (SHA256)`` and no copy."""
    if name == "sequential":
        strategy = SequentialExtractionStrategy()
    else:
        strategy = ConcurrentExtractionStrategy(max_workers=2)
        # Every worker reads through the open filesystem
        monkeypatch.setattr(
            ConcurrentExtractionStrategy, "_open_worker_fs",
            lambda self, evidence_fs: (evidence_fs, False),
        )
    out = tmp_path / "out"
    out.mkdir()
    writer = ManifestWriter(out, RUN_ID)
    writer.begin()
    context = ExtractionContext(
        evidence_fs=partition,
        output_dir=out,
        run_id=RUN_ID,
        manifest_writer=writer,
        compute_hash=True,
    )
    files = [
        DiscoveredFile(path=path.lstrip("/"), partition_index=1, inode=int(INODES[path]))
        for path in CONTENT
    ]

    result = strategy.run(files, context)
    writer.finalize()

    assert result == (3, 0)
    manifest = json.loads((out / "manifest.json").read_text())
    entries = {e["source_path"]: e for e in manifest["files"]}
    assert set(entries) == {p.lstrip("/") for p in CONTENT}
    for path, content in CONTENT.items():
        entry = entries[path.lstrip("/")]
        assert entry["success"] is True
        assert "error" not in entry
        assert entry["partition_index"] == 1
        assert entry["inode"] == int(INODES[path])
        assert entry["logical_path"] == path.lstrip("/")
        assert (out / entry["extracted_path"]).read_bytes() == content
    # Each copy keeps the profile it was read from
    assert entries[SAME_A.lstrip("/")]["profile"] != entries[SAME_B.lstrip("/")]["profile"]
    assert len(copied_files(out)) == 3


# ---------------------------------------------------------------------------
# The whole run
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mode", MODES)
def test_run_with_the_same_content_twice_is_ok(
    mode, root, partition, output_dir, case_context, evidence_db, collector,
    handles, monkeypatch,
):
    """
    Sequential, concurrent and icat give the same result for the same files:
    every file copied, status ok, the same extracted_files rows.
    """
    icat_runs = use_mode(mode, monkeypatch, root)
    list_files(evidence_db, case_context)

    ok, manifest, callbacks = run(partition, output_dir, case_context, evidence_db)

    assert manifest["extraction_mode"] == mode
    assert_ok_run(ok, manifest, callbacks, collector)
    entries = assert_every_file_copied(manifest, output_dir)
    for path, inode in INODES.items():
        assert entries[path.lstrip("/")]["inode"] == int(inode)
    if mode == "icat":
        assert sorted(icat_runs) == sorted(INODES.values())
    else:
        assert icat_runs == []

    evidence_db.row_factory = sqlite3.Row
    rows = [
        dict(row) for row in evidence_db.execute(
            "SELECT source_path, source_inode, partition_index, dest_filename, sha256, "
            "status, error_message FROM extracted_files "
            "WHERE extractor_name = 'cache_firefox' AND run_id = ?",
            (RUN_ID,),
        )
    ]
    evidence_db.row_factory = None
    by_path = {row["source_path"].lstrip("/"): row for row in rows}
    assert len(rows) == len(CONTENT)
    assert set(by_path) == {p.lstrip("/") for p in CONTENT}
    for path, content in CONTENT.items():
        row = by_path[path.lstrip("/")]
        assert row["status"] == "ok"
        assert row["error_message"] is None
        assert row["source_inode"] == INODES[path]
        assert row["partition_index"] == 1
        assert row["sha256"] == hashlib.sha256(content).hexdigest()
        assert row["dest_filename"] == entries[path.lstrip("/")]["extracted_path"]


def test_icat_files_without_inode_with_the_same_content_are_copied(
    root, partition, output_dir, case_context, evidence_db, collector,
    handles, monkeypatch,
):
    """
    icat run: the files without an inode are read by path (sequential
    strategy). Before, the second one was dropped as a duplicate and the run
    ended partial.
    """
    # Enough files with an inode that icat is selected (more than 80 %)
    with_inode = {}
    for number in range(10):
        path = f"{PROFILE_A}/cache2/entries/{number:040d}"
        write_file(root, path.lstrip("/"), f"entry {number}".encode())
        with_inode[path] = str(500 + number)
        add_to_file_list(evidence_db, case_context.evidence_id, path, 1, inode=with_inode[path])
    icat_runs = fake_icat(monkeypatch, root, with_inode)
    for path in (SAME_A, SAME_B):
        add_to_file_list(evidence_db, case_context.evidence_id, path, 1)

    ok, manifest, callbacks = run(partition, output_dir, case_context, evidence_db)

    assert manifest["extraction_mode"] == "icat"
    assert sorted(icat_runs) == sorted(with_inode.values())
    assert ok is True
    callbacks.on_error.assert_not_called()
    assert manifest["status"] == "ok"
    assert manifest["total_errors"] == 0
    assert "failed_files" not in manifest
    assert not any("Failed to copy" in note for note in manifest.get("notes", []))
    entries = {e["source_path"]: e for e in manifest["files"]}
    assert len(entries) == 12
    assert all(e["success"] for e in entries.values())
    same_a, same_b = entries[SAME_A.lstrip("/")], entries[SAME_B.lstrip("/")]
    assert "inode" not in same_a and "inode" not in same_b
    assert same_a["partition_index"] == same_b["partition_index"] == 1
    assert same_a["extracted_path"] != same_b["extracted_path"]
    for entry in (same_a, same_b):
        assert (output_dir / RUN_ID / entry["extracted_path"]).read_bytes() == SAME_CONTENT
    # Both read by path from the open partition
    assert sorted(Path(p).as_posix().lstrip("/") for p in partition.read_paths) == sorted(
        p.lstrip("/") for p in (SAME_A, SAME_B)
    )
    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.kwargs["status"] == "success"
