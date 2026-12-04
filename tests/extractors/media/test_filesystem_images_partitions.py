"""Filesystem Images: partitions that cannot be read, images that cannot be copied (issue #111).

Filesystem Images is not covered by
``tests/extractors/test_listed_partition_unavailable.py``: it does not use the
file list helpers for discovery, and reads other partitions only when the
evidence is a ``PyEwfTskFS``. Here the image is two directories that stand
for partitions 1 and 2 (``PartitionFS``, accepted as ``PyEwfTskFS``).

- A partition that cannot be opened, or that opens as another one, is skipped:
  a note, its images under ``skipped_files``, status ``partial``. It used to
  add its images to ``error_count`` and end ``ok``, and an image of a
  partition that opened as another one was copied from that one.
- An image that cannot be copied makes the run ``partial``: one note with the
  count, the images under ``failed_files``. The statistics run finishes
  ``partial`` (it used to finish ``success``).

The same path on two partitions (issue #122): every ``files`` entry of the
manifest carries its partition, ``extracted_files`` takes the partition from
it (a map by path gave both copies the last partition), and
``files_to_extract.csv`` takes it from the grouping (two tasks with equal
fields gave both the first partition). Ingestion records the partition in
``image_discoveries``, so identical copies give two discovery rows.
"""
from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

import core.evidence_fs
from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import has_reusable_output
from extractors.media.filesystem_images import parallel_extractor
from extractors.media.filesystem_images.parallel_extractor import (
    ExtractionResult,
    ExtractionSummary,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

JPEG = b"\xff\xd8\xff\xe0" + b"\x01" * 3000
IMAGE_P1 = "Users/alice/Pictures/one.jpg"
IMAGES_P2 = ["Users/bob/Pictures/two.jpg", "Users/bob/Pictures/three.jpg"]


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def roots(tmp_path):
    """Partitions 1 and 2, both with every image."""
    result = {}
    for index in (1, 2):
        root = tmp_path / f"partition{index}"
        for rel_path in [IMAGE_P1, *IMAGES_P2]:
            write_file(root, rel_path, JPEG + f"partition {index}".encode())
        result[index] = root
    return result


@pytest.fixture
def ewf_image(monkeypatch):
    """PartitionFS stands for PyEwfTskFS; extraction is sequential."""
    monkeypatch.setattr(core.evidence_fs, "PyEwfTskFS", PartitionFS)
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", "0")


@pytest.fixture
def listed(evidence_db, case_context):
    """The file list gives one image on partition 1 and two on partition 2."""
    add_to_file_list(evidence_db, case_context.evidence_id, f"/{IMAGE_P1}", 1, inode="11")
    for number, rel_path in enumerate(IMAGES_P2):
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{rel_path}", 2, inode=str(20 + number))
    return evidence_db


def patch_open(monkeypatch, opener):
    """Replace open_ewf_partition; returns the filesystems it handed out."""
    opened = []

    def fake_open_ewf_partition(ewf_paths, partition_index=-1):
        fs = opener(ewf_paths, partition_index)
        opened.append(fs)
        return fs

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
    return opened


def run(evidence_fs, extractor_registry, case_context, tmp_path):
    output_dir = tmp_path / "output"
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "db_manager": case_context.manager,
        "min_size_bytes": 0,
    }
    extractor = extractor_registry.get("filesystem_images")
    ok = extractor.run_extraction(evidence_fs, output_dir, config, callbacks)
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return ok, manifest, callbacks, extractor, output_dir


def finish_status(collector) -> str:
    collector.finish_run.assert_called_once()
    return collector.finish_run.call_args.args[2]


def read_names(fs) -> list[str]:
    return sorted(Path(path).name for path in fs.read_paths)


def _raise_runtime_error(ewf_paths, partition_index):
    raise RuntimeError(f"Cannot open filesystem of partition {partition_index}")


def _raise_value_error(ewf_paths, partition_index):
    raise ValueError(f"Partition index {partition_index} out of range")


class TestUnreadablePartition:
    @pytest.mark.parametrize(
        ("opener", "reason"),
        [
            (_raise_runtime_error, "the partition could not be opened (RuntimeError: "
                                   "Cannot open filesystem of partition 2)"),
            (_raise_value_error, "the partition could not be opened (ValueError: "
                                 "Partition index 2 out of range)"),
        ],
        ids=["runtime-error", "value-error"],
    )
    def test_partition_that_cannot_be_opened_is_skipped(
        self, opener, reason, roots, listed, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        patch_open(monkeypatch, opener)
        open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest, callbacks, _, _ = run(open_fs, extractor_registry, case_context, tmp_path)

        assert ok is True
        callbacks.on_error.assert_not_called()
        assert manifest["status"] == "partial"
        assert manifest["notes"] == [f"Skipped 2 image(s) on partition 2: {reason}"]
        assert sorted(manifest["skipped_files"], key=lambda e: e["logical_path"]) == sorted(
            ({"logical_path": path, "partition_index": 2, "reason": reason} for path in IMAGES_P2),
            key=lambda e: e["logical_path"],
        )
        # Not counted as errors any more: they are listed as skipped
        assert manifest["error_count"] == 0
        assert "failed_files" not in manifest
        # The image of the open partition is copied; nothing of partition 2
        # is read from it
        assert [entry["filename"] for entry in manifest["files"]] == ["one.jpg"]
        assert read_names(open_fs) == ["one.jpg"]
        assert finish_status(collector) == "partial"

    def test_partition_that_opens_as_another_is_skipped(
        self, roots, listed, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """PyEwfTskFS fell back to a filesystem at offset 0 and reports partition 0."""
        opened = patch_open(
            monkeypatch, lambda ewf_paths, index: PartitionFS(roots[1], 0, ewf_paths),
        )
        open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest, _, _, _ = run(open_fs, extractor_registry, case_context, tmp_path)

        assert ok is True
        assert manifest["status"] == "partial"
        reason = "opening the partition gave partition 0 instead"
        assert manifest["notes"] == [f"Skipped 2 image(s) on partition 2: {reason}"]
        assert {e["partition_index"] for e in manifest["skipped_files"]} == {2}
        assert [entry["filename"] for entry in manifest["files"]] == ["one.jpg"]
        [wrong_fs] = opened
        assert wrong_fs.read_paths == []
        assert wrong_fs.closed
        assert finish_status(collector) == "partial"

    def test_every_partition_opens_is_unchanged(
        self, roots, listed, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """Control: partition 2 is read from partition 2, nothing is skipped."""
        opened = patch_open(
            monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths),
        )
        open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest, _, extractor, output_dir = run(open_fs, extractor_registry, case_context, tmp_path)

        assert ok is True
        assert manifest["status"] == "ok"
        assert manifest["error_count"] == 0
        for key in ("notes", "skipped_files", "failed_files"):
            assert key not in manifest
        assert sorted(entry["filename"] for entry in manifest["files"]) == [
            "one.jpg", "three.jpg", "two.jpg",
        ]
        assert read_names(open_fs) == ["one.jpg"]
        [partition_2] = opened
        assert read_names(partition_2) == ["three.jpg", "two.jpg"]
        assert partition_2.closed
        assert finish_status(collector) == "success"
        assert has_reusable_output(extractor, output_dir)


class TestFailedCopy:
    def test_missing_image_is_partial(
        self, roots, listed, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """An image that the file list gives is missing on its partition."""
        (roots[2] / IMAGES_P2[0]).unlink()
        patch_open(
            monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths),
        )
        open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest, _, extractor, output_dir = run(open_fs, extractor_registry, case_context, tmp_path)

        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["error_count"] == 1
        assert manifest["notes"] == [
            "Failed to copy 1 image(s); they are listed under failed_files"
        ]
        [failed] = manifest["failed_files"]
        assert failed["logical_path"] == IMAGES_P2[0]
        assert failed["partition_index"] == 2
        assert failed["inode"] == 20
        assert failed["reason"]
        assert "skipped_files" not in manifest
        assert sorted(entry["filename"] for entry in manifest["files"]) == ["one.jpg", "three.jpg"]
        assert finish_status(collector) == "partial"
        collector.report_failed.assert_called_once()
        assert collector.report_failed.call_args.kwargs == {"files": 1}
        # A partial run is reused and ingested (only error and cancelled are not)
        assert has_reusable_output(extractor, output_dir)

    def test_failed_parallel_copy_is_partial(
        self, roots, listed, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """The parallel extraction reports the failed image the same way."""
        monkeypatch.setenv("VMGO_PARALLEL_IMAGES", "1")
        patch_open(
            monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths),
        )

        class FakeParallelExtractor:
            def __init__(self, **kwargs):
                self.partition_index = kwargs["partition_index"]

            def extract_all(self, tasks, progress_callback=None, cancel_check=None):
                results = [
                    ExtractionResult(task=task, success=False, error="read error")
                    for task in tasks
                ]
                return ExtractionSummary(
                    results=results, extracted_count=0, error_count=len(results),
                    total_bytes=0, was_cancelled=False, effective_workers=1,
                    used_parallel=True,
                )

        monkeypatch.setattr(parallel_extractor, "ParallelExtractor", FakeParallelExtractor)
        open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

        ok, manifest, _, _, _ = run(open_fs, extractor_registry, case_context, tmp_path)

        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["error_count"] == 3
        assert manifest["notes"] == [
            "Failed to copy 3 image(s); they are listed under failed_files"
        ]
        assert sorted(
            (e["logical_path"], e["partition_index"], e["reason"]) for e in manifest["failed_files"]
        ) == sorted(
            [(IMAGE_P1, 1, "read error")]
            + [(path, 2, "read error") for path in IMAGES_P2]
        )
        assert manifest["files"] == []
        assert finish_status(collector) == "partial"

    def test_missing_image_on_directory_evidence_is_partial(
        self, evidence_db, collector, extractor_registry, case_context, tmp_path,
    ):
        """Directory evidence (MountedFS): the other extraction path counts errors too."""
        root = tmp_path / "evidence"
        write_file(root, "img/a.jpg", JPEG)
        add_to_file_list(evidence_db, case_context.evidence_id, "/img/a.jpg", 0)
        add_to_file_list(evidence_db, case_context.evidence_id, "/img/missing.jpg", 0)

        ok, manifest, _, _, _ = run(MountedFS(root), extractor_registry, case_context, tmp_path)

        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["error_count"] == 1
        [failed] = manifest["failed_files"]
        assert (failed["logical_path"], failed["partition_index"]) == ("img/missing.jpg", 0)
        assert [entry["filename"] for entry in manifest["files"]] == ["a.jpg"]
        assert finish_status(collector) == "partial"


SAME_PATH = "Users/alice/Pictures/one.jpg"


def same_path_roots(tmp_path, identical: bool = False):
    """Partitions 1 and 2 with an image at the same path; different content unless identical."""
    result = {}
    for index in (1, 2):
        root = tmp_path / f"partition{index}"
        write_file(root, SAME_PATH, JPEG if identical else JPEG + f"partition {index}".encode())
        result[index] = root
    return result


def sha256_of(root: Path) -> str:
    return hashlib.sha256((root / SAME_PATH).read_bytes()).hexdigest()


def audit_rows(conn, evidence_id):
    return [
        tuple(row) for row in conn.execute(
            "SELECT partition_index, source_inode, sha256, dest_rel_path FROM extracted_files "
            "WHERE evidence_id = ? AND extractor_name = 'filesystem_images' "
            "ORDER BY partition_index",
            (evidence_id,),
        )
    ]


def csv_partitions(output_dir: Path):
    with open(output_dir / "files_to_extract.csv", newline="", encoding="utf-8") as f:
        return sorted((row["fs_path"], row["partition_index"], row["inode"]) for row in csv.DictReader(f))


class TestSamePathOnTwoPartitions:
    @pytest.fixture
    def listed_twice(self, evidence_db, case_context):
        """Factory: the file list gives SAME_PATH on partitions 1 and 2 with the given inodes."""
        def add(inode_1: str, inode_2: str):
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{SAME_PATH}", 1, inode=inode_1)
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{SAME_PATH}", 2, inode=inode_2)
        return add

    def test_sequential_copy_records_each_partition(
        self, listed_twice, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """The reproduction of the issue: both audit rows used to say partition 2."""
        roots = same_path_roots(tmp_path)
        listed_twice("11", "22")
        patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths))

        ok, manifest, _, _, output_dir = run(
            PartitionFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert manifest["status"] == "ok"
        assert sorted(
            (e["partition_index"], e["inode"], e["sha256"], e["rel_path"]) for e in manifest["files"]
        ) == [
            (1, 11, sha256_of(roots[1]), manifest_rel_path(manifest, 1)),
            (2, 22, sha256_of(roots[2]), manifest_rel_path(manifest, 2)),
        ]
        assert manifest_rel_path(manifest, 1).startswith("partition_1/")
        assert manifest_rel_path(manifest, 2).startswith("partition_2/")
        assert audit_rows(evidence_db, case_context.evidence_id) == [
            (1, "11", sha256_of(roots[1]), f"extracted/{manifest_rel_path(manifest, 1)}"),
            (2, "22", sha256_of(roots[2]), f"extracted/{manifest_rel_path(manifest, 2)}"),
        ]
        assert csv_partitions(output_dir) == [(SAME_PATH, "1", "11"), (SAME_PATH, "2", "22")]

    def test_parallel_copy_records_each_partition(
        self, listed_twice, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        monkeypatch.setenv("VMGO_PARALLEL_IMAGES", "1")
        roots = same_path_roots(tmp_path)
        listed_twice("11", "22")
        patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths))

        class FakeParallelExtractor:
            def __init__(self, **kwargs):
                self.partition_index = kwargs["partition_index"]
                self.path_prefix = kwargs["path_prefix"]

            def extract_all(self, tasks, progress_callback=None, cancel_check=None):
                results = [
                    ExtractionResult(
                        task=task, success=True,
                        md5=f"md5-{self.partition_index}", sha256=f"sha-{self.partition_index}",
                        rel_path=f"{self.path_prefix}/{task.inode}_{task.filename}",
                    )
                    for task in tasks
                ]
                return ExtractionSummary(
                    results=results, extracted_count=len(results), error_count=0,
                    total_bytes=0, was_cancelled=False, effective_workers=2,
                    used_parallel=True,
                )

        monkeypatch.setattr(parallel_extractor, "ParallelExtractor", FakeParallelExtractor)

        ok, manifest, _, _, output_dir = run(
            PartitionFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert sorted((e["partition_index"], e["inode"], e["sha256"]) for e in manifest["files"]) == [
            (1, 11, "sha-1"), (2, 22, "sha-2"),
        ]
        assert audit_rows(evidence_db, case_context.evidence_id) == [
            (1, "11", "sha-1", "extracted/partition_1/11_one.jpg"),
            (2, "22", "sha-2", "extracted/partition_2/22_one.jpg"),
        ]
        assert csv_partitions(output_dir) == [(SAME_PATH, "1", "11"), (SAME_PATH, "2", "22")]

    def test_tasks_with_equal_fields_keep_their_partition(
        self, listed_twice, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """Same path, size, timestamps and inode (a cloned partition): the tasks compare equal."""
        roots = same_path_roots(tmp_path)
        listed_twice("11", "11")
        patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths))

        ok, manifest, _, _, output_dir = run(
            PartitionFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        # files_to_extract.csv used to give both tasks partition 1
        assert csv_partitions(output_dir) == [(SAME_PATH, "1", "11"), (SAME_PATH, "2", "11")]
        assert sorted((e["partition_index"], e["sha256"]) for e in manifest["files"]) == [
            (1, sha256_of(roots[1])), (2, sha256_of(roots[2])),
        ]
        assert [row[:3] for row in audit_rows(evidence_db, case_context.evidence_id)] == [
            (1, "11", sha256_of(roots[1])), (2, "11", sha256_of(roots[2])),
        ]

    def test_identical_copies_give_two_discoveries(
        self, listed_twice, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """Same path and content on two partitions: one image, one discovery per partition."""
        roots = same_path_roots(tmp_path, identical=True)
        listed_twice("11", "22")
        patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths))

        ok, manifest, _, extractor, output_dir = run(
            PartitionFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )
        assert ok is True
        result = extractor.run_ingestion(
            output_dir, evidence_db, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label}, mock_callbacks(),
        )

        assert result["inserted"] == 1
        assert result["enriched"] == 1
        assert evidence_db.execute("SELECT COUNT(*) FROM images").fetchone()[0] == 1
        rows = evidence_db.execute(
            "SELECT fs_path, partition_index, fs_inode FROM image_discoveries "
            "WHERE discovered_by = 'filesystem_images' ORDER BY partition_index"
        ).fetchall()
        # The second row used to be dropped by the unique key without partition
        assert [tuple(row) for row in rows] == [(SAME_PATH, 1, 11), (SAME_PATH, 2, 22)]

    def test_row_without_partition_records_the_partition_it_was_read_from(
        self, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """A file list row without a number (-1) on an EWF image: opening -1 selects partition 2.

        The entry, the audit row and the discovery get partition 2;
        listed_partition_index keeps -1 (as Firefox HSTS, #114).
        """
        roots = same_path_roots(tmp_path)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{SAME_PATH}", -1, inode="22")
        opened = patch_open(
            monkeypatch,
            lambda ewf_paths, index: PartitionFS(roots[2 if index == -1 else index], 2 if index == -1 else index, ewf_paths),
        )

        ok, manifest, _, extractor, output_dir = run(
            PartitionFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        [partition_fs] = opened
        assert read_names(partition_fs) == ["one.jpg"]
        [entry] = manifest["files"]
        assert (entry["partition_index"], entry["listed_partition_index"]) == (2, -1)
        assert entry["sha256"] == sha256_of(roots[2])
        assert [row[:3] for row in audit_rows(evidence_db, case_context.evidence_id)] == [
            (2, "22", sha256_of(roots[2])),
        ]
        # The discovery manifest keeps what the file list gives
        assert csv_partitions(output_dir) == [(SAME_PATH, "-1", "22")]

        extractor.run_ingestion(
            output_dir, evidence_db, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label}, mock_callbacks(),
        )
        assert [tuple(row) for row in evidence_db.execute(
            "SELECT partition_index FROM image_discoveries WHERE discovered_by = 'filesystem_images'"
        )] == [(2,)]

    def test_numbered_rows_have_no_listed_partition(
        self, listed_twice, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """listed_partition_index is written only when it differs."""
        roots = same_path_roots(tmp_path)
        listed_twice("11", "22")
        patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths))

        _, manifest, _, _, _ = run(
            PartitionFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert all("listed_partition_index" not in entry for entry in manifest["files"])

    def test_directory_evidence_entries_have_their_partition(
        self, evidence_db, collector, extractor_registry, case_context, tmp_path,
    ):
        """The other extraction path (MountedFS) writes the partition too."""
        root = tmp_path / "evidence"
        write_file(root, "img/a.jpg", JPEG)
        add_to_file_list(evidence_db, case_context.evidence_id, "/img/a.jpg", 0, inode="5")

        ok, manifest, _, _, _ = run(MountedFS(root), extractor_registry, case_context, tmp_path)

        assert ok is True
        [entry] = manifest["files"]
        assert entry["partition_index"] == 0
        assert "listed_partition_index" not in entry
        assert [row[:2] for row in audit_rows(evidence_db, case_context.evidence_id)] == [(0, "5")]


def manifest_rel_path(manifest, partition_index: int) -> str:
    [entry] = [e for e in manifest["files"] if e["partition_index"] == partition_index]
    return entry["rel_path"]
