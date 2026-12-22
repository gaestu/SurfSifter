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

How an image is read (issue #224): by the metadata address of its file list
row where the evidence file system opens by it, by its path otherwise. Every
``files`` entry of the manifest says which (``read_by``), the manifest and the
run log have the counts, and an image whose copy failed after it was opened
says it under ``failed_files``. Only the address of a row that ``fls`` wrote
is used, and a row without a partition number is read by its path: its
address belongs to a partition that is not known. The guards of the read
itself are in ``tests/core/test_evidence_fs_listed_read.py``, the run on a
real image in ``test_filesystem_images_ntfs_image.py``.

Small faults (issue #228):

1. The discovery does not ask for the kind of evidence. It used to drop the
   rows of other partitions when the evidence was not a ``PyEwfTskFS``, and a
   folder was copied in one batch without the partition rule. Every evidence
   now goes through ``open_listed_partition``: the same file list gives the
   same discovery on a folder and on an image, and a row of another partition
   of a folder is recorded as skipped.
2. The worker threads open their partition with the check of the batch
   (``open_partition_handle``). A partition that opens as another one, or
   cannot be opened, in every worker is recorded as skipped; before, the
   workers returned nothing and the run ended ``ok`` without its images.
3. A copy that fails removes its partly written output file.
4. The handles of the copy are closed with ``close()``.
5. An image that Windows stores compressed (WOF) is decompressed: its entry
   says so (``stored_as``); one that cannot be decompressed is a failed copy.
"""
from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

import core.evidence_fs
import extractors.image_signatures
from core.evidence_fs import READ_BY_METADATA_ADDRESS, READ_BY_PATH, ListedChunks, MountedFS
from core.wof import WofError
from extractors._shared.file_list_discovery import NO_EWF_PATHS_REASON
from extractors.media.filesystem_images.utils import remove_partial_copy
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
        ).counts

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


class AddressFS(PartitionFS):
    """A partition that opens a file by its metadata address, as ``PyEwfTskFS`` does on NTFS."""

    def __init__(self, root: Path, partition_index: int, ewf_paths=None) -> None:
        super().__init__(root, partition_index, ewf_paths)
        self.listed_reads: list[tuple] = []

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        self.listed_reads.append((path, metadata_address, size))
        if metadata_address is None:
            return READ_BY_PATH, self.open_for_stream(path, chunk_size)
        return READ_BY_METADATA_ADDRESS, MountedFS.open_for_stream(self, path, chunk_size)


def log_messages(callbacks) -> list[str]:
    return [call.args[0] for call in callbacks.on_log.call_args_list]


class TestReadByMetadataAddress:
    @pytest.fixture
    def listed_with_sizes(self, listed, case_context):
        """The rows of ``listed`` as fls writes them: with the size of the files."""
        listed.execute(
            "UPDATE file_list SET size_bytes = ?, import_source = 'fls' WHERE evidence_id = ?",
            (len(JPEG) + len("partition 1"), case_context.evidence_id),
        )
        return listed

    def test_sequential_copy_reads_by_the_address_of_the_row(
        self, listed_with_sizes, roots, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        size = len(JPEG) + len("partition 1")
        opened = patch_open(monkeypatch, lambda ewf_paths, index: AddressFS(roots[index], index, ewf_paths))
        first = AddressFS(roots[1], 1, EWF_PATHS)

        ok, manifest, callbacks, _, _ = run(first, extractor_registry, case_context, tmp_path)

        assert ok is True
        assert manifest["status"] == "ok"
        assert first.listed_reads == [(IMAGE_P1, 11, size)]
        [second] = opened
        assert sorted(second.listed_reads) == sorted(
            (rel_path, 20 + number, size) for number, rel_path in enumerate(IMAGES_P2)
        )
        assert first.read_paths == [] and second.read_paths == []  # nothing was opened by its path
        assert [entry["read_by"] for entry in manifest["files"]] == ["metadata_address"] * 3
        assert manifest["read_by"] == {"metadata_address": 3, "path": 0}
        for entry in manifest["files"]:
            content = (roots[entry["partition_index"]] / entry["fs_path"]).read_bytes()
            assert entry["sha256"] == hashlib.sha256(content).hexdigest()
        messages = log_messages(callbacks)
        assert "Read by metadata address: 1, by path: 0 (partition 1)" in messages
        assert "Read by metadata address: 2, by path: 0 (partition 2)" in messages

    def test_parallel_copy_reads_by_the_address_of_the_row(
        self, listed_with_sizes, roots, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """The worker threads of the real ParallelExtractor, each with a file system of its own."""
        monkeypatch.setenv("VMGO_PARALLEL_IMAGES", "1")
        size = len(JPEG) + len("partition 1")
        # Worker threads start from 20 images of one partition
        more = [f"Users/bob/Pictures/more {number:02d}.jpg" for number in range(20)]
        for number, rel_path in enumerate(more):
            write_file(roots[2], rel_path, JPEG + b"partition 2")
            add_to_file_list(
                listed_with_sizes, case_context.evidence_id, f"/{rel_path}", 2,
                inode=str(100 + number), import_source="fls",
            )
        listed_with_sizes.execute("UPDATE file_list SET size_bytes = ?", (size,))
        patch_open(monkeypatch, lambda ewf_paths, index: AddressFS(roots[index], index, ewf_paths))
        worker_filesystems = []

        def create_evidence_fs(self):
            worker_fs = AddressFS(roots[self.partition_index], self.partition_index, self.ewf_paths)
            worker_filesystems.append(worker_fs)
            return worker_fs

        monkeypatch.setattr(parallel_extractor.ParallelExtractor, "_create_evidence_fs", create_evidence_fs)

        ok, manifest, callbacks, _, _ = run(
            AddressFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert manifest["extraction_mode"]["used_parallel"] is True
        assert manifest["extraction_mode"]["effective_workers"] >= 2
        assert sorted(read for worker_fs in worker_filesystems for read in worker_fs.listed_reads) == sorted([
            (IMAGE_P1, 11, size),
            *((rel_path, 20 + number, size) for number, rel_path in enumerate(IMAGES_P2)),
            *((rel_path, 100 + number, size) for number, rel_path in enumerate(more)),
        ])
        assert [entry["read_by"] for entry in manifest["files"]] == ["metadata_address"] * 23
        assert manifest["read_by"] == {"metadata_address": 23, "path": 0}
        assert "Read by metadata address: 22, by path: 0 (partition 2)" in log_messages(callbacks)

    @pytest.mark.parametrize("parallel", ["0", "1"])
    def test_row_without_partition_number_is_read_by_its_path(
        self, parallel, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """Opening -1 selects partition 2; address 22 of the row may be that of another partition."""
        monkeypatch.setenv("VMGO_PARALLEL_IMAGES", parallel)
        roots = same_path_roots(tmp_path)
        add_to_file_list(
            evidence_db, case_context.evidence_id, f"/{SAME_PATH}", -1, inode="22", import_source="fls",
        )
        filesystems = []

        def partition_fs(ewf_paths, index):
            number = 2 if index == -1 else index
            filesystems.append(AddressFS(roots[number], number, ewf_paths))
            return filesystems[-1]

        patch_open(monkeypatch, partition_fs)
        monkeypatch.setattr(
            parallel_extractor.ParallelExtractor, "_create_evidence_fs",
            lambda self: partition_fs(self.ewf_paths, self.partition_index),
        )

        ok, manifest, _, _, _ = run(
            AddressFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        reads = [read for fs in filesystems for read in fs.listed_reads]
        assert reads == [(SAME_PATH, None, 0)]
        [entry] = manifest["files"]
        assert (entry["inode"], entry["read_by"], entry["sha256"]) == (22, "path", sha256_of(roots[2]))
        assert manifest["read_by"] == {"metadata_address": 0, "path": 1}

    @pytest.mark.parametrize("import_source", ["generic", "ftk", "encase", "folder", None])
    def test_row_that_fls_did_not_write_is_read_by_its_path(
        self, import_source, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """A row of a CSV import of an older case can have the number of another tool as its inode."""
        roots = same_path_roots(tmp_path)
        add_to_file_list(
            evidence_db, case_context.evidence_id, f"/{SAME_PATH}", 1, inode="22", import_source=import_source,
        )
        patch_open(monkeypatch, lambda ewf_paths, index: AddressFS(roots[index], index, ewf_paths))
        first = AddressFS(roots[1], 1, EWF_PATHS)

        ok, manifest, _, _, _ = run(first, extractor_registry, case_context, tmp_path)

        assert ok is True
        assert first.listed_reads == [(SAME_PATH, None, 0)]
        [entry] = manifest["files"]
        assert (entry["inode"], entry["read_by"], entry["sha256"]) == (22, "path", sha256_of(roots[1]))

    @pytest.mark.parametrize("parallel", ["0", "1"])
    @pytest.mark.parametrize("inode, read_by", [("11", "metadata_address"), (None, "path")])
    def test_copy_that_fails_after_the_open_says_how_the_image_was_read(
        self, parallel, inode, read_by, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        monkeypatch.setenv("VMGO_PARALLEL_IMAGES", parallel)
        roots = same_path_roots(tmp_path)
        add_to_file_list(
            evidence_db, case_context.evidence_id, f"/{SAME_PATH}", 1, inode=inode, import_source="fls",
        )

        class BrokenFS(AddressFS):
            """The image is opened, and reading its data fails."""

            def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
                way, _ = super().open_listed_for_stream(
                    path, metadata_address=metadata_address, size=size, chunk_size=chunk_size,
                )

                def chunks():
                    yield JPEG
                    raise IOError("read error in the image")

                return way, chunks()

        patch_open(monkeypatch, lambda ewf_paths, index: BrokenFS(roots[index], index, ewf_paths))
        monkeypatch.setattr(
            parallel_extractor.ParallelExtractor, "_create_evidence_fs",
            lambda self: BrokenFS(roots[self.partition_index], self.partition_index, self.ewf_paths),
        )

        ok, manifest, _, _, _ = run(
            BrokenFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert manifest["status"] == "partial"
        assert manifest["files"] == []
        [failed] = manifest["failed_files"]
        assert (failed["logical_path"], failed["read_by"]) == (SAME_PATH, read_by)
        assert "read error in the image" in failed["reason"]

    def test_image_that_was_not_opened_has_no_read_by_under_failed_files(
        self, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        roots = same_path_roots(tmp_path)
        add_to_file_list(
            evidence_db, case_context.evidence_id, f"/{SAME_PATH}", 1, inode="11", import_source="fls",
        )

        class ClosedFS(AddressFS):
            def open_listed_for_stream(self, path, **arguments):
                raise IOError("the image cannot be read")

        ok, manifest, _, _, _ = run(
            ClosedFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        [failed] = manifest["failed_files"]
        assert "read_by" not in failed
        assert "the image cannot be read" in failed["reason"]

    def test_file_system_that_reads_by_path_is_recorded_so(
        self, listed, roots, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """PartitionFS has the read of ``EvidenceFS``: by path, whatever the address."""
        patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(roots[index], index, ewf_paths))

        ok, manifest, callbacks, _, _ = run(
            PartitionFS(roots[1], 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert [entry["read_by"] for entry in manifest["files"]] == ["path"] * 3
        assert manifest["read_by"] == {"metadata_address": 0, "path": 3}
        assert "Read by metadata address: 0, by path: 2 (partition 2)" in log_messages(callbacks)

    def test_folder_evidence_is_read_by_path(
        self, evidence_db, collector, extractor_registry, case_context, tmp_path,
    ):
        root = tmp_path / "evidence"
        write_file(root, "img/a.jpg", JPEG)
        add_to_file_list(evidence_db, case_context.evidence_id, "/img/a.jpg", 0, inode="5")

        ok, manifest, _, _, _ = run(MountedFS(root), extractor_registry, case_context, tmp_path)

        assert ok is True
        [entry] = manifest["files"]
        assert (entry["read_by"], entry["sha256"]) == ("path", hashlib.sha256(JPEG).hexdigest())
        assert manifest["read_by"] == {"metadata_address": 0, "path": 1}


def manifest_rel_path(manifest, partition_index: int) -> str:
    [entry] = [e for e in manifest["files"] if e["partition_index"] == partition_index]
    return entry["rel_path"]


def extracted_files(output_dir: Path) -> list[str]:
    """The files in the output folder of the copies, relative to it."""
    folder = output_dir / "extracted"
    if not folder.exists():
        return []
    return sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file())


def csv_rows(output_dir: Path) -> list[tuple]:
    with open(output_dir / "files_to_extract.csv", newline="", encoding="utf-8") as f:
        return sorted(tuple(row.values()) for row in csv.DictReader(f))


class TestKindOfEvidence:
    """#228, point 1."""

    ROWS = [("img/a.jpg", -1), ("img/b.jpg", 2)]

    @pytest.fixture
    def rows(self, evidence_db, case_context):
        for path, partition in self.ROWS:
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", partition, inode="7")
        return evidence_db

    def test_folder_and_image_give_the_same_discovery(
        self, rows, ewf_image, extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        root = tmp_path / "files"
        for path, _ in self.ROWS:
            write_file(root, path, JPEG + path.encode())
        patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(root, 1 if index == -1 else index, ewf_paths))

        _, folder, _, _, folder_output = run(MountedFS(root), extractor_registry, case_context, tmp_path / "folder")
        _, image, _, _, image_output = run(
            PartitionFS(root, 1, EWF_PATHS), extractor_registry, case_context, tmp_path / "image",
        )

        # Discovery: the same images with the same partitions
        assert csv_rows(folder_output) == csv_rows(image_output)
        assert [row[0] for row in csv_rows(folder_output)] == ["img/a.jpg", "img/b.jpg"]
        # Copy: the image reads both partitions ...
        assert image["status"] == "ok"
        assert sorted((e["fs_path"], e["partition_index"]) for e in image["files"]) == [
            ("img/a.jpg", 1), ("img/b.jpg", 2),
        ]
        # ... the folder has no partition 2: recorded as skipped, as in every
        # other extractor (#79); before, the row was left out without a word
        assert folder["status"] == "partial"
        assert folder["notes"] == [f"Skipped 1 image(s) on partition 2: {NO_EWF_PATHS_REASON}"]
        assert folder["skipped_files"] == [
            {"logical_path": "img/b.jpg", "partition_index": 2, "reason": NO_EWF_PATHS_REASON},
        ]
        [entry] = folder["files"]
        # A row of the folder without a partition number keeps -1
        assert (entry["fs_path"], entry["partition_index"]) == ("img/a.jpg", -1)
        assert "listed_partition_index" not in entry
        assert extracted_files(folder_output) == [entry["rel_path"]]


def many_images(root: Path, conn, evidence_id: int, count: int, partition: int = 2) -> list[str]:
    paths = [f"Users/bob/Pictures/p{number:02d}.jpg" for number in range(count)]
    for number, path in enumerate(paths):
        write_file(root, path, JPEG + bytes([number]))
        add_to_file_list(conn, evidence_id, f"/{path}", partition, inode=str(100 + number))
    return paths


@pytest.fixture
def threads(monkeypatch, ewf_image):
    """The parallel copy with up to four worker threads, whatever the processor
    (after ``ewf_image``, which turns the parallel copy off)."""
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", "1")
    monkeypatch.setenv("VMGO_MAX_WORKERS", "4")
    monkeypatch.setattr(parallel_extractor, "AUTO_WORKERS", 4)
    monkeypatch.setattr(parallel_extractor, "MAX_WORKERS_CAP", 4)


# 3 images: ParallelExtractor copies them with one handle; 22: worker threads
COPY_MODES = pytest.mark.parametrize("count", [3, 22], ids=["one-handle", "worker-threads"])


class TestWorkersOpenTheirPartition:
    """#228, points 2 and 4."""

    @COPY_MODES
    def test_partition_that_opens_as_another_in_the_workers_is_skipped(
        self, count, threads, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """The batch is the open partition 2; every worker gets the file system at offset 0."""
        root, other = tmp_path / "partition2", tmp_path / "offset0"
        paths = many_images(root, evidence_db, case_context.evidence_id, count)
        many_images(other, evidence_db, case_context.evidence_id, 0)
        for path in paths:
            write_file(other, path, b"another file")
        opened = patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(other, 0, ewf_paths))
        open_fs = PartitionFS(root, 2, EWF_PATHS)

        ok, manifest, _, _, output_dir = run(open_fs, extractor_registry, case_context, tmp_path)

        assert ok is True
        reason = "opening the partition gave partition 0 instead"
        assert manifest["status"] == "partial"
        assert manifest["notes"] == [f"Skipped {count} image(s) on partition 2: {reason}"]
        assert sorted(e["logical_path"] for e in manifest["skipped_files"]) == paths
        assert manifest["files"] == [] and manifest["error_count"] == 0
        assert opened, "the workers opened the partition"
        assert all(fs.read_paths == [] and fs.closed for fs in opened)
        assert open_fs.read_paths == []
        assert extracted_files(output_dir) == []
        assert finish_status(collector) == "partial"

    @COPY_MODES
    def test_partition_that_cannot_be_opened_in_the_workers_is_skipped(
        self, count, threads, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        root = tmp_path / "partition2"
        paths = many_images(root, evidence_db, case_context.evidence_id, count)
        patch_open(monkeypatch, _raise_runtime_error)

        ok, manifest, _, _, _ = run(
            PartitionFS(root, 2, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        reason = ("the partition could not be opened (RuntimeError: "
                  "Cannot open filesystem of partition 2)")
        assert manifest["notes"] == [f"Skipped {count} image(s) on partition 2: {reason}"]
        assert sorted(e["logical_path"] for e in manifest["skipped_files"]) == paths
        assert manifest["status"] == "partial"

    def test_worker_that_cannot_open_leaves_its_images_to_the_others(
        self, threads, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        root = tmp_path / "partition2"
        paths = many_images(root, evidence_db, case_context.evidence_id, 22)
        calls = []

        def first_open_fails(ewf_paths, index):
            calls.append(index)
            if len(calls) == 1:
                raise RuntimeError("busy")
            return PartitionFS(root, index, ewf_paths)

        opened = patch_open(monkeypatch, first_open_fails)

        ok, manifest, _, _, output_dir = run(
            PartitionFS(root, 2, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert manifest["extraction_mode"]["used_parallel"] is True
        assert len(calls) == manifest["extraction_mode"]["effective_workers"] >= 2
        assert manifest["status"] == "ok"
        assert sorted(e["fs_path"] for e in manifest["files"]) == paths
        assert len(extracted_files(output_dir)) == 22
        assert all(fs.closed for fs in opened)

    @COPY_MODES
    def test_handles_of_the_copy_are_closed(
        self, count, threads, ewf_image, collector, evidence_db,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        root = tmp_path / "partition2"
        paths = many_images(root, evidence_db, case_context.evidence_id, count)
        opened = patch_open(monkeypatch, lambda ewf_paths, index: PartitionFS(root, index, ewf_paths))

        ok, manifest, _, _, _ = run(
            PartitionFS(root, 2, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert sorted(e["fs_path"] for e in manifest["files"]) == paths
        assert opened and all(fs.closed for fs in opened)


class BrokenReadFS(AddressFS):
    """Reading an image whose name has "broken" fails after its first chunk."""

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        way, chunks = super().open_listed_for_stream(
            path, metadata_address=metadata_address, size=size, chunk_size=chunk_size,
        )
        if "broken" not in path:
            return way, chunks

        def failing():
            yield JPEG * 100
            raise IOError("read error in the image")

        return way, failing()


class TestPartlyWrittenCopy:
    """#228, point 3: every error path of the copy removes the file it began."""

    @pytest.fixture
    def two_images(self, evidence_db, case_context, tmp_path):
        root = tmp_path / "partition1"
        for name in ("good.jpg", "broken.jpg"):
            write_file(root, f"img/{name}", JPEG * 200)
            add_to_file_list(evidence_db, case_context.evidence_id, f"/img/{name}", 1, inode="5")
        return root

    @pytest.fixture
    def copy_mode(self, request, monkeypatch, two_images, ewf_image):
        """Sequential copy of the extractor, or of ParallelExtractor with its own handle
        (after ``ewf_image``, which turns the parallel copy off)."""
        monkeypatch.setenv("VMGO_PARALLEL_IMAGES", request.param)
        monkeypatch.setattr(
            parallel_extractor.ParallelExtractor, "_create_evidence_fs",
            lambda self: BrokenReadFS(two_images, self.partition_index, self.ewf_paths),
        )
        return request.param

    @pytest.mark.parametrize("copy_mode", ["0", "1"], ids=["sequential", "parallel"], indirect=True)
    def test_read_error_leaves_no_partly_written_file(
        self, copy_mode, two_images, ewf_image, collector,
        extractor_registry, case_context, tmp_path,
    ):
        ok, manifest, _, _, output_dir = run(
            BrokenReadFS(two_images, 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        [entry] = manifest["files"]
        assert entry["fs_path"] == "img/good.jpg"
        assert extracted_files(output_dir) == [entry["rel_path"]]
        [failed] = manifest["failed_files"]
        assert failed["logical_path"] == "img/broken.jpg"
        assert failed["reason"] == "read error in the image"
        assert manifest["error_count"] == 1
        assert manifest["status"] == "partial"

    @pytest.mark.parametrize("copy_mode", ["0", "1"], ids=["sequential", "parallel"], indirect=True)
    def test_error_after_the_copy_leaves_no_file(
        self, copy_mode, two_images, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """The copy is complete when the signature check fails: it is not in the manifest, so it goes."""
        def fail(header):
            raise ValueError("signature check failed")

        monkeypatch.setattr(extractors.image_signatures, "detect_image_type", fail)

        ok, manifest, _, _, output_dir = run(
            BrokenReadFS(two_images, 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert extracted_files(output_dir) == []
        assert manifest["files"] == []
        assert sorted(
            (e["logical_path"], e["reason"]) for e in manifest["failed_files"]
        ) == [("img/broken.jpg", "read error in the image"), ("img/good.jpg", "signature check failed")]
        assert manifest["error_count"] == 2

    def test_reason_names_a_copy_that_cannot_be_removed(self, tmp_path, monkeypatch):
        copy = tmp_path / "a.jpg"
        copy.write_bytes(b"part")

        def refuse(self, missing_ok=False):
            raise PermissionError("read-only")

        monkeypatch.setattr(Path, "unlink", refuse)

        reason = remove_partial_copy(IOError("read error"), copy, "img/a.jpg")

        assert reason == "read error (the partly written copy img/a.jpg could not be removed: read-only)"

    def test_reason_of_a_copy_that_was_removed_or_never_begun(self, tmp_path):
        copy = tmp_path / "a.jpg"
        copy.write_bytes(b"part")

        assert remove_partial_copy(IOError("read error"), copy, "a.jpg") == "read error"
        assert not copy.exists()
        assert remove_partial_copy(IOError("read error"), copy, "a.jpg") == "read error"  # already gone
        assert remove_partial_copy(IOError("open failed"), None, None) == "open failed"


WOF_CONTENT = b"\x89PNG\r\n\x1a\n" + bytes(range(256)) * 10


class WofFS(PartitionFS):
    """``logo.png`` is stored compressed (WOF): decompressed, or not readable if ``wof_error`` is set."""

    wof_error: str | None = None

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        if not path.endswith("logo.png"):
            return super().open_listed_for_stream(
                path, metadata_address=metadata_address, size=size, chunk_size=chunk_size,
            )
        error = self.wof_error

        def read(listed):
            listed.stored_as = "wof_xpress4k"
            if error:
                raise WofError(error)
            yield WOF_CONTENT

        return READ_BY_PATH, ListedChunks(read)


class TestWofCompressedImage:
    """#228, point 5. The read itself: tests/core/test_evidence_fs_listed_read*.py."""

    @pytest.fixture
    def wof_root(self, evidence_db, case_context, tmp_path):
        root = tmp_path / "partition1"
        # The default stream of a WOF file: zeros of the size of the file
        write_file(root, "Program Files/WindowsApps/app/logo.png", bytes(len(WOF_CONTENT)))
        write_file(root, "img/plain.jpg", JPEG * 100)
        for path in ("Program Files/WindowsApps/app/logo.png", "img/plain.jpg"):
            add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1, inode="5")
        return root

    @pytest.fixture
    def copy_mode(self, request, monkeypatch, wof_root, ewf_image):
        monkeypatch.setenv("VMGO_PARALLEL_IMAGES", request.param)
        monkeypatch.setattr(
            parallel_extractor.ParallelExtractor, "_create_evidence_fs",
            lambda self: WofFS(wof_root, self.partition_index, self.ewf_paths),
        )
        return request.param

    @pytest.mark.parametrize("copy_mode", ["0", "1"], ids=["sequential", "parallel"], indirect=True)
    def test_decompressed_image_says_how_it_was_stored(
        self, copy_mode, wof_root, ewf_image, collector,
        extractor_registry, case_context, tmp_path,
    ):
        ok, manifest, callbacks, _, output_dir = run(
            WofFS(wof_root, 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert manifest["status"] == "ok"
        entries = {e["filename"]: e for e in manifest["files"]}
        assert entries["logo.png"]["stored_as"] == "wof_xpress4k"
        assert entries["logo.png"]["sha256"] == hashlib.sha256(WOF_CONTENT).hexdigest()
        assert "stored_as" not in entries["plain.jpg"]
        assert manifest["stored_compressed"]["count"] == 1
        assert manifest["sparse_files"]["count"] == 0
        copy = output_dir / "extracted" / entries["logo.png"]["rel_path"]
        assert copy.read_bytes() == WOF_CONTENT
        assert any("1 decompressed from WOF" in message for message in log_messages(callbacks))

    @pytest.mark.parametrize("copy_mode", ["0", "1"], ids=["sequential", "parallel"], indirect=True)
    def test_wof_image_that_cannot_be_read_is_a_failed_copy(
        self, copy_mode, wof_root, ewf_image, collector,
        extractor_registry, case_context, tmp_path, monkeypatch,
    ):
        """Before, it was skipped as sparse and only counted."""
        monkeypatch.setattr(WofFS, "wof_error", "the file is stored in a WIM file (WIMBoot)")

        ok, manifest, _, _, output_dir = run(
            WofFS(wof_root, 1, EWF_PATHS), extractor_registry, case_context, tmp_path,
        )

        assert ok is True
        assert manifest["status"] == "partial"
        [failed] = manifest["failed_files"]
        assert failed["logical_path"] == "Program Files/WindowsApps/app/logo.png"
        assert failed["reason"] == "the file is stored in a WIM file (WIMBoot)"
        assert failed["stored_as"] == "wof_xpress4k"
        assert manifest["sparse_files"]["count"] == 0
        assert manifest["stored_compressed"]["count"] == 0
        [entry] = manifest["files"]
        assert entry["fs_path"] == "img/plain.jpg"
        assert extracted_files(output_dir) == [entry["rel_path"]]
        assert finish_status(collector) == "partial"
