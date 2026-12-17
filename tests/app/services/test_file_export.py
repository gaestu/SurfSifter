"""Tests for evidence_access helpers and FileExportTask worker."""
from __future__ import annotations

import io
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from app.services.evidence_access import (
    EvidenceAccessError,
    evidence_has_source,
    open_evidence_fs,
)
from app.services.file_export_worker import (
    FileExportRequest,
    FileExportResult,
    FileExportTask,
    _safe_filename,
    _unique_dest,
)


# ---------------------------------------------------------------------------
# evidence_has_source
# ---------------------------------------------------------------------------


class TestEvidenceHasSource:
    def test_none_evidence(self):
        assert evidence_has_source(None) is False

    def test_empty_source_path(self):
        assert evidence_has_source({"source_path": ""}) is False

    def test_missing_source_path_key(self):
        assert evidence_has_source({"label": "foo"}) is False

    def test_nonexistent_path(self, tmp_path: Path):
        p = tmp_path / "does_not_exist.E01"
        assert evidence_has_source({"source_path": str(p)}) is False

    def test_existing_directory(self, tmp_path: Path):
        assert evidence_has_source({"source_path": str(tmp_path)}) is True

    def test_existing_file(self, tmp_path: Path):
        f = tmp_path / "image.E01"
        f.write_bytes(b"\x00")
        assert evidence_has_source({"source_path": str(f)}) is True


# ---------------------------------------------------------------------------
# open_evidence_fs – unit tests (no real E01 images)
# ---------------------------------------------------------------------------


class TestOpenEvidenceFs:
    def test_empty_source_path_raises(self):
        with pytest.raises(EvidenceAccessError, match="no source_path"):
            open_evidence_fs({"source_path": ""})

    def test_nonexistent_raises(self, tmp_path: Path):
        with pytest.raises(EvidenceAccessError, match="not found"):
            open_evidence_fs({"source_path": str(tmp_path / "nope.E01")})

    def test_directory_opens_mounted_fs(self, tmp_path: Path):
        with patch("app.services.evidence_access.MountedFS") as mock_cls:
            mock_cls.return_value = MagicMock()
            fs = open_evidence_fs({"source_path": str(tmp_path)})
            mock_cls.assert_called_once_with(tmp_path)
            assert fs is mock_cls.return_value

    def test_unsupported_format_raises(self, tmp_path: Path):
        f = tmp_path / "image.dd"
        f.write_bytes(b"\x00")
        with pytest.raises(EvidenceAccessError, match="Unsupported"):
            open_evidence_fs({"source_path": str(f)})

    @pytest.mark.parametrize("name", ["image.E02", "image.e03", "image.Ex01", "image.001"])
    def test_a_later_segment_or_another_format_is_not_opened(self, tmp_path: Path, name: str):
        # An image is opened by its first segment, .E01 (#196); libewf does
        # not open a set from a later segment
        f = tmp_path / name
        f.write_bytes(b"\x00")
        with (
            patch("app.services.evidence_access.PyEwfTskFS") as mock_cls,
            pytest.raises(EvidenceAccessError, match=r"Unsupported evidence format.*first segment, \.E01"),
        ):
            open_evidence_fs({"source_path": str(f)})
        mock_cls.assert_not_called()

    def test_e01_opens_pyewf(self, tmp_path: Path):
        f = tmp_path / "image.E01"
        f.write_bytes(b"\x00")
        with (
            patch("app.services.evidence_access.find_ewf_segments", return_value=[f]),
            patch("app.services.evidence_access.PyEwfTskFS") as mock_cls,
        ):
            mock_cls.return_value = MagicMock(fs_type="NTFS")
            fs = open_evidence_fs({"source_path": str(f), "partition_index": 2})
            mock_cls.assert_called_once_with([f], partition_index=2)
            assert fs is mock_cls.return_value


# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------


class TestSafeFilename:
    def test_clean_name_unchanged(self):
        assert _safe_filename("readme.txt") == "readme.txt"

    def test_special_chars_replaced(self):
        assert _safe_filename('a<b>c:d"e') == "a_b_c_d_e"

    def test_empty_becomes_unnamed(self):
        assert _safe_filename("") == "unnamed"

    def test_dots_only_becomes_unnamed(self):
        assert _safe_filename("...") == "unnamed"


class TestUniqueDest:
    def test_no_collision(self, tmp_path: Path):
        result = _unique_dest(tmp_path, "file.txt")
        assert result == tmp_path / "file.txt"

    def test_collision_appends_counter(self, tmp_path: Path):
        (tmp_path / "file.txt").write_text("existing")
        result = _unique_dest(tmp_path, "file.txt")
        assert result == tmp_path / "file_1.txt"

    def test_multiple_collisions(self, tmp_path: Path):
        (tmp_path / "file.txt").write_text("a")
        (tmp_path / "file_1.txt").write_text("b")
        result = _unique_dest(tmp_path, "file.txt")
        assert result == tmp_path / "file_2.txt"


# ---------------------------------------------------------------------------
# FileExportResult
# ---------------------------------------------------------------------------


class TestFileExportResult:
    def test_total(self):
        r = FileExportResult(exported=3, failed=2)
        assert r.total == 5

    def test_summary_all_ok(self):
        r = FileExportResult(exported=5)
        assert "5" in r.summary_message()
        assert "failed" not in r.summary_message().lower()

    def test_summary_with_errors(self):
        r = FileExportResult(exported=2, failed=1, errors=["bad: reason"])
        msg = r.summary_message()
        assert "2" in msg
        assert "1" in msg
        assert "bad: reason" in msg

    def test_log_text_says_how_the_files_were_read(self):
        """The ``process_log`` row of an export (issue #227)."""
        r = FileExportResult(exported=3, failed=1, read_by_metadata_address=2, read_by_path=1)

        assert r.log_text() == (
            "exported=3, failed=1, read_by_metadata_address=2, read_by_path=1, decompressed=0"
        )

    def test_log_text_names_the_files_written_decompressed(self):
        from app.services.file_export_worker import DECOMPRESSED_LOG_LIMIT

        r = FileExportResult(exported=1, read_by_path=1, decompressed=["/Windows/a.dll (wof_xpress4k)"])

        assert r.log_text().splitlines() == [
            "exported=1, failed=0, read_by_metadata_address=0, read_by_path=1, decompressed=1",
            "Stored compressed by Windows (WOF), written decompressed:",
            "  /Windows/a.dll (wof_xpress4k)",
        ]

        many = FileExportResult(decompressed=[f"/f{n} (wof_xpress4k)" for n in range(DECOMPRESSED_LOG_LIMIT + 3)])
        lines = many.log_text().splitlines()
        assert len(lines) == DECOMPRESSED_LOG_LIMIT + 3
        assert lines[-1] == "  ... and 3 more"


# ---------------------------------------------------------------------------
# FileExportTask – integration-style tests with a mock EvidenceFS
# ---------------------------------------------------------------------------


class _ListedByPath:
    """The listed read of a stand-in (issue #227): by path, through its
    ``open_for_stream``; what the worker handed in of the file list row is
    kept in ``listed_reads``."""

    partition_index: Any = None

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        if not hasattr(self, "listed_reads"):
            self.listed_reads = []
        self.listed_reads.append((path, metadata_address, size))
        return "path", self.open_for_stream(path, chunk_size)


class _FakeFS(_ListedByPath):
    """Minimal in-memory EvidenceFS stand-in."""

    def __init__(self, files: Dict[str, bytes], partition_index: Any = None):
        self._files = files
        self.closed = False
        self.partition_index = partition_index

    def open_for_stream(self, path: str, chunk_size: int = 65536) -> Iterator[bytes]:
        if path not in self._files:
            raise FileNotFoundError(path)
        data = self._files[path]
        for i in range(0, len(data), chunk_size):
            yield data[i: i + chunk_size]

    def close(self) -> None:
        self.closed = True


class TestFileExportTask:
    """Test FileExportTask.run_task() with a mock evidence factory."""

    @pytest.fixture()
    def evidence_dict(self, tmp_path: Path) -> Dict[str, Any]:
        # Point at a temporary dir so evidence_has_source would pass
        return {"source_path": str(tmp_path), "partition_index": None}

    def _run_task(
        self,
        evidence: Dict[str, Any],
        files: List[FileExportRequest],
        dest: Path,
        fake_fs: _FakeFS,
    ) -> FileExportResult:
        """Create a task, patch the FS factory, and run synchronously."""
        task = FileExportTask(evidence, files, dest)
        with patch(
            "app.services.file_export_worker.open_evidence_fs",
            return_value=fake_fs,
        ):
            return task.run_task()

    def test_export_single_file(self, evidence_dict, tmp_path):
        dest = tmp_path / "out"
        dest.mkdir()
        fake = _FakeFS({"/docs/hello.txt": b"Hello, world!"})
        result = self._run_task(
            evidence_dict,
            [FileExportRequest("/docs/hello.txt")],
            dest,
            fake,
        )
        assert result.exported == 1
        assert result.failed == 0
        assert (dest / "hello.txt").read_bytes() == b"Hello, world!"

    def test_export_multiple_files(self, evidence_dict, tmp_path):
        dest = tmp_path / "out"
        dest.mkdir()
        fake = _FakeFS({
            "/a.txt": b"AAA",
            "/b.txt": b"BBB",
        })
        result = self._run_task(
            evidence_dict,
            [FileExportRequest("/a.txt"), FileExportRequest("/b.txt")],
            dest,
            fake,
        )
        assert result.exported == 2
        assert (dest / "a.txt").read_bytes() == b"AAA"
        assert (dest / "b.txt").read_bytes() == b"BBB"

    def test_name_collision_deduplicates(self, evidence_dict, tmp_path):
        dest = tmp_path / "out"
        dest.mkdir()
        fake = _FakeFS({
            "/dir1/report.txt": b"one",
            "/dir2/report.txt": b"two",
        })
        result = self._run_task(
            evidence_dict,
            [
                FileExportRequest("/dir1/report.txt"),
                FileExportRequest("/dir2/report.txt"),
            ],
            dest,
            fake,
        )
        assert result.exported == 2
        assert (dest / "report.txt").read_bytes() == b"one"
        assert (dest / "report_1.txt").read_bytes() == b"two"

    def test_missing_file_counted_as_failed(self, evidence_dict, tmp_path):
        dest = tmp_path / "out"
        dest.mkdir()
        fake = _FakeFS({})
        result = self._run_task(
            evidence_dict,
            [FileExportRequest("/nope.bin")],
            dest,
            fake,
        )
        assert result.exported == 0
        assert result.failed == 1
        assert "not found" in result.errors[0]

    def test_cancellation(self, evidence_dict, tmp_path):
        """Task respects cancellation between files."""
        dest = tmp_path / "out"
        dest.mkdir()
        fake = _FakeFS({"/a.txt": b"A", "/b.txt": b"B"})

        task = FileExportTask(
            evidence_dict,
            [FileExportRequest("/a.txt"), FileExportRequest("/b.txt")],
            dest,
        )
        # Cancel before running
        task.cancel()

        with patch(
            "app.services.file_export_worker.open_evidence_fs",
            return_value=fake,
        ):
            from app.services.workers import TaskCancelled
            with pytest.raises(TaskCancelled):
                task.run_task()

    def test_evidence_access_error_fails_whole_group(self, evidence_dict, tmp_path):
        """If the evidence cannot be opened, all files in that partition fail."""
        dest = tmp_path / "out"
        dest.mkdir()
        task = FileExportTask(
            evidence_dict,
            [FileExportRequest("/a.txt"), FileExportRequest("/b.txt")],
            dest,
        )
        with patch(
            "app.services.file_export_worker.open_evidence_fs",
            side_effect=EvidenceAccessError("boom"),
        ):
            result = task.run_task()

        assert result.exported == 0
        assert result.failed == 2
        assert all("boom" in e for e in result.errors)

    def test_address_and_size_of_the_row_reach_the_read(self, evidence_dict, tmp_path):
        """A file is read as a file of the file list: by the metadata address
        of its row where the file system can prove the entry (issue #227)."""
        dest = tmp_path / "out"
        dest.mkdir()
        fs = _FakeFS({"/a.jpg": b"lower", "/A.jpg": b"UPPER"}, partition_index=2)

        result = self._run_task(
            evidence_dict,
            [
                FileExportRequest("/a.jpg", partition_index=2, metadata_address=66, size_bytes=5),
                FileExportRequest("/A.jpg", partition_index=2, metadata_address=67, size_bytes=5),
            ],
            dest, fs,
        )

        assert result.exported == 2
        assert fs.listed_reads == [("/a.jpg", 66, 5), ("/A.jpg", 67, 5)]

    @pytest.mark.parametrize(
        "opened_partition, request_partition",
        [(0, 2), (2, None), (None, 2), (-1, 2)],
        ids=["opened-as-another-partition", "request-without-partition", "folder-evidence", "partition-not-known"],
    )
    def test_address_is_not_used_on_another_partition(
        self, evidence_dict, tmp_path, opened_partition, request_partition,
    ):
        """An address belongs to the partition it was listed for."""
        dest = tmp_path / "out"
        dest.mkdir()
        fs = _FakeFS({"/a.jpg": b"content"}, partition_index=opened_partition)

        result = self._run_task(
            evidence_dict,
            [FileExportRequest("/a.jpg", partition_index=request_partition, metadata_address=66, size_bytes=7)],
            dest, fs,
        )

        assert result.exported == 1
        assert fs.listed_reads == [("/a.jpg", None, 7)]
        assert (dest / "a.jpg").read_bytes() == b"content"

    def test_result_records_how_each_file_was_read(self, evidence_dict, tmp_path):
        """By metadata address or by path, and a file that Windows stores
        compressed (WOF) and that was written decompressed (issue #227)."""
        from core.evidence_fs import ListedChunks

        class _Listed:
            partition_index = 2

            def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
                def chunks(listed):
                    if path.endswith(".dll"):
                        listed.stored_as = "wof_xpress4k"
                    yield path.encode()

                return ("metadata_address" if metadata_address else "path"), ListedChunks(chunks)

            def close(self):
                pass

        dest = tmp_path / "out"
        dest.mkdir()

        result = self._run_task(
            evidence_dict,
            [
                FileExportRequest("/a.txt", 2, metadata_address=64, size_bytes=6),
                FileExportRequest("/b.dll", 2, metadata_address=65, size_bytes=6),
                FileExportRequest("/c.txt", 2),
            ],
            dest, _Listed(),
        )

        assert (result.exported, result.read_by_metadata_address, result.read_by_path) == (3, 2, 1)
        assert result.decompressed == ["/b.dll (wof_xpress4k)"]

    def test_failed_export_is_not_counted_as_read(self, evidence_dict, tmp_path):
        dest = tmp_path / "out"
        dest.mkdir()

        result = self._run_task(evidence_dict, [FileExportRequest("/gone.txt")], dest, _FakeFS({}))

        assert (result.failed, result.read_by_metadata_address, result.read_by_path) == (1, 0, 0)

    def test_request_without_a_row_is_read_by_path(self, evidence_dict, tmp_path):
        dest = tmp_path / "out"
        dest.mkdir()
        fs = _FakeFS({"/a.jpg": b"content"}, partition_index=2)

        self._run_task(evidence_dict, [FileExportRequest("/a.jpg", partition_index=2)], dest, fs)

        assert fs.listed_reads == [("/a.jpg", None, None)]

    def test_folder_evidence_is_read_as_before(self, tmp_path):
        """``MountedFS`` reads by path whatever the request says."""
        from core.evidence_fs import MountedFS

        evidence = tmp_path / "evidence"
        evidence.mkdir()
        (evidence / "a.jpg").write_bytes(b"content")
        dest = tmp_path / "out"
        dest.mkdir()
        task = FileExportTask(
            {"source_path": str(evidence)},
            [FileExportRequest("/a.jpg", partition_index=None, metadata_address=66, size_bytes=7)],
            dest,
        )
        with patch("app.services.file_export_worker.open_evidence_fs", return_value=MountedFS(evidence)):
            result = task.run_task()

        assert (result.exported, result.failed) == (1, 0)
        assert (dest / "a.jpg").read_bytes() == b"content"

    def test_csv_evidence_has_no_source(self):
        """CSV-imported evidence (no source_path) → evidence_has_source is False."""
        assert evidence_has_source({"source_path": ""}) is False
        assert evidence_has_source({}) is False

    def test_partial_file_cleaned_up_on_failure(self, evidence_dict, tmp_path):
        """When streaming fails mid-write, the partial output file is removed."""
        dest = tmp_path / "out"
        dest.mkdir()

        class _FailMidStream(_ListedByPath):
            def open_for_stream(self, path, chunk_size=65536):
                yield b"partial content"
                raise OSError("disk read error")

            def close(self):
                pass

        result = self._run_task(
            evidence_dict,
            [FileExportRequest("/bad.bin")],
            dest,
            _FailMidStream(),
        )
        assert result.failed == 1
        # The partial file should have been cleaned up
        assert not (dest / "bad.bin").exists()

    def test_missing_file_no_leftover(self, evidence_dict, tmp_path):
        """FileNotFoundError also cleans up any empty file that was created."""
        dest = tmp_path / "out"
        dest.mkdir()

        class _RaiseOnStream(_ListedByPath):
            """FS that raises FileNotFoundError on stream open."""
            def open_for_stream(self, path, chunk_size=65536):
                raise FileNotFoundError(path)

            def close(self):
                pass

        result = self._run_task(
            evidence_dict,
            [FileExportRequest("/ghost.txt")],
            dest,
            _RaiseOnStream(),
        )
        assert result.failed == 1
        assert not (dest / "ghost.txt").exists()


# ---------------------------------------------------------------------------
# MountedFS path-traversal confinement
# ---------------------------------------------------------------------------


class TestMountedFsConfinement:
    """Verify _resolve_under_mount blocks escapes via open_for_stream / walk_directory."""

    def test_open_for_stream_blocks_traversal(self, tmp_path: Path):
        from core.evidence_fs import MountedFS

        mount = tmp_path / "evidence"
        mount.mkdir()
        (mount / "legit.txt").write_text("ok")

        # Create a file *outside* the mount
        (tmp_path / "secret.txt").write_text("do-not-read")

        fs = MountedFS(mount)

        with pytest.raises(ValueError, match="traversal"):
            list(fs.open_for_stream("../secret.txt"))

    def test_walk_directory_blocks_traversal(self, tmp_path: Path):
        from core.evidence_fs import MountedFS

        mount = tmp_path / "evidence"
        mount.mkdir()

        fs = MountedFS(mount)

        with pytest.raises(ValueError, match="traversal"):
            list(fs.walk_directory("../../etc"))
