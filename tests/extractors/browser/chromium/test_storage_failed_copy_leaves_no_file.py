"""Chromium Storage: a file that cannot be copied leaves no partly written copy (issue #227).

The files of a storage folder are copied in chunks. A read that failed after
the first chunk left an empty or partly written file in the copy of the
folder, which the ingestion would read as the file. Since the files are read
through ``listed_file_read``, a file that Windows stores compressed and that
cannot be read fails in the same way.
"""
from __future__ import annotations

from tests.extractors.test_directory_evidence_partitions import (  # noqa: F401  (fixtures)
    CHROMIUM_STORAGE,
    evidence_conn,
    list_case_files,
    run_extractor,
    write_case_files,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    make_partition_roots,
    patch_open_ewf_partition,
)


class BreaksInTheLog(PartitionFS):
    """The read of ``000003.log`` ends after its first chunk."""

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        if not path.endswith("000003.log"):
            yield from super().open_for_stream(path, chunk_size)
            return
        yield b"first chunk"
        raise OSError(f"read error at {path}")


def test_file_that_fails_while_it_is_copied_is_removed(
    case_context, evidence_conn, tmp_path, monkeypatch, run_extractor,
):
    case = CHROMIUM_STORAGE
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[2], case, "partition 2")
    patch_open_ewf_partition(monkeypatch, roots, fs_class=BreaksInTheLog)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, PartitionFS(roots[1], 1, EWF_PATHS))

    (entry,) = run.manifest["storage_locations"]
    assert (entry["file_count"], entry["failed_count"]) == (1, 1)
    copied = sorted(
        path.name for path in (run.output_dir / entry["extracted_path"]).rglob("*") if path.is_file()
    )
    assert copied == ["CURRENT"]
