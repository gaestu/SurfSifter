"""The export of the File List tab writes each row with its own content, on a real NTFS image (issue #227).

An exported file was read by its path: the row of an alternate data stream
(``notes.txt:x.jpg``) was written with the bytes of the file itself, and two
names of one folder that differ only in case (``twin.jpg``, ``TWIN.jpg``)
were both written with the bytes of one of the two. Now ``FileExportTask``
reads by the metadata address of the row where the entry there is proven to
be the listed file.

The image is made with ``mkntfs``, ``ntfscp`` and ``ewfacquirestream``; the
task opens it itself (``open_evidence_fs``, pyewf and pytsk3). The rows come
from ``list_file_list_rows`` of a real evidence database, and the requests are
made of them as the File List tab makes them, so the address a read may use
is decided by the rule of the application, not by the test.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import pytest

from app.data import CaseDataAccess, discard_case_stats_cache
from app.services.file_export_worker import FileExportRequest, FileExportTask
from core.evidence_fs import PyEwfTskFS
from tests.fixtures.ntfs_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    add_listed_rows,
    make_ntfs_e01,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]

JPEG = b"\xff\xd8\xff\xe0"
FILES = {
    # Two names that differ only in case, of the same size
    "twin.jpg": JPEG + b"lower" * 800,
    "TWIN.jpg": JPEG + b"UPPER" * 800,
    "notes.txt": b"plain notes " * 300,
}
STREAMS = {"notes.txt": {"x.jpg": JPEG + b"S" * 3000}}
STREAM_ROW = "notes.txt:x.jpg"
STREAM_CONTENT = STREAMS["notes.txt"]["x.jpg"]
# Row -> the name of its export (a colon is not kept in a file name)
EXPORTED_AS = {"twin.jpg": "twin.jpg", "TWIN.jpg": "TWIN.jpg", "notes.txt": "notes.txt", STREAM_ROW: "notes.txt_x.jpg"}


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_export"), FILES, streams=STREAMS)


def export(e01, evidence_db, case_context, tmp_path, import_source) -> dict:
    """Export every row of the file list as the File List tab does: row -> exported content."""
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    try:
        add_listed_rows(evidence_db, case_context.evidence_id, evidence_fs, import_source=import_source)
    finally:
        evidence_fs.close()
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    try:
        rows = data.list_file_list_rows(case_context.evidence_id)
    finally:
        data.close()
        discard_case_stats_cache(case_context.case_db_path)
    assert {row["file_path"] for row in rows} == {f"/{name}" for name in EXPORTED_AS}
    # As FileListTab._export_selected_files makes them
    requests = [
        FileExportRequest(
            file_path=row["file_path"],
            partition_index=row.get("partition_index"),
            metadata_address=row.get("metadata_address"),
            size_bytes=row.get("listed_size"),
        )
        for row in rows
    ]
    dest = tmp_path / "out"
    dest.mkdir()

    result = FileExportTask({"source_path": str(e01)}, requests, dest).run_task()

    assert (result.exported, result.failed, result.errors) == (len(EXPORTED_AS), 0, [])
    assert sorted(path.name for path in dest.iterdir()) == sorted(EXPORTED_AS.values())
    return {row: (dest / name).read_bytes() for row, name in EXPORTED_AS.items()}, result


def test_each_row_is_exported_with_its_own_content(e01, evidence_db, case_context, tmp_path):
    exported, result = export(e01, evidence_db, case_context, tmp_path, "fls")

    assert exported == {**FILES, STREAM_ROW: STREAM_CONTENT}
    # The stream row: the bytes of the stream, never those of the file
    assert exported[STREAM_ROW] != FILES["notes.txt"]
    # Two names that differ only in case: two files, each its own
    assert exported["twin.jpg"] != exported["TWIN.jpg"]
    # The record of the export says how the files were read
    assert (result.read_by_metadata_address, result.read_by_path) == (len(EXPORTED_AS), 0)
    assert f"read_by_metadata_address={len(EXPORTED_AS)}, read_by_path=0" in result.log_text()


def test_rows_without_a_usable_address_are_exported_by_their_path(e01, evidence_db, case_context, tmp_path):
    """Rows of a CSV import of an older case have no address: the files are
    read by their path, as before."""
    exported, result = export(e01, evidence_db, case_context, tmp_path, "ftk")

    assert exported["notes.txt"] == FILES["notes.txt"]
    # The path of a stream is still read as the stream
    assert exported[STREAM_ROW] == STREAM_CONTENT
    # By path the two names are one file, as before
    assert exported["twin.jpg"] == exported["TWIN.jpg"]
    assert exported["twin.jpg"] in (FILES["twin.jpg"], FILES["TWIN.jpg"])
    assert (result.read_by_metadata_address, result.read_by_path) == (0, len(EXPORTED_AS))
