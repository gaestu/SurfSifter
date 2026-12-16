"""Filesystem Images copies a picture kept in an alternate data stream as that stream (issue #227).

The file list has a row of its own for an alternate data stream of a file
(``notes.txt:x.jpg``), and the discovery of Filesystem Images takes it by
its ending. Read by its path, The Sleuth Kit opened the entry of the file,
and the copy was the content of ``notes.txt`` under the name of the stream.
Now the stream is read, by the metadata address of the row and by its path.

The whole run on a real NTFS image (``mkntfs``, ``ntfscp``,
``ewfacquirestream``; read with pyewf and pytsk3): file list rows as ``fls``
writes them, the sequential copy and the parallel copy with its worker
threads (which start with 20 images), ``manifest.json``. Names that differ
only in case are in ``test_filesystem_images_ntfs_image.py``.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib
import json

import pytest

from core.evidence_fs import PyEwfTskFS
from tests.fixtures.file_list_discovery import mock_callbacks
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
# 24 images, so that the parallel copy starts worker threads (it needs 20)
FILES = {f"photo {number:02d}.jpg": JPEG + bytes([number]) * (2000 + 100 * number) for number in range(24)}
# The file of the stream starts like a picture too, so a copy of it would
# pass a check of the signature
FILES["notes.txt"] = JPEG + b"the file itself " * 400
STREAMS = {"notes.txt": {"x.jpg": JPEG + b"S" * 3000}}
STREAM_ROW = "notes.txt:x.jpg"
STREAM_CONTENT = STREAMS["notes.txt"]["x.jpg"]
PICTURES = [name for name in FILES if name.endswith(".jpg")] + [STREAM_ROW]


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_image_streams"), FILES, streams=STREAMS)


def run(e01, evidence_db, case_context, extractor_registry, output_dir, import_source):
    """Run Filesystem Images on the image with the rows of the pictures and of ``notes.txt``."""
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    try:
        add_listed_rows(
            evidence_db, case_context.evidence_id, evidence_fs, [*PICTURES, "notes.txt"],
            import_source=import_source,
        )
        ok = extractor_registry.get("filesystem_images").run_extraction(
            evidence_fs, output_dir,
            {
                "evidence_id": case_context.evidence_id,
                "evidence_label": case_context.evidence_label,
                "db_manager": case_context.manager,
                "min_size_bytes": 0,
            },
            mock_callbacks(),
        )
    finally:
        evidence_fs.close()
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert ok is True
    assert manifest["status"] == "ok"
    return manifest


@pytest.mark.parametrize("import_source, read_by", [
    ("fls", "metadata_address"),
    # A row of a CSV import of an older case is read by its path, as before
    ("ftk", "path"),
], ids=["by_address", "by_path"])
@pytest.mark.parametrize("parallel", ["0", "1"], ids=["sequential", "parallel"])
def test_a_picture_in_a_stream_is_copied_with_the_bytes_of_the_stream(
    parallel, import_source, read_by, e01, evidence_db, case_context, extractor_registry, tmp_path, monkeypatch,
):
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", parallel)
    output_dir = tmp_path / "output"

    manifest = run(e01, evidence_db, case_context, extractor_registry, output_dir, import_source)

    assert manifest["extraction_mode"]["used_parallel"] is (parallel == "1")
    entries = {entry["fs_path"]: entry for entry in manifest["files"]}
    # notes.txt itself is no picture; its stream is
    assert set(entries) == set(PICTURES)
    assert manifest["read_by"] == {read_by: len(PICTURES), ({"metadata_address", "path"} - {read_by}).pop(): 0}
    entry = entries[STREAM_ROW]
    content = (output_dir / "extracted" / entry["rel_path"]).read_bytes()
    assert content == STREAM_CONTENT
    assert content != FILES["notes.txt"]
    assert (entry["read_by"], entry["md5"], entry["sha256"]) == (
        read_by, hashlib.md5(STREAM_CONTENT).hexdigest(), hashlib.sha256(STREAM_CONTENT).hexdigest(),
    )
    # The other pictures are copied as before
    for name in PICTURES[:-1]:
        assert entries[name]["read_by"] == read_by
        assert (output_dir / "extracted" / entries[name]["rel_path"]).read_bytes() == FILES[name]
