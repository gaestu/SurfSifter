"""Filesystem Images on a real NTFS image: every image is read by its metadata address (issue #224).

The whole run: file list rows as ``fls`` writes them, ``PyEwfTskFS`` with
pyewf and pytsk3, the sequential copy and the parallel copy with its worker
threads, ``manifest.json``. The copies and their hashes are those of the
files that were put into the image, also for two names that differ only in
case, where the read by path gave both rows the content of one file.

The guards of the read are in ``tests/core/test_evidence_fs_listed_read.py``
(stand-in) and ``tests/core/test_evidence_fs_listed_read_ntfs_image.py``.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib
import json

import pytest

from core.evidence_fs import PyEwfTskFS
from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks
from tests.fixtures.ntfs_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    make_ntfs_e01,
    root_addresses,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]

JPEG = b"\xff\xd8\xff\xe0"
# 24 images, so that the parallel copy starts worker threads (it needs 20)
FILES = {f"photo {number:02d}.jpg": JPEG + bytes([number]) * (2000 + 100 * number) for number in range(24)}
FILES["case.jpg"] = JPEG + b"lower" * 1000
FILES["CASE.jpg"] = JPEG + b"UPPER" * 1000


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_image"), FILES)


@pytest.mark.parametrize("parallel", ["0", "1"], ids=["sequential", "parallel"])
def test_run_reads_every_image_by_its_address_with_the_hashes_of_the_files(
    parallel, e01, evidence_db, case_context, extractor_registry, tmp_path, monkeypatch,
):
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", parallel)
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    try:
        listed = root_addresses(evidence_fs)
        for name, content in FILES.items():
            # The form of an fls row on NTFS: <MFT entry>-<attribute type>-<attribute id>
            add_to_file_list(
                evidence_db, case_context.evidence_id, f"/{name}", 0,
                inode=f"{listed[name]}-128-2", import_source="fls",
            )
            evidence_db.execute(
                "UPDATE file_list SET size_bytes = ? WHERE file_path = ?", (len(content), f"/{name}"),
            )
        output_dir = tmp_path / "output"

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
    assert manifest["extraction_mode"]["used_parallel"] is (parallel == "1")
    assert manifest["read_by"] == {"metadata_address": len(FILES), "path": 0}
    assert {
        entry["fs_path"]: (entry["read_by"], entry["inode"], entry["md5"], entry["sha256"])
        for entry in manifest["files"]
    } == {
        name: (
            "metadata_address", listed[name],
            hashlib.md5(content).hexdigest(), hashlib.sha256(content).hexdigest(),
        )
        for name, content in FILES.items()
    }
    for entry in manifest["files"]:
        assert (output_dir / "extracted" / entry["rel_path"]).read_bytes() == FILES[entry["fs_path"]]
