"""Filesystem Images on a real NTFS image: every image is read by its metadata address (issue #224).

The whole run: file list rows as ``fls`` writes them, ``PyEwfTskFS`` with
pyewf and pytsk3, the sequential copy and the parallel copy with its worker
threads, ``manifest.json``. The copies and their hashes are those of the
files that were put into the image, also for two names that differ only in
case, where the read by path gave both rows the content of one file.

The guards of the read are in ``tests/core/test_evidence_fs_listed_read.py``
(stand-in) and ``tests/core/test_evidence_fs_listed_read_ntfs_image.py``.

Pictures that Windows stores compressed through WOF (issue #228), put in by
``ntfscp`` as Windows stores them: they were skipped as sparse, now they are
copied decompressed, and their entries say so. A picture of WIMBoot, whose
content is not in the file system, is a failed copy.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib
import json

import pytest

from core.evidence_fs import PyEwfTskFS
from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks
from tests.fixtures.wof_data import compressible, reparse_point, wof_stream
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


# name -> (algorithm, content); the last one is of WIMBoot (provider 1)
WOF_FILES = {
    "logo xpress4k.png": (0, compressible(2 * 4096 + 300)),
    "logo xpress8k.png": (2, compressible(3 * 8192)),
    "wimboot.png": (0, compressible(5000)),
}


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    pytest.importorskip("pyfwnt")
    wof_files = {
        name: (
            len(content), wof_stream(content, algorithm),
            reparse_point(algorithm, provider=1 if name == "wimboot.png" else 2),
        )
        for name, (algorithm, content) in WOF_FILES.items()
    }
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_image"), FILES, wof_files=wof_files)


def run_on(e01, names_and_sizes, evidence_db, case_context, extractor_registry, output_dir):
    """Run Filesystem Images on the image with file list rows as fls writes them."""
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    try:
        listed = root_addresses(evidence_fs)
        for name, size in names_and_sizes.items():
            add_to_file_list(
                evidence_db, case_context.evidence_id, f"/{name}", 0,
                inode=f"{listed[name]}-128-2", import_source="fls",
            )
            evidence_db.execute(
                "UPDATE file_list SET size_bytes = ? WHERE file_path = ?", (size, f"/{name}"),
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
    return ok, json.loads((output_dir / "manifest.json").read_text()), listed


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


@pytest.mark.parametrize("parallel", ["0", "1"], ids=["sequential", "parallel"])
def test_wof_pictures_are_copied_decompressed(
    parallel, e01, evidence_db, case_context, extractor_registry, tmp_path, monkeypatch,
):
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", parallel)
    # With the pictures of FILES, so that the parallel copy starts worker threads (it needs 20)
    names = {name: len(content) for name, content in FILES.items()}
    names.update({name: len(content) for name, (_, content) in WOF_FILES.items()})
    output_dir = tmp_path / "output"

    ok, manifest, listed = run_on(e01, names, evidence_db, case_context, extractor_registry, output_dir)

    assert ok is True
    assert manifest["extraction_mode"]["used_parallel"] is (parallel == "1")
    entries = {entry["fs_path"]: entry for entry in manifest["files"]}
    for name, stored_as in (("logo xpress4k.png", "wof_xpress4k"), ("logo xpress8k.png", "wof_xpress8k")):
        content = WOF_FILES[name][1]
        entry = entries[name]
        assert (entry["read_by"], entry["stored_as"]) == ("metadata_address", stored_as)
        assert entry["sha256"] == hashlib.sha256(content).hexdigest()
        assert (output_dir / "extracted" / entry["rel_path"]).read_bytes() == content
    for name in FILES:
        assert "stored_as" not in entries[name]
    assert manifest["stored_compressed"]["count"] == 2
    assert manifest["sparse_files"]["count"] == 0
    # WIMBoot: the content is in a WIM file, so the copy fails and says why
    [failed] = manifest["failed_files"]
    assert failed["logical_path"] == "wimboot.png"
    assert "stored in a WIM file (WIMBoot)" in failed["reason"]
    assert manifest["status"] == "partial"
    copies = sorted(p.relative_to(output_dir / "extracted").as_posix()
                    for p in (output_dir / "extracted").rglob("*") if p.is_file())
    assert copies == sorted(entry["rel_path"] for entry in manifest["files"])
