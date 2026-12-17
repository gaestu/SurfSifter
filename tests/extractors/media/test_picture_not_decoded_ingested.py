"""Pictures that cannot be decoded are written with hashes and a note (#197).

A truncated JPEG, a truncated HEIC and a PNG with damaged picture data go
through the ingestion of Filesystem Images and of a carver (SwiftBeaver)
into a real evidence database. Each row has its MD5 and SHA-256, no perceptual hash and a note
that names the reason; a picture that can be decoded has its hash and no note.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from core.database import DatabaseManager
from tests.extractors.reingest_fixtures._base import RUN_ID, registry, write_manifest
from tests.extractors.reingest_fixtures.other import swiftbeaver_output
from tests.fixtures.undecodable_pictures import REASONS, md5_sha256, write_pictures

EVIDENCE_ID = 1


@pytest.fixture(autouse=True)
def truncated_images_not_loaded(monkeypatch):
    """Pillow's LOAD_TRUNCATED_IMAGES holds for the whole process and
    WeasyPrint switches it on when it is imported (another test may have):
    with it on, a truncated JPEG is decoded with its missing part filled in.
    These tests set it off; the forked pool workers take the setting over."""
    from PIL import ImageFile

    monkeypatch.setattr(ImageFile, "LOAD_TRUNCATED_IMAGES", False)


class Callbacks:
    def __init__(self):
        self.errors = []
        self.logs = []

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error="", details=""):
        self.errors.append(f"{error} {details}".strip())

    def on_progress(self, *args, **kwargs):
        pass

    def is_cancelled(self):
        return False


@pytest.fixture
def evidence_conn(tmp_path):
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
    manager.get_evidence_conn(EVIDENCE_ID, "evidence")
    path = manager.evidence_db_path(EVIDENCE_ID, "evidence")
    manager.close_all()
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


# SwiftBeaver skips a picture below its smallest size (4 KB by default)
CONFIGS = {"filesystem_images": {}, "swiftbeaver": {"min_size_bytes": 1}}


def _swiftbeaver_output(out: Path):
    """The output folder of a SwiftBeaver run that carved the pictures."""
    written = write_pictures(out.parent / "pictures")
    swiftbeaver_output(out, written, run_id=RUN_ID)
    return written


def _filesystem_images_output(out: Path):
    written = write_pictures(out / "extracted" / "partition_1")
    files = []
    for index, (name, data) in enumerate(sorted(written.items())):
        md5, sha256 = md5_sha256(data)
        files.append({"rel_path": f"partition_1/{name}", "filename": name, "md5": md5, "sha256": sha256,
                      "size_bytes": len(data), "fs_path": f"/Pictures/{name}", "partition_index": 1,
                      "inode": 100 + index, "mtime_epoch": 1700000000})
    write_manifest(out, files)
    return written


# Filesystem Images takes the setting VMGO_PARALLEL_IMAGES; SwiftBeaver always
# processes in parallel
@pytest.mark.parametrize("name, build, parallel", [
    ("filesystem_images", _filesystem_images_output, "0"),
    ("filesystem_images", _filesystem_images_output, "1"),
    ("swiftbeaver", _swiftbeaver_output, "1"),
], ids=["filesystem_images-sequential", "filesystem_images-parallel", "swiftbeaver"])
def test_picture_that_cannot_be_decoded_is_written_with_hashes_and_note(
    name, build, parallel, tmp_path, evidence_conn, monkeypatch
):
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", parallel)
    out = tmp_path / "output"
    written = build(out)

    callbacks = Callbacks()
    extractor = type(registry().get(name))()
    config = {"evidence_label": "evidence", "evidence_id": EVIDENCE_ID, "run_id": RUN_ID, **CONFIGS[name]}
    result = extractor.run_ingestion(out, evidence_conn, EVIDENCE_ID, config, callbacks)
    assert callbacks.errors == []
    assert result.status == "success", result

    rows = {
        row["filename"]: row
        for row in evidence_conn.execute(
            "SELECT filename, md5, sha256, size_bytes, phash, notes FROM images WHERE evidence_id = ?",
            (EVIDENCE_ID,),
        )
    }
    assert sorted(rows) == sorted(written)
    for filename, reason in REASONS.items():
        row = rows[filename]
        assert (row["md5"], row["sha256"]) == md5_sha256(written[filename]), filename
        assert row["size_bytes"] == len(written[filename])
        assert row["phash"] is None, filename
        assert row["notes"] and row["notes"].startswith(reason), (filename, row["notes"])

    good = rows["good.jpg"]
    assert good["phash"] is not None and good["notes"] is None


def _ingest(name, out, evidence_conn):
    callbacks = Callbacks()
    extractor = type(registry().get(name))()
    config = {"evidence_label": "evidence", "evidence_id": EVIDENCE_ID, "run_id": RUN_ID, **CONFIGS[name]}
    result = extractor.run_ingestion(out, evidence_conn, EVIDENCE_ID, config, callbacks)
    return result, callbacks


def test_filesystem_images_note_has_no_path_of_the_case_folder(tmp_path, evidence_conn):
    """A file named .jpg that is no picture: the note names it by its path in
    the output folder, so the case folder of the workstation is not stored."""
    out = tmp_path / "output"
    folder = out / "extracted" / "partition_1"
    folder.mkdir(parents=True)
    data = b"this is no picture"
    (folder / "junk.jpg").write_bytes(data)
    md5, sha256 = md5_sha256(data)
    write_manifest(out, [{"rel_path": "partition_1/junk.jpg", "filename": "junk.jpg", "md5": md5,
                          "sha256": sha256, "size_bytes": len(data), "fs_path": "/junk.jpg",
                          "partition_index": 1}])

    result, callbacks = _ingest("filesystem_images", out, evidence_conn)
    assert callbacks.errors == [] and result.status == "success", result
    (note,) = [row["notes"] for row in evidence_conn.execute("SELECT notes FROM images")]
    assert note.startswith("PIL decode failed: UnidentifiedImageError: cannot identify image file")
    assert "'extracted/partition_1/junk.jpg'" in note
    assert str(tmp_path) not in note


def test_carver_reports_a_given_up_picture_in_the_log_of_the_run(tmp_path, evidence_conn, monkeypatch):
    """The sequential path gives up a picture whose decoder does not return;
    the ingestion of a carver (SwiftBeaver) writes it with its hashes and the
    note, and warns in the log of the run."""
    import threading

    import extractors._shared.carving.processor as processor
    import extractors.carvers.swiftbeaver.extractor as swiftbeaver

    release = threading.Event()
    real = processor.compute_phash_result

    def stand_in(path):
        if Path(path).name == "good.jpg":
            release.wait()
        return real(path)

    monkeypatch.setattr(processor, "compute_phash_result", stand_in)
    # SwiftBeaver processes in parallel; here the sequential path with a short limit
    monkeypatch.setattr(
        swiftbeaver, "ParallelImageProcessor",
        lambda **kwargs: processor.ParallelImageProcessor(
            **{**kwargs, "enable_parallel": False, "timeout_per_image": 0.5}
        ),
    )
    out = tmp_path / "output"
    written = _swiftbeaver_output(out)
    try:
        result, callbacks = _ingest("swiftbeaver", out, evidence_conn)
    finally:
        release.set()

    assert callbacks.errors == [] and result.status == "success", result
    row = evidence_conn.execute(
        "SELECT md5, sha256, phash, notes FROM images WHERE filename = 'good.jpg'"
    ).fetchone()
    assert (row["md5"], row["sha256"]) == md5_sha256(written["good.jpg"])
    assert row["phash"] is None
    assert row["notes"] == "Given up after 0.5 s: the decoder did not return"
    warnings = [message for level, message in callbacks.logs if level == "warning"]
    assert any(message.startswith("1 picture(s) given up") and message.endswith(": good.jpg")
               for message in warnings), warnings
