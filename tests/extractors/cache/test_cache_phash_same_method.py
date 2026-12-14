"""The Chromium Cache computes the perceptual hash as every other source (#164).

Before, both carving functions of the Chromium Cache called
``imagehash.phash`` (a DCT hash) without the pixel limit; the other sources
that compute a hash call ``core.phash.compute_phash`` (an average hash). The two hashes of one
picture are not comparable, so Find Similar and Clusters never matched a
picture of the Chromium Cache with the same picture of another source.
"""
from __future__ import annotations

import io
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image, ImageDraw

from core.database import DatabaseManager
from core.phash import compute_phash
from extractors._shared.carving.processor import process_image_worker
from extractors.browser.chromium.cache._carving import carve_and_hash_image, carve_blockfile_image
from tests.extractors.reingest_fixtures._base import RUN_ID, TIMESTAMP, registry, write_manifest
from tests.extractors.reingest_fixtures.chromium import PROFILE_DIR, _entry, _simple_cache_entry


def _picture() -> bytes:
    """A PNG with structure (a gradient and shapes), so the two methods differ."""
    image = Image.linear_gradient("L").resize((96, 64)).convert("RGB")
    draw = ImageDraw.Draw(image)
    draw.rectangle((10, 10, 40, 50), fill=(250, 20, 20))
    draw.ellipse((55, 5, 90, 40), fill=(20, 20, 250))
    buffer = io.BytesIO()
    image.save(buffer, "PNG")
    return buffer.getvalue()


def _filesystem_images_phash(tmp_path: Path, body: bytes) -> str:
    """The hash Filesystem Images computes for the picture (its processing step)."""
    folder = tmp_path / "fs"
    folder.mkdir()
    path = folder / "picture.png"
    path.write_bytes(body)
    result = process_image_worker(path, folder)
    assert result.error is None
    return result.phash


def test_both_methods_differ_on_the_test_picture():
    """The picture tells the two methods apart, so the tests below can fail."""
    import imagehash

    with Image.open(io.BytesIO(_picture())) as img:
        assert str(imagehash.phash(img)) != str(imagehash.average_hash(img))


def test_simple_cache_carving_computes_the_hash_of_every_other_source(tmp_path):
    body = _picture()
    entry = SimpleNamespace(url="https://a.example/p.png", file_path=None)

    info = carve_and_hash_image(body, tmp_path / "out", entry, "run1")

    assert info["phash"] is not None
    assert info["phash"] == compute_phash(io.BytesIO(body))
    assert info["phash"] == _filesystem_images_phash(tmp_path, body)


@pytest.mark.parametrize("entry", [None, SimpleNamespace()], ids=["orphan", "entry"])
def test_blockfile_carving_computes_the_hash_of_every_other_source(tmp_path, entry):
    """Used by the Blockfile entries, the orphans and the AppCache."""
    body = _picture()

    info = carve_blockfile_image(body, "png", entry, tmp_path / "out", "run1")

    assert info["phash"] is not None
    assert info["phash"] == compute_phash(io.BytesIO(body))
    assert info["phash"] == _filesystem_images_phash(tmp_path, body)


def test_both_carving_functions_keep_the_pixel_limit(tmp_path, monkeypatch):
    """A picture over the limit gets no hash; the picture is still carved."""
    import core.phash

    monkeypatch.setattr(core.phash, "DEFAULT_MAX_IMAGE_PIXELS", 100)
    body = _picture()
    entry = SimpleNamespace(url="https://a.example/p.png", file_path=None)

    simple = carve_and_hash_image(body, tmp_path / "simple", entry, "run1")
    blockfile = carve_blockfile_image(body, "png", None, tmp_path / "block", "run1")

    for info in (simple, blockfile):
        assert info["phash"] is None
        assert info["sha256"] and (Path(info["rel_path"]).name == info["filename"])


# ------------------------------------------------- the rows as they are written
class _Callbacks:
    def __init__(self):
        self.errors = []

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, *args, **kwargs):
        pass

    def on_error(self, error="", details=""):
        self.errors.append(f"{error} {details}".strip())

    def on_progress(self, *args, **kwargs):
        pass

    def is_cancelled(self):
        return False


def _simple_cache_output(out: Path, body: bytes) -> None:
    """A Chromium Simple cache run with one entry: the picture."""
    simple_dir = out / RUN_ID / "chrome_Default_simple"
    simple_dir.mkdir(parents=True)
    name = f"{0:016x}_0"
    path = simple_dir / name
    path.write_bytes(_simple_cache_entry(
        "https://c1.example/picture.png", body, b"HTTP/1.1 200 OK\nContent-Type: image/png\n\n",
    ))
    relative = path.relative_to(out).as_posix()
    files = [_entry(path, extracted_path=relative, local_path=relative, file_type="entry",
                    entry_hash=f"{0:016x}", artifact_type="cache_simple",
                    logical_path=f"{PROFILE_DIR}/Cache/Cache_Data/{name}", forensic_path="",
                    partition_index=0)]
    (out / RUN_ID / "manifest.json").write_text(json.dumps({
        "run_id": RUN_ID, "evidence_id": 1, "extractor": "cache_simple", "status": "ok",
        "extraction_timestamp_utc": TIMESTAMP, "extraction_tool": "t:1", "hash_mode": "extraction",
        "files": files, "notes": [], "statistics": {}, "config": {"browsers": ["chrome"]}, "e01_context": {},
    }))


def _filesystem_images_output(out: Path, body: bytes) -> None:
    """A Filesystem Images run with one file: the picture."""
    import hashlib

    extracted = out / "extracted" / "partition_1"
    extracted.mkdir(parents=True)
    (extracted / "picture.png").write_bytes(body)
    write_manifest(out, [{
        "rel_path": "partition_1/picture.png", "filename": "picture.png",
        "md5": hashlib.md5(body).hexdigest(), "sha256": hashlib.sha256(body).hexdigest(),
        "size_bytes": len(body), "fs_path": "/Pictures/picture.png", "partition_index": 1, "inode": 100,
        "mtime_epoch": 1700000000, "crtime_epoch": 1700000000, "atime_epoch": 1700000000,
        "ctime_epoch": 1700000000,
    }])


def _ingest(manager: DatabaseManager, name: str, evidence_id: int, label: str, output: Path) -> sqlite3.Connection:
    conn = manager.get_evidence_conn(evidence_id, label)
    callbacks = _Callbacks()
    extractor = type(registry().get(name))()
    result = extractor.run_ingestion(
        output, conn, evidence_id, {"evidence_label": label, "evidence_id": evidence_id}, callbacks,
    )
    assert callbacks.errors == []
    assert result.status == "success", result
    return conn


def test_the_same_picture_from_chromium_cache_and_filesystem_images_has_one_hash(tmp_path):
    """Two evidences, the same picture: one from a Chromium Simple cache, one
    from the file system. Both rows get the same ``phash``."""
    body = _picture()
    cache_out = tmp_path / "cache_out"
    fs_out = tmp_path / "fs_out"
    cache_out.mkdir()
    fs_out.mkdir()
    _simple_cache_output(cache_out, body)
    _filesystem_images_output(fs_out, body)
    case = tmp_path / "case"
    case.mkdir()
    manager = DatabaseManager(case, case_db_path=case / "test_surfsifter.sqlite")
    try:
        cache_conn = _ingest(manager, "cache_simple", 1, "one", cache_out)
        fs_conn = _ingest(manager, "filesystem_images", 2, "two", fs_out)

        query = "SELECT phash, phash_prefix, first_discovered_by FROM images WHERE sha256 = ?"
        import hashlib

        sha256 = hashlib.sha256(body).hexdigest()
        cache_row = tuple(cache_conn.execute(query, (sha256,)).fetchone())
        fs_row = tuple(fs_conn.execute(query, (sha256,)).fetchone())
    finally:
        manager.close_all()

    assert cache_row[2].startswith("cache_simple")
    assert fs_row[2] == "filesystem_images"
    assert cache_row[0] is not None
    assert cache_row[:2] == fs_row[:2]
