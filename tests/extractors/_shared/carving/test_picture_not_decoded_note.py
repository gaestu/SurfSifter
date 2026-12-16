"""A picture that cannot be decoded keeps its hashes and gets a note (#197).

The shared image processing (Filesystem Images, Foremost, Scalpel,
bulk_extractor, SwiftBeaver) gives every picture that cannot be decoded its
MD5 and SHA-256, no perceptual hash and a note that names the reason, and
the sequential path gives up a picture on which a decoder does not return.
"""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import pytest

import extractors._shared.carving.processor as processor
from core.phash import PhashResult, compute_phash, compute_phash_result
from extractors._shared.carving.exif import extract_exif
from extractors._shared.carving.processor import (
    ParallelImageProcessor,
    process_image_worker,
    report_given_up,
)
from tests.fixtures.undecodable_pictures import REASONS, md5_sha256, write_pictures


@pytest.fixture(autouse=True)
def truncated_images_not_loaded(monkeypatch):
    """Pillow's LOAD_TRUNCATED_IMAGES holds for the whole process and
    WeasyPrint switches it on when it is imported (another test may have):
    with it on, a truncated JPEG is decoded with its missing part filled in.
    These tests set it off; the forked pool workers take the setting over."""
    from PIL import ImageFile

    monkeypatch.setattr(ImageFile, "LOAD_TRUNCATED_IMAGES", False)


@pytest.fixture
def pictures(tmp_path: Path):
    folder = tmp_path / "out" / "carved"
    return folder, write_pictures(folder)


@pytest.mark.parametrize("enable_parallel", [False, True])
def test_picture_that_cannot_be_decoded_keeps_hashes_and_gets_note(pictures, enable_parallel):
    folder, written = pictures
    results = ParallelImageProcessor(max_workers=2, enable_parallel=enable_parallel).process_images(
        sorted(folder.iterdir()), folder.parent
    )
    by_name = {result.filename: result for result in results}
    assert sorted(by_name) == sorted(written)

    for name, reason in REASONS.items():
        result = by_name[name]
        assert result.error is None, name
        assert (result.md5, result.sha256) == md5_sha256(written[name]), name
        assert result.size_bytes == len(written[name])
        assert result.phash is None, name
        assert result.notes is not None and result.notes.startswith(reason), (name, result.notes)
        assert "\n" not in result.notes
        record = result.to_db_record("foremost_carver")
        assert record["notes"] == result.notes and record["sha256"] == result.sha256

    good = by_name["good.jpg"]
    assert good.error is None and good.notes is None
    assert good.phash is not None and good.phash == compute_phash(good.path)


def test_a_later_step_that_raises_keeps_the_hashes(pictures, monkeypatch):
    folder, written = pictures

    def raises(path):
        raise RuntimeError("stand-in failure")

    monkeypatch.setattr(processor, "compute_phash_result", raises)
    result = process_image_worker(folder / "good.jpg", folder)
    assert result.error is None
    assert (result.md5, result.sha256) == md5_sha256(written["good.jpg"])
    assert result.phash is None
    assert result.notes == "PIL decode error: RuntimeError: stand-in failure"


def test_any_error_of_the_probe_keeps_the_hashes(pictures, monkeypatch):
    folder, written = pictures

    def raises(path, *args, **kwargs):
        raise SyntaxError("broken PNG file (stand-in)")

    monkeypatch.setattr(processor, "safe_probe_image", raises)
    result = process_image_worker(folder / "good.jpg", folder)
    assert result.error is None
    assert (result.md5, result.sha256) == md5_sha256(written["good.jpg"])
    assert result.notes == "PIL decode failed: SyntaxError: broken PNG file (stand-in)"


def test_extract_exif_catches_what_a_decoder_raises(tmp_path, monkeypatch):
    from extractors._shared.carving import exif as exif_mod

    for error in (SyntaxError("broken PNG file"), ValueError("tile cannot extend outside image"),
                  IndexError("index out of range")):
        class Raises:
            def __enter__(self, error=error):
                raise error

            def __exit__(self, *args):
                return False

        monkeypatch.setattr(exif_mod, "open_picture", lambda path: Raises())
        assert extract_exif(tmp_path / "x.png") == {}


def test_compute_phash_result_names_the_reason(pictures, monkeypatch):
    folder, _ = pictures
    good = compute_phash_result(folder / "good.jpg")
    assert good == PhashResult(compute_phash(folder / "good.jpg"))
    assert good.phash is not None and good.reason is None

    bad = compute_phash_result(folder / "truncated.jpg")
    assert bad.phash is None
    assert bad.reason.startswith("OSError: image file is truncated")
    assert compute_phash(folder / "truncated.jpg") is None

    import core.phash as phash_module

    monkeypatch.setattr(phash_module, "DEFAULT_MAX_IMAGE_PIXELS", 100)
    assert compute_phash_result(folder / "good.jpg") == PhashResult(
        None, "the picture has 160x120 pixels, more than the limit of 100"
    )
    monkeypatch.setattr(phash_module, "IMAGEHASH_AVAILABLE", False)
    assert compute_phash_result(folder / "good.jpg") == PhashResult(
        None, "the imagehash library is not available"
    )


@pytest.fixture
def hanging_decoder(monkeypatch):
    """A stand-in perceptual hash that does not return for ``hangs.jpg``."""
    release = threading.Event()
    real = processor.compute_phash_result

    def stand_in(path):
        if Path(path).name == "hangs.jpg":
            release.wait()
        return real(path)

    monkeypatch.setattr(processor, "compute_phash_result", stand_in)
    yield
    release.set()  # lets the abandoned thread end


@pytest.mark.parametrize("pool_fails", [False, True], ids=["sequential", "fallback_after_pool"])
def test_sequential_path_gives_up_a_picture_on_which_the_decoder_does_not_return(
    tmp_path, hanging_decoder, monkeypatch, pool_fails
):
    from tests.fixtures.undecodable_pictures import good_jpeg

    folder = tmp_path / "carved"
    folder.mkdir()
    hangs, after = good_jpeg(7), good_jpeg(8)
    (folder / "hangs.jpg").write_bytes(hangs)
    (folder / "next.jpg").write_bytes(after)

    if pool_fails:
        def no_pool(*args, **kwargs):
            raise PermissionError("no semaphores")

        monkeypatch.setattr(processor, "ProcessPoolExecutor", no_pool)
    image_processor = ParallelImageProcessor(enable_parallel=pool_fails, timeout_per_image=0.5)

    started = time.monotonic()
    results = image_processor.process_images([folder / "next.jpg", folder / "hangs.jpg"], folder)
    assert time.monotonic() - started < 20

    given_up, done = results
    assert given_up.filename == "hangs.jpg"
    assert given_up.error is None
    assert given_up.given_up is True and done.given_up is False
    assert (given_up.md5, given_up.sha256) == md5_sha256(hangs)
    assert given_up.size_bytes == len(hangs)
    assert given_up.phash is None
    assert given_up.notes == "Given up after 0.5 s: the decoder did not return"
    assert given_up.exif_json == json.dumps({})

    assert done.filename == "next.jpg"
    assert done.error is None and done.notes is None
    assert done.phash is not None
    assert (done.md5, done.sha256) == md5_sha256(after)


def test_note_names_the_picture_by_its_path_in_the_output_folder(tmp_path):
    """Pillow names the file with the path it was opened with; the stored
    note names it by its path in the output folder, not the case folder."""
    out_dir = tmp_path / "out"
    junk = out_dir / "carved" / "junk.jpg"
    junk.parent.mkdir(parents=True)
    junk.write_bytes(b"this is no picture")

    result = process_image_worker(junk, out_dir)
    assert result.error is None
    assert result.notes.startswith("PIL decode failed: UnidentifiedImageError: cannot identify image file")
    assert "'carved/junk.jpg'" in result.notes
    assert str(tmp_path) not in result.notes


@pytest.mark.parametrize("name", ["back\\slash.jpg", "del\x7f.jpg", "nel\x85.jpg", "zero\u200bwidth.jpg"])
def test_note_has_no_case_folder_when_the_path_is_quoted_with_escapes(tmp_path, name):
    """Pillow quotes the path with repr(), which escapes a backslash (every
    path on Windows) and a character that is not printable; the escaped
    path is replaced too."""
    out_dir = tmp_path / "out"
    junk = out_dir / "carved" / name
    junk.parent.mkdir(parents=True)
    junk.write_bytes(b"this is no picture")

    result = process_image_worker(junk, out_dir)
    assert result.notes.startswith("PIL decode failed: UnidentifiedImageError: cannot identify image file")
    assert repr(f"carved/{name}") in result.notes
    assert str(tmp_path) not in result.notes
    assert repr(str(tmp_path))[1:-1] not in result.notes


def test_given_up_pictures_are_reported_in_the_log_of_the_run(tmp_path):
    class Log:
        def __init__(self):
            self.lines = []

        def on_log(self, message, level="info"):
            self.lines.append((level, message))

    from extractors._shared.carving.processor import ImageProcessResult

    results = [
        ImageProcessResult(path=tmp_path / name, rel_path=name, filename=name, given_up=(name != "ok.jpg"))
        for name in ("a.jpg", "ok.jpg", "b.jpg")
    ]
    log = Log()
    assert report_given_up(results, log) == 2
    assert log.lines == [(
        "warning",
        "2 picture(s) given up because the decoder did not return within the time limit; "
        "stored with their hashes, without perceptual hash and EXIF: a.jpg, b.jpg",
    )]

    quiet = Log()
    assert report_given_up(results[1:2], quiet) == 0
    assert quiet.lines == []
