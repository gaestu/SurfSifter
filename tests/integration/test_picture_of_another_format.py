"""A picture is opened only in the formats the application shows (#231).

Pillow chooses its decoder by the content of a file, not by its name. A file
named ``picture.jpg`` with the content of an EPS file was opened by the EPS
plugin, which starts Ghostscript (``gs``) to decode it. Every picture is now
opened by ``core.image_codecs.open_picture`` with a fixed list of formats;
``tests/core/test_pictures_opened_with_fixed_formats.py`` scans the source for
other calls of ``Image.open``.

These tests replace ``subprocess.Popen``, ``os.system`` and
``os.posix_spawn*`` by a recorder that refuses the start (the EPS plugin starts
Ghostscript through ``subprocess``), and tell Pillow that Ghostscript is
installed, so that the EPS plugin would start it if a file reached the plugin.
The control test shows that the recorder sees that start. Only a function that
decodes the picture would start Ghostscript; for the functions that read only
the header, the test checks that every ``Image.open`` passed the formats.
"""

from __future__ import annotations

import hashlib
import io
import os
import subprocess
from pathlib import Path
from typing import List

import pytest
from PIL import EpsImagePlugin, Image, UnidentifiedImageError

from app.services import thumbnailer
from core.image_codecs import (
    PICTURE_FORMATS,
    open_picture,
    picture_formats,
    thumbnail_to_jpeg_bytes,
)
from core.phash import compute_phash
from extractors._shared.carving.common import verify_image
from extractors._shared.carving.exif import extract_exif, generate_thumbnail
from extractors._shared.carving.processor import (
    process_image_worker,
    safe_probe_image,
)
from extractors.browser.safari.cache._image_carver import _get_dimensions
from extractors.browser.safari.favicons._touch_icons import _parse_raster_dimensions

pytestmark = pytest.mark.integration


# A harmless EPS file of six lines
EPS_CONTENT = (
    b"%!PS-Adobe-3.0 EPSF-3.0\n"
    b"%%BoundingBox: 0 0 10 10\n"
    b"newpath 0 0 moveto\n"
    b"10 10 lineto stroke\n"
    b"showpage\n"
    b"%%EOF\n"
)


@pytest.fixture
def program_starts(monkeypatch: pytest.MonkeyPatch) -> List[object]:
    """Record an attempt to start a program through subprocess, os.system or posix_spawn, and refuse it."""
    started: List[object] = []

    class RefusedPopen:
        def __init__(self, args, *_args, **_kwargs):  # noqa: ANN001, ANN002, ANN003
            started.append(args)
            raise FileNotFoundError("starting a program is refused by the test")

    def refused(name: str):
        def start(*args, **_kwargs):  # noqa: ANN002, ANN003
            started.append((name, args[:1]))
            raise OSError("starting a program is refused by the test")

        return start

    monkeypatch.setattr(subprocess, "Popen", RefusedPopen)
    for name in ("system", "posix_spawn", "posix_spawnp"):
        if hasattr(os, name):
            monkeypatch.setattr(os, name, refused(f"os.{name}"))
    # Pillow believes Ghostscript is installed, so the EPS plugin would start
    # it on every system, with or without gs on PATH
    monkeypatch.setattr(EpsImagePlugin, "gs_binary", "gs", raising=False)
    return started


@pytest.fixture
def eps_named_jpg(tmp_path: Path) -> Path:
    path = tmp_path / "picture.jpg"
    path.write_bytes(EPS_CONTENT)
    return path


def test_control_plain_image_open_starts_ghostscript(program_starts, eps_named_jpg) -> None:
    """Without the fixed formats the file is an EPS and loading it starts a program."""
    with Image.open(eps_named_jpg) as img:
        assert img.format == "EPS"
        with pytest.raises(OSError):
            img.load()
    assert program_starts, "the recorder did not see the start of Ghostscript"


def test_open_picture_refuses_eps_content(program_starts, eps_named_jpg) -> None:
    with pytest.raises(UnidentifiedImageError) as info:
        open_picture(eps_named_jpg)
    assert "formats opened: " in str(info.value)
    assert "JPEG" in str(info.value)
    with pytest.raises(UnidentifiedImageError):
        open_picture(io.BytesIO(EPS_CONTENT))
    assert program_starts == []


def test_every_opener_starts_no_program_for_eps_content(
    program_starts, eps_named_jpg, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    formats_passed: List[object] = []
    pillow_open = Image.open

    def spy_open(fp, mode="r", formats=None):  # noqa: ANN001
        formats_passed.append(formats)
        return pillow_open(fp, mode, formats)

    monkeypatch.setattr(Image, "open", spy_open)

    assert compute_phash(eps_named_jpg) is None
    assert extract_exif(eps_named_jpg) == {}
    assert generate_thumbnail(eps_named_jpg, tmp_path / "thumb.jpg") is None
    valid, error = verify_image(eps_named_jpg)
    assert valid is False and error.startswith("UnidentifiedImageError")
    with pytest.raises(UnidentifiedImageError):
        safe_probe_image(eps_named_jpg)
    assert thumbnail_to_jpeg_bytes(eps_named_jpg) is None
    outcome = thumbnailer.make_thumbnail(eps_named_jpg, tmp_path / "thumbs")
    assert outcome.path is None
    assert outcome.failure == thumbnailer.NOT_A_PICTURE
    assert _get_dimensions(EPS_CONTENT) == (None, None)
    assert _parse_raster_dimensions(EPS_CONTENT) == (None, None)

    assert program_starts == []
    # one Image.open for each of the nine functions above, each with the
    # formats of the list (the tenth place, the post-processing of downloaded
    # pictures in app.services.workers, is covered by the source scan)
    assert len(formats_passed) == 9
    assert all(formats == picture_formats() for formats in formats_passed)


def test_eps_content_is_recorded_as_not_decodable(program_starts, eps_named_jpg, tmp_path: Path) -> None:
    """The shared image processing keeps the hashes and notes why there is no picture."""
    result = process_image_worker(eps_named_jpg, tmp_path)

    assert program_starts == []
    assert result.error is None
    assert result.md5 == hashlib.md5(EPS_CONTENT).hexdigest()
    assert result.sha256 == hashlib.sha256(EPS_CONTENT).hexdigest()
    assert result.size_bytes == len(EPS_CONTENT)
    assert result.phash is None
    assert result.exif_json == "{}"
    assert result.notes.startswith("PIL decode failed: UnidentifiedImageError: cannot identify image file")
    assert "formats opened: " in result.notes
    record = result.to_db_record("filesystem_images")
    assert record["notes"] == result.notes
    assert record["md5"] == result.md5


# --- the formats of the list are opened as before ------------------------------


def _picture() -> Image.Image:
    img = Image.new("RGB", (32, 24), (200, 80, 60))
    for x in range(16):
        for y in range(12):
            img.putpixel((x, y), (20, 160, 40))
    return img


def _write(path: Path, fmt: str) -> None:
    img = _picture()
    if fmt == "MPO":
        second = Image.new("RGB", img.size, (10, 10, 200))
        img.save(path, "MPO", save_all=True, append_images=[second])
    else:
        img.save(path, fmt)


# Pillow format to write, file name, format Pillow reports when opening
LISTED = [
    ("JPEG", "a.jpg", "JPEG"),
    ("MPO", "a_mpo.jpg", "MPO"),
    ("PNG", "a.png", "PNG"),
    ("GIF", "a.gif", "GIF"),
    ("BMP", "a.bmp", "BMP"),
    ("WEBP", "a.webp", "WEBP"),
    ("TIFF", "a.tif", "TIFF"),
    ("ICO", "a.ico", "ICO"),
]


@pytest.mark.parametrize("fmt, name, opened_as", LISTED, ids=[row[0] for row in LISTED])
def test_listed_formats_open_as_before(program_starts, tmp_path: Path, fmt: str, name: str, opened_as: str) -> None:
    path = tmp_path / name
    _write(path, fmt)

    with Image.open(path) as before, open_picture(path) as now:
        assert now.format == before.format == opened_as
        assert now.size == before.size
        assert now.convert("RGB").tobytes() == before.convert("RGB").tobytes()

    phash = compute_phash(path)
    assert phash is not None and len(phash) == 16
    result = process_image_worker(path, tmp_path)
    assert result.phash == phash
    assert result.notes is None and result.error is None
    assert program_starts == []


def test_heif_opens_where_the_plugin_is_registered(tmp_path: Path) -> None:
    if "HEIF" not in picture_formats():
        pytest.skip("pillow-heif is not registered")
    path = tmp_path / "a.heic"
    try:
        _picture().save(path, "HEIF")
    except Exception as exc:  # no HEIF encoder in this libheif
        pytest.skip(f"cannot write HEIF here: {exc}")

    with open_picture(path) as img:
        assert img.format == "HEIF"
        assert img.size == (32, 24)
    assert compute_phash(path) is not None


def test_formats_opened_are_the_registered_ones_of_the_list() -> None:
    formats = picture_formats()
    assert set(formats) <= set(PICTURE_FORMATS)
    assert {"JPEG", "PNG", "GIF", "BMP", "WEBP", "TIFF", "ICO"} <= set(formats)
    assert "EPS" not in formats
    assert all(name in Image.OPEN for name in formats)
