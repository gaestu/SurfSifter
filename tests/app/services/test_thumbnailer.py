from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest
from PIL import Image

from app.services import thumbnailer
from core import image_codecs


@pytest.fixture(autouse=True)
def _reset_thumbnailer_and_codec_state() -> None:
    thumbnailer._CACHE_INDEX.clear()
    image_codecs._HEIF_REGISTERED = False
    image_codecs._HEIF_INIT_DONE = False
    yield
    thumbnailer._CACHE_INDEX.clear()
    image_codecs._HEIF_REGISTERED = False
    image_codecs._HEIF_INIT_DONE = False


def _write_jpeg(path: Path) -> None:
    image = Image.new("RGB", (64, 64), color=(64, 128, 192))
    image.save(path, format="JPEG")


def _write_svg(path: Path, extra_payload: str = "") -> None:
    svg = (
        "<svg xmlns='http://www.w3.org/2000/svg' width='120' height='80' viewBox='0 0 120 80'>"
        "<rect x='0' y='0' width='120' height='80' fill='#336699'/>"
        "<circle cx='60' cy='40' r='24' fill='#ffffff'/>"
        "</svg>"
    )
    path.write_text(svg + extra_payload, encoding="utf-8")


def _write_heif(path: Path, pillow_heif: Any) -> None:
    image = Image.new("RGB", (64, 64), color=(160, 40, 80))

    try:
        heif_file = pillow_heif.from_pillow(image)
        heif_file.save(str(path), quality=50)
        return
    except Exception:
        pass

    try:
        pillow_heif.register_heif_opener()
        image.save(path, format="HEIF")
        return
    except Exception as exc:
        pytest.skip(f"HEIF encoder unavailable in test environment: {exc}")


def test_ensure_thumbnail_jpeg_baseline(tmp_path: Path) -> None:
    image_path = tmp_path / "sample.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_jpeg(image_path)

    thumbnail_path = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(48, 48))

    assert thumbnail_path is not None
    assert thumbnail_path.exists()
    assert thumbnail_path.suffix == ".jpg"
    assert thumbnail_path.stat().st_size >= 100


def test_ensure_thumbnail_calls_codec_bootstrap(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    image_path = tmp_path / "sample.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_jpeg(image_path)
    calls = {"count": 0}

    def fake_bootstrap() -> bool:
        calls["count"] += 1
        return False

    monkeypatch.setattr(thumbnailer, "ensure_pillow_heif_registered", fake_bootstrap)

    thumbnail_path = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(48, 48))
    assert thumbnail_path is not None
    assert calls["count"] == 1


def test_ensure_thumbnail_reuses_valid_cache(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    image_path = tmp_path / "sample.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_jpeg(image_path)

    first = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(48, 48))
    assert first is not None
    assert first.exists()

    def fail_open(*args, **kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("Image.open should not run for valid cached thumbnail")

    monkeypatch.setattr(thumbnailer.Image, "open", fail_open)

    second = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(48, 48))
    assert second == first


def test_ensure_thumbnail_decode_failure_cleans_invalid_cache(tmp_path: Path) -> None:
    image_path = tmp_path / "broken.heic"
    cache_dir = tmp_path / "thumbs"
    image_path.write_bytes(b"not-a-real-image")
    cache_dir.mkdir(parents=True, exist_ok=True)

    stale_thumb = thumbnailer.thumbnail_cache_path(image_path, cache_dir)
    stale_thumb.write_bytes(b"bad")
    assert stale_thumb.exists()

    thumbnail_path = thumbnailer.ensure_thumbnail(image_path, cache_dir)

    assert thumbnail_path is None
    assert not stale_thumb.exists()
    assert not any(cache_dir.glob("*.jpg"))


def test_ensure_thumbnail_svg_success(tmp_path: Path) -> None:
    image_path = tmp_path / "sample.svg"
    cache_dir = tmp_path / "thumbs"
    _write_svg(image_path)

    thumbnail_path = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(64, 64))

    assert thumbnail_path is not None
    assert thumbnail_path.exists()
    assert thumbnail_path.suffix == ".jpg"
    assert thumbnail_path.stat().st_size >= 100

    with Image.open(thumbnail_path) as thumb:
        assert thumb.width <= 64
        assert thumb.height <= 64


def test_ensure_thumbnail_svg_invalid_returns_none(tmp_path: Path) -> None:
    image_path = tmp_path / "invalid.svg"
    cache_dir = tmp_path / "thumbs"
    image_path.write_text("<svg><g><invalid></svg", encoding="utf-8")

    thumbnail_path = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(64, 64))

    assert thumbnail_path is None
    assert not any(cache_dir.glob("*.jpg"))


def test_ensure_thumbnail_svg_oversized_is_skipped(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image_path = tmp_path / "large.svg"
    cache_dir = tmp_path / "thumbs"
    _write_svg(image_path, extra_payload=(" " * 1024))
    monkeypatch.setattr(thumbnailer, "MAX_SVG_FILE_SIZE_BYTES", 64)

    thumbnail_path = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(64, 64))

    assert thumbnail_path is None
    assert not any(cache_dir.glob("*.jpg"))


def test_ensure_thumbnail_svg_reuses_valid_cache(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    image_path = tmp_path / "sample.svg"
    cache_dir = tmp_path / "thumbs"
    _write_svg(image_path)

    first = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(64, 64))
    assert first is not None
    assert first.exists()

    def fail_render(*args, **kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("_render_svg_thumbnail should not run for valid cached thumbnail")

    monkeypatch.setattr(thumbnailer, "_render_svg_thumbnail", fail_render)

    second = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(64, 64))
    assert second == first


@pytest.mark.parametrize("extension", [".heic", ".heif"])
def test_ensure_thumbnail_heif_success_when_decoder_available(tmp_path: Path, extension: str) -> None:
    pillow_heif = pytest.importorskip("pillow_heif")
    image_path = tmp_path / f"sample{extension}"
    cache_dir = tmp_path / "thumbs"
    _write_heif(image_path, pillow_heif)

    thumbnail_path = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(48, 48))

    assert thumbnail_path is not None
    assert thumbnail_path.exists()
    assert thumbnail_path.suffix == ".jpg"
    assert thumbnail_path.stat().st_size >= 100


# ---------------------------------------------------------------------------
# The requested size is part of the cache file (issue #82)
# ---------------------------------------------------------------------------


def _write_photo(path: Path, size: tuple = (640, 480), color: tuple = (64, 128, 192)) -> None:
    Image.new("RGB", size, color=color).save(path, format="JPEG")


def _pixel_size(path: Path) -> tuple:
    with Image.open(path) as image:
        return image.size


def _cache_files(cache_dir: Path, size: int) -> list:
    return sorted(p.name for p in cache_dir.glob(f"*_{size}x{size}.jpg"))


def test_two_sizes_of_one_image_give_two_files(tmp_path: Path) -> None:
    image_path = tmp_path / "photo.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_photo(image_path)

    small = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100, 100))
    large = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(300, 300))

    assert small is not None and large is not None
    assert small != large
    assert _pixel_size(small) == (100, 75)
    assert _pixel_size(large) == (300, 225)
    assert small == thumbnailer.thumbnail_cache_path(image_path, cache_dir, (100, 100))
    assert large == thumbnailer.thumbnail_cache_path(image_path, cache_dir, (300, 300))
    assert small.name.endswith("_100x100.jpg")
    assert large.name.endswith("_300x300.jpg")


def test_table_size_thumbnail_is_not_reused_for_the_grid_size(tmp_path: Path) -> None:
    """The reproduction of the issue: cached at 32, then requested at 180."""
    image_path = tmp_path / "photo.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_photo(image_path, size=(600, 600))

    table = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(32, 32))
    grid = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(180, 180))

    assert _pixel_size(table) == (32, 32)
    assert _pixel_size(grid) == (180, 180)
    # and the other way round
    assert _pixel_size(thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(32, 32))) == (32, 32)


def test_repeated_request_reuses_the_file_of_its_size(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    image_path = tmp_path / "photo.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_photo(image_path)
    small = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100, 100))
    large = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(300, 300))

    def fail_open(*args, **kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("a cached thumbnail must not be generated again")

    def fail_prune(*args, **kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("a cache hit adds no file: the folder must not be listed")

    monkeypatch.setattr(thumbnailer.Image, "open", fail_open)
    monkeypatch.setattr(thumbnailer, "_prune_disk", fail_prune)

    assert thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100, 100)) == small
    assert thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(300, 300)) == large


def test_changed_source_is_generated_again_for_each_size(tmp_path: Path) -> None:
    image_path = tmp_path / "photo.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_photo(image_path, size=(640, 480))
    small = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100, 100))
    large = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(300, 300))
    assert _pixel_size(small) == (100, 75)

    # The source changes (other proportions) and is newer than both files
    _write_photo(image_path, size=(480, 640))
    for cached in (small, large):
        old = cached.stat().st_mtime - 100
        os.utime(cached, (old, old))

    assert _pixel_size(thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100, 100))) == (75, 100)
    assert _pixel_size(thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(300, 300))) == (225, 300)


def test_decode_failure_removes_only_the_file_of_the_requested_size(tmp_path: Path) -> None:
    image_path = tmp_path / "photo.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_photo(image_path)
    small = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100, 100))

    # The source is no longer an image, and newer than the cached file
    image_path.write_bytes(b"not-an-image")
    old = small.stat().st_mtime - 100
    os.utime(small, (old, old))

    assert thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(300, 300)) is None
    assert small.exists()
    assert thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100, 100)) is None
    assert not small.exists()


def test_memory_limit_holds_for_each_size(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """One page shown at two sizes: neither size removes the files of the other."""
    monkeypatch.setattr(thumbnailer, "MAX_CACHE_ITEMS", 3)
    cache_dir = tmp_path / "thumbs"
    images = []
    for number in range(5):
        image_path = tmp_path / f"photo_{number}.jpg"
        _write_photo(image_path, size=(200, 200))
        images.append(image_path)

    for image_path in images[:3]:
        thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(32, 32))
    for image_path in images[:3]:
        thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(64, 64))
    # Three files of each size: the limit of 3 is reached, nothing is removed
    assert len(_cache_files(cache_dir, 32)) == 3
    assert len(_cache_files(cache_dir, 64)) == 3

    for image_path in images[3:]:
        thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(32, 32))
    # Above the limit at 32: the two least recently used files of 32 go
    assert _cache_files(cache_dir, 32) == sorted(
        thumbnailer.thumbnail_cache_path(image_path, cache_dir, (32, 32)).name for image_path in images[2:]
    )
    assert len(_cache_files(cache_dir, 64)) == 3


def _old_cache_file(cache_dir: Path, name: str, age_s: int) -> Path:
    path = cache_dir / name
    path.write_bytes(b"x" * 200)
    stamp = path.stat().st_mtime - age_s
    os.utime(path, (stamp, stamp))
    return path


def test_disk_prune_counts_only_the_files_of_its_size(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Files left by an earlier session (not in the memory index)."""
    monkeypatch.setattr(thumbnailer, "MAX_CACHE_ITEMS", 2)
    cache_dir = tmp_path / "thumbs"
    cache_dir.mkdir()
    old_32 = [_old_cache_file(cache_dir, f"{number:032x}_32x32.jpg", 1000 + number) for number in range(5)]
    old_64 = [_old_cache_file(cache_dir, f"{number:032x}_64x64.jpg", 1000 + number) for number in range(5)]
    # Not named like a cache file (no md5 in front): never counted or removed
    foreign = _old_cache_file(cache_dir, "photo_32x32.jpg", 5000)
    image_path = tmp_path / "photo.jpg"
    _write_photo(image_path, size=(200, 200))

    new = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(32, 32))

    # Six files of 32 are above twice the limit: the two newest stay
    assert _cache_files(cache_dir, 32) == sorted([new.name, old_32[0].name, foreign.name])
    # The five files of 64 were not counted and not touched
    assert _cache_files(cache_dir, 64) == sorted(p.name for p in old_64)


def test_two_folders_with_the_same_size_have_their_own_limit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The Grid at 200 and the download thumbnails (200) do not remove each other's files."""
    monkeypatch.setattr(thumbnailer, "MAX_CACHE_ITEMS", 2)
    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    for number in range(4):
        image_path = tmp_path / f"photo_{number}.jpg"
        _write_photo(image_path, size=(200, 200))
        thumbnailer.ensure_thumbnail(image_path, first_dir if number < 2 else second_dir, size=(32, 32))

    assert len(_cache_files(first_dir, 32)) == 2
    assert len(_cache_files(second_dir, 32)) == 2


def test_unusable_size_gives_no_thumbnail(tmp_path: Path) -> None:
    image_path = tmp_path / "photo.jpg"
    cache_dir = tmp_path / "thumbs"
    _write_photo(image_path)

    assert thumbnailer.ensure_thumbnail(image_path, cache_dir, size=("wide", 100)) is None
    assert thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(100,)) is None
    assert not any(cache_dir.iterdir())


def test_files_without_a_size_stay_unless_their_removal_is_asked_for(tmp_path: Path) -> None:
    """A folder that is not only a thumbnail cache: nothing is removed by name."""
    cache_dir = tmp_path / "thumbnails"
    cache_dir.mkdir()
    unsized = [_old_cache_file(cache_dir, f"{number:032x}.jpg", 50) for number in range(3)]
    image_path = tmp_path / "photo.jpg"
    _write_photo(image_path, size=(200, 200))

    new = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(32, 32))

    assert new is not None and new.exists()
    assert all(path.exists() for path in unsized)


def test_files_without_a_size_are_removed_after_a_write(tmp_path: Path) -> None:
    cache_dir = tmp_path / "thumbs"
    cache_dir.mkdir()
    unsized = [_old_cache_file(cache_dir, f"{number:032x}.jpg", 50) for number in range(3)]
    kept = [
        _old_cache_file(cache_dir, "notes.txt", 50),
        _old_cache_file(cache_dir, "picture.jpg", 50),
        _old_cache_file(cache_dir, f"{7:032x}.jpeg", 50),
        _old_cache_file(cache_dir, f"{7:032X}.jpg".replace("7", "A"), 50),
        _old_cache_file(cache_dir, f"{7:032x}_64x64.jpg", 50),
    ]
    image_path = tmp_path / "photo.jpg"
    _write_photo(image_path, size=(200, 200))

    # A cache hit does not look at the folder, a write does
    new = thumbnailer.ensure_thumbnail(image_path, cache_dir, size=(32, 32), remove_unsized=True)

    assert new is not None and new.exists()
    assert not any(path.exists() for path in unsized)
    assert all(path.exists() for path in kept)


def test_size_is_normalised_in_the_file_name(tmp_path: Path) -> None:
    image_path = tmp_path / "photo.jpg"
    cache_dir = tmp_path / "thumbs"
    assert thumbnailer.thumbnail_cache_path(image_path, cache_dir, (0, 180.0)).name.endswith("_1x180.jpg")
    assert thumbnailer.thumbnail_cache_path(image_path, cache_dir).name.endswith("_200x200.jpg")
