"""The carvers write the paths of their manifests relative to the output folder (#174).

SwiftBeaver and Bulk Extractor run an external tool, so
``tests/extractors/test_manifest_paths_relative.py`` does not run them. Here
the code that writes their manifests runs on a tool output made by the test:
no value of the manifest may hold the path of the output folder.
"""
from __future__ import annotations

from pathlib import Path
from typing import Iterator, Tuple

from extractors.carvers.bulk_extractor.extractor import BulkExtractorExtractor
from extractors.carvers.swiftbeaver.extractor import CARVED_DIR, SwiftbeaverExtractor


def _strings(node, where: str = "") -> Iterator[Tuple[str, str]]:
    if isinstance(node, dict):
        for key, value in node.items():
            yield from _strings(value, f"{where}.{key}")
    elif isinstance(node, list):
        for value in node:
            yield from _strings(value, f"{where}[]")
    elif isinstance(node, str):
        yield where, node


def _absolute(manifest: dict, output_dir: Path) -> list:
    return [f"{where}: {value}" for where, value in _strings(manifest) if str(output_dir) in value]


def test_swiftbeaver_image_manifest_is_relative(tmp_path):
    output_dir = tmp_path / "case" / "evidences" / "e1" / "swiftbeaver"
    run_dir = output_dir / "20260101_000000_abcd1234"
    image = run_dir / CARVED_DIR / "jpeg" / "img1.jpg"
    image.parent.mkdir(parents=True)
    image.write_bytes(b"\xff\xd8\xff\xe0 jpeg")

    manifest = SwiftbeaverExtractor()._build_image_manifest(
        run_id="r1", run_dir=run_dir, files=[image], inserted=1, errors=0, enriched=0,
    )

    assert manifest["output"] == {
        "root": run_dir.name,
        "carved_dir": f"{run_dir.name}/{CARVED_DIR}",
        "manifest_path": f"{run_dir.name}/swiftbeaver_images_manifest.json",
    }
    # Relative to the root of the output
    assert [entry["rel_path"] for entry in manifest["carved_files"]] == [f"{CARVED_DIR}/jpeg/img1.jpg"]
    assert _absolute(manifest, output_dir) == []


def test_bulk_extractor_image_manifest_is_relative(tmp_path):
    output_dir = tmp_path / "case" / "evidences" / "e1" / "bulk_extractor"
    image = output_dir / "jpeg_carved" / "000" / "a.jpg"
    image.parent.mkdir(parents=True)
    image.write_bytes(b"\xff\xd8\xff\xe0 jpeg")

    manifest = BulkExtractorExtractor()._build_image_manifest(
        run_id="r1", output_dir=output_dir, files=[image], inserted=1, errors=0, enriched=0,
    )

    assert manifest["output"] == {
        "root": ".", "carved_dir": ".", "manifest_path": "bulk_extractor_images_manifest.json",
    }
    assert [entry["rel_path"] for entry in manifest["carved_files"]] == ["jpeg_carved/000/a.jpg"]
    assert _absolute(manifest, output_dir) == []
