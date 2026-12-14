"""The carvers write the paths of their manifests relative to the output folder (#174).

Browser Carver, SwiftBeaver and Bulk Extractor run an external tool, so
``tests/extractors/test_manifest_paths_relative.py`` does not run them. Here
the code that writes their manifests runs on a tool output made by the test:
no value of the manifest may hold the path of the output folder.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Iterator, Tuple
from unittest.mock import MagicMock, patch

from extractors.carvers.browser_carver.extractor import BrowserCarverExtractor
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


def _history_db(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE urls (id INTEGER PRIMARY KEY, url TEXT, title TEXT, visit_count INTEGER,"
                 " typed_count INTEGER, last_visit_time INTEGER)")
    conn.execute("CREATE TABLE visits (id INTEGER PRIMARY KEY, url INTEGER, visit_time INTEGER)")
    conn.execute("INSERT INTO urls (url, title) VALUES ('https://a.example/', 'A')")
    conn.commit()
    conn.close()


def test_browser_carver_names_the_carved_databases_relative(tmp_path):
    output_dir = tmp_path / "case" / "evidences" / "e1" / "browser_carver"
    image = tmp_path / "image.dd"
    image.write_bytes(b"\0" * 512)
    extractor = BrowserCarverExtractor()

    def fake_carving(tool, image_path, carve_output, config, callbacks, **limits):
        carved = carve_output / "sqlite" / "00000001.sqlite"
        _history_db(carved)
        return True, [carved], []

    with patch.object(extractor, "_get_image_path", return_value=image), \
            patch.object(extractor, "_run_carving_tool", side_effect=fake_carving):
        extractor.run_extraction(
            MagicMock(), output_dir,
            {"tool": "foremost", "raw_url_scan": False, "prune_non_ingested": False},
            MagicMock(is_cancelled=MagicMock(return_value=False)),
        )

    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert [entry["path"] for entry in manifest["browser_files"]] == ["carved/sqlite/00000001.sqlite"]
    assert _absolute(manifest, output_dir) == []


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
