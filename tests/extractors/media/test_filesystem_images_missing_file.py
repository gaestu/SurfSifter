"""An image the Filesystem Images manifest names and that is missing is an error (#174).

``rel_path`` of this manifest is relative to the ``extracted`` folder of the
output folder, so the missing-file case of
``tests/extractors/test_extracted_paths_all_extractors.py`` does not find
the files it names; it is checked here.
"""
from __future__ import annotations

import json

from tests.extractors.test_extracted_paths_all_extractors import (  # noqa: F401  (fixtures)
    MODE,
    _build,
    _ingest,
    _snapshot,
    databases,
    template_case,
)

NAME = "filesystem_images"


def test_a_missing_image_is_an_error_and_keeps_the_rows(tmp_path, monkeypatch, databases):
    fixture, _case_root, output_dir, extra = _build(NAME, tmp_path, monkeypatch, "relative")
    conn = databases(1)
    assert _ingest(NAME, output_dir, conn, extra).errors == []
    rows = _snapshot(conn, fixture, MODE)
    assert rows["image_discoveries"]

    (output_dir / "extracted" / "partition_1" / "one.jpg").unlink()
    errors = _ingest(NAME, output_dir, conn, extra).errors

    assert errors and "one.jpg" in errors[0]
    assert _snapshot(conn, fixture, MODE) == rows


def test_an_absolute_path_of_an_earlier_run_is_mapped_to_the_extracted_folder(
    tmp_path, monkeypatch, databases
):
    fixture, _case_root, output_dir, extra = _build(NAME, tmp_path, monkeypatch, "relative")
    first = databases(1)
    _ingest(NAME, output_dir, first, extra)

    manifest_path = output_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    for entry in manifest["files"]:
        entry["rel_path"] = f"/old/case/evidences/e/filesystem_images/extracted/{entry['rel_path']}"
    manifest_path.write_text(json.dumps(manifest))
    second = databases(2)
    assert _ingest(NAME, output_dir, second, extra).errors == []

    assert _snapshot(second, fixture, MODE) == _snapshot(first, fixture, MODE)
