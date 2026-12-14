"""The carvers and Filesystem Images write no thumbnail folder (#172).

The shared image processing (``extractors._shared.carving.processor``) wrote
``thumbnails/<stem>_thumb.jpg`` for every picture, and nothing read it. Each
extractor that processes pictures ingests the run of its re-ingestion fixture
(``tests/extractors/reingest_fixtures``); afterwards no folder named
``thumbnails`` is in the case folder, and the pictures are in the database.
"""
from __future__ import annotations

import pytest

from tests.extractors.test_extracted_paths_all_extractors import (  # noqa: F401  (fixtures)
    _build,
    _ingest,
    databases,
    template_case,
)

# The extractors whose ingestion runs the shared image processing
IMAGE_PROCESSING = ("bulk_extractor", "swiftbeaver", "foremost_carver", "scalpel", "filesystem_images")


@pytest.mark.parametrize("name", IMAGE_PROCESSING)
def test_the_ingestion_writes_no_thumbnails_folder(name, tmp_path, monkeypatch, databases):
    _fixture, case_root, output_dir, extra = _build(name, tmp_path, monkeypatch, "relative")
    conn = databases(1)

    assert _ingest(name, output_dir, conn, extra).errors == []

    images = conn.execute(
        "SELECT COUNT(*) FROM image_discoveries WHERE discovered_by = ?", (name,)
    ).fetchone()[0]
    assert images > 0
    assert sorted(path for path in case_root.rglob("*") if path.name.lower() == "thumbnails") == []
