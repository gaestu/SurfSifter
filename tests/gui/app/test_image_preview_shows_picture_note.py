"""The image preview shows why a picture has no perceptual hash (#197).

A truncated JPEG is carved and ingested by Foremost into a case; the row the
Images tab reads (``CaseDataAccess.iter_images``) opens the preview, which
shows the note of the picture.
"""
from __future__ import annotations

import json

import pytest

from app.data import CaseDataAccess, discard_case_stats_cache
from core.database import DatabaseManager, init_db
from tests.extractors.reingest_fixtures._base import RUN_ID, registry
from tests.extractors.reingest_fixtures.other import carving_manifest
from tests.fixtures.undecodable_pictures import REASONS, truncated_jpeg

pytestmark = pytest.mark.gui_offscreen

EV = 1
LABEL = "EV-197"


@pytest.fixture(autouse=True)
def truncated_images_not_loaded(monkeypatch):
    """Pillow's LOAD_TRUNCATED_IMAGES holds for the whole process and
    WeasyPrint switches it on when it is imported (another test may have):
    with it on, a truncated JPEG is decoded with its missing part filled in.
    These tests set it off; the forked pool workers take the setting over."""
    from PIL import ImageFile

    monkeypatch.setattr(ImageFile, "LOAD_TRUNCATED_IMAGES", False)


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


@pytest.fixture
def case_with_carved_picture(tmp_path, monkeypatch):
    monkeypatch.setenv("VMGO_PARALLEL_IMAGES", "0")
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db = case_dir / "PIC197_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_197", "Picture note", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, LABEL, "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db)

    out = tmp_path / "output"
    (out / "carved" / "jpg").mkdir(parents=True)
    (out / "carved" / "jpg" / "truncated.jpg").write_bytes(truncated_jpeg())
    (out / "manifest.json").write_text(json.dumps(carving_manifest("foremost")))

    manager = DatabaseManager(case_dir, case_db_path=case_db, enable_split=True)
    conn = manager.get_evidence_conn(EV, label=LABEL)
    callbacks = _Callbacks()
    extractor = type(registry().get("foremost_carver"))()
    result = extractor.run_ingestion(
        out, conn, EV, {"evidence_label": LABEL, "evidence_id": EV, "run_id": RUN_ID}, callbacks
    )
    assert callbacks.errors == [] and result.status == "success", result

    data = CaseDataAccess(case_dir, case_db)
    yield data
    data.close()
    manager.close_all()
    discard_case_stats_cache(case_db)


def test_image_preview_shows_the_note_of_a_picture_that_cannot_be_decoded(qtbot, case_with_carved_picture):
    from app.common.dialogs.image_preview import ImagePreviewDialog

    rows = case_with_carved_picture.iter_images(EV)
    assert [row["filename"] for row in rows] == ["truncated.jpg"]
    row = rows[0]
    assert row["phash"] is None
    assert row["notes"].startswith(REASONS["truncated.jpg"])

    dialog = ImagePreviewDialog(image_data=row, thumbnail_path=None, full_image_path=None)
    qtbot.addWidget(dialog)
    shown = dialog.metadata_display.toPlainText()
    assert "Notes:" in shown
    assert row["notes"] in shown
