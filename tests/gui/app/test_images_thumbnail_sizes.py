"""Images tab: every view gets thumbnails of the size it asks for (issue #82).

The Table (32 px), the Clusters view (160 px) and the Grid (the size from
the Preferences) share the cache folder ``<case>/.thumbs``. A thumbnail made
for one of them must not be used by another, and the Grid must get new
thumbnails after its size was changed.
"""
from __future__ import annotations

import gc
from pathlib import Path
from typing import List, Tuple

import pytest
from PIL import Image
from PySide6.QtCore import QCoreApplication, QEvent, QSize, Qt

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.images.models import ImagesListModel, ImagesTableModel
from app.features.images.tab import ImagesTab
from app.services import thumbnailer
from core.database import DatabaseManager, init_db

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000
EV = 1
SOURCE = "filesystem_images"
# Source images are 600x400: a thumbnail of size n is n x (n * 2 / 3)
PHOTO_SIZE = (600, 400)
FILES = ["a.jpg", "b.jpg", "c.jpg"]


@pytest.fixture(autouse=True)
def _empty_thumbnail_index():
    thumbnailer._CACHE_INDEX.clear()
    yield
    thumbnailer._CACHE_INDEX.clear()


@pytest.fixture
def photo_case(tmp_path: Path):
    """A case with three images whose files exist in the case folder."""
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "THUMB_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_82", "Thumbnail sizes", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, "EV-82", "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db_path)

    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    conn = manager.get_evidence_conn(EV, label="EV-82")
    with conn:
        for index, filename in enumerate(FILES):
            image_id = conn.execute(
                "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, first_discovered_by, ts_utc, "
                "size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (EV, f"images/{filename}", filename, f"{index:032x}", f"{index:064x}", SOURCE,
                 f"2025-01-{index + 1:02d}T00:00:00Z", 5000),
            ).lastrowid
            conn.execute(
                "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id) "
                "VALUES (?, ?, ?, 'run-1')",
                (EV, image_id, SOURCE),
            )
    manager.close_all()

    data = CaseDataAccess(case_dir, case_db_path)
    for index, filename in enumerate(FILES):
        image_path = data.resolve_image_path(f"images/{filename}", evidence_id=EV, discovered_by=SOURCE)
        assert image_path is not None
        image_path.parent.mkdir(parents=True, exist_ok=True)
        Image.new("RGB", PHOTO_SIZE, color=(40 * index, 90, 160)).save(image_path, format="JPEG")
    yield data, case_dir
    data.close()
    discard_case_stats_cache(case_db_path)


def _icon_size(model, index) -> Tuple[int, int]:
    """Pixel size of the thumbnail file behind the icon of a model cell."""
    icon = model.data(index, Qt.DecorationRole)
    assert icon is not None and not icon.isNull()
    sizes = icon.availableSizes()
    assert len(sizes) == 1, sizes
    return sizes[0].width(), sizes[0].height()


def _thumb_files(case_dir: Path) -> List[str]:
    return sorted(path.name for path in (case_dir / ".thumbs").iterdir())


def test_table_thumbnail_is_not_used_by_the_grid(qapp, photo_case) -> None:
    data, case_dir = photo_case
    table = ImagesTableModel(data, case_folder=case_dir)
    grid = ImagesListModel(data, case_folder=case_dir, thumb_size=180)
    table.set_evidence(EV)
    grid.set_evidence(EV)
    assert table.rowCount() == grid.rowCount() == len(FILES)
    # A cache file of an earlier version, without a size in its name
    thumbs = case_dir / ".thumbs"
    thumbs.mkdir()
    unsized = thumbs / f"{1:032x}.jpg"
    unsized.write_bytes(b"x" * 200)

    # Table first, as when the Table sub-tab is shown before the Grid
    for row in range(len(FILES)):
        assert _icon_size(table, table.index(row, table.COL_THUMB)) == (32, 21)
    for row in range(len(FILES)):
        assert _icon_size(grid, grid.index(row, 0)) == (180, 120)

    # The models clean their folder: the file without a size is gone
    names = _thumb_files(case_dir)
    assert unsized.name not in names
    assert len(names) == 2 * len(FILES)
    assert sum(name.endswith("_32x32.jpg") for name in names) == len(FILES)
    assert sum(name.endswith("_180x180.jpg") for name in names) == len(FILES)


def test_grid_thumbnail_is_not_used_by_the_table(qapp, photo_case) -> None:
    data, case_dir = photo_case
    table = ImagesTableModel(data, case_folder=case_dir)
    grid = ImagesListModel(data, case_folder=case_dir, thumb_size=180)
    table.set_evidence(EV)
    grid.set_evidence(EV)

    assert _icon_size(grid, grid.index(0, 0)) == (180, 120)
    assert _icon_size(table, table.index(0, table.COL_THUMB)) == (32, 21)


def test_grid_gets_new_thumbnails_after_a_size_change(qapp, photo_case) -> None:
    data, case_dir = photo_case
    grid = ImagesListModel(data, case_folder=case_dir, thumb_size=100)
    grid.set_evidence(EV)
    assert _icon_size(grid, grid.index(0, 0)) == (100, 67)

    grid.set_thumbnail_size(300)
    assert _icon_size(grid, grid.index(0, 0)) == (300, 200)

    # Back to the first size: its file is still there and is used again
    grid.set_thumbnail_size(100)
    assert _icon_size(grid, grid.index(0, 0)) == (100, 67)


@pytest.fixture
def make_tab(qtbot, photo_case):
    created: List[ImagesTab] = []

    def _make() -> ImagesTab:
        data, case_dir = photo_case
        tab = ImagesTab(data, case_dir)
        created.append(tab)
        tab.set_evidence(EV, defer_load=True)
        tab._perform_deferred_load()
        qtbot.waitUntil(
            lambda: tab.source_combo.isEnabled() and tab.hash_match_combo.isEnabled(), timeout=TIMEOUT_MS
        )
        assert tab._filter_worker is not None and tab._filter_worker.wait(TIMEOUT_MS)
        return tab

    yield _make
    for tab in created:
        tab.shutdown()
        tab.deleteLater()
    created.clear()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    gc.collect()


def _pixel_size(path: Path) -> Tuple[int, int]:
    with Image.open(path) as image:
        return image.size


def test_preview_thumbnail_has_the_grid_size_from_every_view(make_tab, photo_case) -> None:
    """The preview dialog enlarges the thumbnail: it must not get the Table one."""
    _, case_dir = photo_case
    tab = make_tab()
    tab.set_thumbnail_size(240)
    assert tab.list_view.iconSize() == QSize(240, 240)

    # Only the Table has made thumbnails so far
    table = tab.table_model
    assert _icon_size(table, table.index(0, table.COL_THUMB)) == (32, 21)
    row = table.get_row(table.index(0, 0))

    preview = tab._get_thumbnail_path(row)
    assert preview is not None
    assert preview.parent == case_dir / ".thumbs"
    assert _pixel_size(preview) == (240, 160)
    # The same file as the Grid shows for this image
    grid_row = next(r for r in tab.model._rows if r["id"] == row["id"])
    assert tab._get_thumbnail_path(grid_row) == preview


def test_preview_thumbnail_of_a_missing_file_is_none(make_tab, photo_case) -> None:
    data, _ = photo_case
    tab = make_tab()
    row = dict(tab.model._rows[0])
    data.resolve_image_path(row["rel_path"], evidence_id=EV, discovered_by=SOURCE).unlink()
    assert tab._get_thumbnail_path(row) is None
