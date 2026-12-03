"""Images tab: thumbnails keep their proportions and every cell has one size (issue #81).

An icon made from the path of a JPEG thumbnail was scaled to the full icon
size by Qt, so wide and tall images were drawn as squares. With the icon made
from a pixmap the proportions are kept. The views use uniform item sizes, so
one item decides the size of every cell (Qt asks the last one); the cell size
now comes from the delegate and no longer from the thumbnail of that item.

The drawn area is measured in a grab of the view: the test images are plain
red, the view background is not.
"""
from __future__ import annotations

import gc
from pathlib import Path
from typing import Dict, List, Tuple

import pytest
from PIL import Image
from PySide6.QtCore import QCoreApplication, QEvent, QRect, QSize, Qt
from PySide6.QtGui import QColor, QImage, QPalette
from PySide6.QtWidgets import QStyle

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.images.models import ImageClustersModel, ImagesTableModel
from app.features.images.tab import ImagesTab, ImageThumbnailDelegate
from app.services import thumbnailer
from core.database import DatabaseManager, init_db

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000
EV = 1
RED = (255, 0, 0)
MARGIN = 2 * ImageThumbnailDelegate.CELL_MARGIN

# file name -> (pixel size of the image, source, perceptual hash); the Grid
# shows them in this order (newest first). A small image is first and last:
# whichever item the view takes for its uniform cell size, it is a small one.
PHOTOS: Dict[str, Tuple[Tuple[int, int], str, str]] = {
    "small.jpg": ((100, 100), "filesystem_images", "0000000000000000"),
    "wide.jpg": ((720, 180), "filesystem_images", "00000000ffffffff"),
    "tall.jpg": ((180, 720), "filesystem_images", "ffffffff00000000"),
    "square.jpg": ((400, 400), "filesystem_images", "0f0f0f0f0f0f0f0f"),
    "cached.jpg": ((400, 400), "cache_simple", "f0f0f0f0f0f0f0f0"),
    "last.jpg": ((90, 60), "filesystem_images", "3333333333333333"),
}
# Drawn size of each thumbnail at an icon size of 180
DRAWN_AT_180 = {
    "small.jpg": (100, 100),
    "wide.jpg": (180, 45),
    "tall.jpg": (45, 180),
    "square.jpg": (180, 180),
    "cached.jpg": (180, 180),
    "last.jpg": (90, 60),
}


@pytest.fixture(autouse=True)
def _empty_thumbnail_index():
    thumbnailer._CACHE_INDEX.clear()
    yield
    thumbnailer._CACHE_INDEX.clear()


@pytest.fixture
def photo_case(tmp_path: Path):
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "SHAPE_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_81", "Thumbnail shapes", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, "EV-81", "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db_path)

    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    conn = manager.get_evidence_conn(EV, label="EV-81")
    with conn:
        for index, (filename, (_, source, phash)) in enumerate(PHOTOS.items()):
            image_id = conn.execute(
                "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, phash, first_discovered_by, "
                "ts_utc, size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (EV, f"images/{filename}", filename, f"{index:032x}", f"{index:064x}", phash, source,
                 f"2025-01-{28 - index:02d}T00:00:00Z", 5000),
            ).lastrowid
            conn.execute(
                "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id, cache_url) "
                "VALUES (?, ?, ?, 'run-1', ?)",
                (EV, image_id, source, "https://example.com/cached.jpg" if source == "cache_simple" else None),
            )
    manager.close_all()

    data = CaseDataAccess(case_dir, case_db_path)
    paths: Dict[str, Path] = {}
    for filename, (size, source, _) in PHOTOS.items():
        image_path = data.resolve_image_path(f"images/{filename}", evidence_id=EV, discovered_by=source)
        assert image_path is not None
        image_path.parent.mkdir(parents=True, exist_ok=True)
        Image.new("RGB", size, color=RED).save(image_path, format="JPEG", quality=95)
        paths[filename] = image_path
    yield data, case_dir, paths
    data.close()
    discard_case_stats_cache(case_db_path)


@pytest.fixture
def make_tab(qtbot, photo_case):
    created: List[ImagesTab] = []

    def _make(icon_size: int = 180) -> ImagesTab:
        data, case_dir, _ = photo_case
        tab = ImagesTab(data, case_dir)
        created.append(tab)
        tab.set_thumbnail_size(icon_size)
        tab.resize(1500, 900)
        tab.show()
        qtbot.waitExposed(tab)
        tab.set_evidence(EV, defer_load=True)
        tab._perform_deferred_load()
        qtbot.waitUntil(
            lambda: tab.source_combo.isEnabled() and tab.hash_match_combo.isEnabled(), timeout=TIMEOUT_MS
        )
        assert tab._filter_worker is not None and tab._filter_worker.wait(TIMEOUT_MS)
        assert [row["filename"] for row in tab.model._rows] == list(PHOTOS)
        _laid_out(qtbot, tab.list_view)
        return tab

    yield _make
    for tab in created:
        tab.shutdown()
        tab.deleteLater()
    created.clear()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    gc.collect()


def _laid_out(qtbot, view) -> None:
    """Wait until the (batched) layout of a list view has placed its last item."""
    model = view.model()
    last = model.index(model.rowCount() - 1, 0)
    qtbot.waitUntil(lambda: view.visualRect(last).isValid() and view.visualRect(last).width() > 0, timeout=TIMEOUT_MS)
    for _ in range(5):
        QCoreApplication.processEvents()


def _cells(view) -> Dict[str, QRect]:
    """File name -> cell of the Grid."""
    model = view.model()
    return {
        model.get_row(model.index(row, 0))["filename"]: view.visualRect(model.index(row, 0))
        for row in range(model.rowCount())
    }


def _is_red(color: QColor) -> bool:
    return color.red() > 200 and color.green() < 90 and color.blue() < 90


def _is_badge_blue(color: QColor) -> bool:
    return color.blue() > 170 and color.red() < 90


def _box(image: QImage, rect: QRect, matches) -> QRect:
    """Bounding box of the pixels in ``rect`` for which ``matches(color)`` is true."""
    xs: List[int] = []
    ys: List[int] = []
    for y in range(max(rect.top(), 0), min(rect.bottom() + 1, image.height())):
        for x in range(max(rect.left(), 0), min(rect.right() + 1, image.width())):
            if matches(image.pixelColor(x, y)):
                xs.append(x)
                ys.append(y)
    if not xs:
        return QRect()
    return QRect(min(xs), min(ys), max(xs) - min(xs) + 1, max(ys) - min(ys) + 1)


def _drawn_sizes(view) -> Dict[str, Tuple[int, int]]:
    """Drawn size of every thumbnail of the Grid; each must be in the middle of its cell."""
    image = view.viewport().grab().toImage()
    sizes = {}
    for filename, cell in _cells(view).items():
        box = _box(image, cell, _is_red)
        sizes[filename] = (box.width(), box.height())
        if not box.isNull():
            left, right = box.left() - cell.left(), cell.right() - box.right()
            above, below = box.top() - cell.top(), cell.bottom() - box.bottom()
            assert abs(left - right) <= 1 and abs(above - below) <= 1, (filename, left, right, above, below)
            assert min(left, right, above, below) >= ImageThumbnailDelegate.CELL_MARGIN, filename
    return sizes


def test_grid_draws_images_with_their_proportions(make_tab) -> None:
    tab = make_tab(180)
    assert _drawn_sizes(tab.list_view) == DRAWN_AT_180


def test_grid_cell_size_comes_from_the_icon_size_not_from_one_image(make_tab, qtbot) -> None:
    """The first and the last image are small; the cells must still hold a full thumbnail."""
    tab = make_tab(180)
    cells = _cells(tab.list_view)
    assert {(cell.width(), cell.height()) for cell in cells.values()} == {(180 + MARGIN, 180 + MARGIN)}

    # A larger icon size: larger cells, and nothing is cut
    tab.set_thumbnail_size(300)
    _laid_out(qtbot, tab.list_view)
    cells = _cells(tab.list_view)
    assert {(cell.width(), cell.height()) for cell in cells.values()} == {(300 + MARGIN, 300 + MARGIN)}
    assert _drawn_sizes(tab.list_view) == {
        "small.jpg": (100, 100),
        "wide.jpg": (300, 75),
        "tall.jpg": (75, 300),
        "square.jpg": (300, 300),
        "cached.jpg": (300, 300),
        "last.jpg": (90, 60),
    }


@pytest.mark.parametrize("missing", ["small.jpg", "last.jpg"])
def test_image_without_a_thumbnail_keeps_the_cell_size(make_tab, photo_case, missing) -> None:
    """The first or the last image has no file, so its item has the placeholder icon."""
    _, _, paths = photo_case
    paths[missing].unlink()
    tab = make_tab(180)

    cells = _cells(tab.list_view)
    assert {(cell.width(), cell.height()) for cell in cells.values()} == {(180 + MARGIN, 180 + MARGIN)}
    drawn = _drawn_sizes(tab.list_view)
    assert drawn[missing] == (0, 0)
    assert drawn["wide.jpg"] == (180, 45)
    assert drawn["tall.jpg"] == (45, 180)
    assert drawn["square.jpg"] == (180, 180)


def test_checkbox_and_badge_are_in_the_cell_corners(make_tab) -> None:
    tab = make_tab(180)
    image = tab.list_view.viewport().grab().toImage()
    cells = _cells(tab.list_view)
    delegate = ImageThumbnailDelegate

    # The tall image leaves the corners of its cell empty: what is drawn in
    # the top-left corner is the checkbox.
    cell = cells["tall.jpg"]
    background = image.pixelColor(cell.left() + 2, cell.bottom() - 2)
    corner = QRect(cell.left(), cell.top(), 2 * delegate.CHECKBOX_MARGIN + delegate.CHECKBOX_SIZE,
                   2 * delegate.CHECKBOX_MARGIN + delegate.CHECKBOX_SIZE)
    checkbox = _box(image, corner, lambda color: color != background)
    assert not checkbox.isNull()
    assert corner.contains(checkbox)

    # The image from the browser cache has the badge in the top-right corner
    cell = cells["cached.jpg"]
    badge = _box(image, cell, _is_badge_blue)
    assert not badge.isNull()
    assert badge.right() <= cell.right() and badge.top() >= cell.top()
    assert cell.right() - badge.right() <= delegate.BADGE_MARGIN + 2
    assert badge.top() - cell.top() <= delegate.BADGE_MARGIN + 2
    assert badge.width() <= delegate.BADGE_SIZE and badge.height() <= delegate.BADGE_SIZE
    # No badge on an image that is not from a browser
    assert _box(image, cells["square.jpg"], _is_badge_blue).isNull()


def test_selected_cell_has_a_frame(make_tab) -> None:
    """The Grid has no text line for the style to mark, so the delegate frames the cell."""
    tab = make_tab(180)
    view = tab.list_view
    model = tab.model
    names = [row["filename"] for row in model._rows]
    selected = model.index(names.index("tall.jpg"), 0)
    view.setCurrentIndex(selected)
    for _ in range(5):
        QCoreApplication.processEvents()
    assert view.selectionModel().isSelected(selected)

    image = view.viewport().grab().toImage()
    highlight = view.palette().color(QPalette.Highlight)
    cells = _cells(view)

    def frame_pixels(cell: QRect) -> List[bool]:
        # Middle of the left, right and top side, one pixel inside the cell.
        # (Not the bottom: the style marks its empty text strip there.)
        points = [
            (cell.left() + 1, cell.center().y()), (cell.right() - 1, cell.center().y()),
            (cell.center().x(), cell.top() + 1),
        ]
        return [image.pixelColor(x, y) == highlight for x, y in points]

    assert frame_pixels(cells["tall.jpg"]) == [True, True, True]
    assert frame_pixels(cells["wide.jpg"]) == [False, False, False]
    # The frame is in the margin: the thumbnail, which fills the height of
    # the icon box, is not covered
    box = _box(image, cells["tall.jpg"], lambda color: color.red() > 150 and color.blue() < 120)
    assert (box.width(), box.height()) == (45, 180)


def test_table_and_cluster_icons_keep_the_proportions(qapp, photo_case) -> None:
    data, case_dir, _ = photo_case
    table = ImagesTableModel(data, case_folder=case_dir)
    table.set_evidence(EV)
    clusters = ImageClustersModel(data, case_folder=case_dir)
    clusters.set_evidence(EV)

    def icon_size(model, index, box: int) -> Tuple[int, int]:
        icon = model.data(index, Qt.DecorationRole)
        assert icon is not None and not icon.isNull()
        size = icon.actualSize(QSize(box, box))
        return size.width(), size.height()

    table_sizes = {
        table.get_row(table.index(row, 0))["filename"]: icon_size(table, table.index(row, table.COL_THUMB), 32)
        for row in range(table.rowCount())
    }
    assert table_sizes == {
        "small.jpg": (32, 32), "wide.jpg": (32, 8), "tall.jpg": (8, 32), "square.jpg": (32, 32), "cached.jpg": (32, 32),
        "last.jpg": (32, 21),
    }

    assert clusters.rowCount() == len(PHOTOS)
    cluster_sizes = {}
    for row in range(clusters.rowCount()):
        index = clusters.index(row, 0)
        representative = clusters.data(index, Qt.UserRole)["representative"]
        cluster_sizes[representative["filename"]] = icon_size(clusters, index, 160)
    assert cluster_sizes == {
        "small.jpg": (100, 100), "wide.jpg": (160, 40), "tall.jpg": (40, 160), "square.jpg": (160, 160),
        "cached.jpg": (160, 160), "last.jpg": (90, 60),
    }


def test_clusters_view_draws_the_proportions_and_the_text_below(make_tab, qtbot) -> None:
    tab = make_tab(180)
    tab.view_tabs.setCurrentIndex(1)
    qtbot.waitUntil(lambda: tab.cluster_model.rowCount() == len(PHOTOS), timeout=TIMEOUT_MS)
    view = tab.cluster_view
    _laid_out(qtbot, view)
    model = tab.cluster_model
    icon = view.iconSize()
    assert icon == QSize(160, 160)
    text_height = view.fontMetrics().height() + ImageThumbnailDelegate.TEXT_GAP

    image = view.viewport().grab().toImage()
    drawn = {}
    for row in range(model.rowCount()):
        index = model.index(row, 0)
        cell = view.visualRect(index)
        assert (cell.width(), cell.height()) == (160 + MARGIN, 160 + MARGIN + text_height)
        box = _box(image, cell, _is_red)
        filename = model.data(index, Qt.UserRole)["representative"]["filename"]
        drawn[filename] = (box.width(), box.height())
        # The text line ("Cluster n (1 images)") is drawn below the icon area
        background = image.pixelColor(cell.left() + 1, cell.top() + 1)
        text_area = QRect(cell.left(), cell.top() + 160 + ImageThumbnailDelegate.CELL_MARGIN,
                          cell.width(), cell.height() - 160 - ImageThumbnailDelegate.CELL_MARGIN)
        assert not _box(image, text_area, lambda color: color != background and not _is_red(color)).isNull()
    assert drawn == {
        "small.jpg": (100, 100), "wide.jpg": (160, 40), "tall.jpg": (40, 160), "square.jpg": (160, 160),
        "cached.jpg": (160, 160), "last.jpg": (90, 60),
    }


def test_table_draws_images_with_their_proportions(make_tab, qtbot) -> None:
    tab = make_tab(180)
    tab.view_tabs.setCurrentIndex(2)
    view = tab.table_view
    model = tab.table_model
    qtbot.waitUntil(lambda: model.rowCount() == len(PHOTOS), timeout=TIMEOUT_MS)
    for _ in range(5):
        QCoreApplication.processEvents()
    # The Table sets no icon size: the style's small icon size is used
    assert not view.iconSize().isValid()
    box = view.style().pixelMetric(QStyle.PM_SmallIconSize, None, view)

    image = view.viewport().grab().toImage()
    drawn = {}
    for row in range(model.rowCount()):
        cell = view.visualRect(model.index(row, model.COL_THUMB))
        red = _box(image, cell, _is_red)
        drawn[model.get_row(model.index(row, 0))["filename"]] = (red.width(), red.height())
    expected = {
        "small.jpg": (box, box),
        "wide.jpg": (box, box // 4),
        "tall.jpg": (box // 4, box),
        "square.jpg": (box, box),
        "cached.jpg": (box, box),
        "last.jpg": (box, round(box * 2 / 3)),
    }
    assert set(drawn) == set(expected)
    for filename, (width, height) in expected.items():
        # One pixel of tolerance: at this size the edge of a scaled
        # thumbnail is a blend of the image and the background
        assert abs(drawn[filename][0] - width) <= 1 and abs(drawn[filename][1] - height) <= 1, (filename, drawn)
