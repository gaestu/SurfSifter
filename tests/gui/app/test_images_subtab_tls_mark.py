"""The mark of a picture downloaded without TLS certificate verification (issue #198).

The Downloaded Images subtab shows ``not verified`` under the thumbnail
of a download whose run did not verify TLS certificates
(``downloads.tls_verified = 0``), in red; while the picture is selected,
in the colour the style gives the text of a selected item. Its tooltip has
``TLS: not verified`` and the sentence of Other Files. A verified picture
and one without a value (written before #183) look and read as before.

The panels run on a real fixture case.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Optional

import pytest
from PIL import Image
from PySide6.QtCore import QCoreApplication, QEvent, QPoint, QRect, Qt
from PySide6.QtWidgets import QAbstractItemView, QApplication, QLineEdit
from PySide6.QtGui import QColor

from app.common.tls_state import TLS_COLUMN_TOOLTIP
from app.data.case_data import CaseDataAccess
from app.features.downloads.subtab_files import DownloadedFilesPanel
from app.features.downloads.subtab_images import DownloadedImagesPanel
from core.database import DatabaseManager
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000
RED = "#c62828"
SENTENCE = (
    "Downloaded without verifying the TLS certificate: the file may not come from the host in the URL."
)
# url, value of tls_verified
PICTURES = {
    "unverified": ("https://unverified.example/one.jpg", 0),
    "verified": ("https://verified.example/two.jpg", 1),
    "no_value": ("https://older.example/three.jpg", None),
}


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


@pytest.fixture
def case_env(qtbot, tmp_path):
    """A fixture case of one evidence with three downloaded pictures and one document."""
    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=5, evidence_count=1, domain_count=1)
    manager = DatabaseManager(case.case_folder, case_db_path=case.case_db_path)
    case_data = CaseDataAccess(case.case_folder, db_manager=manager)
    evidence_id = case.evidence_ids[0]
    folder = case.case_folder / "downloaded"
    folder.mkdir()

    def add(url: str, file_type: str, tls: Optional[bool], number: int, size=(120, 90)) -> None:
        name = url.rsplit("/", 1)[-1]
        path = folder / name
        if file_type == "image":
            # Blue and green pictures: no red of their own
            Image.new("RGB", size, (20, (40 * number) % 200, 200)).save(path, "JPEG")
        else:
            path.write_bytes(b"%PDF-1.4\n")
        download_id = case_data.insert_download(
            evidence_id, url, url.split("/")[2], file_type, Path(name).suffix
        )
        case_data.update_download_status(
            evidence_id,
            download_id,
            "completed",
            dest_path=f"downloaded/{name}",
            filename=name,
            size_bytes=path.stat().st_size,
            tls_verified=tls,
        )

    for number, (url, tls) in enumerate(PICTURES.values(), 1):
        add(url, "image", None if tls is None else bool(tls), number)
    add("https://unverified.example/report.pdf", "document", False, 0)

    panels: list = []

    def make(panel_class):
        panel = panel_class(evidence_id, case_data, case.case_folder)
        panels.append(panel)
        panel.resize(900, 600)
        panel.show()
        qtbot.waitUntil(
            lambda: panel._worker is not None and not panel._worker.isRunning(), timeout=TIMEOUT_MS
        )
        _settle()
        return panel

    yield SimpleNamespace(make=make, add=add)

    for panel in panels:
        panel.shutdown()
        panel.close()
        panel.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    manager.close_all()


def _items(panel: DownloadedImagesPanel) -> dict:
    """The items of the grid by key of PICTURES."""
    model = panel.list_view.model()
    by_url = {model.item(row).data(Qt.UserRole)["url"]: model.item(row) for row in range(model.rowCount())}
    return {key: by_url[url] for key, (url, _tls) in PICTURES.items()}


def _red_pixels(panel: DownloadedImagesPanel, item) -> int:
    """Pixels in the red of the mark that the grid draws for an item."""
    view = panel.list_view
    rect = view.visualRect(item.index())
    image = view.viewport().grab(rect).toImage()
    red = QColor(RED)
    count = 0
    for x in range(image.width()):
        for y in range(image.height()):
            color = image.pixelColor(x, y)
            if (
                abs(color.red() - red.red()) < 50
                and abs(color.green() - red.green()) < 50
                and abs(color.blue() - red.blue()) < 50
            ):
                count += 1
    return count


def test_a_picture_downloaded_without_verification_is_marked(case_env) -> None:
    panel = case_env.make(DownloadedImagesPanel)
    items = _items(panel)
    item = items["unverified"]

    assert item.text() == "not verified"
    assert item.foreground().color().name() == RED
    # Drawn on the item, without hovering
    assert _red_pixels(panel, item) > 0
    url, _tls = PICTURES["unverified"]
    lines = item.toolTip().split("\n")
    assert lines[:3] == [f"URL: {url}", "TLS: not verified", SENTENCE]
    assert lines[3].startswith("Size: ")


@pytest.mark.parametrize("key", ["verified", "no_value"])
def test_a_verified_picture_and_one_without_a_value_are_not_marked(case_env, key) -> None:
    panel = case_env.make(DownloadedImagesPanel)
    item = _items(panel)[key]
    size = item.data(Qt.UserRole)["size_bytes"]

    assert item.data(Qt.DisplayRole) is None
    assert item.data(Qt.ForegroundRole) is None
    assert _red_pixels(panel, item) == 0
    # The tooltip as before
    url, _tls = PICTURES[key]
    assert item.toolTip() == f"URL: {url}\nSize: {panel._format_size(size)}\n"


def test_a_marked_item_is_as_wide_as_an_unmarked_one_and_higher(case_env) -> None:
    """The mark adds a line under its thumbnail: a marked item is as wide as an unmarked one and higher."""
    panel = case_env.make(DownloadedImagesPanel)
    view = panel.list_view
    items = _items(panel)
    marked = view.visualRect(items["unverified"].index())
    for key in ("verified", "no_value"):
        unmarked = view.visualRect(items[key].index())
        assert unmarked.width() == marked.width()
        assert marked.height() > unmarked.height()


def test_images_and_other_files_have_the_same_sentence(case_env) -> None:
    images = case_env.make(DownloadedImagesPanel)
    files = case_env.make(DownloadedFilesPanel)

    assert files.table.rowCount() == 1
    tls_cell = files.table.item(0, 6)
    assert tls_cell.text() == "not verified"
    assert tls_cell.toolTip() == SENTENCE
    assert _items(images)["unverified"].toolTip().split("\n")[2] == tls_cell.toolTip()


def _text_pixels(panel: DownloadedImagesPanel, item) -> tuple:
    """Pixels the text of a marked item changes, inside and outside its rectangle.

    The item is drawn as it is and with a blank text in its place (the same
    rectangle); the pixels that differ are those of the text, whatever colour
    the style gives it. The grab reaches into the gaps between the items.
    """
    view = panel.list_view
    rect = view.visualRect(item.index())
    area = rect.adjusted(-3, -3, 3, 3)
    with_text = view.viewport().grab(area).toImage()
    text = item.text()
    item.setText(" ")
    _settle()
    assert view.visualRect(item.index()) == rect
    blank = view.viewport().grab(area).toImage()
    item.setText(text)
    _settle()
    inside = outside = 0
    local = QRect(3, 3, rect.width(), rect.height())
    for x in range(with_text.width()):
        for y in range(with_text.height()):
            if with_text.pixelColor(x, y) != blank.pixelColor(x, y):
                if local.contains(x, y):
                    inside += 1
                else:
                    outside += 1
    return inside, outside


def test_the_mark_of_a_selected_or_checked_picture_is_drawn(case_env, qtbot) -> None:
    """Selected (with and without focus) and checked: the text stays under the thumbnail.

    Selected, the text is drawn inside its item in the colour the style gives it; only checked, it is red.
    """
    panel = case_env.make(DownloadedImagesPanel)
    view = panel.list_view
    item = _items(panel)["unverified"]
    rect = view.visualRect(item.index())

    # Checked through the check box drawn over the thumbnail: the click also selects it
    view.setFocus()
    qtbot.waitUntil(view.hasFocus, timeout=TIMEOUT_MS)
    overlay = QPoint(rect.left() + 4 + 10, rect.top() + 4 + 10)
    qtbot.mouseClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, overlay)
    _settle()
    assert item.checkState() == Qt.Checked
    assert view.selectionModel().isSelected(item.index())
    inside, outside = _text_pixels(panel, item)
    assert inside > 0 and outside == 0

    # Selected, the view without focus
    panel.search_edit.setFocus()
    qtbot.waitUntil(lambda: not view.hasFocus(), timeout=TIMEOUT_MS)
    assert view.selectionModel().isSelected(item.index())
    inside, outside = _text_pixels(panel, item)
    assert inside > 0 and outside == 0

    # Checked, not selected: the red of the mark
    view.selectionModel().clearSelection()
    _settle()
    assert item.checkState() == Qt.Checked
    assert _red_pixels(panel, item) > 0


def test_several_rows_of_pictures_do_not_overlap(case_env) -> None:
    """Four rows at 900 px, marked and unmarked pictures mixed, three marked in all."""
    sizes = [(120, 90), (150, 130), (135, 90), (100, 140)]
    for number in range(13):
        case_env.add(
            f"https://more.example/p{number:02d}.jpg",
            "image",
            number not in (4, 9),  # two more without verification
            number + 4,
            size=sizes[number % len(sizes)],
        )
    panel = case_env.make(DownloadedImagesPanel)
    view = panel.list_view
    model = view.model()
    assert model.rowCount() == 16
    items = [model.item(row) for row in range(model.rowCount())]
    rects = [view.visualRect(item.index()) for item in items]

    # Pairwise disjoint
    for first in range(len(rects)):
        for second in range(first + 1, len(rects)):
            assert not rects[first].intersects(rects[second]), (first, second)

    # At least three rows; with three marked pictures in four rows, one row
    # has none and a row with a mark has unmarked pictures too
    rows: dict = {}
    for item, rect in zip(items, rects):
        rows.setdefault(rect.top(), []).append(bool(item.text()))
    assert len(rows) >= 3
    assert sum(marks.count(True) for marks in rows.values()) == 3
    assert any(not any(marks) for marks in rows.values())
    assert any(any(marks) and not all(marks) for marks in rows.values())

    # The text of each marked picture lies inside the rectangle of its item,
    # also in the last row, scrolled into view
    for item in items:
        if item.text():
            view.scrollTo(item.index())
            _settle()
            inside, outside = _text_pixels(panel, item)
            assert inside > 0 and outside == 0


@pytest.mark.parametrize("key", ["unverified", "verified"])
def test_no_editor_opens_on_a_picture(case_env, qtbot, monkeypatch, key) -> None:
    """Neither F2 nor a double click lets the text of an item be changed in the grid."""
    panel = case_env.make(DownloadedImagesPanel)
    view = panel.list_view
    item = _items(panel)[key]
    opened: list = []
    # What the double click opens: no program is started
    monkeypatch.setattr(panel, "_open_download", lambda download: opened.append(download["url"]))

    assert not item.flags() & Qt.ItemIsEditable
    assert item.flags() & Qt.ItemIsUserCheckable

    view.setFocus()
    qtbot.waitUntil(view.hasFocus, timeout=TIMEOUT_MS)
    view.setCurrentIndex(item.index())
    qtbot.keyClick(view, Qt.Key_F2)
    _settle()
    assert view.state() != QAbstractItemView.EditingState
    assert view.viewport().findChildren(QLineEdit) == []

    # A double click as the mouse gives it: a click, then the double click
    rect = view.visualRect(item.index())
    qtbot.mouseClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, rect.center())
    qtbot.mouseDClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, rect.center())
    _settle()
    assert view.state() != QAbstractItemView.EditingState
    assert view.viewport().findChildren(QLineEdit) == []
    assert opened == [PICTURES[key][0]]


def test_the_check_box_still_checks_and_unchecks(case_env, qtbot, monkeypatch) -> None:
    panel = case_env.make(DownloadedImagesPanel)
    view = panel.list_view
    monkeypatch.setattr(panel, "_open_download", lambda download: None)
    for key in ("unverified", "verified"):
        item = _items(panel)[key]
        rect = view.visualRect(item.index())
        overlay = QPoint(rect.left() + 4 + 10, rect.top() + 4 + 10)
        for expected in (Qt.Checked, Qt.Unchecked):
            # Apart, so that the second click is not a double click
            qtbot.wait(QApplication.doubleClickInterval() + 50)
            qtbot.mouseClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, overlay)
            _settle()
            assert item.checkState() == expected
        assert panel._get_selected_downloads() == []


def test_other_files_explains_the_tls_column_and_opens_no_editor(case_env, qtbot) -> None:
    """The header says what "verified" does not mean; F2 and a double click edit nothing (#201)."""
    table = case_env.make(DownloadedFilesPanel).table

    assert table.horizontalHeaderItem(6).text() == "TLS"
    assert table.horizontalHeaderItem(6).toolTip() == TLS_COLUMN_TOOLTIP
    for column in range(table.columnCount()):
        table.setCurrentCell(0, column)
        table.setFocus()
        qtbot.keyClick(table, Qt.Key_F2)
        assert table.state() != QAbstractItemView.EditingState
        assert table.viewport().findChildren(QLineEdit) == []
