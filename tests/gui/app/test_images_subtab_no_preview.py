"""A download without a thumbnail in the Images subtab of the Downloads tab (issue #217).

Every completed image download of the list gets an item in the grid. One
without a thumbnail shows the placeholder "No Preview" (the words of the
report modules), and its tooltip says why: the file is missing, the file
could not be read, or the file could not be shown as a picture. The item has
the check box, the selection, the context menu and the mark `not verified`
of #198. On an item with the placeholder, Open Image, the double click and
Find Similar open or compare nothing and say in a message that no preview
could be made of the download, and why. The actions that need only the row
work as for every item; Open Containing Folder and Export work when the file is
there and say so when it is missing. The status line names the number of
items.

The panels run on a real fixture case; no program, folder or dialog is
opened (QDesktopServices, the message boxes, the folder dialog and the
dialogs of Tag and Check Hashes are replaced).
"""
from __future__ import annotations

import io
import os
import shutil
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

import pytest
from PIL import Image, ImageFile
from PySide6.QtCore import QCoreApplication, QEvent, QPoint, Qt
from PySide6.QtGui import QColor
from PySide6.QtWidgets import QApplication, QDialog, QMenu, QMessageBox

from app.common import file_export, local_files
from app.data.case_data import CaseDataAccess
from app.features.downloads import subtab_images
from app.features.downloads.subtab_images import DownloadedImagesPanel
from core.database import DatabaseManager
from reports.locales import get_translations
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000
RED = "#c62828"
SHA = "ab" * 32
MD5 = "cd" * 16

NOT_A_PICTURE = "No Preview: the file could not be shown as a picture"
MISSING = "No Preview: the file is missing"


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


def _jpeg(size=(120, 90), colour=(20, 80, 200)) -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", size, colour).save(buffer, "JPEG")
    return buffer.getvalue()


@pytest.fixture
def case_env(qtbot, tmp_path):
    """A fixture case of one evidence; ``add`` writes a download and its file."""
    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=5, evidence_count=1, domain_count=1)
    manager = DatabaseManager(case.case_folder, case_db_path=case.case_db_path)
    case_data = CaseDataAccess(case.case_folder, db_manager=manager)
    evidence_id = case.evidence_ids[0]
    folder = case.case_folder / "downloaded"
    folder.mkdir()

    def add(
        name: str,
        content: Optional[bytes],
        tls: Optional[bool] = True,
        domain: str = "pics.example",
        *,
        record_file: bool = True,
        record_size: bool = True,
        phash: Optional[str] = None,
    ) -> str:
        """A completed image download named ``name``; ``content`` None: its file is not there.

        ``record_file`` False: the row records no file (no dest_path);
        ``record_size`` False: no size (NULL).
        """
        url = f"https://{domain}/{name}"
        path = folder / name
        if content is not None:
            path.write_bytes(content)
        download_id = case_data.insert_download(evidence_id, url, domain, "image", Path(name).suffix)
        size = len(content) if content is not None else 1234
        case_data.update_download_status(
            evidence_id,
            download_id,
            "completed",
            dest_path=f"downloaded/{name}" if record_file else None,
            filename=name,
            size_bytes=size if record_size else None,
            md5=MD5,
            sha256=SHA,
            tls_verified=tls,
        )
        if phash is not None:
            case_data.update_download_image_metadata(evidence_id, download_id, phash=phash)
        return url

    panels: list = []

    def make() -> DownloadedImagesPanel:
        panel = DownloadedImagesPanel(evidence_id, case_data, case.case_folder)
        panels.append(panel)
        panel.resize(900, 600)
        panel.show()
        _wait_loaded(qtbot, panel)
        return panel

    yield SimpleNamespace(make=make, add=add, folder=folder, case_folder=case.case_folder, qtbot=qtbot)

    for panel in panels:
        panel.shutdown()
        panel.close()
        panel.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    manager.close_all()


def _wait_loaded(qtbot, panel) -> None:
    qtbot.waitUntil(lambda: panel._worker is not None and not panel._worker.isRunning(), timeout=TIMEOUT_MS)
    _settle()


def _item(panel: DownloadedImagesPanel, url: str):
    model = panel.list_view.model()
    for row in range(model.rowCount()):
        if model.item(row).data(Qt.UserRole)["url"] == url:
            return model.item(row)
    raise AssertionError(f"no item for {url}")


@pytest.fixture
def opened(monkeypatch):
    """What would have been handed to the operating system."""
    paths = []

    def open_url(url):
        paths.append(Path(url.toLocalFile()))
        return True

    monkeypatch.setattr(local_files.QDesktopServices, "openUrl", open_url)
    return paths


@pytest.fixture
def boxes(monkeypatch):
    """The message boxes, as (kind, title, text); none is shown."""
    shown = []
    for kind in ("information", "warning", "critical"):
        monkeypatch.setattr(
            QMessageBox,
            kind,
            lambda parent, title, text, *args, _kind=kind, **kwargs: shown.append((_kind, title, text)),
        )
    return shown


def _check(item) -> None:
    item.setCheckState(Qt.Checked)


# --- The item ---------------------------------------------------------------


def test_the_placeholder_has_the_words_of_the_reports() -> None:
    assert subtab_images.NO_PREVIEW == get_translations("en")["no_preview"] == "No Preview"


def test_an_html_page_saved_as_jpg_has_an_item_with_the_placeholder(case_env) -> None:
    page = case_env.add("photo.jpg", b"<!DOCTYPE html><html><body>Not found</body></html>")
    picture = case_env.add("real.jpg", _jpeg())
    panel = case_env.make()

    assert panel.list_view.model().rowCount() == 2
    item = _item(panel, page)
    lines = item.toolTip().split("\n")
    assert lines[:3] == [NOT_A_PICTURE, "File: downloaded/photo.jpg", f"URL: {page}"]
    assert lines[3].startswith("Size: ")
    assert not item.icon().isNull()
    assert item.flags() & Qt.ItemIsUserCheckable
    assert item.checkState() == Qt.Unchecked
    assert item.data(Qt.UserRole)["url"] == page
    # The picture beside it is as before: its own thumbnail, the tooltip without the reason
    real = _item(panel, picture)
    assert real.icon().cacheKey() != item.icon().cacheKey()
    assert real.toolTip().startswith(f"URL: {picture}\n")


def test_a_download_whose_file_is_missing_has_an_item_with_the_other_reason(case_env) -> None:
    gone = case_env.add("gone.jpg", None)
    page = case_env.add("page.jpg", b"<html>login</html>")
    panel = case_env.make()

    item = _item(panel, gone)
    assert item.toolTip().split("\n")[:3] == [MISSING, "File: downloaded/gone.jpg", f"URL: {gone}"]
    assert not item.icon().isNull()
    # One placeholder for both, the reasons differ
    assert _item(panel, page).icon().cacheKey() == item.icon().cacheKey()
    assert _item(panel, page).toolTip().split("\n")[0] == NOT_A_PICTURE


# A cut-off picture depends on one setting of Pillow for the whole process,
# ImageFile.LOAD_TRUNCATED_IMAGES, which WeasyPrint switches on when it is
# imported: these tests set it themselves.


def test_a_cut_off_picture_could_not_be_shown_as_a_picture_with_the_setting_off(case_env, monkeypatch) -> None:
    monkeypatch.setattr(ImageFile, "LOAD_TRUNCATED_IMAGES", False)
    data = _jpeg((300, 200))
    cut = case_env.add("cut.jpg", data[: len(data) // 2])
    panel = case_env.make()

    assert _item(panel, cut).toolTip().split("\n")[0] == NOT_A_PICTURE
    assert _item(panel, cut).data(Qt.UserRole)["id"] in panel._no_preview


@pytest.mark.parametrize("fmt, name", [("JPEG", "cut.jpg"), ("PNG", "cut.png")])
def test_a_cut_off_picture_is_a_picture_with_the_setting_on(
    case_env, opened, boxes, monkeypatch, fmt, name
) -> None:
    """Pillow decodes the part that is there: the item is a picture and Open Image opens it."""
    monkeypatch.setattr(ImageFile, "LOAD_TRUNCATED_IMAGES", True)
    buffer = io.BytesIO()
    Image.new("RGB", (300, 200), (20, 80, 200)).save(buffer, fmt)
    data = buffer.getvalue()
    cut = case_env.add(name, data[: len(data) // 2])
    panel = case_env.make()
    item = _item(panel, cut)

    assert item.data(Qt.UserRole)["id"] not in panel._no_preview
    assert item.toolTip().startswith(f"URL: {cut}\n")
    assert "No Preview" not in item.toolTip()

    _menu_action(monkeypatch, panel, item, "Open Image")
    assert opened == [case_env.folder / name]
    assert boxes == []


@pytest.mark.parametrize("setting", [False, True], ids=["setting_off", "setting_on"])
@pytest.mark.parametrize("fmt, name", [("JPEG", "cut.jpg"), ("PNG", "cut.png")])
def test_a_picture_cut_after_30_bytes_has_the_placeholder_with_the_setting_off_and_on(
    case_env, monkeypatch, fmt, name, setting
) -> None:
    monkeypatch.setattr(ImageFile, "LOAD_TRUNCATED_IMAGES", setting)
    buffer = io.BytesIO()
    Image.new("RGB", (300, 200), (20, 80, 200)).save(buffer, fmt)
    cut = case_env.add(name, buffer.getvalue()[:30])
    panel = case_env.make()

    assert _item(panel, cut).toolTip().split("\n")[0] == NOT_A_PICTURE


def test_a_file_that_cannot_be_read_has_a_reason_of_its_own(case_env) -> None:
    locked = case_env.add("locked.jpg", _jpeg())
    path = case_env.folder / "locked.jpg"
    os.chmod(path, 0)
    try:
        try:
            path.read_bytes()
        except PermissionError:
            pass
        else:
            pytest.skip("the file can be read without permission (a superuser)")
        panel = case_env.make()
        first = _item(panel, locked).toolTip().split("\n")[0]
    finally:
        os.chmod(path, 0o600)

    assert first == "No Preview: the file could not be read (Permission denied)"


def test_a_marked_download_without_a_thumbnail_shows_the_mark_under_the_placeholder(case_env) -> None:
    page = case_env.add("marked.jpg", b"<html>error</html>", tls=False)
    picture = case_env.add("marked_real.jpg", _jpeg(), tls=False)
    panel = case_env.make()
    view = panel.list_view

    item = _item(panel, page)
    assert item.text() == "not verified"
    assert item.foreground().color().name() == RED
    assert item.toolTip().split("\n")[2:5] == [
        f"URL: {page}",
        "TLS: not verified",
        "Downloaded without verifying the TLS certificate: the file may not come from the host in the URL.",
    ]

    def red_rows(target) -> list:
        """The lines of the item, from its top, that hold the red of the mark."""
        rect = view.visualRect(target.index())
        image = view.viewport().grab(rect).toImage()
        red = QColor(RED)
        rows = set()
        for x in range(image.width()):
            for y in range(image.height()):
                color = image.pixelColor(x, y)
                if (
                    abs(color.red() - red.red()) < 50
                    and abs(color.green() - red.green()) < 50
                    and abs(color.blue() - red.blue()) < 50
                ):
                    rows.add(y)
        return sorted(rows)

    placeholder_rows = red_rows(item)
    picture_rows = red_rows(_item(panel, picture))
    assert placeholder_rows and picture_rows
    # Under the placeholder (150 pixels high, at the top of the item), in the
    # lines of text of the item as under a picture: the item is as high as
    # one with a 150 pixel picture, and the text stands at its bottom in both
    icon_height = view.iconSize().height()
    assert placeholder_rows[0] >= icon_height
    rect = view.visualRect(item.index())
    picture_rect = view.visualRect(_item(panel, picture).index())
    assert rect.height() - placeholder_rows[-1] == picture_rect.height() - picture_rows[-1]


def test_the_check_box_of_a_placeholder_checks_and_selects(case_env, qtbot, monkeypatch) -> None:
    page = case_env.add("page.jpg", b"<html></html>")
    panel = case_env.make()
    view = panel.list_view
    monkeypatch.setattr(panel, "_open_download", lambda download: None)
    item = _item(panel, page)
    rect = view.visualRect(item.index())
    overlay = QPoint(rect.left() + 4 + 10, rect.top() + 4 + 10)

    qtbot.mouseClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, overlay)
    _settle()

    assert item.checkState() == Qt.Checked
    assert view.selectionModel().isSelected(item.index())
    assert panel._get_selected_downloads() == [item.data(Qt.UserRole)]


# --- The status line --------------------------------------------------------


def test_the_number_of_items_is_the_number_of_rows_and_the_status_line_names_it(case_env) -> None:
    case_env.add("one.jpg", _jpeg())
    case_env.add("two.jpg", b"<html></html>")
    case_env.add("three.jpg", None)
    panel = case_env.make()

    assert len(panel._downloads) == 3
    assert panel.list_view.model().rowCount() == 3
    assert panel.status_label.text() == "3 images downloaded"


def test_a_filter_shows_how_many_of_the_downloads_are_shown(case_env) -> None:
    case_env.add("one.jpg", _jpeg(), domain="a.example")
    case_env.add("two.jpg", b"<html></html>", domain="b.example")
    case_env.add("three.jpg", None, domain="b.example")
    panel = case_env.make()

    panel.domain_filter.setCurrentIndex(panel.domain_filter.findData("b.example"))
    case_env.qtbot.waitUntil(lambda: panel._worker.domain_filter == "b.example", timeout=TIMEOUT_MS)
    _wait_loaded(case_env.qtbot, panel)

    assert panel.list_view.model().rowCount() == 2
    assert panel.status_label.text() == "Showing 2 of 3 images downloaded"


# --- The actions --------------------------------------------------------------


def _menu_action(monkeypatch, panel, item, text: str) -> list:
    """Open the context menu of ``item`` and trigger the entry ``text``; returns the entries."""
    entries = []

    def exec_(menu, *args, **kwargs):
        actions = [action for action in menu.actions() if not action.isSeparator()]
        entries.extend(action.text() for action in actions)
        for action in actions:
            if action.text() == text:
                action.trigger()
        return None

    monkeypatch.setattr(QMenu, "exec_", exec_)
    panel._show_context_menu(panel.list_view.visualRect(item.index()).center())
    return entries


# Placeholders of three reasons (every placeholder is refused): name, content, record_file, reason
REFUSED = [
    pytest.param("page.jpg", b"<html></html>", True, "the file could not be shown as a picture", id="not_a_picture"),
    pytest.param("gone.jpg", None, True, "the file is missing", id="missing"),
    pytest.param("norow.jpg", _jpeg(), False, "no file is recorded for this download", id="no_file_recorded"),
]


@pytest.mark.parametrize("name, content, record_file, reason", REFUSED)
def test_open_image_and_the_double_click_say_no_preview_could_be_made(
    case_env, qtbot, opened, boxes, monkeypatch, name, content, record_file, reason
) -> None:
    url = case_env.add(name, content, record_file=record_file)
    panel = case_env.make()
    view = panel.list_view
    item = _item(panel, url)
    text = f"This download is not opened: no preview could be made of it ({reason})."

    entries = _menu_action(monkeypatch, panel, item, "Open Image")
    assert entries == ["Open Image", "Open Containing Folder", "Copy Source URL", "Copy SHA256"]
    assert boxes == [("information", "Open Image", text)]

    boxes.clear()
    # A double click as the mouse gives it: a click, then the double click
    rect = view.visualRect(item.index())
    qtbot.mouseClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, rect.center())
    qtbot.mouseDClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, rect.center())
    _settle()
    assert boxes == [("information", "Open Image", text)]
    assert opened == []


def test_open_containing_folder_opens_the_folder_of_a_file_that_is_there(case_env, opened, boxes, monkeypatch) -> None:
    url = case_env.add("page.jpg", b"<html></html>")
    panel = case_env.make()

    _menu_action(monkeypatch, panel, _item(panel, url), "Open Containing Folder")

    assert opened == [case_env.folder]
    assert boxes == []


def test_open_containing_folder_says_the_file_is_missing(case_env, opened, boxes, monkeypatch) -> None:
    url = case_env.add("gone.jpg", None)
    panel = case_env.make()

    _menu_action(monkeypatch, panel, _item(panel, url), "Open Containing Folder")

    assert opened == []
    assert boxes == [
        ("information", "Open Containing Folder", "The file of this download is missing:\ndownloaded/gone.jpg")
    ]


@pytest.mark.parametrize("content", [b"<html></html>", None], ids=["not_a_picture", "missing"])
def test_the_copy_actions_copy_the_values_of_the_row(case_env, boxes, monkeypatch, content) -> None:
    url = case_env.add("x.jpg", content)
    panel = case_env.make()
    item = _item(panel, url)

    _menu_action(monkeypatch, panel, item, "Copy Source URL")
    assert QApplication.clipboard().text() == url
    _menu_action(monkeypatch, panel, item, "Copy SHA256")
    assert QApplication.clipboard().text() == SHA
    assert boxes == []


def test_tag_selected_takes_a_placeholder_as_any_item(case_env, boxes, monkeypatch) -> None:
    page = case_env.add("page.jpg", b"<html></html>")
    gone = case_env.add("gone.jpg", None)
    picture = case_env.add("real.jpg", _jpeg())
    panel = case_env.make()
    calls = []

    class FakeTagDialog:
        def __init__(self, **kwargs):
            calls.append(kwargs)
            self.tags_changed = SimpleNamespace(connect=lambda slot: None)

        def exec(self):
            return QDialog.Accepted

    import app.common.dialogs as dialogs

    monkeypatch.setattr(dialogs, "TagArtifactsDialog", FakeTagDialog)
    for url in (page, gone, picture):
        _check(_item(panel, url))

    panel.tag_btn.click()

    ids = sorted(_item(panel, url).data(Qt.UserRole)["id"] for url in (page, gone, picture))
    assert [sorted(call["artifact_ids"]) for call in calls] == [ids]
    assert calls[0]["artifact_type"] == "download"
    assert boxes == []


def test_export_copies_a_file_that_is_there_and_names_a_missing_one(
    case_env, boxes, monkeypatch, tmp_path
) -> None:
    page = case_env.add("page.jpg", b"<html>kept</html>")
    gone = case_env.add("gone.jpg", None)
    target = tmp_path / "export"
    target.mkdir()
    monkeypatch.setattr(subtab_images.QFileDialog, "getExistingDirectory", lambda *args, **kwargs: str(target))
    monkeypatch.setattr(file_export.QMessageBox, "warning", lambda parent, title, text: boxes.append(("warning", title, text)))
    panel = case_env.make()
    _check(_item(panel, page))
    _check(_item(panel, gone))

    panel.export_btn.click()

    assert (target / "page.jpg").read_bytes() == b"<html>kept</html>"
    assert not (target / "gone.jpg").exists()
    [(kind, _title, text)] = boxes
    assert kind == "warning"
    assert "downloaded/gone.jpg" in text


def test_check_hashes_compares_the_stored_hashes_of_a_placeholder(case_env, boxes, monkeypatch) -> None:
    page = case_env.add("page.jpg", b"<html></html>")
    gone = case_env.add("gone.jpg", None)
    panel = case_env.make()

    import app.common.dialogs as dialogs
    import core.matching as matching

    class FakeManager:
        def __init__(self, *args, **kwargs):
            pass

        def list_available(self):
            return {"hashlists": ["known"]}

        def load_hashlist(self, name):
            return {SHA}

    class FakeSelector:
        def __init__(self, *args, **kwargs):
            pass

        def exec(self):
            return QDialog.Accepted

        def get_selected_lists(self):
            return ["known"]

    monkeypatch.setattr(matching, "ReferenceListManager", FakeManager)
    monkeypatch.setattr(dialogs, "HashListSelectorDialog", FakeSelector)
    _check(_item(panel, page))
    _check(_item(panel, gone))

    panel.hash_btn.click()

    assert boxes == [
        ("information", "Hash Check Complete", "Checked 2 images.\nFound 2 matching hash list entries.")
    ]


@pytest.mark.parametrize("name, content, record_file, reason", REFUSED)
def test_find_similar_says_no_preview_could_be_made_also_with_a_stored_phash(
    case_env, boxes, monkeypatch, name, content, record_file, reason
) -> None:
    url = case_env.add(name, content, record_file=record_file, phash="0f0f0f0f0f0f0f0f")
    panel = case_env.make()
    searched = []
    monkeypatch.setattr(panel.case_data, "find_similar_downloads", lambda *args, **kwargs: searched.append(args))
    _check(_item(panel, url))

    panel.similar_btn.click()

    assert boxes == [
        ("information", "Find Similar", f"This download is not compared: no preview could be made of it ({reason}).")
    ]
    assert searched == []


PHASH = "0f0f0f0f0f0f0f0f"
PAGE = b"<!DOCTYPE html><html><body>Not found</body></html>"


def _all_three_refused(qtbot, panel, item, boxes, opened, monkeypatch, reason: str) -> None:
    """Open Image, the double click and Find Similar on ``item``: each says so, nothing is opened or searched.

    An exception in a slot fails the test (pytest-qt).
    """
    handed = []
    monkeypatch.setattr(
        subtab_images, "open_file_or_explain", lambda parent, path, title="Open File": handed.append(Path(path))
    )
    searched = []
    monkeypatch.setattr(panel.case_data, "find_similar_downloads", lambda *args, **kwargs: searched.append(args))

    _menu_action(monkeypatch, panel, item, "Open Image")
    view = panel.list_view
    rect = view.visualRect(item.index())
    qtbot.mouseClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, rect.center())
    qtbot.mouseDClick(view.viewport(), Qt.LeftButton, Qt.NoModifier, rect.center())
    _settle()
    _check(item)
    panel.similar_btn.click()

    opening = ("information", "Open Image", f"This download is not opened: no preview could be made of it ({reason}).")
    comparing = (
        "information",
        "Find Similar",
        f"This download is not compared: no preview could be made of it ({reason}).",
    )
    assert boxes == [opening, opening, comparing]
    assert handed == []
    assert opened == []
    assert searched == []


def _no_write(folder: Path) -> None:
    """Take the write permission of ``folder``; skip the test for a superuser, who writes all the same."""
    os.chmod(folder, 0o500)
    try:
        (folder / "probe").write_bytes(b"")
    except PermissionError:
        return
    os.chmod(folder, 0o700)
    pytest.skip("the folder can be written without permission (a superuser)")


def _downloads_folder(panel) -> Path:
    return subtab_images.get_downloads_folder(panel.case_folder, panel.evidence_id, panel.case_db_path)


CONTENTS = [pytest.param(PAGE, id="html_page_as_jpg"), pytest.param(_jpeg(), id="picture")]


@pytest.mark.parametrize("content", CONTENTS)
def test_a_download_whose_thumbnail_cannot_be_written_is_refused(
    case_env, qtbot, boxes, opened, monkeypatch, content
) -> None:
    """A thumbnail folder without write permission (a case on write-protected media)."""
    url = case_env.add("x.jpg", content, phash=PHASH)
    panel = case_env.make()
    # Loaded once (maybe with a thumbnail); the thumbnails are removed and the folder made read-only
    thumbs = _downloads_folder(panel) / "thumbnails"
    thumbs.mkdir(parents=True, exist_ok=True)
    for old in thumbs.iterdir():
        old.unlink()
    _no_write(thumbs)
    try:
        panel.refresh()
        _wait_loaded(qtbot, panel)
        item = _item(panel, url)
        first = item.toolTip().split("\n")[0]
        reason = panel._no_preview[item.data(Qt.UserRole)["id"]]
        _all_three_refused(qtbot, panel, item, boxes, opened, monkeypatch, reason)
    finally:
        os.chmod(thumbs, 0o700)

    if content == PAGE:
        # The page is read before anything is written: no picture is made of it
        assert first == "No Preview: the file could not be shown as a picture"
    else:
        assert first == "No Preview: the thumbnail could not be written to the thumbnail folder (Permission denied)"


@pytest.mark.parametrize("content", CONTENTS)
def test_a_download_whose_thumbnail_folder_cannot_be_made_is_refused(
    case_env, qtbot, boxes, opened, monkeypatch, content
) -> None:
    """The _downloads folder without write permission: make_thumbnail cannot make the thumbnail folder."""
    url = case_env.add("x.jpg", content, phash=PHASH)
    panel = case_env.make()
    downloads = _downloads_folder(panel)
    downloads.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(downloads / "thumbnails", ignore_errors=True)
    _no_write(downloads)
    try:
        panel.refresh()
        _wait_loaded(qtbot, panel)
        item = _item(panel, url)
        first = item.toolTip().split("\n")[0]
        _all_three_refused(
            qtbot, panel, item, boxes, opened, monkeypatch, panel._no_preview[item.data(Qt.UserRole)["id"]]
        )
    finally:
        os.chmod(downloads, 0o700)

    assert first == "No Preview: the thumbnail could not be written to the thumbnail folder (Permission denied)"


@pytest.mark.parametrize("content", CONTENTS)
def test_a_download_without_a_thumbnail_folder_is_refused(
    case_env, qtbot, boxes, opened, monkeypatch, content
) -> None:
    url = case_env.add("x.jpg", content, phash=PHASH)
    monkeypatch.setattr(subtab_images, "get_downloads_folder", lambda *args, **kwargs: None)
    panel = case_env.make()
    item = _item(panel, url)

    reason = "the thumbnail folder of the evidence could not be determined"
    assert item.toolTip().split("\n")[0] == f"No Preview: {reason}"
    _all_three_refused(qtbot, panel, item, boxes, opened, monkeypatch, reason)


def test_a_picture_in_a_folder_without_search_permission_is_refused(
    case_env, qtbot, boxes, opened, monkeypatch
) -> None:
    locked = case_env.folder / "locked"
    locked.mkdir()
    url = case_env.add("locked/real.jpg", _jpeg(), phash=PHASH)
    os.chmod(locked, 0o600)
    try:
        try:
            (locked / "real.jpg").stat()
        except PermissionError:
            pass
        else:
            pytest.skip("the folder can be searched without permission (a superuser)")
        panel = case_env.make()
        item = _item(panel, url)
        first = item.toolTip().split("\n")[0]
        reason = "the file could not be read (Permission denied)"
        _all_three_refused(qtbot, panel, item, boxes, opened, monkeypatch, reason)
        boxes.clear()
        # Open Containing Folder: the stat of the file fails, its box says so
        _menu_action(monkeypatch, panel, item, "Open Containing Folder")
        # Export: the file cannot be checked; it is named and nothing is exported
        asked = []
        monkeypatch.setattr(
            subtab_images.QFileDialog, "getExistingDirectory", lambda *args, **kwargs: asked.append(args) or ""
        )
        panel.export_btn.click()
    finally:
        os.chmod(locked, 0o700)

    assert first == f"No Preview: {reason}"
    assert boxes == [
        (
            "information",
            "Open Containing Folder",
            "The file of this download could not be checked (Permission denied):\ndownloaded/locked/real.jpg",
        ),
        (
            "warning",
            "Export",
            "1 of the selected files could not be checked, so nothing was exported:\n"
            "downloaded/locked/real.jpg (Permission denied)",
        ),
    ]
    assert asked == []
    assert opened == []


def test_a_picture_without_a_recorded_size_is_shown(case_env) -> None:
    """At HEAD _format_size(None) raised TypeError and the grid stayed empty."""
    url = case_env.add("real.jpg", _jpeg(), record_size=False)
    panel = case_env.make()

    assert panel.list_view.model() is not None
    assert panel.list_view.model().rowCount() == 1
    item = _item(panel, url)
    assert "Size: –" in item.toolTip().split("\n")
    assert panel.status_label.text() == "1 images downloaded"


def test_open_folder_opens_the_downloads_folder_as_before(case_env, opened, boxes) -> None:
    case_env.add("gone.jpg", None)
    panel = case_env.make()
    downloads = subtab_images.get_downloads_folder(panel.case_folder, panel.evidence_id, panel.case_db_path)
    downloads.mkdir(parents=True, exist_ok=True)

    panel.open_folder_btn.click()

    assert opened == [downloads]
    assert boxes == []


def test_a_file_name_in_the_tooltip_and_the_box_is_shown_with_its_marks(case_env, boxes, monkeypatch) -> None:
    """A name with a direction override reads as it is stored (#167); the copy keeps the stored URL."""
    name = "x‮gpj.jpg"
    url = case_env.add(name, None)
    panel = case_env.make()
    item = _item(panel, url)

    assert item.toolTip().split("\n")[1:3] == [
        "File: downloaded/x⟦U+202E⟧gpj.jpg",
        "URL: https://pics.example/x⟦U+202E⟧gpj.jpg",
    ]
    _menu_action(monkeypatch, panel, item, "Open Containing Folder")
    assert boxes == [
        ("information", "Open Containing Folder", "The file of this download is missing:\ndownloaded/x⟦U+202E⟧gpj.jpg")
    ]
    _menu_action(monkeypatch, panel, item, "Copy Source URL")
    assert QApplication.clipboard().text() == url
