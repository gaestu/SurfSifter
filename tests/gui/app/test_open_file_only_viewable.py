"""
**Open File**, **Open Image** and a double click in the Download tab, and
**Open in External Viewer** of the image preview, open a file only if its
type is one that is shown or played. For another file a message says why.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from PySide6.QtCore import Qt
from PySide6.QtGui import QStandardItem, QStandardItemModel
from PySide6.QtWidgets import QTableWidgetItem

from app.common import local_files
from app.common.dialogs.image_preview import ImagePreviewDialog
from app.features.downloads.subtab_files import DownloadedFilesPanel
from app.features.downloads.subtab_images import DownloadedImagesPanel

pytestmark = pytest.mark.gui_offscreen

PANELS = [
    pytest.param(DownloadedFilesPanel, "Open File", id="other_files"),
    pytest.param(DownloadedImagesPanel, "Open Image", id="images"),
]

# What a download can be named by its address
NOT_VIEWABLE = ["update.exe", "run.bat", "photo.jpg.exe", "shortcut.lnk", "page.html", "drawing.svg"]


@pytest.fixture
def opened(monkeypatch):
    urls = []

    def open_url(url):
        # As a path: Qt gives "/" on every platform
        urls.append(Path(url.toLocalFile()))
        return True

    monkeypatch.setattr(local_files.QDesktopServices, "openUrl", open_url)
    return urls


@pytest.fixture
def messages(monkeypatch):
    shown = []

    def information(parent, title, text, *args, **kwargs):
        shown.append((title, text))

    monkeypatch.setattr(local_files.QMessageBox, "information", information)
    return shown


def _download(case_folder: Path, name: str) -> dict:
    folder = case_folder / "evidences" / "ev" / "_downloads" / "example.com"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_bytes(b"x")
    return {"id": 1, "dest_path": f"evidences/ev/_downloads/example.com/{name}", "url": f"https://example.com/{name}"}


def _panel(qtbot, panel_class, case_folder: Path):
    panel = panel_class(1, None, case_folder)
    qtbot.addWidget(panel)
    return panel


@pytest.mark.parametrize("panel_class, title", PANELS)
@pytest.mark.parametrize("name", ["photo.jpg", "paper.pdf", "clip.mp4"])
def test_a_viewable_download_is_opened(qtbot, tmp_path, opened, messages, panel_class, title, name):
    panel = _panel(qtbot, panel_class, tmp_path)
    download = _download(tmp_path, name)

    panel._open_download(download)

    assert opened == [tmp_path / download["dest_path"]]
    assert messages == []


@pytest.mark.parametrize("panel_class, title", PANELS)
@pytest.mark.parametrize("name", NOT_VIEWABLE)
def test_another_download_is_not_opened_and_a_message_says_why(
    qtbot, tmp_path, opened, messages, panel_class, title, name
):
    panel = _panel(qtbot, panel_class, tmp_path)

    panel._open_download(_download(tmp_path, name))

    assert opened == []
    assert messages == [(title, local_files.NOT_VIEWABLE)]


@pytest.mark.parametrize("panel_class, title", PANELS)
def test_the_folder_of_any_download_can_be_opened(qtbot, tmp_path, opened, messages, panel_class, title):
    panel = _panel(qtbot, panel_class, tmp_path)
    download = _download(tmp_path, "update.exe")

    panel._open_containing_folder(download)

    assert opened == [(tmp_path / download["dest_path"]).parent]
    assert messages == []


@pytest.mark.parametrize("panel_class, title", PANELS)
def test_a_download_that_is_gone_gives_no_message(qtbot, tmp_path, opened, messages, panel_class, title):
    panel = _panel(qtbot, panel_class, tmp_path)

    panel._open_download({"id": 1, "dest_path": "evidences/ev/_downloads/gone.exe"})

    assert opened == []
    assert messages == []


@pytest.mark.parametrize("name, is_opened", [("photo.jpg", True), ("update.exe", False)])
def test_a_double_click_on_a_file_row_follows_the_same_rule(qtbot, tmp_path, opened, messages, name, is_opened):
    panel = _panel(qtbot, DownloadedFilesPanel, tmp_path)
    download = _download(tmp_path, name)
    panel.table.setRowCount(1)
    item = QTableWidgetItem(name)
    item.setData(Qt.UserRole, download)
    panel.table.setItem(0, 0, item)

    panel._on_row_double_clicked(panel.table.model().index(0, 0))

    assert opened == ([tmp_path / download["dest_path"]] if is_opened else [])
    assert len(messages) == (0 if is_opened else 1)


@pytest.mark.parametrize("name, is_opened", [("photo.jpg", True), ("drawing.svg", False)])
def test_a_double_click_on_an_image_follows_the_same_rule(qtbot, tmp_path, opened, messages, name, is_opened):
    panel = _panel(qtbot, DownloadedImagesPanel, tmp_path)
    download = _download(tmp_path, name)
    model = QStandardItemModel()
    item = QStandardItem(name)
    item.setData(download, Qt.UserRole)
    model.appendRow(item)
    panel.list_view.setModel(model)

    panel._on_item_double_clicked(model.index(0, 0))

    assert opened == ([tmp_path / download["dest_path"]] if is_opened else [])
    assert len(messages) == (0 if is_opened else 1)


@pytest.mark.parametrize("name, is_opened", [("IMG_0001.JPG", True), ("photo.heic", True), ("photo.bat", False)])
def test_the_image_preview_opens_only_a_viewable_file(qtbot, tmp_path, opened, messages, name, is_opened):
    """An image found by its content keeps the name it has in the evidence."""
    path = tmp_path / name
    path.write_bytes(b"\xff\xd8\xff\xe0" + b"\x00" * 16)
    dialog = ImagePreviewDialog({"filename": name}, None, path)
    qtbot.addWidget(dialog)

    dialog._open_external()

    assert opened == ([path] if is_opened else [])
    assert messages == ([] if is_opened else [("Open Image", local_files.NOT_VIEWABLE)])
