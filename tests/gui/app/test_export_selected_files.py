"""
**Export Selected** of the Images tab and **Export** of the two download
panels of the Download tab (#156): no file in the target folder is replaced,
two selected files with one name give two copies, a file that is not found
is named, and the message agrees with the files in the folder.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtWidgets import QFileDialog, QMessageBox

from app.features.downloads.subtab_files import DownloadedFilesPanel
from app.features.downloads.subtab_images import DownloadedImagesPanel
from app.features.images.tab import ImagesTab

pytestmark = pytest.mark.gui_offscreen


@pytest.fixture
def target(tmp_path: Path, monkeypatch) -> Path:
    """The folder the investigator chooses; it holds a photo.jpg already."""
    folder = tmp_path / "export"
    folder.mkdir()
    (folder / "photo.jpg").write_bytes(b"there before")
    monkeypatch.setattr(QFileDialog, "getExistingDirectory", staticmethod(lambda *args, **kwargs: str(folder)))
    return folder


@pytest.fixture
def boxes(monkeypatch) -> list:
    shown = []
    for kind in ("information", "warning"):
        monkeypatch.setattr(
            QMessageBox,
            kind,
            staticmethod(lambda parent, title, text, *args, _kind=kind, **kwargs: shown.append((_kind, title, text))),
        )
    return shown


def _case_file(case: Path, relative: str, data: bytes) -> str:
    path = case / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return relative


def _expected_box(target: Path, noun: str, missing: str) -> tuple:
    return (
        "warning",
        "Export Incomplete",
        f"Exported 2 {noun} to {target}.\n\n"
        "2 of them were written under another name, because the name was already taken "
        "or is not usable as a file name.\n\n"
        f"1 {noun[:-1]} was not found:\n{missing}",
    )


@pytest.mark.parametrize(
    "panel_class, noun",
    [
        pytest.param(DownloadedImagesPanel, "images", id="downloaded_images"),
        pytest.param(DownloadedFilesPanel, "files", id="downloaded_files"),
    ],
)
def test_the_export_of_downloads_replaces_no_file(qtbot, tmp_path, target, boxes, monkeypatch, panel_class, noun):
    case = tmp_path / "case"
    downloads = [
        {"id": 1, "dest_path": _case_file(case, "evidences/ev/_downloads/a.test/photo.jpg", b"from a")},
        {"id": 2, "dest_path": _case_file(case, "evidences/ev/_downloads/b.test/photo.jpg", b"from b")},
        {"id": 3, "dest_path": "evidences/ev/_downloads/c.test/gone.jpg"},
    ]
    panel = panel_class(1, None, case)
    qtbot.addWidget(panel)
    monkeypatch.setattr(panel, "_get_selected_downloads", lambda: downloads)

    panel._on_export_clicked()

    assert {path.name: path.read_bytes() for path in target.iterdir()} == {
        "photo.jpg": b"there before",
        "photo_2.jpg": b"from a",
        "photo_3.jpg": b"from b",
    }
    assert boxes == [_expected_box(target, noun, "evidences/ev/_downloads/c.test/gone.jpg")]


def test_the_export_of_selected_images_replaces_no_file(qtbot, tmp_path, target, boxes, monkeypatch):
    case = tmp_path / "case"
    rows = [
        {"id": 1, "rel_path": _case_file(case, "carved/a/photo.jpg", b"from a"), "discovered_by": "foremost_carver"},
        {"id": 2, "rel_path": _case_file(case, "carved/b/photo.jpg", b"from b"), "discovered_by": "foremost_carver"},
        {"id": 3, "rel_path": "carved/c/gone.jpg", "discovered_by": "foremost_carver"},
    ]
    tab = ImagesTab()
    qtbot.addWidget(tab)
    tab.case_data = SimpleNamespace(
        resolve_image_path=lambda rel_path, evidence_id=None, discovered_by=None: case / rel_path
    )
    tab.evidence_id = 1
    monkeypatch.setattr(tab.list_view, "selectedIndexes", lambda: [0, 1, 2])
    monkeypatch.setattr(tab.model, "get_row", lambda index: rows[index])

    tab._export_selected()

    assert {path.name: path.read_bytes() for path in target.iterdir()} == {
        "photo.jpg": b"there before",
        "photo_2.jpg": b"from a",
        "photo_3.jpg": b"from b",
    }
    assert boxes == [_expected_box(target, "images", "carved/c/gone.jpg")]


def test_an_export_of_one_image_says_complete(qtbot, tmp_path, target, boxes, monkeypatch):
    case = tmp_path / "case"
    downloads = [{"id": 1, "dest_path": _case_file(case, "evidences/ev/_downloads/a.test/new.jpg", b"new")}]
    panel = DownloadedImagesPanel(1, None, case)
    qtbot.addWidget(panel)
    monkeypatch.setattr(panel, "_get_selected_downloads", lambda: downloads)

    panel._on_export_clicked()

    assert (target / "new.jpg").read_bytes() == b"new"
    assert boxes == [("information", "Export Complete", f"Exported 1 image to {target}.")]
