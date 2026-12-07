"""
A file is handed to the operating system only if its type is one that is shown or played.

The operating system starts the program registered for the type of a file. A
file of the case folder can have its name from the evidence or from an
address (a download), so a program, a script or a shortcut must not be
"opened" with a double click. ``app.common.local_files`` holds the rule, and
every place that opens a file or a folder goes through it.
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

from app.common import local_files
from app.common.local_files import (
    NOT_VIEWABLE,
    VIEWABLE_EXTENSIONS,
    is_viewable,
    open_file_or_explain,
    open_folder,
    open_viewable_file,
)

SRC = Path(__file__).resolve().parents[3] / "src"

VIEWABLE = [
    "photo.jpg", "photo.JPG", "photo.Jpeg", "scan.png", "anim.gif", "icon.ico", "pic.webp",
    "pic.heic", "pic.avif", "pic.tiff", "clip.mp4", "clip.MKV", "clip.webm", "clip.mpeg",
    "clip.3gp", "song.mp3", "song.opus", "song.flac", "paper.pdf", "notes.txt",
    "archive.tar.txt", "two words.png",
    "Müller – Foto 日本.jpg", "report.exe.pdf", ".hidden.png",
]

# The types Windows, a Linux desktop or macOS run, and the types whose
# program runs what the file holds
NOT_VIEWABLE_NAMES = [
    "tool.exe", "tool.EXE", "tool.com", "tool.scr", "tool.pif", "tool.cpl", "setup.msi",
    "run.bat", "run.cmd", "run.ps1", "run.vbs", "run.vbe", "run.js", "run.jse", "run.wsf",
    "run.wsh", "page.hta", "link.lnk", "link.url", "link.website", "app.jar", "script.py",
    "script.sh", "app.desktop", "app.AppImage", "app.app", "tool.command", "pack.reg",
    "disk.iso", "disk.img", "disk.vhd", "applet.scf", "library.library-ms", "search.search-ms",
    "help.chm", "console.msc", "settings.settingcontent-ms",
    # shown by a browser or an office program, which run what the file holds
    "page.html", "page.htm", "page.xhtml", "page.mht", "drawing.svg", "letter.doc",
    "letter.docx", "letter.docm", "sheet.xls", "sheet.xlsm", "slides.ppt", "letter.rtf",
    "letter.odt", "data.xml", "data.csv", "movie.wmv", "song.wma", "movie.asf", "list.m3u",
    # archives
    "files.zip", "files.7z", "files.tar.gz",
    # the last extension counts
    "photo.jpg.exe", "photo.png.lnk", "paper.pdf.js",
    # Windows leaves dots and spaces at the end of a name out, and a Linux
    # desktop then goes by the content: such a name is never viewable
    "tool.exe.", "tool.exe ", "tool.exe. . ", "photo.jpg.exe...",
    "photo.jpg.", "photo.jpg ", "photo.jpg. .", "notes.txt..",
    # a letter that only looks like one of the type (the Kelvin sign)
    "clip.m\u212av",
    # no extension, or a name that is only one
    "README", "jpg", ".jpg", ".pdf", "", ".", "photo.",
    # close to a type of the list
    "photo.jpg2", "photo.jp", "photo.jpg~", "photo.jpg;.exe", "photo.jpg\n.exe",
]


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


# -- the rule ---------------------------------------------------------------

@pytest.mark.parametrize("name", VIEWABLE)
def test_a_type_that_is_shown_or_played(name):
    assert is_viewable(name)
    assert is_viewable(Path("/case/evidences/x/_downloads") / name)


@pytest.mark.parametrize("name", NOT_VIEWABLE_NAMES)
def test_every_other_type_is_not(name):
    assert not is_viewable(name)


def test_the_folder_of_a_file_does_not_count():
    assert not is_viewable("/case/photos.jpg/tool.exe")
    assert is_viewable("/case/tools.exe/photo.jpg")


def test_no_type_of_the_list_is_one_that_runs_or_runs_its_content():
    # Without the names that are refused for their end or for a letter that is not ASCII
    not_shown = {
        Path(name).suffix.lower()
        for name in NOT_VIEWABLE_NAMES
        if Path(name).suffix and name == name.rstrip(" .") and name.isascii()
    }

    assert not (VIEWABLE_EXTENSIONS & not_shown)
    assert all(ext == ext.lower() and ext.startswith(".") for ext in VIEWABLE_EXTENSIONS)


# -- open_viewable_file -------------------------------------------------------

@pytest.mark.parametrize("name", ["photo.jpg", "clip.MP4", "paper.pdf", "notes.txt"])
def test_a_viewable_file_is_opened(opened, tmp_path, name):
    path = tmp_path / name
    path.write_bytes(b"x")

    assert open_viewable_file(path) is True
    assert opened == [path]


def test_a_path_given_as_text_is_opened_too(opened, tmp_path):
    path = tmp_path / "report.pdf"
    path.write_bytes(b"x")

    assert open_viewable_file(str(path)) is True
    assert opened == [path]


@pytest.mark.parametrize("name", ["tool.exe", "run.bat", "link.lnk", "page.html", "photo.jpg.exe", "README"])
def test_a_file_of_another_type_is_not_opened(opened, tmp_path, name):
    path = tmp_path / name
    path.write_bytes(b"x")

    assert open_viewable_file(path) is False
    assert opened == []


def test_the_content_does_not_make_a_file_viewable(opened, tmp_path):
    """A picture in a file named like a program is not opened: the operating system goes by the name."""
    path = tmp_path / "photo.exe"
    path.write_bytes(b"\xff\xd8\xff\xe0" + b"\x00" * 32)

    assert open_viewable_file(path) is False
    assert opened == []


def test_a_folder_or_a_missing_file_is_not_opened_as_a_file(opened, tmp_path):
    (tmp_path / "folder.jpg").mkdir()

    assert open_viewable_file(tmp_path / "folder.jpg") is False
    assert open_viewable_file(tmp_path / "missing.jpg") is False
    assert opened == []


def test_a_start_that_fails_is_reported(monkeypatch, tmp_path):
    path = tmp_path / "photo.jpg"
    path.write_bytes(b"x")
    monkeypatch.setattr(local_files.QDesktopServices, "openUrl", lambda url: False)

    assert open_viewable_file(path) is False


# -- open_file_or_explain -----------------------------------------------------

def test_a_viewable_file_is_opened_without_a_message(opened, messages, tmp_path):
    path = tmp_path / "photo.jpg"
    path.write_bytes(b"x")

    assert open_file_or_explain(None, path) is True
    assert opened == [path]
    assert messages == []


def test_for_another_type_a_message_says_why_and_nothing_is_opened(opened, messages, tmp_path):
    path = tmp_path / "invoice.pdf.exe"
    path.write_bytes(b"x")

    assert open_file_or_explain(None, path, "Open Image") is False
    assert opened == []
    assert messages == [("Open Image", NOT_VIEWABLE)]


def test_the_message_names_the_way_to_the_file():
    assert "folder of the file" in NOT_VIEWABLE


# -- open_folder ----------------------------------------------------------------

def test_a_folder_is_opened(opened, tmp_path):
    assert open_folder(tmp_path) is True
    assert open_folder(str(tmp_path)) is True
    assert opened == [tmp_path, tmp_path]


def test_a_file_is_not_opened_as_a_folder(opened, tmp_path):
    """Whatever its name is: this is not a second way to open a file."""
    for name in ("tool.exe", "photo.jpg", "link.lnk"):
        (tmp_path / name).write_bytes(b"x")
        assert open_folder(tmp_path / name) is False
    assert open_folder(tmp_path / "missing") is False
    assert opened == []


# -- no call site goes around the rule ----------------------------------------
#
# A scan of the source code. It catches what hands a path to the operating
# system: QDesktopServices.openUrl (outside this module only the address
# check of app.common.web_links may call it), a QUrl made from a path
# (fromLocalFile, fromUserInput) and os.startfile. It does not see a path that
# is given to a started program (a file manager, a browser) as an argument.

def paths_opened_without_the_rule(root: Path) -> list[str]:
    found = []
    for path in sorted(root.rglob("*.py")):
        where = path.relative_to(root).as_posix()
        if where == "app/common/local_files.py":
            continue
        looked_for = {"fromLocalFile", "fromUserInput", "startfile"}
        if where != "app/common/web_links.py":
            looked_for.add("openUrl")
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            name = None
            if isinstance(node, ast.Attribute):
                name = node.attr
            elif isinstance(node, ast.Name):
                name = node.id
            elif isinstance(node, ast.alias):
                name = node.name
            if name in looked_for:
                found.append(f"{where}:{getattr(node, 'lineno', 0)} {name}")
    return sorted(set(found))


def test_no_source_file_opens_a_path_without_the_rule():
    assert paths_opened_without_the_rule(SRC) == []


def test_the_scan_finds_what_it_looks_for(tmp_path):
    (tmp_path / "old.py").write_text(
        "import os\n"
        "from os import startfile\n"
        "from PySide6.QtCore import QUrl\n"
        "from PySide6.QtGui import QDesktopServices\n"
        "QDesktopServices.openUrl(QUrl.fromLocalFile(path))\n"
        "url = QUrl.fromLocalFile(str(folder))\n"
        "os.startfile(path)\n"
        "make = QUrl.fromLocalFile\n"
        "open_folder(path)\n"
        "QDesktopServices.openUrl(QUrl('file:///' + path))\n"
        "QDesktopServices.openUrl(QUrl.fromUserInput(path))\n"
        "label.linkActivated.connect(QDesktopServices.openUrl)\n",
        encoding="utf-8",
    )

    assert paths_opened_without_the_rule(tmp_path) == [
        "old.py:10 openUrl",
        "old.py:11 fromUserInput",
        "old.py:11 openUrl",
        "old.py:12 openUrl",
        "old.py:2 startfile",
        "old.py:5 fromLocalFile",
        "old.py:5 openUrl",
        "old.py:6 fromLocalFile",
        "old.py:7 startfile",
        "old.py:8 fromLocalFile",
    ]


def test_the_address_check_is_the_only_other_caller_of_open_url(tmp_path):
    """app/common/web_links.py may call openUrl (for an http or https address), but not make a URL from a path."""
    (tmp_path / "app" / "common").mkdir(parents=True)
    (tmp_path / "app" / "common" / "web_links.py").write_text(
        "QDesktopServices.openUrl(url)\n"
        "QDesktopServices.openUrl(QUrl.fromLocalFile(path))\n",
        encoding="utf-8",
    )

    assert paths_opened_without_the_rule(tmp_path) == ["app/common/web_links.py:2 fromLocalFile"]


def test_the_module_itself_is_where_a_path_is_opened():
    """The scan leaves this file out; it must be the one that holds the calls."""
    text = (SRC / "app/common/local_files.py").read_text(encoding="utf-8")

    assert text.count("QUrl.fromLocalFile(") == 2
