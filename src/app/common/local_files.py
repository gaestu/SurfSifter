"""
Hand a file or a folder of the workstation to the operating system.

The operating system starts the program that is registered for the type of a
file. For some types that program runs the file (a program, a script, a
shortcut) or runs what the file holds (a document with macros, a page with
script). A file in the case folder can come from the evidence or from the
internet, and it keeps the name it had there: a download is named by its
address, an exported file by its name in the evidence. So the type of such a
file is chosen by somebody else.

Only a file of a type that is shown or played is opened, whatever folder it
is in. For every other file there is the folder that holds it, where the
investigator decides what to do with it.

Every place that hands a path to the operating system with
``QDesktopServices`` goes through this module;
``tests/app/common/test_local_files.py`` scans the source for another one.
Two places start a program themselves and are not in the scan: the Browser
Inventory shows the folder of an extracted file in the file manager
(``browser_inventory/inventory/widget.py``), and the report preview opens a
page the application wrote in the browser (``reports/generator.py``). An
address is opened with ``app.common.web_links``.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Optional, Union

from PySide6.QtCore import QUrl
from PySide6.QtGui import QDesktopServices
from PySide6.QtWidgets import QMessageBox, QWidget

from app.common.gui_text import plain_text

__all__ = [
    "NOT_VIEWABLE",
    "PICTURE_EXTENSIONS",
    "VIEWABLE_EXTENSIONS",
    "is_viewable",
    "open_file_or_explain",
    "open_folder",
    "open_viewable_file",
]

# Types that the registered program shows or plays. Not in the list on
# purpose: .svg (opened by a browser, can hold script), .htm and .html,
# office documents (macros), archives, .wmv and .wma (can make the player
# open an address), .csv (a spreadsheet program reads formulas from it), and
# every type that is run.
# Pictures: the first part of VIEWABLE_EXTENSIONS
PICTURE_EXTENSIONS = frozenset({
    ".jpg", ".jpeg", ".jpe", ".jfif", ".png", ".gif", ".bmp", ".tif", ".tiff",
    ".webp", ".avif", ".heic", ".heif", ".ico",
})
VIEWABLE_EXTENSIONS = PICTURE_EXTENSIONS | frozenset({
    # video
    ".mp4", ".m4v", ".webm", ".mkv", ".avi", ".mov", ".flv", ".mpg", ".mpeg", ".3gp",
    # audio
    ".mp3", ".wav", ".ogg", ".opus", ".m4a", ".flac", ".aac",
    # text
    ".pdf", ".txt",
})

NOT_VIEWABLE = (
    "A file of this type is not opened from here.\n\n"
    "The program that the operating system starts for it could run the file "
    "or what it holds. Only pictures, video, audio, PDF and plain text files "
    "are opened. Use the folder of the file to get to it."
)

LocalPath = Union[str, "os.PathLike[str]"]


def is_viewable(path: LocalPath) -> bool:
    """
    True if the file name ends in a type that is shown or played.

    The last extension counts (``photo.jpg.exe`` is a program), and upper
    and lower case are the same. A name that ends in a dot or a space is
    never viewable: Windows leaves these characters out (``tool.exe.`` is
    ``tool.exe``), and a Linux desktop then goes by the content of the file.
    """
    name = Path(path).name
    if name != name.rstrip(" ."):
        return False
    extension = os.path.splitext(name)[1]
    # Only ASCII letters are lowered: the Kelvin sign is not a "k" for the operating system
    return extension.isascii() and extension.lower() in VIEWABLE_EXTENSIONS


def open_viewable_file(path: LocalPath) -> bool:
    """
    Open a file with the program registered for it, if its type is shown or played.

    False if the type is another one, the path is not a file, or the start failed.
    """
    path = Path(path)
    if not is_viewable(path) or not path.is_file():
        return False
    return bool(QDesktopServices.openUrl(QUrl.fromLocalFile(str(path))))


def open_file_or_explain(parent: Optional[QWidget], path: LocalPath, title: str = "Open File") -> bool:
    """
    Open a file as ``open_viewable_file`` does; for a file of another type
    a message says why it is not opened.
    """
    if not is_viewable(path):
        QMessageBox.information(parent, title, plain_text(NOT_VIEWABLE))
        return False
    return open_viewable_file(path)


def open_folder(path: LocalPath) -> bool:
    """Show a folder in the file manager; False if the path is not a folder or the start failed."""
    path = Path(path)
    if not path.is_dir():
        return False
    return bool(QDesktopServices.openUrl(QUrl.fromLocalFile(str(path))))
