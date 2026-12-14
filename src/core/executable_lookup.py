"""Find an external program on the search path.

``find_executable()`` is used in place of ``shutil.which()`` for every
external program the application starts. It differs in two points:

- The folder the application was started from is never searched. On Windows
  ``shutil.which()`` looks there first, and so does Windows itself when a
  program is started by its bare name.
- Entries of ``PATH`` that are not absolute paths (an empty entry, ``.``, a
  relative folder) are left out: they point into the start folder too.

On Windows only ``.com`` and ``.exe`` files are programs, as for Windows
itself when it starts a program by its name. The other extensions of
``PATHEXT`` are left out: a ``.bat`` or ``.cmd`` file is run by ``cmd.exe``,
which reads the arguments again as a command line.

The result is always an absolute path. Start a program with that path, never
with its bare name.
"""
from __future__ import annotations

import ntpath
import os
import sys
from typing import List, Optional

_WINDOWS_EXTENSIONS = (".COM", ".EXE")


def _is_windows() -> bool:
    return sys.platform == "win32"


def _is_absolute_folder(folder: str) -> bool:
    if _is_windows():
        # "\tools" has no drive and "C:tools" has no root: both depend on
        # the start folder. (ntpath is os.path on Windows.)
        return ntpath.isabs(folder) and bool(ntpath.splitdrive(folder)[0])
    return os.path.isabs(folder)


def search_folders(path: Optional[str] = None) -> List[str]:
    """The folders of the search path that are absolute paths, in their order.

    Args:
        path: A search path in the form of ``PATH``; default: ``PATH`` of the
            environment (``os.defpath`` if it is not set).
    """
    if path is None:
        path = os.environ.get("PATH")
        if path is None:
            # As shutil.which does it
            try:
                path = os.confstr("CS_PATH")
            except (AttributeError, ValueError):
                path = None
            if path is None:
                path = os.defpath
    return [folder for folder in path.split(os.pathsep) if folder and _is_absolute_folder(folder)]


def _file_names(name: str) -> List[str]:
    """The file names a program name stands for (Windows: ``.com`` and ``.exe``)."""
    if not _is_windows():
        return [name]
    # The name itself only if it already has one of the extensions
    if name.upper().endswith(_WINDOWS_EXTENSIONS):
        return [name]
    return [name + ext for ext in _WINDOWS_EXTENSIONS]


def _is_program(path: str) -> bool:
    return os.path.isfile(path) and os.access(path, os.X_OK)


def find_executable(name: str, path: Optional[str] = None) -> Optional[str]:
    """Return the absolute path of a program, or None if it is not found.

    Args:
        name: The program name without a folder (``"fls"``). A name with a
            folder is taken as the path of the program if it is an absolute
            path; a relative path is never found.
        path: A search path in the form of ``PATH``; default: the environment.
    """
    if not name:
        return None
    folder_of_name, file_name_of_name = os.path.split(name)
    if folder_of_name:
        if not file_name_of_name:  # a folder ("/usr/bin/"), not a program
            return None
        folders = [folder_of_name] if _is_absolute_folder(folder_of_name) else []
        name = file_name_of_name
    else:
        folders = search_folders(path)

    for folder in folders:
        for file_name in _file_names(name):
            candidate = os.path.join(folder, file_name)
            if _is_program(candidate):
                return candidate
    return None
