"""Where the files that are shipped with the application are.

The configuration defaults, the reference lists, the JSON schemas and
``pyproject.toml`` are read from one folder: the root of the source tree, or
in a build the folder the bundle was unpacked to. It is never the folder the
application was started from, and it is not the folder of the program
either: both can be any folder (a build can be run from a download folder),
also one that holds files somebody else put there.
"""
from __future__ import annotations

import sys
from pathlib import Path

__all__ = ["app_root"]


def app_root() -> Path:
    """
    The folder that holds the files shipped with the application.

    - From source: the root of the source tree (the folder above ``src``).
    - In a build: the unpacked bundle (``sys._MEIPASS``, which every
      PyInstaller build sets).

    Raises:
        RuntimeError: A build that does not name its bundle folder. No
            other folder is tried in its place.
    """
    if getattr(sys, "frozen", False):
        bundle = getattr(sys, "_MEIPASS", None)
        if not bundle:
            raise RuntimeError(
                "This build does not name the folder of its bundled files (sys._MEIPASS)."
            )
        return Path(bundle)
    return Path(__file__).resolve().parents[2]
