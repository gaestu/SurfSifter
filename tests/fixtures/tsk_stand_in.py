"""A real ``PyEwfTskFS`` over a directory, for tests of its own search code.

``PartitionFS`` stands for a partition of an image, but it searches like
``MountedFS``. Here the production class is used: ``iter_paths`` with its
search by folder levels, ``walk_directory`` and ``open_for_read`` run as they
do on an image. Only the Sleuth Kit file system object below them is replaced
by one that reads a directory of the host.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from core.evidence_fs import PyEwfTskFS

_TYPE_REG = 1
_TYPE_DIR = 2


class _Entry:
    def __init__(self, host_path: Path) -> None:
        self._host_path = host_path
        status = host_path.lstat()
        self.info = SimpleNamespace(
            name=SimpleNamespace(name=host_path.name.encode("utf-8")),
            meta=SimpleNamespace(
                type=_TYPE_DIR if host_path.is_dir() else _TYPE_REG,
                addr=status.st_ino,
                size=status.st_size,
            ),
        )

    def read_random(self, offset: int, size: int) -> bytes:
        return self._host_path.read_bytes()[offset:offset + size]


class _DirectoryAsTsk:
    """The two calls of ``pytsk3.FS_Info`` that the search and the reads use."""

    def __init__(self, root: Path) -> None:
        self._root = root
        self.listed: list[str] = []

    def _host_path(self, path: str) -> Path:
        assert path.startswith("/"), path
        return self._root / path.lstrip("/")

    def open_dir(self, path: str):
        host_path = self._host_path(path)
        if not host_path.is_dir():
            raise IOError(f"not a directory: {path}")
        self.listed.append(path)
        return [_Entry(child) for child in sorted(host_path.iterdir())]

    def open(self, path: str):
        host_path = self._host_path(path)
        if not host_path.exists():
            raise IOError(f"not found: {path}")
        return _Entry(host_path)


def tsk_fs(root: Path) -> PyEwfTskFS:
    """``PyEwfTskFS`` that reads ``root`` as the file system of a partition."""
    fs = object.__new__(PyEwfTskFS)
    fs._fs = _DirectoryAsTsk(root)
    fs._pytsk3 = SimpleNamespace(
        TSK_FS_META_TYPE_DIR=_TYPE_DIR, TSK_FS_META_TYPE_REG=_TYPE_REG
    )
    return fs
