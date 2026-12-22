"""A real ``PyEwfTskFS`` over a directory, for tests of its own search code.

``PartitionFS`` stands for a partition of an image, but it searches like
``MountedFS``. Here the production class is used: ``iter_paths`` with its
search by folder levels, ``walk_directory`` and ``open_for_read`` run as they
do on an image. Only the Sleuth Kit file system object below them is replaced
by one that reads a directory of the host.

``wof_files`` makes files of the directory files that Windows stores
compressed (WOF, issue #237): the file system is NTFS then, and such a file
has the attributes Windows gives it, with a default data stream of zeros.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Dict, Optional, Tuple

from core.evidence_fs import PyEwfTskFS
from tests.fixtures.wof_data import NTFS_DATA, NTFS_REPARSE_POINT

_TYPE_REG = 1
_TYPE_DIR = 2
_FS_NTFS = 1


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


class _WofEntry(_Entry):
    """A file that WOF stores compressed: its size is that of the host file,
    its default data reads as zeros, its content is in the stream
    ``WofCompressedData``."""

    def __init__(self, host_path: Path, stream: bytes, reparse: bytes) -> None:
        super().__init__(host_path)
        self._attributes = {(NTFS_DATA, 4): stream, (NTFS_REPARSE_POINT, 5): reparse}

    def __iter__(self):
        for (kind, number), content in self._attributes.items():
            name = b"WofCompressedData" if kind == NTFS_DATA else None
            yield SimpleNamespace(info=SimpleNamespace(type=kind, id=number, size=len(content), name=name))

    def read_random(self, offset: int, size: int, attribute_type=None, attribute_id=None) -> bytes:
        if attribute_type is None:
            return bytes(max(0, min(size, self.info.meta.size - offset)))
        return self._attributes[(attribute_type, attribute_id)][offset:offset + size]


class _NtfsEntry(_Entry):
    """A file of an NTFS file system without a named stream."""

    def __iter__(self):
        return iter(())


class _DirectoryAsTsk:
    """The two calls of ``pytsk3.FS_Info`` that the search and the reads use."""

    def __init__(self, root: Path, wof_files: Optional[Dict[str, Tuple[bytes, bytes]]] = None) -> None:
        self._root = root
        self._wof_files = wof_files
        if wof_files is not None:
            self.info = SimpleNamespace(ftype=_FS_NTFS)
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
        if self._wof_files is None:
            return _Entry(host_path)
        if path.lstrip("/") in self._wof_files:
            return _WofEntry(host_path, *self._wof_files[path.lstrip("/")])
        return _NtfsEntry(host_path)


def tsk_fs(root: Path, wof_files: Optional[Dict[str, Tuple[bytes, bytes]]] = None) -> PyEwfTskFS:
    """
    ``PyEwfTskFS`` that reads ``root`` as the file system of a partition.

    ``wof_files``: path below ``root`` -> (``WofCompressedData`` stream,
    reparse point), see ``tests/fixtures/wof_data.py``; the file on the host
    gives the size. With it (also empty) the file system is NTFS.
    """
    fs = object.__new__(PyEwfTskFS)
    fs._fs = _DirectoryAsTsk(root, wof_files)
    fs._pytsk3 = SimpleNamespace(
        TSK_FS_META_TYPE_DIR=_TYPE_DIR, TSK_FS_META_TYPE_REG=_TYPE_REG, TSK_FS_TYPE_NTFS=_FS_NTFS,
    )
    return fs
