"""
A folder added as evidence: only a regular file is opened.

A folder can hold a FIFO, a socket or a device file (a mounted Linux image
has them, and so has a copy made with ``cp -a``). Opening a FIFO for reading
waits until something writes to it, and a device file can give data without
an end. The File List of a folder leaves such files out
(``test_evidence_fs_walk.py``), but an extractor can also reach a path
through a pattern search or a folder walk, which name every entry. So
``MountedFS`` itself refuses to open what is not a regular file.

A call that would wait on the FIFO fails its test here; it does not hang the
test run.
"""
from __future__ import annotations

import os
import socket
import sys
import threading
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX file system features")


def _answer(call, seconds: float = 10.0):
    """What the call returns or raises. No answer in time means it waits on the file."""
    result = []

    def run() -> None:
        try:
            result.append(call())
        except Exception as exc:  # the test looks at it
            result.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(seconds)
    assert result, "no answer: the call waits on a file that is not a regular file"
    return result[0]


def _read_file(fs: MountedFS, path: str) -> bytes:
    return fs.read_file(path)


def _open_for_read(fs: MountedFS, path: str) -> bytes:
    with fs.open_for_read(path) as handle:
        return handle.read(16)


def _open_for_stream(fs: MountedFS, path: str) -> bytes:
    return next(iter(fs.open_for_stream(path)), b"")


READERS = [_read_file, _open_for_read, _open_for_stream]


@pytest.fixture
def root(tmp_path: Path, monkeypatch) -> Path:
    folder = tmp_path / "evidence"
    (folder / "Users" / "x").mkdir(parents=True)
    (folder / "Users" / "x" / "regular.txt").write_bytes(b"content")
    os.mkfifo(folder / "Users" / "x" / "fifo")
    (folder / "Users" / "x" / "link_to_fifo").symlink_to("fifo")
    (folder / "Users" / "x" / "link_to_regular").symlink_to("regular.txt")
    (folder / "Users" / "x" / "link_to_device").symlink_to("/dev/zero")
    # The path of a socket has a short limit, so it is bound by its name
    monkeypatch.chdir(folder / "Users" / "x")
    with socket.socket(socket.AF_UNIX) as sock:
        sock.bind("socket")
    return folder


@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize("name", ["fifo", "socket", "link_to_fifo"])
def test_what_is_not_a_regular_file_is_not_opened(root, reader, name):
    fs = MountedFS(root)

    answer = _answer(lambda: reader(fs, f"Users/x/{name}"))

    assert isinstance(answer, FileNotFoundError)


@pytest.mark.parametrize("reader", READERS)
def test_a_link_to_a_device_outside_the_folder_is_not_opened(root, reader):
    fs = MountedFS(root)

    answer = _answer(lambda: reader(fs, "Users/x/link_to_device"))

    assert isinstance(answer, ValueError)
    assert "outside mount" in str(answer)


@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize("name", ["regular.txt", "link_to_regular"])
def test_a_regular_file_is_read(root, reader, name):
    fs = MountedFS(root)

    assert _answer(lambda: reader(fs, f"Users/x/{name}")) == b"content"


def test_the_searches_name_such_entries_so_the_refusal_must_be_in_the_open(root):
    """A pattern search and a folder walk give the FIFO to the extractor that asked."""
    fs = MountedFS(root)

    assert "Users/x/fifo" in _answer(lambda: list(fs.iter_paths("Users/*/*")))
    assert "Users/x/fifo" in _answer(lambda: list(fs.walk_directory("Users")))
    assert "Users/x/fifo" in _answer(lambda: list(fs.iter_all_files()))


def test_asking_about_such_a_file_does_not_open_it(root):
    fs = MountedFS(root)

    answer = _answer(lambda: fs.stat("Users/x/fifo"))

    assert (answer.is_file, answer.is_dir) == (False, False)
