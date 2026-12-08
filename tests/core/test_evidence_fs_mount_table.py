"""``MountedFS.fs_type``: the type of the file system of a folder evidence (issue #182).

- no mount point of the mount table is resolved or touched: a network share
  that does not answer made every folder evidence wait;
- a folder that is a mount point itself gets the type of its file system,
  also with a space (or another character the table escapes) in its name;
- any other folder gets ``mounted_dir``;
- the mount table is read once for the life of the object.

The tests never read the real mount table of the machine: the module's
``open`` is replaced by a stand-in that serves a table of the test.
"""
from __future__ import annotations

import builtins
import io
import os
import platform
from pathlib import Path

import pytest

import core.evidence_fs as evidence_fs_module
from core.evidence_fs import MountedFS

pytestmark = pytest.mark.skipif(
    platform.system() != "Linux", reason="the mount table is read on Linux only"
)

MOUNT_TABLE = "/proc/mounts"


def table_path(path: Path) -> str:
    """A path as the kernel writes it in the mount table."""
    return "".join(
        f"\\{ord(char):03o}" if char in " \t\n\\" else char
        for char in os.path.realpath(path)
    )


class MountTable:
    """Stands for ``/proc/mounts``: serves the text of the test and counts the reads."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, text: str = "") -> None:
        self.text = text
        self.reads = 0
        self.error: OSError | None = None
        real_open = builtins.open

        def fake_open(file, mode="r", *args, **kwargs):
            if isinstance(file, (str, os.PathLike)) and os.fspath(file) == MOUNT_TABLE:
                self.reads += 1
                if self.error is not None:
                    raise self.error
                if "b" in mode:
                    return io.BytesIO(self.text.encode())
                return io.StringIO(self.text)
            return real_open(file, mode, *args, **kwargs)

        # A name of the module is looked up before the builtins
        monkeypatch.setattr(evidence_fs_module, "open", fake_open, raising=False)


@pytest.fixture
def untouchable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """
    A mount point that must not be touched, and the list of the calls that
    touched it. Each such call fails as well.
    """
    share = str(tmp_path / "share")
    touched: list[tuple[str, str]] = []

    def is_share(path) -> bool:
        # A file descriptor (an int) and a missing path are let through
        if not isinstance(path, (str, bytes, os.PathLike)):
            return False
        text = os.fsdecode(os.fspath(path))
        return text == share or text.startswith(share + os.sep)

    def guard(name, real):
        def guarded(*args, **kwargs):
            path = args[0] if args else kwargs.get("file", kwargs.get("path"))
            if is_share(path):
                touched.append((name, os.fsdecode(os.fspath(path))))
                raise AssertionError(f"{name} touched the mount point {path}")
            return real(*args, **kwargs)
        return guarded

    # Before ``MountTable``: the stand-in hands every other file to this open
    monkeypatch.setattr(builtins, "open", guard("builtins.open", builtins.open))
    monkeypatch.setattr(io, "open", guard("io.open", io.open))
    for name in ("stat", "lstat", "scandir", "listdir", "statvfs", "open", "access"):
        monkeypatch.setattr(os, name, guard(f"os.{name}", getattr(os, name)))
    for name in ("realpath", "ismount", "exists", "isdir"):
        monkeypatch.setattr(os.path, name, guard(f"os.path.{name}", getattr(os.path, name)))
    for name in ("resolve", "stat", "exists", "is_dir", "iterdir"):
        monkeypatch.setattr(Path, name, guard(f"Path.{name}", getattr(Path, name)))
    return share, touched


@pytest.mark.parametrize("folder_is_mount_point", [False, True])
def test_no_mount_point_of_the_table_is_touched(
    tmp_path, monkeypatch, untouchable, folder_is_mount_point
):
    share, touched = untouchable
    folder = tmp_path / "evidence"
    folder.mkdir()
    lines = [
        "/dev/sda1 / ext4 rw 0 0",
        f"//server/share {share} cifs rw 0 0",
    ]
    if folder_is_mount_point:
        lines.append(f"/dev/sdb1 {table_path(folder)} ntfs3 ro 0 0")
    table = MountTable(monkeypatch, "\n".join(lines) + "\n")

    fs_type = MountedFS(folder).fs_type

    assert touched == []
    assert table.reads == 1
    assert fs_type == ("ntfs3" if folder_is_mount_point else "mounted_dir")


@pytest.mark.parametrize(
    "name", ["evidence", "evidence disk", "tab\there", "back\\slash", "new\nline"]
)
def test_folder_that_is_a_mount_point_gets_its_type(tmp_path, monkeypatch, name):
    folder = tmp_path / name
    folder.mkdir()
    MountTable(
        monkeypatch,
        "/dev/sda1 / ext4 rw 0 0\n"
        f"/dev/sdb1 {table_path(folder)} exfat ro 0 0\n"
        "tmpfs /run tmpfs rw 0 0\n",
    )

    assert MountedFS(folder).fs_type == "exfat"


def test_folder_reached_through_a_link_gets_the_type_of_its_mount(tmp_path, monkeypatch):
    folder = tmp_path / "evidence disk"
    folder.mkdir()
    link = tmp_path / "link"
    link.symlink_to(folder, target_is_directory=True)
    MountTable(monkeypatch, f"/dev/sdb1 {table_path(folder)} ntfs3 ro 0 0\n")

    assert MountedFS(link).fs_type == "ntfs3"


def test_escaped_name_is_not_taken_for_a_folder_of_that_text(tmp_path, monkeypatch):
    # "evidence\040disk" names the folder "evidence disk", not a folder whose
    # name holds a backslash
    folder = tmp_path / "evidence\\040disk"
    folder.mkdir()
    MountTable(
        monkeypatch, f"/dev/sdb1 {os.path.realpath(tmp_path)}/evidence\\040disk ntfs3 ro 0 0\n"
    )

    assert MountedFS(folder).fs_type == "mounted_dir"


def test_folder_below_a_mount_point_gets_mounted_dir(tmp_path, monkeypatch):
    folder = tmp_path / "evidence"
    folder.mkdir()
    MountTable(monkeypatch, f"/dev/sdb1 {table_path(tmp_path)} ntfs3 ro 0 0\n")

    assert MountedFS(folder).fs_type == "mounted_dir"


def test_first_line_of_a_folder_named_twice_counts(tmp_path, monkeypatch):
    folder = tmp_path / "evidence"
    folder.mkdir()
    MountTable(
        monkeypatch,
        f"/dev/sdb1 {table_path(folder)} ntfs3 ro 0 0\n"
        f"/dev/sdc1 {table_path(folder)} exfat ro 0 0\n",
    )

    assert MountedFS(folder).fs_type == "ntfs3"


@pytest.mark.parametrize("folder_is_mount_point", [False, True])
def test_second_call_does_not_read_the_table_again(tmp_path, monkeypatch, folder_is_mount_point):
    folder = tmp_path / "evidence"
    folder.mkdir()
    table = MountTable(monkeypatch, "/dev/sda1 / ext4 rw 0 0\n")
    if folder_is_mount_point:
        table.text += f"/dev/sdb1 {table_path(folder)} ntfs3 ro 0 0\n"
    fs = MountedFS(folder)

    first = fs.fs_type
    second = fs.fs_type

    assert first == second == ("ntfs3" if folder_is_mount_point else "mounted_dir")
    assert table.reads == 1


def test_table_that_cannot_be_read_gives_mounted_dir_once(tmp_path, monkeypatch):
    folder = tmp_path / "evidence"
    folder.mkdir()
    table = MountTable(monkeypatch)
    table.error = PermissionError("not allowed")
    fs = MountedFS(folder)

    assert fs.fs_type == "mounted_dir"
    assert fs.fs_type == "mounted_dir"
    assert table.reads == 1


def test_other_system_gives_mounted_dir_without_the_table(tmp_path, monkeypatch):
    folder = tmp_path / "evidence"
    folder.mkdir()
    table = MountTable(monkeypatch, f"/dev/sdb1 {table_path(folder)} ntfs3 ro 0 0\n")
    monkeypatch.setattr(platform, "system", lambda: "Darwin")

    assert MountedFS(folder).fs_type == "mounted_dir"
    assert table.reads == 0
