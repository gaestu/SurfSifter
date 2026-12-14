"""``MountedFS.walk_files()``: the walk the file list of a folder is made from (issue #146).

- every regular file is yielded once, with a path relative to the folder and
  the metadata of the file itself;
- the order is fixed: files of a folder by name, then its folders by name;
- no link is followed, to a file or to a folder (a link out of the folder, a
  loop); a link is reported, not listed;
- special files, unreadable folders and names that are not valid UTF-8 are
  reported with their kind; the walk goes on;
- the walk opens no file and changes nothing in the folder;
- a callback is called for every folder before it is read, and can stop the
  walk;
- where Python cannot tell a Windows junction (before 3.12), a folder that
  is a reparse point counts as a link.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

import core.evidence_fs as evidence_fs_module
from core.evidence_fs import MountedFS, _is_link_entry

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="POSIX file system features")


def write(root: Path, rel_path: str, content: bytes = b"x") -> Path:
    path = root / rel_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


class LeftOut:
    def __init__(self) -> None:
        self.entries: list[tuple[str, str, str]] = []

    def __call__(self, path: str, kind: str, detail: str) -> None:
        self.entries.append((path, kind, detail))

    def of_kind(self, kind: str) -> list[str]:
        return [path for path, entry_kind, _detail in self.entries if entry_kind == kind]


@pytest.fixture
def root(tmp_path) -> Path:
    folder = tmp_path / "evidence"
    folder.mkdir()
    return folder


def walk(root: Path, left_out=None) -> list[str]:
    return [path for path, _stat in MountedFS(root).walk_files(left_out)]


def test_every_file_is_yielded_with_a_relative_posix_path(root):
    write(root, "top.txt")
    write(root, "Users/alice/AppData/Local/History", b"12345")
    write(root, "Users/alice/NTUSER.DAT")
    (root / "empty").mkdir()

    result = dict(MountedFS(root).walk_files())

    assert sorted(result) == [
        "Users/alice/AppData/Local/History",
        "Users/alice/NTUSER.DAT",
        "top.txt",
    ]
    stat = result["Users/alice/AppData/Local/History"]
    assert stat.size_bytes == 5
    assert stat.is_file is True and stat.is_dir is False


def test_metadata_is_that_of_the_file(root):
    path = write(root, "a/file.bin", b"abc")
    os.utime(path, (1_600_000_000, 1_500_000_000))

    [(rel_path, stat)] = list(MountedFS(root).walk_files())

    assert rel_path == "a/file.bin"
    assert stat.size_bytes == 3
    assert int(stat.mtime_epoch) == 1_500_000_000
    assert int(stat.atime_epoch) == 1_600_000_000


def test_order_is_files_by_name_then_folders_by_name(root):
    for rel_path in ("b/2.txt", "b/1.txt", "a/z/deep.txt", "a/1.txt", "z.txt", "c.txt", "B/upper.txt"):
        write(root, rel_path)

    assert walk(root) == [
        "c.txt",
        "z.txt",
        "B/upper.txt",
        "a/1.txt",
        "a/z/deep.txt",
        "b/1.txt",
        "b/2.txt",
    ]
    # The same again: the order does not depend on the order of the directory entries
    assert walk(root) == walk(root)


def test_an_empty_folder_yields_nothing(root):
    left_out = LeftOut()

    assert walk(root, left_out) == []
    assert left_out.entries == []


@posix_only
def test_links_are_not_followed_and_are_reported(root, tmp_path):
    outside = tmp_path / "outside"
    write(outside, "secret.txt")
    write(root, "real/file.txt")
    (root / "link_to_file").symlink_to(root / "real" / "file.txt")
    (root / "link_out_file").symlink_to(outside / "secret.txt")
    (root / "link_out_dir").symlink_to(outside, target_is_directory=True)
    (root / "real" / "loop").symlink_to(root, target_is_directory=True)
    (root / "broken").symlink_to(root / "missing")
    left_out = LeftOut()

    assert walk(root, left_out) == ["real/file.txt"]
    assert sorted(left_out.of_kind("link")) == [
        "broken", "link_out_dir", "link_out_file", "link_to_file", "real/loop",
    ]
    assert {kind for _path, kind, _detail in left_out.entries} == {"link"}


@posix_only
def test_special_files_are_reported_not_listed(root):
    write(root, "file.txt")
    os.mkfifo(root / "pipe")
    left_out = LeftOut()

    assert walk(root, left_out) == ["file.txt"]
    assert left_out.entries == [("pipe", "special", "")]


@posix_only
@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root reads every folder")
def test_an_unreadable_folder_is_reported_and_the_walk_goes_on(root):
    write(root, "a/file.txt")
    write(root, "locked/hidden.txt")
    write(root, "z/file.txt")
    (root / "locked").chmod(0)
    left_out = LeftOut()
    try:
        files = walk(root, left_out)
    finally:
        (root / "locked").chmod(0o755)

    assert files == ["a/file.txt", "z/file.txt"]
    [(path, kind, detail)] = left_out.entries
    assert (path, kind) == ("locked", "unreadable")
    assert detail.startswith("PermissionError")


@posix_only
def test_a_name_that_is_not_utf8_is_reported_with_its_bytes_escaped(root):
    write(root, "good.txt")
    try:
        (Path(os.fsdecode(os.fsencode(root) + b"/bad_\xff.txt"))).write_bytes(b"x")
        os.mkdir(os.fsencode(root) + b"/dir_\xfe")
    except OSError:
        pytest.skip("the file system refuses names that are not UTF-8")
    write(Path(os.fsdecode(os.fsencode(root) + b"/dir_\xfe")), "inside.txt")
    left_out = LeftOut()

    assert walk(root, left_out) == ["good.txt"]
    assert sorted(left_out.of_kind("name")) == ["bad_\\udcff.txt", "dir_\\udcfe"]
    for path, _kind, _detail in left_out.entries:
        path.encode("utf-8")  # can be stored and logged


def test_a_folder_that_is_gone_is_reported(root):
    fs = MountedFS(root)
    write(root, "file.txt")
    left_out = LeftOut()
    (root / "file.txt").unlink()
    root.rmdir()

    assert list(fs.walk_files(left_out)) == []
    [(path, kind, detail)] = left_out.entries
    assert (path, kind) == ("/", "unreadable")
    assert detail.startswith("FileNotFoundError")


def test_the_walk_works_without_a_callback(root):
    write(root, "file.txt")
    if sys.platform != "win32":
        (root / "link").symlink_to(root / "file.txt")

    assert walk(root) == ["file.txt"]


def test_the_walk_opens_no_file_and_changes_nothing(root, monkeypatch):
    path = write(root, "a/file.txt", b"content")
    os.utime(path, (1_600_000_000, 1_500_000_000))
    before = {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in root.rglob("*")}

    import builtins
    import io

    def no_open(*args, **kwargs):
        raise AssertionError(f"the walk opened {args[:1]}")

    monkeypatch.setattr(builtins, "open", no_open)
    monkeypatch.setattr(io, "open", no_open)
    monkeypatch.setattr(Path, "open", no_open)
    files = walk(root)
    monkeypatch.undo()

    assert files == ["a/file.txt"]
    assert {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in root.rglob("*")} == before


def test_every_folder_is_announced_before_it_is_read(root):
    for rel_path in ("b/2.txt", "a/z/deep.txt", "a/1.txt", "c.txt"):
        write(root, rel_path)
    (root / "empty").mkdir()
    events: list[str] = []

    for path, _stat in MountedFS(root).walk_files(on_folder=lambda folder: events.append(f"dir {folder}")):
        events.append(path)

    assert events == [
        "dir ", "c.txt", "dir a", "a/1.txt", "dir a/z", "a/z/deep.txt", "dir b", "b/2.txt", "dir empty",
    ]


def test_the_folder_callback_can_stop_the_walk(root):
    for rel_path in ("a/1.txt", "b/2.txt", "c/3.txt"):
        write(root, rel_path)

    def stop_at_b(folder: str) -> None:
        if folder == "b":
            raise InterruptedError("cancelled")

    seen: list[str] = []
    with pytest.raises(InterruptedError):
        for path, _stat in MountedFS(root).walk_files(on_folder=stop_at_b):
            seen.append(path)

    assert seen == ["a/1.txt"]


class FakeEntry:
    """A directory entry as ``os.scandir`` gives it on a Python without ``is_junction``."""

    def __init__(self, *, symlink=False, directory=False, reparse_tag=0) -> None:
        self._symlink = symlink
        self._directory = directory
        self._reparse_tag = reparse_tag

    def is_symlink(self) -> bool:
        return self._symlink

    def is_dir(self, follow_symlinks=True) -> bool:
        assert follow_symlinks is False
        return self._directory

    def stat(self, follow_symlinks=True):
        assert follow_symlinks is False
        return type("Stat", (), {"st_reparse_tag": self._reparse_tag})()


class EntryWithJunction(FakeEntry):
    def __init__(self, junction: bool, **kwargs) -> None:
        super().__init__(**kwargs)
        self._junction = junction

    def is_junction(self) -> bool:
        return self._junction


JUNCTION_TAG = 0xA0000003
CLOUD_TAG = 0x9000001A


def test_a_junction_is_a_link_where_python_cannot_tell_one():
    """Python before 3.12: the reparse tag is compared, as ``is_junction`` does it."""
    assert _is_link_entry(FakeEntry(symlink=True)) is True
    assert _is_link_entry(FakeEntry(directory=True, reparse_tag=JUNCTION_TAG)) is True
    assert _is_link_entry(FakeEntry(directory=True)) is False
    # Another reparse point (a folder of a cloud drive) is a folder, as on Python 3.12
    assert _is_link_entry(FakeEntry(directory=True, reparse_tag=CLOUD_TAG)) is False
    assert _is_link_entry(FakeEntry(directory=False, reparse_tag=JUNCTION_TAG)) is False
    # A folder on a platform without reparse tags
    entry = FakeEntry(directory=True)
    entry.stat = lambda follow_symlinks=True: object()
    assert _is_link_entry(entry) is False


def test_python_that_knows_junctions_is_asked():
    assert _is_link_entry(EntryWithJunction(True, directory=True)) is True
    assert _is_link_entry(EntryWithJunction(False, directory=True, reparse_tag=CLOUD_TAG)) is False


def test_a_junction_is_reported_as_a_link_and_not_entered(root, monkeypatch):
    write(root, "real/file.txt")
    write(root, "junction/behind.txt")
    original = evidence_fs_module._is_link_entry
    monkeypatch.setattr(
        evidence_fs_module, "_is_link_entry", lambda entry: entry.name == "junction" or original(entry)
    )
    left_out = LeftOut()

    assert walk(root, left_out) == ["real/file.txt"]
    assert left_out.entries == [("junction", "link", "")]


@posix_only
def test_resolved_mount_point_follows_a_link_in_the_path(root, tmp_path):
    link = tmp_path / "link"
    link.symlink_to(root, target_is_directory=True)

    assert MountedFS(link).resolved_mount_point() == str(root.resolve())
    assert MountedFS(root).resolved_mount_point() == str(root.resolve())


def test_resolving_a_folder_that_is_gone_gives_no_error(tmp_path):
    from core.evidence_fs import resolved_folder_path

    assert resolved_folder_path(tmp_path / "gone") == str((tmp_path / "gone").resolve())


def test_read_only_file_system_is_asked_of_the_operating_system(root, tmp_path):
    from core.evidence_fs import on_read_only_file_system

    # The test folder can be written to, so its file system is not read-only
    assert on_read_only_file_system(root) is False
    assert MountedFS(root).on_read_only_file_system() is False
    assert on_read_only_file_system(tmp_path / "missing") is None
