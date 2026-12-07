"""
The export of selected files (#156): ``app.common.file_export``.

**Export Selected** of the Images tab and **Export** of the Download tab copy
files of the case by this step. No file in the target folder is replaced,
two files with one name give two copies, a file that is not found is named,
and the message agrees with the files in the folder.
"""
from __future__ import annotations

import errno
import os
import shutil
from pathlib import Path

import pytest

from app.common import file_export
from app.common.file_export import ExportItem, export_files, export_message


@pytest.fixture
def case(tmp_path: Path) -> Path:
    folder = tmp_path / "case"
    (folder / "a").mkdir(parents=True)
    (folder / "b").mkdir()
    return folder


@pytest.fixture
def target(tmp_path: Path) -> Path:
    folder = tmp_path / "export"
    folder.mkdir()
    return folder


def _file(path: Path, data: bytes, mtime: int = 1_600_000_000) -> Path:
    path.write_bytes(data)
    os.utime(path, (mtime, mtime))
    return path


def _item(path: Path, label: str = "") -> ExportItem:
    return ExportItem(path, path.name, label or path.name)


def _files(folder: Path) -> dict:
    return {path.name: path.read_bytes() for path in folder.iterdir()}


def test_two_files_with_one_name_give_two_copies(case, target):
    first = _file(case / "a" / "IMG_0001.jpg", b"first")
    second = _file(case / "b" / "IMG_0001.jpg", b"second")

    result = export_files([_item(first), _item(second)], target)

    assert _files(target) == {"IMG_0001.jpg": b"first", "IMG_0001_2.jpg": b"second"}
    assert [path.name for path in result.written] == ["IMG_0001.jpg", "IMG_0001_2.jpg"]
    assert result.renamed == 1
    assert result.complete
    assert export_message(result, "image", "images") == (
        "Export Complete",
        f"Exported 2 images to {target}.\n\n"
        "1 of them was written under another name, because the name was already taken "
        "or is not usable as a file name.",
    )


def test_a_file_that_is_in_the_folder_stays_as_it_was(case, target):
    old = _file(target / "photo.jpg", b"there before", mtime=1_000_000_000)
    source = _file(case / "a" / "photo.jpg", b"exported")

    result = export_files([_item(source)], target)

    assert old.read_bytes() == b"there before"
    assert old.stat().st_mtime == 1_000_000_000
    assert _files(target) == {"photo.jpg": b"there before", "photo_2.jpg": b"exported"}
    assert result.renamed == 1


def test_the_source_is_only_read_and_the_copy_keeps_its_time(case, target):
    source = _file(case / "a" / "photo.jpg", b"content", mtime=1_234_567_890)
    before = source.stat()

    result = export_files([_item(source)], target)

    after = source.stat()
    assert source.read_bytes() == b"content"
    assert (after.st_mtime, after.st_size) == (before.st_mtime, before.st_size)
    assert result.written[0].stat().st_mtime == 1_234_567_890
    assert export_message(result, "file", "files") == ("Export Complete", f"Exported 1 file to {target}.")


def test_a_file_that_is_not_found_is_named(case, target):
    present = _file(case / "a" / "photo.jpg", b"x")
    items = [
        _item(present),
        ExportItem(None, "gone.jpg", "images/gone.jpg"),
        ExportItem(case / "a" / "missing.jpg", "missing.jpg", "a/missing.jpg"),
        ExportItem(case / "b", "b", "b"),  # a folder is not a file to export
    ]

    result = export_files(items, target)

    assert _files(target) == {"photo.jpg": b"x"}
    assert result.not_found == ["images/gone.jpg", "a/missing.jpg", "b"]
    assert export_message(result, "image", "images") == (
        "Export Incomplete",
        f"Exported 1 image to {target}.\n\n"
        "3 images were not found:\nimages/gone.jpg\na/missing.jpg\nb",
    )


def test_a_long_list_of_files_not_found_is_cut(target):
    items = [ExportItem(None, f"{n}.jpg", f"{n}.jpg") for n in range(13)]

    result = export_files(items, target)

    title, text = export_message(result, "image", "images")
    assert title == "Export Failed"
    lines = text.split("\n")
    assert lines[0] == "No images were exported."
    assert lines[2] == "13 images were not found:"
    assert lines[3:] == [f"{n}.jpg" for n in range(10)] + ["and 3 more"]
    assert list(target.iterdir()) == []


def test_a_write_error_stops_the_export_and_the_written_files_stay_counted(case, target, monkeypatch):
    sources = [_file(case / "a" / f"{n}.jpg", b"data %d" % n) for n in range(4)]
    copies = []
    real_copy = shutil.copyfileobj

    def copy(source_file, target_file, *args):
        copies.append(target_file.name)
        if len(copies) == 3:
            target_file.write(b"part")
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_copy(source_file, target_file, *args)

    monkeypatch.setattr(file_export.shutil, "copyfileobj", copy)

    result = export_files([_item(path, f"a/{path.name}") for path in sources], target)

    # The copy that broke off is removed; the two before it stay
    assert _files(target) == {"0.jpg": b"data 0", "1.jpg": b"data 1"}
    assert [path.name for path in result.written] == ["0.jpg", "1.jpg"]
    assert result.not_tried == 2
    assert export_message(result, "file", "files") == (
        "Export Incomplete",
        f"Exported 2 files to {target}.\n\n"
        "Could not copy a/2.jpg: [Errno 28] No space left on device\n"
        "The export stopped there: 2 files were not exported.",
    )


def test_a_folder_that_cannot_be_written_is_reported(case, target):
    source = _file(case / "a" / "photo.jpg", b"x")

    result = export_files([_item(source, "a/photo.jpg")], target / "not_there")

    assert result.written == [] and result.not_tried == 1
    title, text = export_message(result, "image", "images")
    assert title == "Export Failed"
    assert text.startswith("No images were exported.\n\nCould not copy a/photo.jpg: ")
    assert text.endswith("\nThe export stopped there: 1 image was not exported.")


@pytest.mark.parametrize("name", ["..", "../../outside.jpg", "a/b.jpg", "a\\b.jpg", "NUL.jpg"])
def test_a_name_from_the_evidence_stays_one_name_in_the_folder(case, target, name):
    source = _file(case / "a" / "photo.jpg", b"x")

    result = export_files([ExportItem(source, name, name)], target)

    assert len(result.written) == 1
    written = result.written[0]
    assert written.parent == target
    assert written.resolve().parent == target.resolve()
    assert result.renamed == 1
    assert list(target.iterdir()) == [written]


def test_a_file_that_comes_to_the_free_name_is_not_replaced(case, target, monkeypatch):
    """Between the check of the name and the copy another program wrote a file there."""
    source = _file(case / "a" / "photo.jpg", b"exported")
    real_unique = file_export.OutputNames.unique

    def unique(self, relative, source="", *, on_disk=False):
        path = real_unique(self, relative, source, on_disk=on_disk)
        if path.name == "photo.jpg":
            path.write_bytes(b"came meanwhile")
        return path

    monkeypatch.setattr(file_export.OutputNames, "unique", unique)

    result = export_files([_item(source)], target)

    assert _files(target) == {"photo.jpg": b"came meanwhile", "photo_2.jpg": b"exported"}
    assert [path.name for path in result.written] == ["photo_2.jpg"]


def _refuse(*args, **kwargs):
    raise PermissionError(errno.EPERM, "Operation not permitted")


def test_a_target_that_refuses_the_times_keeps_the_copy(case, target, monkeypatch):
    """A FAT stick or a network share that does not take times or permission bits (#156)."""
    sources = [_file(case / "a" / f"{n}.jpg", b"data %d" % n) for n in range(2)]
    monkeypatch.setattr(file_export.shutil, "copystat", _refuse)
    monkeypatch.setattr(file_export.os, "utime", _refuse)

    result = export_files([_item(path) for path in sources], target)

    assert _files(target) == {"0.jpg": b"data 0", "1.jpg": b"data 1"}
    assert result.complete and result.times_not_set == 2
    assert export_message(result, "image", "images") == (
        "Export Complete",
        f"Exported 2 images to {target}.\n\nFor 2 of them the file times could not be set.",
    )


def test_a_target_that_refuses_only_the_permission_bits_gets_the_times(case, target, monkeypatch):
    source = _file(case / "a" / "photo.jpg", b"x", mtime=1_234_567_890)
    monkeypatch.setattr(file_export.shutil, "copystat", _refuse)

    result = export_files([_item(source)], target)

    assert result.written[0].stat().st_mtime == 1_234_567_890
    assert result.times_not_set == 0
    assert export_message(result, "image", "images") == ("Export Complete", f"Exported 1 image to {target}.")
