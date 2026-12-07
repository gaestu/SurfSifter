"""Stored paths of extracted files (#174): written relative, read below the folder."""
from __future__ import annotations

from pathlib import Path

import pytest

from core.extracted_paths import (
    inventory_path,
    missing_files,
    resolve_stored_path,
    stored_path,
)
from core.output_paths import OutputPathError

OUTPUT = Path("/new/cases/Case 1/evidences/laptop/chromium_history")


# ---------------------------------------------------------------- writing
def test_stored_path_is_relative_to_the_output_folder():
    assert stored_path(OUTPUT / "chrome_Default_History", OUTPUT) == "chrome_Default_History"
    assert stored_path(OUTPUT / "run_1" / "entries" / "f_1", OUTPUT) == "run_1/entries/f_1"


def test_inventory_path_is_relative_to_the_evidence_folder():
    assert inventory_path(OUTPUT / "run_1" / "f", OUTPUT) == "chromium_history/run_1/f"


@pytest.mark.parametrize("path", [
    Path("/elsewhere/file"),
    OUTPUT,
    OUTPUT / ".." / "other" / "file",
    OUTPUT.parent / "chromium_history_2" / "file",
])
def test_a_path_not_below_the_output_folder_is_refused(path):
    with pytest.raises(OutputPathError):
        stored_path(path, OUTPUT)
    with pytest.raises(OutputPathError):
        inventory_path(path, OUTPUT)


# ---------------------------------------------------------------- reading
@pytest.mark.parametrize("stored, expected", [
    ("History", OUTPUT / "History"),
    ("run_1/entries/f_1", OUTPUT / "run_1" / "entries" / "f_1"),
    ("./History", OUTPUT / "History"),
    # Written as str(relative) on Windows by an earlier version
    ("run_1\\entries\\f_1", OUTPUT / "run_1" / "entries" / "f_1"),
])
def test_a_relative_path_is_joined_to_the_folder(stored, expected):
    assert resolve_stored_path(stored, OUTPUT) == expected


@pytest.mark.parametrize("stored, expected", [
    # The case folder was moved or renamed
    ("/old/place/Case 1/evidences/laptop/chromium_history/History", OUTPUT / "History"),
    ("/old/place/Case 1/evidences/laptop/chromium_history/run_1/f_1", OUTPUT / "run_1" / "f_1"),
    # The original is still there (a copy): the copy is read, not the original
    (str(OUTPUT / "History"), OUTPUT / "History"),
    # Written on Windows
    ("C:\\Cases\\Case 1\\evidences\\laptop\\chromium_history\\History", OUTPUT / "History"),
    ("D:/Cases/x/evidences/laptop/chromium_history/sub/History", OUTPUT / "sub" / "History"),
    ("\\\\server\\share\\evidences\\laptop\\chromium_history\\History", OUTPUT / "History"),
    # Only the output folder name is in the path
    ("/mnt/usb/chromium_history/History", OUTPUT / "History"),
    # Nothing of the folder is in the path: the file name
    ("/somewhere/else/History", OUTPUT / "History"),
    ("C:\\other\\History", OUTPUT / "History"),
])
def test_an_absolute_path_of_an_earlier_run_is_mapped_to_the_folder(stored, expected):
    assert resolve_stored_path(stored, OUTPUT) == expected


def test_the_longest_matching_end_of_the_folder_decides():
    # "chromium_history" also appears higher up; the evidence folder and the
    # output folder together are matched first
    stored = "/x/chromium_history/evidences/laptop/chromium_history/History"
    assert resolve_stored_path(stored, OUTPUT) == OUTPUT / "History"


def test_an_absolute_path_with_dot_dot_below_the_folder_falls_back_to_the_name():
    stored = "/old/evidences/laptop/chromium_history/../../etc/passwd"
    assert resolve_stored_path(stored, OUTPUT) == OUTPUT / "passwd"


@pytest.mark.parametrize("stored", ["", "/", "\\", "..", "../x", "a/../../x", "C:\\", "/x/..", "C:x", "a/C:x/y"])
def test_a_path_that_leads_out_or_names_nothing_is_refused(stored):
    with pytest.raises(OutputPathError):
        resolve_stored_path(stored, OUTPUT)


@pytest.mark.parametrize("stored", [
    "History", "a/b/c", "/old/evidences/laptop/chromium_history/x/y", "/a/b", "C:\\a\\b", "../x",
])
def test_a_resolved_path_never_lies_outside_the_folder(stored):
    try:
        path = resolve_stored_path(stored, OUTPUT)
    except OutputPathError:
        return
    assert OUTPUT in path.parents


def test_the_inventory_form_is_resolved_against_the_evidence_folder():
    evidence = OUTPUT.parent
    assert resolve_stored_path("chromium_history/History", evidence) == OUTPUT / "History"
    old = "/old/Case 1/evidences/laptop/chromium_history/History"
    assert resolve_stored_path(old, evidence) == OUTPUT / "History"


# ---------------------------------------------------------------- missing files
def test_missing_files_names_each_missing_file_once(tmp_path):
    (tmp_path / "there").write_bytes(b"x")
    (tmp_path / "folder").mkdir()
    missing = missing_files(["there", "folder", "gone", None, "", "gone", "../out"], tmp_path)
    assert [(item.stored, item.looked_at) for item in missing] == [
        ("gone", tmp_path / "gone"),
        ("../out", None),
    ]
    assert "gone" in missing[0].message()
    assert str(tmp_path / "gone") in missing[0].details()


def test_missing_files_maps_an_old_absolute_path(tmp_path):
    folder = tmp_path / "case" / "evidences" / "ev" / "x"
    folder.mkdir(parents=True)
    (folder / "f").write_bytes(b"x")
    old = "/before/the/move/case/evidences/ev/x/f"
    assert missing_files([old], folder) == []


def test_an_absolute_path_that_ends_at_the_folder_names_the_folder():
    # bulk_extractor wrote carved_dir as the output folder itself
    assert resolve_stored_path("/old/Case 1/evidences/laptop/chromium_history", OUTPUT) == OUTPUT


@pytest.mark.parametrize("stored", [
    "/old/case/evidences/laptop/chromium_history/C:x/y",
    "E:\\old\\elsewhere\\C:secret",
])
def test_a_drive_part_in_an_absolute_path_is_not_taken(stored):
    try:
        path = resolve_stored_path(stored, OUTPUT)
    except OutputPathError:
        return
    assert OUTPUT in path.parents and not any(part[1:2] == ":" for part in path.relative_to(OUTPUT).parts)


@pytest.mark.parametrize("stored", ["C:foo", "sub/C:x/y.db", "E:\\old\\elsewhere\\C:secret",
                                    "/old/case/evidences/ev/chromium_history/C:x/y"])
def test_on_windows_a_drive_part_never_leads_out_of_the_folder(stored, monkeypatch):
    import core.extracted_paths as module
    from pathlib import PureWindowsPath

    monkeypatch.setattr(module, "Path", PureWindowsPath)
    base = PureWindowsPath("D:\\cases\\c1\\evidences\\ev\\chromium_history")
    try:
        path = module.resolve_stored_path(stored, base)
    except OutputPathError:
        return
    assert base in path.parents
