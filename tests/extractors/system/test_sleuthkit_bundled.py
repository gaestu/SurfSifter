from __future__ import annotations

from pathlib import Path

import pytest

from extractors.system.file_list.sleuthkit_utils import get_sleuthkit_bin


def test_get_sleuthkit_bin_prefers_vendor_linux(tmp_path: Path, monkeypatch) -> None:
    vendor_dir = tmp_path / "vendor" / "sleuthkit" / "linux-x86_64"
    vendor_dir.mkdir(parents=True)
    fls_path = vendor_dir / "fls"
    fls_path.write_text("#!/bin/sh\necho test\n")

    monkeypatch.setattr("platform.system", lambda: "Linux")
    monkeypatch.setattr("platform.machine", lambda: "x86_64")

    resolved = get_sleuthkit_bin("fls", base_dir=tmp_path)
    assert resolved == str(fls_path)


def test_get_sleuthkit_bin_falls_back_to_path(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("platform.system", lambda: "Linux")
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    monkeypatch.setattr(
        "core.executable_lookup.find_executable",
        lambda _: "/usr/bin/fls",
    )

    resolved = get_sleuthkit_bin("fls", base_dir=tmp_path)
    assert resolved == "/usr/bin/fls"


def test_get_sleuthkit_bin_windows_exe(tmp_path: Path, monkeypatch) -> None:
    vendor_dir = tmp_path / "vendor" / "sleuthkit" / "win64"
    vendor_dir.mkdir(parents=True)
    fls_path = vendor_dir / "fls.exe"
    fls_path.write_text("binary")

    monkeypatch.setattr("platform.system", lambda: "Windows")
    monkeypatch.setattr("platform.machine", lambda: "AMD64")

    resolved = get_sleuthkit_bin("fls", base_dir=tmp_path)
    assert resolved == str(fls_path)


def test_bundled_takes_precedence_over_path(tmp_path: Path, monkeypatch) -> None:
    """Bundled binary is preferred even when PATH has the tool."""
    vendor_dir = tmp_path / "vendor" / "sleuthkit" / "linux-x86_64"
    vendor_dir.mkdir(parents=True)
    fls_path = vendor_dir / "fls"
    fls_path.write_text("#!/bin/sh\necho bundled\n")

    monkeypatch.setattr("platform.system", lambda: "Linux")
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    # The search path would return a system path, but bundled should win
    monkeypatch.setattr(
        "core.executable_lookup.find_executable",
        lambda _: "/usr/bin/fls",
    )

    resolved = get_sleuthkit_bin("fls", base_dir=tmp_path)
    assert resolved == str(fls_path), "Bundled binary should take precedence over PATH"


def test_returns_none_when_not_found(tmp_path: Path, monkeypatch) -> None:
    """Returns None when binary not found bundled or in PATH."""
    monkeypatch.setattr("platform.system", lambda: "Linux")
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    monkeypatch.setattr(
        "core.executable_lookup.find_executable",
        lambda _: None,
    )

    resolved = get_sleuthkit_bin("fls", base_dir=tmp_path)
    assert resolved is None


# -- the folder the application was started from is not searched ------------

def _plant_in_start_folder(tmp_path: Path, monkeypatch) -> Path:
    start = tmp_path / "start"
    planted = start / "vendor" / "sleuthkit" / "linux-x86_64" / "fls"
    planted.parent.mkdir(parents=True)
    planted.write_text("#!/bin/sh\necho planted\n")
    planted.chmod(0o644)
    monkeypatch.chdir(start)
    monkeypatch.setattr("platform.system", lambda: "Linux")
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    return planted


def test_vendor_folder_below_the_start_folder_is_not_searched(tmp_path: Path, monkeypatch) -> None:
    from extractors.system.file_list import sleuthkit_utils

    planted = _plant_in_start_folder(tmp_path, monkeypatch)
    monkeypatch.setattr("core.executable_lookup.find_executable", lambda _: "/usr/bin/fls")
    # No bundled binary in the source tree of this test run
    source_root = tmp_path / "source"
    monkeypatch.setattr(sleuthkit_utils, "__file__", str(source_root / "a" / "b" / "c" / "d" / "sleuthkit_utils.py"))

    assert get_sleuthkit_bin("fls") == "/usr/bin/fls"
    for vendor_dir in sleuthkit_utils._candidate_vendor_dirs(None):
        assert tmp_path / "start" not in vendor_dir.parents
    # The planted file was not touched either (it was made executable before)
    assert planted.stat().st_mode & 0o111 == 0


def test_a_build_searches_only_its_bundle(tmp_path: Path, monkeypatch) -> None:
    """Not the folder above the unpacked bundle (the temporary folder), not the folder of the executable."""
    import sys

    from extractors.system.file_list import sleuthkit_utils

    _plant_in_start_folder(tmp_path, monkeypatch)
    temp = tmp_path / "tmp"
    bundle = temp / "_MEI123"
    install = tmp_path / "opt" / "SurfSifter"
    install.mkdir(parents=True)
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "_MEIPASS", str(bundle), raising=False)
    monkeypatch.setattr(sys, "executable", str(install / "SurfSifter"))
    monkeypatch.setattr(
        sleuthkit_utils, "__file__", str(bundle / "extractors" / "system" / "file_list" / "sleuthkit_utils.pyc")
    )
    # A file planted in the temporary folder, beside the unpacked bundle
    beside = temp / "vendor" / "sleuthkit" / "linux-x86_64" / "fls"
    beside.parent.mkdir(parents=True)
    beside.write_text("#!/bin/sh\necho planted\n")
    monkeypatch.setattr("core.executable_lookup.find_executable", lambda _: None)

    # ... and one beside the executable (a build that is run from a download folder)
    beside_executable = install / "vendor" / "sleuthkit" / "linux-x86_64" / "fls"
    beside_executable.parent.mkdir(parents=True)
    beside_executable.write_text("#!/bin/sh\necho planted\n")
    beside_executable.chmod(0o644)

    assert sleuthkit_utils._candidate_vendor_dirs(None) == [bundle / "vendor" / "sleuthkit"]
    assert get_sleuthkit_bin("fls") is None
    assert beside_executable.stat().st_mode & 0o111 == 0

    bundled = bundle / "vendor" / "sleuthkit" / "linux-x86_64" / "fls"
    bundled.parent.mkdir(parents=True)
    bundled.write_text("#!/bin/sh\necho bundled\n")
    assert get_sleuthkit_bin("fls") == str(bundled)


def test_from_source_only_the_source_tree_is_searched(tmp_path: Path, monkeypatch) -> None:
    from extractors.system.file_list import sleuthkit_utils

    _plant_in_start_folder(tmp_path, monkeypatch)
    repo_root = Path(sleuthkit_utils.__file__).resolve().parents[4]

    assert sleuthkit_utils._candidate_vendor_dirs(None) == [repo_root / "vendor" / "sleuthkit"]
