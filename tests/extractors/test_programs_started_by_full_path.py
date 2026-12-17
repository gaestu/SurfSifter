"""External programs are started with the path they were found at.

A bare program name is looked up by the operating system when the program is
started; on Windows that lookup includes the folder the application was
started from. So every argument list starts with a full path, and a program
that is not found is not started at all.
"""
from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


# -- report generator: Chromium for the PDF -----------------------------------

def test_report_generator_adds_no_candidate_below_the_start_folder(monkeypatch, tmp_path):
    """Windows: a variable such as ProgramFiles that is not set gave a relative path."""
    from reports import generator as module

    start = tmp_path / "start"
    for suffix in ("Google/Chrome/Application/chrome.exe", "Microsoft/Edge/Application/msedge.exe"):
        planted = start / suffix
        planted.parent.mkdir(parents=True)
        planted.write_text("planted")
    program_files = tmp_path / "Program Files"
    real = program_files / "Chromium" / "Application" / "chrome.exe"
    real.parent.mkdir(parents=True)
    real.write_text("real")
    monkeypatch.chdir(start)
    monkeypatch.setattr(module.sys, "platform", "win32")
    monkeypatch.setenv("ProgramFiles", str(program_files))
    monkeypatch.delenv("ProgramFiles(x86)", raising=False)
    monkeypatch.setenv("LocalAppData", "relative")
    monkeypatch.setattr("core.executable_lookup.find_executable", lambda name: None)

    candidates = module.ReportGenerator._find_chromium_candidates(SimpleNamespace())

    assert candidates == [real.resolve()]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX search path and file modes")
def test_report_generator_finds_chromium_on_the_search_path_only(monkeypatch, tmp_path):
    from reports import generator as module

    start = tmp_path / "start"
    start.mkdir()
    (start / "chromium").write_text("planted")
    (start / "chromium").chmod(0o755)
    real = tmp_path / "bin" / "chromium"
    real.parent.mkdir()
    real.write_text("real")
    real.chmod(0o755)
    monkeypatch.chdir(start)
    monkeypatch.setattr(module.sys, "platform", "linux")
    monkeypatch.setenv("PATH", f":.:{tmp_path / 'bin'}")

    candidates = module.ReportGenerator._find_chromium_candidates(SimpleNamespace())

    assert candidates == [real.resolve()]
