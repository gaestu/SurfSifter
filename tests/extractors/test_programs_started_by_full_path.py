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
from unittest.mock import MagicMock

import pytest

from core.tool_discovery import ToolInfo


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


class Stop(Exception):
    """Raised by the fake process start, after it has recorded the command."""


# -- Browser Carver ----------------------------------------------------------

@pytest.fixture
def carver(monkeypatch, tmp_path):
    from extractors.carvers.browser_carver import extractor as module

    config = tmp_path / "carver.conf"
    config.write_text("")
    carver = module.BrowserCarverExtractor()
    monkeypatch.setattr(carver, "_get_carving_config", lambda: config)
    started = []

    def fake_popen(cmd, **kwargs):
        started.append(list(cmd))
        raise Stop()

    monkeypatch.setattr(module.subprocess, "Popen", fake_popen)
    return module, carver, started


@pytest.mark.parametrize("tool", ["foremost", "scalpel"])
def test_browser_carver_starts_the_tool_it_found(carver, monkeypatch, tmp_path, tool):
    module, extractor, started = carver
    found = Path("/opt/tools/bin") / tool
    monkeypatch.setattr(
        module, "discover_tools", lambda **kwargs: {tool: ToolInfo(name=tool, path=found, version="1")}
    )

    try:
        extractor._run_carving_tool(tool, tmp_path / "image.E01", tmp_path / "out", {}, MagicMock())
    except Stop:
        pass

    assert len(started) == 1
    assert started[0][0] == str(found)
    assert tool not in started[0]


@pytest.mark.parametrize("tools", [{}, {"foremost": ToolInfo(name="foremost", path=None, version=None)}])
def test_browser_carver_does_not_start_a_tool_it_did_not_find(carver, monkeypatch, tmp_path, tools):
    module, extractor, started = carver
    monkeypatch.setattr(module, "discover_tools", lambda **kwargs: tools)
    callbacks = MagicMock()

    success, files, notes = extractor._run_carving_tool(
        "foremost", tmp_path / "image.E01", tmp_path / "out", {}, callbacks
    )

    assert (success, files, notes) == (False, [], ["foremost not available"])
    assert started == []
    callbacks.on_error.assert_called_once()


def test_browser_carver_refuses_an_unknown_tool(carver, tmp_path):
    _module, extractor, started = carver

    success, _files, notes = extractor._run_carving_tool(
        "fls", tmp_path / "image.E01", tmp_path / "out", {}, MagicMock()
    )

    assert success is False and notes == ["Unknown carving tool: fls"]
    assert started == []


# -- carving worker: mount and unmount of an E01 ------------------------------

def _mount_e01(monkeypatch, tmp_path, programs):
    from extractors._shared.carving import worker

    commands = []

    def fake_run(cmd, **kwargs):
        commands.append(list(cmd))
        if Path(cmd[0]).name == "ewfmount":
            (Path(cmd[2]) / "ewf1").write_bytes(b"")
        else:
            (Path(cmd[2]) / "ewf1").unlink()
        return SimpleNamespace(returncode=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(worker.subprocess, "run", fake_run)
    # The version probes of ewfmount and fusermount are not the calls looked at
    monkeypatch.setattr(worker, "tool_version", lambda name, path: None)
    monkeypatch.setattr("core.executable_lookup.find_executable", lambda name: programs.get(name))
    evidence_fs = SimpleNamespace(mount_point=None, ewf_paths=[str(tmp_path / "image.E01")])
    with worker._resolve_input_source(evidence_fs) as (input_path, input_type):
        mount_dir = Path(input_path).parent
    return commands, input_type, mount_dir


def test_the_worker_mounts_and_unmounts_with_full_paths(monkeypatch, tmp_path):
    commands, input_type, _mount_dir = _mount_e01(
        monkeypatch, tmp_path, {"ewfmount": "/usr/bin/ewfmount", "fusermount": "/usr/bin/fusermount"}
    )

    assert input_type == "ewf_mount"
    assert [cmd[0] for cmd in commands] == ["/usr/bin/ewfmount", "/usr/bin/fusermount"]


def test_the_worker_does_not_start_fusermount_it_did_not_find(monkeypatch, tmp_path, caplog):
    commands, _input_type, mount_dir = _mount_e01(monkeypatch, tmp_path, {"ewfmount": "/usr/bin/ewfmount"})

    assert [cmd[0] for cmd in commands] == ["/usr/bin/ewfmount"]
    assert "fusermount not found" in caplog.text
    # Clean up what the fake mount left behind
    (mount_dir / "ewf1").unlink()
    mount_dir.rmdir()


def test_the_worker_does_not_warn_when_nothing_was_mounted(monkeypatch, tmp_path, caplog):
    from extractors._shared.carving import worker

    def failing_mount(cmd, **kwargs):
        return SimpleNamespace(returncode=1, stdout=b"", stderr=b"no such image")

    monkeypatch.setattr(worker.subprocess, "run", failing_mount)
    monkeypatch.setattr(worker, "tool_version", lambda name, path: None)
    monkeypatch.setattr(
        "core.executable_lookup.find_executable", lambda name: "/usr/bin/ewfmount" if name == "ewfmount" else None
    )
    evidence_fs = SimpleNamespace(mount_point=None, ewf_paths=[str(tmp_path / "image.E01")])

    with worker._resolve_input_source(evidence_fs) as (input_path, input_type):
        pass

    assert (input_path, input_type) == (str(tmp_path / "image.E01"), "ewf")
    assert "fusermount not found" not in caplog.text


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
