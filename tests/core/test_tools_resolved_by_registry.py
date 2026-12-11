"""firejail, ewfmount and fusermount are found through the tool registry (#169).

A custom path set in the Tools tab is the program that is started;
fusermount3 is tried before fusermount; exiftool, which no code started,
is in no list of tools; settings files with an exiftool entry still load.
"""
from __future__ import annotations

import ast
import json
import sys
from dataclasses import fields
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from app.config.settings import AppSettings, ToolPaths
from core.tool_discovery import TOOL_CANDIDATES
from core.tool_registry import ToolRegistry, find_tool

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX programs and search path")

REPO = Path(__file__).resolve().parents[2]
THREE = ("firejail", "ewfmount", "fusermount")


def _program(folder: Path, name: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755)
    return path


@pytest.fixture
def home(tmp_path, monkeypatch):
    """A home folder of its own: tool_paths.json is read below it."""
    home_dir = tmp_path / "home"
    home_dir.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home_dir))
    return home_dir


@pytest.fixture
def search_path(tmp_path, monkeypatch):
    """PATH is one folder of its own; returns it."""
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", str(folder))
    return folder


def _custom_paths(home_dir: Path, paths: dict) -> Path:
    config = home_dir / ".config" / "surfsifter" / "tool_paths.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(json.dumps({name: str(path) for name, path in paths.items()}), encoding="utf-8")
    return config


# -- the carving worker: mount and unmount of an E01 --------------------------

def _mount_and_unmount(monkeypatch, tmp_path):
    """Run the mount of the carving worker; returns the commands it started."""
    from extractors._shared.carving import worker

    commands = []

    def fake_run(cmd, **kwargs):
        commands.append([str(part) for part in cmd])
        if "-u" in cmd:
            (Path(cmd[2]) / "ewf1").unlink()
        else:
            (Path(cmd[2]) / "ewf1").write_bytes(b"")
        return SimpleNamespace(returncode=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(worker.subprocess, "run", fake_run)
    # The version probes of ewfmount and fusermount are not the calls looked at
    monkeypatch.setattr(worker, "tool_version", lambda name, path: None)
    evidence_fs = SimpleNamespace(mount_point=None, ewf_paths=[str(tmp_path / "image.E01")])
    with worker._resolve_input_source(evidence_fs) as (_input_path, input_type):
        assert input_type == "ewf_mount"
    return commands


def test_custom_paths_of_ewfmount_and_fusermount_are_the_programs_started(
    monkeypatch, tmp_path, home, search_path
):
    for name in ("ewfmount", "fusermount3", "fusermount"):
        _program(search_path, name)
    custom_ewfmount = _program(tmp_path / "custom", "my-ewfmount")
    custom_fusermount = _program(tmp_path / "custom", "my-fusermount")
    _custom_paths(home, {"ewfmount": custom_ewfmount, "fusermount": custom_fusermount})

    commands = _mount_and_unmount(monkeypatch, tmp_path)

    assert [cmd[0] for cmd in commands] == [str(custom_ewfmount), str(custom_fusermount)]


def test_without_fusermount_the_unmount_uses_fusermount3(monkeypatch, tmp_path, home, search_path):
    _program(search_path, "ewfmount")
    fusermount3 = _program(search_path, "fusermount3")

    commands = _mount_and_unmount(monkeypatch, tmp_path)

    assert commands[1][:2] == [str(fusermount3), "-u"]


def test_with_fusermount3_and_fusermount_the_unmount_uses_fusermount3(monkeypatch, tmp_path, home, search_path):
    _program(search_path, "ewfmount")
    fusermount3 = _program(search_path, "fusermount3")
    _program(search_path, "fusermount")

    commands = _mount_and_unmount(monkeypatch, tmp_path)

    assert commands[1][:2] == [str(fusermount3), "-u"]


def _not_executable(folder: Path, name: str) -> Path:
    path = _program(folder, name)
    path.chmod(0o644)
    return path


def test_a_custom_ewfmount_that_cannot_be_started_reads_the_e01_directly(tmp_path, home, search_path, caplog):
    from extractors._shared.carving import worker

    custom_ewfmount = _not_executable(tmp_path / "custom", "my-ewfmount")
    _custom_paths(home, {"ewfmount": custom_ewfmount})
    evidence_fs = SimpleNamespace(mount_point=None, ewf_paths=[str(tmp_path / "image.E01")])

    with worker._resolve_input_source(evidence_fs) as (input_path, input_type):
        pass

    assert (input_path, input_type) == (str(tmp_path / "image.E01"), "ewf")
    assert f"ewfmount could not be started ({custom_ewfmount})" in caplog.text


def test_an_error_of_the_caller_after_a_failed_ewfmount_start_is_not_taken_for_a_failed_mount(
    tmp_path, home, search_path
):
    import subprocess

    from extractors._shared.carving import worker

    _custom_paths(home, {"ewfmount": _not_executable(tmp_path / "custom", "my-ewfmount")})
    evidence_fs = SimpleNamespace(mount_point=None, ewf_paths=[str(tmp_path / "image.E01")])

    with pytest.raises(subprocess.CalledProcessError):
        with worker._resolve_input_source(evidence_fs):
            raise subprocess.CalledProcessError(1, ["carver"])


def test_a_custom_fusermount_that_cannot_be_started_leaves_the_run_intact(
    monkeypatch, tmp_path, home, search_path, caplog
):
    import subprocess

    from extractors._shared.carving import worker

    _program(search_path, "ewfmount")
    custom_fusermount = _not_executable(tmp_path / "custom", "my-fusermount")
    _custom_paths(home, {"fusermount": custom_fusermount})
    real_run = subprocess.run

    def fake_run(cmd, **kwargs):
        if "-u" in cmd:
            return real_run(cmd, **kwargs)  # raises PermissionError
        (Path(cmd[2]) / "ewf1").write_bytes(b"")
        return SimpleNamespace(returncode=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(worker.subprocess, "run", fake_run)
    monkeypatch.setattr(worker, "tool_version", lambda name, path: None)
    evidence_fs = SimpleNamespace(mount_point=None, ewf_paths=[str(tmp_path / "image.E01")])

    with worker._resolve_input_source(evidence_fs) as (input_path, input_type):
        assert input_type == "ewf_mount"
        mount_dir = Path(input_path).parent
        Path(input_path).unlink()  # the fake mount leaves an empty folder

    assert f"{custom_fusermount} could not be started" in caplog.text
    assert f"{mount_dir} stays mounted" in caplog.text
    assert not mount_dir.exists()  # the rmdir attempt still ran


# -- find_tool / ToolRegistry.find_path ---------------------------------------

@pytest.mark.parametrize("tool", THREE)
def test_a_custom_path_is_used_and_nothing_is_started(tool, tmp_path, home, search_path):
    for name in ("firejail", "ewfmount", "fusermount3", "fusermount"):
        _program(search_path, name)
    custom = _program(tmp_path / "custom", f"custom-{tool}")
    _custom_paths(home, {tool: custom})

    with patch("subprocess.run") as run, patch("subprocess.Popen") as popen:
        found = find_tool(tool)

    assert found == str(custom)
    run.assert_not_called()
    popen.assert_not_called()


@pytest.mark.parametrize("tool, on_path", [
    ("firejail", "firejail"), ("ewfmount", "ewfmount"), ("fusermount", "fusermount3"),
])
@pytest.mark.parametrize("kind", ["relative", "missing"])
def test_a_relative_or_missing_custom_path_is_not_used(tool, on_path, kind, tmp_path, monkeypatch, home, search_path):
    expected = _program(search_path, on_path)
    start = tmp_path / "start"
    planted = _program(start, f"custom-{tool}")
    monkeypatch.chdir(start)
    custom = Path(planted.name) if kind == "relative" else tmp_path / "gone" / f"custom-{tool}"
    _custom_paths(home, {tool: custom})

    assert find_tool(tool) == str(expected)


def test_find_tool_does_not_raise_when_the_registry_cannot_be_built(monkeypatch, search_path, caplog):
    fusermount3 = _program(search_path, "fusermount3")

    def cannot_build(self, config_path=None):
        raise PermissionError("no home")

    monkeypatch.setattr(ToolRegistry, "__init__", cannot_build)

    assert find_tool("fusermount") == str(fusermount3)
    assert "Custom path of fusermount not read (no home)" in caplog.text


def test_find_tool_does_not_raise_when_the_home_lies_below_a_file(tmp_path, monkeypatch, search_path):
    ewfmount = _program(search_path, "ewfmount")
    a_file = tmp_path / "a_file"
    a_file.write_text("")
    monkeypatch.setattr(Path, "home", staticmethod(lambda: a_file / "home"))

    assert find_tool("ewfmount") == str(ewfmount)


def test_find_tool_does_not_raise_when_a_custom_path_cannot_be_checked(monkeypatch, home, search_path):
    firejail = _program(search_path, "firejail")

    def cannot_check(self, tool_name):
        raise PermissionError("folder cannot be searched")

    monkeypatch.setattr(ToolRegistry, "find_path", cannot_check)

    assert find_tool("firejail") == str(firejail)


def test_the_worker_looks_up_fusermount_before_it_starts_ewfmount(monkeypatch, tmp_path, home, search_path):
    from extractors._shared.carving import worker

    for name in ("ewfmount", "fusermount3"):
        _program(search_path, name)
    events = []
    real_find_tool = worker.find_tool

    def recording_find_tool(name):
        events.append(f"find {name}")
        return real_find_tool(name)

    def fake_run(cmd, **kwargs):
        events.append(f"start {Path(cmd[0]).name}")
        if "-u" in cmd:
            (Path(cmd[2]) / "ewf1").unlink()
        else:
            (Path(cmd[2]) / "ewf1").write_bytes(b"")
        return SimpleNamespace(returncode=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(worker, "find_tool", recording_find_tool)
    monkeypatch.setattr(worker.subprocess, "run", fake_run)
    monkeypatch.setattr(worker, "tool_version", lambda name, path: None)
    evidence_fs = SimpleNamespace(mount_point=None, ewf_paths=[str(tmp_path / "image.E01")])
    with worker._resolve_input_source(evidence_fs):
        pass

    assert events == ["find ewfmount", "find fusermount", "start ewfmount", "start fusermount3"]


def test_every_program_of_the_registry_has_a_program_name():
    for name, spec in ToolRegistry.KNOWN_TOOLS.items():
        if "import_check" in spec:
            continue
        names = spec.get("executables", (spec.get("executable"),))
        assert names and all(isinstance(n, str) and n for n in names), name


def test_without_any_program_nothing_is_found(home, search_path):
    for tool in THREE:
        assert find_tool(tool) is None


def test_the_tools_tab_shows_the_path_that_is_started(tmp_path, home, search_path):
    """The registry's discovery (shown in the Tools tab) and find_tool agree."""
    _program(search_path, "fusermount3")
    _program(search_path, "fusermount")
    custom_firejail = _program(tmp_path / "custom", "my-firejail")
    _custom_paths(home, {"firejail": custom_firejail})
    version = Mock(stdout="fusermount3 version: 3.14.0", stderr="", returncode=0)

    with patch("core.tool_registry.subprocess.run", return_value=version):
        tools = ToolRegistry().discover_all_tools()

    assert tools["fusermount"].status == "found"
    assert str(tools["fusermount"].path) == find_tool("fusermount") == str(search_path / "fusermount3")
    assert tools["fusermount"].version == "3.14.0"
    assert str(tools["firejail"].path) == find_tool("firejail") == str(custom_firejail)


def test_fusermount_is_a_known_tool_with_fusermount3_first():
    assert ToolRegistry.KNOWN_TOOLS["fusermount"]["executables"] == ("fusermount3", "fusermount")


# -- exiftool -------------------------------------------------------------------

def test_exiftool_is_in_no_list_of_tools():
    assert "exiftool" not in ToolRegistry.KNOWN_TOOLS
    assert "exiftool" not in TOOL_CANDIDATES
    assert "exiftool" not in {field.name for field in fields(ToolPaths)}
    defaults = json.loads((REPO / "config" / "settings.defaults.json").read_text(encoding="utf-8"))
    assert "exiftool" not in defaults["tools"]


def test_an_old_settings_file_with_exiftool_loads(tmp_path):
    path = tmp_path / "settings.json"
    path.write_text(json.dumps({
        "general": {"thumbnail_size": 200},
        "tools": {"bulk_extractor": "/opt/be", "foremost": "/opt/fm", "exiftool": "/usr/bin/exiftool",
                  "ewfmount": "/opt/ewf"},
    }), encoding="utf-8")

    settings = AppSettings.load(path)

    assert settings.tools == ToolPaths(bulk_extractor="/opt/be", foremost="/opt/fm", ewfmount="/opt/ewf")
    assert settings.general.thumbnail_size == 200
    settings.save(path)
    saved = json.loads(path.read_text(encoding="utf-8"))["tools"]
    assert saved == {"bulk_extractor": "/opt/be", "foremost": "/opt/fm", "ewfmount": "/opt/ewf"}


def test_an_old_tool_paths_file_with_exiftool_loads(tmp_path, home, search_path):
    custom_ewfmount = _program(tmp_path / "custom", "my-ewfmount")
    custom_firejail = _program(tmp_path / "custom", "my-firejail")
    config = _custom_paths(home, {"exiftool": "/usr/bin/exiftool", "ewfmount": custom_ewfmount})

    registry = ToolRegistry()
    with patch("core.tool_registry.subprocess.run", return_value=Mock(stdout="", stderr="", returncode=0)):
        tools = registry.discover_all_tools()
        registry.set_custom_path("firejail", custom_firejail)

    assert "exiftool" not in tools
    assert tools["ewfmount"].path == custom_ewfmount
    assert find_tool("ewfmount") == str(custom_ewfmount)
    # The old entry stays in the file, unused; the others are kept
    assert json.loads(config.read_text(encoding="utf-8")) == {
        "exiftool": "/usr/bin/exiftool", "ewfmount": str(custom_ewfmount), "firejail": str(custom_firejail),
    }


# -- no code looks these tools up by itself -------------------------------------

LOOKUPS = {"find_executable", "which", "_which"}
NAMES = {"firejail", "ewfmount", "fusermount", "fusermount3"}


def test_no_code_looks_up_firejail_ewfmount_or_fusermount_by_itself():
    found = []
    for path in sorted((REPO / "src").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            first = node.args[0]
            if name in LOOKUPS and isinstance(first, ast.Constant) and first.value in NAMES:
                found.append(f"{path.relative_to(REPO)}:{node.lineno} {name}({first.value!r})")
    assert found == []
    assert NAMES.isdisjoint(TOOL_CANDIDATES)
