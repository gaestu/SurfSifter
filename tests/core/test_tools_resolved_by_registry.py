"""firejail, certutil and modutil are found through the tool registry (#169).

A custom path set in the Tools tab is the program that is started; a tool
with several program names takes the first one found. Programs that are no
longer started are in no list of tools, and settings files that still name
them load: exiftool, which no code started, and foremost, scalpel, ewfmount
and fusermount, which went with Foremost Carver, Scalpel and Browser Carver
(#242).
"""
from __future__ import annotations

import ast
import json
import sys
from dataclasses import fields
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from app.config.settings import AppSettings, ToolPaths
from core.tool_discovery import TOOL_CANDIDATES
from core.tool_registry import ToolRegistry, find_tool

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX programs and search path")

REPO = Path(__file__).resolve().parents[2]
THREE = ("firejail", "certutil", "modutil")
# No longer started since #242
REMOVED = ("foremost", "scalpel", "ewfmount", "fusermount")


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


# -- find_tool / ToolRegistry.find_path ---------------------------------------

@pytest.mark.parametrize("tool", THREE)
def test_a_custom_path_is_used_and_nothing_is_started(tool, tmp_path, home, search_path):
    for name in THREE:
        _program(search_path, name)
    custom = _program(tmp_path / "custom", f"custom-{tool}")
    _custom_paths(home, {tool: custom})

    with patch("subprocess.run") as run, patch("subprocess.Popen") as popen:
        found = find_tool(tool)

    assert found == str(custom)
    run.assert_not_called()
    popen.assert_not_called()


@pytest.mark.parametrize("tool", THREE)
@pytest.mark.parametrize("kind", ["relative", "missing"])
def test_a_relative_or_missing_custom_path_is_not_used(tool, kind, tmp_path, monkeypatch, home, search_path):
    expected = _program(search_path, tool)
    start = tmp_path / "start"
    planted = _program(start, f"custom-{tool}")
    monkeypatch.chdir(start)
    custom = Path(planted.name) if kind == "relative" else tmp_path / "gone" / f"custom-{tool}"
    _custom_paths(home, {tool: custom})

    assert find_tool(tool) == str(expected)


def test_find_tool_does_not_raise_when_the_registry_cannot_be_built(monkeypatch, search_path, caplog):
    firejail = _program(search_path, "firejail")

    def cannot_build(self, config_path=None):
        raise PermissionError("no home")

    monkeypatch.setattr(ToolRegistry, "__init__", cannot_build)

    assert find_tool("firejail") == str(firejail)
    assert "Custom path of firejail not read (no home)" in caplog.text


def test_find_tool_does_not_raise_when_the_home_lies_below_a_file(tmp_path, monkeypatch, search_path):
    firejail = _program(search_path, "firejail")
    a_file = tmp_path / "a_file"
    a_file.write_text("")
    monkeypatch.setattr(Path, "home", staticmethod(lambda: a_file / "home"))

    assert find_tool("firejail") == str(firejail)


def test_find_tool_does_not_raise_when_a_custom_path_cannot_be_checked(monkeypatch, home, search_path):
    firejail = _program(search_path, "firejail")

    def cannot_check(self, tool_name):
        raise PermissionError("folder cannot be searched")

    monkeypatch.setattr(ToolRegistry, "find_path", cannot_check)

    assert find_tool("firejail") == str(firejail)


def test_every_program_of_the_registry_has_a_program_name():
    for name, spec in ToolRegistry.KNOWN_TOOLS.items():
        if "import_check" in spec:
            continue
        names = spec.get("executables", (spec.get("executable"),))
        assert names and all(isinstance(n, str) and n for n in names), name


def test_a_tool_with_several_program_names_takes_the_first_one_found(monkeypatch, home, search_path):
    """``executables`` of a tool: its program names, tried in their order."""
    monkeypatch.setitem(ToolRegistry.KNOWN_TOOLS, "two-names", {"executables": ("first-name", "second-name")})
    second = _program(search_path, "second-name")
    assert find_tool("two-names") == str(second)

    first = _program(search_path, "first-name")
    assert find_tool("two-names") == str(first)


def test_without_any_program_nothing_is_found(home, search_path):
    for tool in THREE:
        assert find_tool(tool) is None


def test_the_tools_tab_shows_the_path_that_is_started(tmp_path, home, search_path):
    """The registry's discovery (shown in the Tools tab) and find_tool agree."""
    _program(search_path, "firejail")
    custom_firejail = _program(tmp_path / "custom", "my-firejail")
    _custom_paths(home, {"firejail": custom_firejail})
    version = Mock(stdout="firejail version 0.9.72", stderr="", returncode=0)

    with patch("core.tool_registry.subprocess.run", return_value=version):
        tools = ToolRegistry().discover_all_tools()

    assert tools["firejail"].status == "found"
    assert str(tools["firejail"].path) == find_tool("firejail") == str(custom_firejail)
    assert tools["firejail"].version == "0.9.72"


# -- programs that are no longer started -----------------------------------------

@pytest.mark.parametrize("name", ("exiftool",) + REMOVED)
def test_a_program_that_is_no_longer_started_is_in_no_list_of_tools(name):
    assert name not in ToolRegistry.KNOWN_TOOLS
    assert name not in TOOL_CANDIDATES
    assert name not in {field.name for field in fields(ToolPaths)}
    defaults = json.loads((REPO / "config" / "settings.defaults.json").read_text(encoding="utf-8"))
    assert name not in defaults["tools"]


def test_the_removed_programs_are_not_looked_up(home, search_path):
    """A program of that name on the search path is not found as a tool (#242)."""
    for name in REMOVED + ("fusermount3",):
        _program(search_path, name)

    for name in REMOVED:
        assert find_tool(name) is None
    with patch("core.tool_registry.subprocess.run", return_value=Mock(stdout="", stderr="", returncode=0)):
        tools = ToolRegistry().discover_all_tools()
    assert set(REMOVED).isdisjoint(tools)


def test_an_old_settings_file_with_removed_tools_loads(tmp_path):
    """``tools.foremost`` and ``tools.ewfmount`` of an earlier version (#242)
    and ``tools.exiftool`` are dropped; the rest of the file is read."""
    path = tmp_path / "settings.json"
    path.write_text(json.dumps({
        "general": {"thumbnail_size": 200},
        "tools": {"bulk_extractor": "/opt/be", "foremost": "/opt/fm", "exiftool": "/usr/bin/exiftool",
                  "ewfmount": "/opt/ewf"},
    }), encoding="utf-8")

    settings = AppSettings.load(path)

    assert settings.tools == ToolPaths(bulk_extractor="/opt/be")
    assert settings.general.thumbnail_size == 200
    settings.save(path)
    saved = json.loads(path.read_text(encoding="utf-8"))["tools"]
    assert saved == {"bulk_extractor": "/opt/be"}


def test_an_old_tool_paths_file_with_removed_tools_loads(tmp_path, home, search_path):
    custom_ewfmount = _program(tmp_path / "custom", "my-ewfmount")
    custom_firejail = _program(tmp_path / "custom", "my-firejail")
    old = {
        "exiftool": "/usr/bin/exiftool", "ewfmount": str(custom_ewfmount), "foremost": "/opt/foremost",
        "scalpel": "/opt/scalpel", "fusermount": "/opt/fusermount3",
    }
    config = _custom_paths(home, old)

    registry = ToolRegistry()
    with patch("core.tool_registry.subprocess.run", return_value=Mock(stdout="", stderr="", returncode=0)):
        tools = registry.discover_all_tools()
        registry.set_custom_path("firejail", custom_firejail)

    assert {"exiftool", *REMOVED}.isdisjoint(tools)
    assert find_tool("ewfmount") is None
    assert find_tool("firejail") == str(custom_firejail)
    # The old entries stay in the file, unused; the others are kept
    assert json.loads(config.read_text(encoding="utf-8")) == {**old, "firejail": str(custom_firejail)}


# -- no code looks these tools up by itself -------------------------------------

LOOKUPS = {"find_executable", "which", "_which"}
NAMES = {"firejail", "certutil", "modutil"}


def test_no_code_looks_up_firejail_certutil_or_modutil_by_itself():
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
