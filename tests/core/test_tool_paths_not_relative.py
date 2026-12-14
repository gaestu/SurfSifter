"""A tool path from the settings that is not an absolute path is not used.

Such a path would be read below the folder the application was started from.
"""
from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from core.tool_discovery import discover_tools
from core.tool_registry import ToolRegistry


def _plant(tmp_path: Path, monkeypatch) -> Path:
    start = tmp_path / "start"
    start.mkdir()
    planted = start / "bulk_extractor"
    planted.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    planted.chmod(0o755)
    monkeypatch.chdir(start)
    return planted


def test_discover_tools_ignores_a_relative_override(tmp_path, monkeypatch):
    _plant(tmp_path, monkeypatch)
    monkeypatch.setattr(Path, "home", staticmethod(lambda: tmp_path))

    with patch("core.executable_lookup.find_executable", return_value=None), \
            patch("core.tool_discovery.get_tool_version") as version:
        tools = discover_tools(overrides={"bulk_extractor": Path("bulk_extractor")})

    assert tools["bulk_extractor"].path is None
    assert tools["bulk_extractor"].available is False
    version.assert_not_called()


def test_discover_tools_uses_an_absolute_override(tmp_path, monkeypatch):
    planted = _plant(tmp_path, monkeypatch)
    monkeypatch.setattr(Path, "home", staticmethod(lambda: tmp_path))

    with patch("core.executable_lookup.find_executable", return_value=None), \
            patch("core.tool_discovery.get_tool_version", return_value="1.6.0"):
        tools = discover_tools(overrides={"bulk_extractor": planted})

    assert tools["bulk_extractor"].path == planted


def test_tool_registry_ignores_a_relative_custom_path(tmp_path, monkeypatch):
    _plant(tmp_path, monkeypatch)
    registry = ToolRegistry(config_path=tmp_path / "tool_paths.json")
    registry._custom_paths["bulk_extractor"] = Path("bulk_extractor")

    with patch("core.executable_lookup.find_executable", return_value=None), \
            patch("subprocess.run") as run:
        info = registry.discover_tool("bulk_extractor")

    assert info.status == "missing"
    assert info.path is None
    run.assert_not_called()
