"""The Tools tab lists the tools that are started, and the sandbox starts the
firejail shown there (#169)."""
from __future__ import annotations

import json
import sys
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from app.config.settings import AppSettings
from core.tool_registry import ToolRegistry, find_tool

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX programs and search path")


def _program(folder: Path, name: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755)
    return path


@pytest.fixture
def home(tmp_path, monkeypatch):
    home_dir = tmp_path / "home"
    home_dir.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home_dir))
    return home_dir


@pytest.fixture
def search_path(tmp_path, monkeypatch):
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", str(folder))
    return folder


def _custom_paths(home_dir: Path, paths: dict) -> None:
    config = home_dir / ".config" / "surfsifter" / "tool_paths.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(json.dumps({name: str(path) for name, path in paths.items()}), encoding="utf-8")


def _column(table, column):
    return [table.item(row, column).text() for row in range(table.rowCount())]


def test_the_tools_tab_lists_the_programs_that_are_started(qtbot, tmp_path, home, search_path):
    """Not exiftool, and since #242 not foremost, scalpel, ewfmount and
    fusermount, also when such a program is on the search path."""
    from app.common.widgets import ToolsTab

    for name in ("swiftbeaver", "foremost", "scalpel", "ewfmount", "fusermount3", "fusermount", "exiftool"):
        _program(search_path, name)
    custom_firejail = _program(tmp_path / "custom", "my-firejail")
    _custom_paths(home, {"firejail": custom_firejail, "foremost": search_path / "foremost"})
    registry = ToolRegistry()
    with patch("core.tool_registry.subprocess.run",
               return_value=Mock(stdout="swiftbeaver 0.4.0", stderr="", returncode=0)):
        registry.discover_all_tools()

    tab = ToolsTab(registry)
    qtbot.addWidget(tab)

    names = _column(tab.forensic_table, 0)
    assert names == ["bulk_extractor", "swiftbeaver", "firejail", "certutil", "modutil"]
    paths = dict(zip(names, _column(tab.forensic_table, 3)))
    assert paths["swiftbeaver"] == str(search_path / "swiftbeaver")
    assert paths["firejail"] == find_tool("firejail") == str(custom_firejail)
    assert _column(tab.python_table, 0) == ["pytsk3", "pyewf"]


def test_preferences_without_registry_have_no_exiftool_row(qtbot, home):
    from app.features.settings import PreferencesDialog

    dialog = PreferencesDialog(AppSettings(), None, None)
    qtbot.addWidget(dialog)

    assert "exiftool" not in dialog._tool_line_edits
    assert not hasattr(dialog, "exiftool_edit")


def test_the_sandbox_starts_the_firejail_of_the_custom_path(tmp_path, home, search_path):
    from app.common.dialogs import sandbox_browser
    from app.common.dialogs.sandbox_browser import has_firejail, open_url_external_sandboxed

    browser = _program(search_path, "firefox")
    custom_firejail = _program(tmp_path / "custom", "my-firejail")
    _custom_paths(home, {"firejail": custom_firejail})

    with patch("platform.system", return_value="Linux"), \
            patch.object(sandbox_browser, "is_snap_browser", return_value=False), \
            patch("subprocess.Popen") as popen, \
            patch("tempfile.mkdtemp", return_value=str(tmp_path / "profile")):
        assert has_firejail() is True
        assert open_url_external_sandboxed("https://example.com/") is True

    command = popen.call_args.args[0]
    assert command[0] == str(custom_firejail)
    assert str(browser) in command
