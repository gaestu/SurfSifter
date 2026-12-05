"""``find_executable()``: external programs are found on the search path only.

- a program is found in the folders of ``PATH`` that are absolute paths, in
  their order, and the result is an absolute path;
- the folder the application was started from is never searched: not by
  itself, and not through an empty, ``.`` or relative entry of ``PATH``;
- no call site in ``src`` asks ``shutil.which`` or the start folder, or starts
  a program by its bare name.
"""
from __future__ import annotations

import ast
import os
import sys
from pathlib import Path

import pytest

from core import executable_lookup
from core.executable_lookup import find_executable, search_folders

SRC = Path(__file__).resolve().parents[2] / "src"
EXE = ".exe" if sys.platform == "win32" else ""


def same(found, expected) -> bool:
    """One file: on Windows the lookup writes the extension as ``.EXE``."""
    return found is not None and os.path.normcase(found) == os.path.normcase(str(expected))


def program(folder: Path, name: str, *, executable: bool = True) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755 if executable else 0o644)
    return path


@pytest.fixture
def start_folder(tmp_path, monkeypatch) -> Path:
    """The folder the application was started from, with a planted ``fls``."""
    folder = tmp_path / "start"
    program(folder, f"fls{EXE}")
    program(folder / "bin", f"fls{EXE}")
    monkeypatch.chdir(folder)
    return folder


def test_a_program_is_found_in_a_folder_of_the_search_path(tmp_path):
    expected = program(tmp_path / "tools", f"fls{EXE}")

    found = find_executable("fls", path=str(tmp_path / "tools"))

    assert same(found, expected)
    assert os.path.isabs(found)


def test_the_first_folder_of_the_search_path_wins(tmp_path):
    first = program(tmp_path / "a", f"fls{EXE}")
    program(tmp_path / "b", f"fls{EXE}")
    path = os.pathsep.join([str(tmp_path / "empty"), str(tmp_path / "a"), str(tmp_path / "b")])

    assert same(find_executable("fls", path=path), first)


def test_the_environment_is_the_default(tmp_path, monkeypatch):
    expected = program(tmp_path / "tools", f"fls{EXE}")
    monkeypatch.setenv("PATH", str(tmp_path / "tools"))

    assert same(find_executable("fls"), expected)


def test_a_program_that_is_not_there_is_not_found(tmp_path):
    (tmp_path / "tools").mkdir()

    assert find_executable("fls", path=str(tmp_path / "tools")) is None
    assert find_executable("", path=str(tmp_path / "tools")) is None


def test_the_start_folder_is_not_searched(start_folder, tmp_path):
    """Says the most on Windows, where ``shutil.which`` looks there first."""
    (tmp_path / "tools").mkdir()

    assert find_executable("fls", path=str(tmp_path / "tools")) is None
    assert find_executable("fls", path="") is None


@pytest.mark.parametrize("entry", ["", ".", "bin", os.path.join(".", "bin"), os.curdir + os.sep])
def test_an_entry_that_is_not_an_absolute_path_is_left_out(start_folder, tmp_path, entry):
    """An empty entry, ``.`` and a relative folder all point into the start folder."""
    real = program(tmp_path / "tools", f"fls{EXE}")

    assert find_executable("fls", path=entry) is None
    # ... and the search goes on with the next entry
    path = os.pathsep.join([entry, str(tmp_path / "tools")])
    assert same(find_executable("fls", path=path), real)
    assert search_folders(path) == [str(tmp_path / "tools")]


def test_an_absolute_entry_is_searched_even_if_it_is_the_start_folder(start_folder):
    """What the user wrote into ``PATH`` as an absolute path is the user's choice."""
    assert same(find_executable("fls", path=str(start_folder)), start_folder / f"fls{EXE}")


def test_without_path_in_the_environment_the_system_default_is_used(start_folder, monkeypatch):
    monkeypatch.delenv("PATH", raising=False)
    try:
        default = os.confstr("CS_PATH")
    except (AttributeError, ValueError):
        default = os.defpath

    assert search_folders() == [f for f in default.split(os.pathsep) if os.path.isabs(f)]
    assert os.curdir not in search_folders()
    assert find_executable("fls_that_does_not_exist") is None

    # A system that has no default either
    monkeypatch.setattr(os, "confstr", lambda name: None, raising=False)
    assert search_folders() == [f for f in os.defpath.split(os.pathsep) if os.path.isabs(f)]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes")
def test_a_file_that_cannot_be_executed_is_not_a_program(tmp_path):
    program(tmp_path / "a", "fls", executable=False)
    real = program(tmp_path / "b", "fls")
    (tmp_path / "c" / "fls").mkdir(parents=True)

    assert find_executable("fls", path=str(tmp_path / "a")) is None
    assert find_executable("fls", path=str(tmp_path / "c")) is None
    assert find_executable("fls", path=os.pathsep.join([str(tmp_path / "a"), str(tmp_path / "b")])) == str(real)


def test_a_name_with_a_folder_is_found_only_as_an_absolute_path(start_folder, tmp_path):
    real = program(tmp_path / "tools", f"fls{EXE}")

    assert same(find_executable(str(real), path=""), real)
    assert find_executable(os.path.join(".", f"fls{EXE}"), path=str(start_folder)) is None
    assert find_executable(os.path.join("bin", f"fls{EXE}"), path=str(start_folder)) is None
    assert find_executable(str(tmp_path / "tools" / "missing"), path="") is None
    assert find_executable(str(tmp_path / "tools") + os.sep, path="") is None


class TestWindowsNames:
    """Windows: ``.com`` and ``.exe`` files are programs (run on every platform)."""

    @pytest.fixture(autouse=True)
    def windows(self, monkeypatch):
        monkeypatch.setattr(executable_lookup, "_is_windows", lambda: True)
        # The folders of these tests are folders of the platform the test runs on
        monkeypatch.setattr(executable_lookup, "_is_absolute_folder", os.path.isabs)
        monkeypatch.setenv("PATHEXT", os.pathsep.join([".BAT", ".CMD", ".COM", ".EXE"]))

    def test_com_is_tried_before_exe(self, tmp_path):
        program(tmp_path / "tools", "fls.EXE")
        com = program(tmp_path / "tools", "fls.COM")

        assert find_executable("fls", path=str(tmp_path / "tools")) == str(com)

    def test_a_name_without_extension_is_not_a_program(self, tmp_path):
        program(tmp_path / "tools", "fls")

        assert find_executable("fls", path=str(tmp_path / "tools")) is None

    def test_a_name_with_an_extension_is_taken_as_it_is(self, tmp_path):
        exact = program(tmp_path / "tools", "fls.exe")

        assert find_executable("fls.exe", path=str(tmp_path / "tools")) == str(exact)

    @pytest.mark.parametrize("wrapper", ["fls.BAT", "fls.CMD", "fls.bat", "fls.VBS", "fls.JS", "fls.MSC"])
    @pytest.mark.parametrize("pathext", [".BAT;.CMD;.VBS;.JS;.MSC;.COM;.EXE", None])
    def test_a_script_is_not_a_program_whatever_pathext_says(self, tmp_path, monkeypatch, wrapper, pathext):
        """cmd.exe would read the arguments of a .bat or .cmd file as a command line."""
        if pathext is None:
            monkeypatch.delenv("PATHEXT")
        else:
            monkeypatch.setenv("PATHEXT", pathext.replace(";", os.pathsep))
        program(tmp_path / "first", wrapper)
        real = program(tmp_path / "second", "fls.EXE")
        path = os.pathsep.join([str(tmp_path / "first"), str(tmp_path / "second")])

        assert find_executable("fls", path=str(tmp_path / "first")) is None
        assert find_executable(wrapper, path=str(tmp_path / "first")) is None
        # ... and it does not hide the program in a later folder
        assert find_executable("fls", path=path) == str(real)

    def test_a_path_without_extension_is_completed(self, tmp_path):
        """As Windows does it when it starts a program given without ``.exe``."""
        exe = program(tmp_path / "Mozilla Firefox", "firefox.EXE")
        program(tmp_path / "Mozilla Firefox", "other.BAT")

        assert find_executable(str(tmp_path / "Mozilla Firefox" / "firefox"), path="") == str(exe)
        assert find_executable(str(tmp_path / "Mozilla Firefox" / "other"), path="") is None
        assert find_executable(str(tmp_path / "Mozilla Firefox" / "other.BAT"), path="") is None


class TestWindowsFolders:
    """Which folders count as absolute on Windows (run on every platform)."""

    @pytest.fixture(autouse=True)
    def windows(self, monkeypatch):
        monkeypatch.setattr(executable_lookup, "_is_windows", lambda: True)

    @pytest.mark.parametrize(
        "folder",
        [
            "C:\\tools",
            "c:/tools",
            "C:\\tools\\",
            "C:\\Program Files\\x",
            "\\\\server\\share\\tools",
            "\\\\?\\C:\\tools",
        ],
    )
    def test_a_folder_with_drive_and_root_is_searched(self, folder):
        assert executable_lookup._is_absolute_folder(folder) is True

    @pytest.mark.parametrize(
        "folder",
        [
            "",
            ".",
            "tools",
            ".\\tools",
            "..\\tools",
            "\\tools",  # no drive: on the drive of the start folder
            "/tools",
            "C:tools",  # no root: below the start folder of drive C
            "C:",
            "%ProgramFiles%\\x",
            '"C:\\Program Files\\x"',
        ],
    )
    def test_a_folder_that_depends_on_the_start_folder_is_left_out(self, folder):
        assert executable_lookup._is_absolute_folder(folder) is False


# -- no call site goes around the lookup ------------------------------------
#
# Two scans of the source code. They catch the forms this code base has used:
# shutil.which, the start folder asked by name, a program name written at the
# start of an argument list. They do not see a name that reaches a process
# start through a variable or a setting, an aliased import, os.system and its
# relatives, or what a library does by itself.

PROGRAM_NAMES = {
    "fls", "icat", "mmls", "bulk_extractor", "swiftbeaver", "foremost", "scalpel", "exiftool",
    "ewfmount", "fusermount", "fusermount3", "umount", "firejail", "explorer", "open", "xdg-open",
    "firefox", "firefox-esr", "chromium", "chromium-browser", "google-chrome", "google-chrome-stable",
    "brave-browser", "microsoft-edge", "msedge", "cmd", "sh", "bash", "powershell", "python", "python3",
}


def _source_trees(root: Path):
    for path in sorted(root.rglob("*.py")):
        yield path, ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _dotted(node: ast.AST) -> str:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return ".".join(reversed(parts))


def start_folder_lookups(root: Path) -> list[str]:
    forbidden = {"shutil.which", "Path.cwd", "os.getcwd", "os.getcwdb", "pathlib.Path.cwd"}
    found = []
    for path, tree in _source_trees(root):
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and _dotted(node) in forbidden:
                found.append(f"{path.relative_to(root)}:{node.lineno} {_dotted(node)}")
            if isinstance(node, ast.ImportFrom) and node.module == "shutil":
                if any(alias.name == "which" for alias in node.names):
                    found.append(f"{path.relative_to(root)}:{node.lineno} from shutil import which")
    return found


def _is_text(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def bare_name_starts(root: Path) -> list[str]:
    starters = {"run", "Popen", "call", "check_call", "check_output"}
    found = []
    for path, tree in _source_trees(root):
        where = path.relative_to(root)
        for node in ast.walk(tree):
            # subprocess.run(["name", ...]) and subprocess.run("name ...")
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in starters:
                if _dotted(node.func.value) == "subprocess" and node.args:
                    command = node.args[0]
                    if _is_text(command):
                        found.append(f"{where}:{node.lineno} a command string")
                    if isinstance(command, (ast.List, ast.Tuple)) and command.elts and _is_text(command.elts[0]):
                        found.append(f"{where}:{node.lineno} {command.elts[0].value!r}")
            # cmd = ["name", "-o", path]: a list that starts with a program name
            # and goes on with an option or a value (a list of names only is
            # a list of tools, not a command; a tuple is a pair, not a command)
            if isinstance(node, ast.List) and len(node.elts) > 1 and _is_text(node.elts[0]):
                rest = node.elts[1:]
                is_command = any(not _is_text(elt) or elt.value.startswith(("-", "/")) for elt in rest)
                if node.elts[0].value in PROGRAM_NAMES and is_command:
                    found.append(f"{where}:{node.lineno} {node.elts[0].value!r}")
            # shell=True would hand the lookup to the shell
            if isinstance(node, ast.keyword) and node.arg == "shell":
                if not (isinstance(node.value, ast.Constant) and node.value.value is False):
                    found.append(f"{where}:{node.value.lineno} shell=")
    return sorted(set(found))


def test_no_source_file_asks_shutil_which_or_the_start_folder():
    assert start_folder_lookups(SRC) == []


def test_no_argument_list_starts_with_a_program_name():
    assert bare_name_starts(SRC) == []


def test_the_scans_find_what_they_look_for(tmp_path):
    (tmp_path / "old.py").write_text(
        "import os, shutil, subprocess\n"
        "from pathlib import Path\n"
        "tools = ['foremost', 'scalpel']\n"
        "found = shutil.which('fls')\n"
        "root = Path.cwd()\n"
        "subprocess.run(['fusermount', '-u', root])\n"
        "cmd = ['foremost', '-i', str(root)]\n"
        "sandbox = ['firejail', '--noprofile']\n"
        "subprocess.Popen(cmd, shell=True)\n",
        encoding="utf-8",
    )

    assert start_folder_lookups(tmp_path) == ["old.py:4 shutil.which", "old.py:5 Path.cwd"]
    assert bare_name_starts(tmp_path) == [
        "old.py:6 'fusermount'",
        "old.py:7 'foremost'",
        "old.py:8 'firejail'",
        "old.py:9 shell=",
    ]
