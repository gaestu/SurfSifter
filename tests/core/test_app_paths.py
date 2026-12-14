"""The files shipped with the application are never looked for in the start folder."""
from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

from core import app_paths
from core.app_paths import app_root

REPO = Path(__file__).resolve().parents[2]
SRC = REPO / "src"


@pytest.fixture
def start_folder(tmp_path, monkeypatch):
    """A start folder that holds the files the application reads from its root."""
    folder = tmp_path / "start"
    (folder / "config").mkdir(parents=True)
    (folder / "config" / "config.yml").write_text("logging:\n  level: DEBUG\n", encoding="utf-8")
    (folder / "reference_lists").mkdir()
    (folder / "pyproject.toml").write_text('[tool.poetry]\nversion = "99.0.0"\n', encoding="utf-8")
    monkeypatch.chdir(folder)
    return folder


def test_from_source_it_is_the_root_of_the_source_tree(start_folder):
    assert app_root() == REPO
    assert (app_root() / "pyproject.toml").is_file()


def test_in_a_build_it_is_the_unpacked_bundle(start_folder, tmp_path, monkeypatch):
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "_MEIPASS", str(bundle), raising=False)

    assert app_root() == bundle


@pytest.mark.parametrize("bundle", ["missing", None, ""])
def test_a_build_that_does_not_name_its_bundle_folder_is_an_error(start_folder, tmp_path, monkeypatch, bundle):
    # No folder is tried in its place: not the start folder, and not the folder
    # of the program (a build can be run from a download folder)
    program = tmp_path / "installed" / "surfsifter"
    program.parent.mkdir()
    program.write_text("")
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    if bundle == "missing":
        monkeypatch.delattr(sys, "_MEIPASS", raising=False)
    else:
        monkeypatch.setattr(sys, "_MEIPASS", bundle, raising=False)
    monkeypatch.setattr(sys, "executable", str(program))

    with pytest.raises(RuntimeError, match="_MEIPASS"):
        app_root()


@pytest.fixture
def build(tmp_path, monkeypatch):
    """A build whose bundle holds none of the files; the start folder holds them all."""
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "_MEIPASS", str(bundle), raising=False)
    return bundle


def test_the_version_of_a_build_is_not_read_from_the_start_folder(start_folder, build):
    from core.app_version import get_app_version

    get_app_version.cache_clear()
    try:
        assert get_app_version() == "0.0.0"
    finally:
        get_app_version.cache_clear()


def test_the_reference_lists_of_a_build_are_not_read_from_the_start_folder(start_folder, build, tmp_path):
    from core.matching.manager import install_predefined_lists

    (start_folder / "reference_lists" / "urllists").mkdir()
    (start_folder / "reference_lists" / "urllists" / "planted.txt").write_text("example.com\n", encoding="utf-8")
    destination = tmp_path / "installed_lists"

    assert install_predefined_lists(destination) == []
    assert not list(destination.rglob("planted.txt"))


def test_the_schema_of_a_build_is_not_read_from_the_start_folder(start_folder, build):
    from core import manifest

    assert manifest._project_root() == build


# -- no call site falls back to the start folder -----------------------------
#
# A scan of the source code for the form this code base has used:
# getattr(sys, "_MEIPASS", ".") and a path made from "." or "". It does not
# see a relative path that is built another way.

def start_folder_fallbacks(root: Path) -> list[str]:
    found = []
    for path in sorted(root.rglob("*.py")):
        where = path.relative_to(root)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")
            arguments = node.args
            if name == "getattr" and len(arguments) == 3:
                attribute, default = arguments[1], arguments[2]
                if isinstance(attribute, ast.Constant) and attribute.value == "_MEIPASS":
                    if not (isinstance(default, ast.Constant) and default.value is None):
                        found.append(f"{where}:{node.lineno} getattr(sys, '_MEIPASS', ...)")
            if name == "Path" and len(arguments) == 1:
                argument = arguments[0]
                if isinstance(argument, ast.Constant) and argument.value in (".", "", "./"):
                    found.append(f"{where}:{node.lineno} Path({argument.value!r})")
    return found


def test_no_source_file_falls_back_to_the_start_folder():
    assert start_folder_fallbacks(SRC) == []


def test_the_scan_finds_what_it_looks_for(tmp_path):
    (tmp_path / "old.py").write_text(
        "import sys\n"
        "from pathlib import Path\n"
        "a = Path(getattr(sys, '_MEIPASS', '.'))\n"
        "b = getattr(sys, '_MEIPASS', None)\n"
        "c = Path('.')\n"
        "d = Path('config')\n"
        "e = getattr(sys, 'frozen', False)\n",
        encoding="utf-8",
    )
    assert sorted(start_folder_fallbacks(tmp_path)) == [
        "old.py:3 getattr(sys, '_MEIPASS', ...)",
        "old.py:5 Path('.')",
    ]


def test_the_module_names_only_the_one_function():
    assert app_paths.__all__ == ["app_root"]
