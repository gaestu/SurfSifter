"""``python -m app.main`` is refused: it puts the start folder first on the module search path."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

SAFE_PATH_OPTION = sys.version_info >= (3, 11)


@pytest.fixture
def start_folder(tmp_path):
    """A start folder with packages named like the application's own; each leaves a file when it is imported."""
    folder = tmp_path / "start"
    for package in ("core", "extractors", "reports", "PySide6", "yaml"):
        (folder / package).mkdir(parents=True)
        (folder / package / "__init__.py").write_text(
            "from pathlib import Path\n"
            f"Path(__file__).resolve().parents[1].joinpath('imported_{package}').write_text('x')\n",
            encoding="utf-8",
        )
    return folder


def run_python(arguments, cwd: Path) -> subprocess.CompletedProcess:
    env = {key: value for key, value in os.environ.items() if key not in ("PYTHONPATH", "PYTHONSAFEPATH")}
    env["QT_QPA_PLATFORM"] = "offscreen"
    return subprocess.run(
        [sys.executable, *arguments],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def imported_from(folder: Path) -> list[str]:
    return sorted(path.name for path in folder.glob("imported_*"))


@pytest.mark.parametrize("arguments", [[], ["--version"]], ids=["start", "version"])
def test_the_module_start_is_refused_and_loads_nothing_from_the_start_folder(start_folder, arguments):
    result = run_python(["-m", "app.main", *arguments], start_folder)

    assert result.returncode != 0
    assert "surfsifter" in result.stderr
    assert "python -m app.main" in result.stderr
    assert "SurfSifter 0" not in result.stdout
    assert imported_from(start_folder) == []


@pytest.mark.skipif(not SAFE_PATH_OPTION, reason="python -P exists from Python 3.11")
def test_with_the_start_folder_off_the_search_path_the_module_starts(start_folder):
    result = run_python(["-P", "-m", "app.main", "--version"], start_folder)

    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith("SurfSifter ")
    assert imported_from(start_folder) == []
