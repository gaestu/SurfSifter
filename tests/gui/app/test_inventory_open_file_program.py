"""Browser Inventory, "Open File": the file browser is started by its full path."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.features.browser_inventory.inventory import widget as module


@pytest.fixture
def opened(tmp_path, monkeypatch):
    extracted = tmp_path / "evidences" / "ev1" / "cookies" / "run1" / "Cookies"
    extracted.parent.mkdir(parents=True)
    extracted.write_text("x")
    fake_self = SimpleNamespace(
        model=SimpleNamespace(_get_evidence_label=lambda: "ev1", evidence_id=1),
        ctx=SimpleNamespace(case_folder=tmp_path),
    )
    # Relative to the evidence folder, as the inventory holds it (#174)
    row = {"extracted_path": "cookies/run1/Cookies", "run_id": "run1", "artifact_type": "cookies"}
    run = MagicMock()
    warning = MagicMock()
    monkeypatch.setattr(module.subprocess, "run", run)
    monkeypatch.setattr(module.QMessageBox, "warning", warning)
    return lambda: module.InventorySubtab._open_file(fake_self, row), run, warning, extracted


@pytest.mark.parametrize(
    "platform, program, arguments",
    [
        ("win32", "explorer", lambda path: ["/select,", str(path)]),
        ("darwin", "open", lambda path: ["-R", str(path)]),
        ("linux", "xdg-open", lambda path: [str(path.parent)]),
    ],
)
def test_the_file_browser_is_started_by_its_full_path(opened, monkeypatch, platform, program, arguments):
    open_file, run, warning, extracted = opened
    asked = []

    def find(name):
        asked.append(name)
        return f"/system/{name}"

    monkeypatch.setattr(module.sys, "platform", platform)
    monkeypatch.setattr("core.executable_lookup.find_executable", find)

    open_file()

    assert asked == [program]
    assert run.call_args[0][0] == [f"/system/{program}", *arguments(extracted)]
    warning.assert_not_called()


def test_a_file_browser_that_is_not_found_is_not_started(opened, monkeypatch):
    open_file, run, warning, _extracted = opened
    monkeypatch.setattr("core.executable_lookup.find_executable", lambda name: None)

    open_file()

    run.assert_not_called()
    warning.assert_called_once()
    assert "was not found" in warning.call_args[0][2]
