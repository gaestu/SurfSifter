"""The temporary profile folder of an external browser is removed when the
browser ends (issue #207).

Each start of the external browser (Open with Firejail, Open External of the
Sandbox Viewer) makes a folder ``forensic-sandbox-...`` for the profile. The
browser is started detached, so the folder is removed once its process has
ended; a folder made for a start that fails is removed at once. A browser
that still runs when the program ends keeps its folder, and the log names it.

No program is started: ``subprocess.Popen`` is replaced by a process whose
end the test decides.
"""
from __future__ import annotations

import logging
import threading
import time
from pathlib import Path

import pytest

from app.common.dialogs import sandbox_browser
from app.common.dialogs.sandbox_browser import start_external_browser

LOGGER_NAME = "surfsifter.app.common.dialogs.sandbox_browser"
ADDRESS = "https://example.com/page"
CHROMIUM = "/usr/bin/chromium"


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


class Browser:
    """Stands in for the process of the browser; it ends when ``end`` is called."""

    def __init__(self):
        self._ended = threading.Event()

    def wait(self):
        self._ended.wait(timeout=30)
        return 0

    def end(self):
        self._ended.set()


@pytest.fixture
def system(monkeypatch, tmp_path):
    """A system with Chromium; mkdtemp makes the folder below ``tmp_path``.

    ``system.browsers`` are the processes started; each is ended when the test ends.
    """
    state = type("System", (), {})()
    state.browsers = []
    state.folders = []
    state.start_error = None

    def _mkdtemp(prefix=""):
        folder = tmp_path / f"{prefix}{len(state.folders):d}"
        folder.mkdir()
        (folder / "written by the browser").write_text("history of the window")
        state.folders.append(folder)
        return str(folder)

    def _popen(command, **_options):
        if state.start_error is not None:
            raise state.start_error
        browser = Browser()
        state.browsers.append(browser)
        return browser

    monkeypatch.setattr(sandbox_browser.platform, "system", lambda: "Linux")
    # Chromium, without firejail: the start with only a temporary profile
    monkeypatch.setattr(sandbox_browser, "find_firejail", lambda: None)
    monkeypatch.setattr(sandbox_browser, "detect_browser", lambda for_firejail=False: "chromium")
    monkeypatch.setattr(
        sandbox_browser.executable_lookup, "find_executable", lambda name: {"chromium": CHROMIUM}.get(name)
    )
    monkeypatch.setattr(sandbox_browser.tempfile, "mkdtemp", _mkdtemp)
    monkeypatch.setattr(sandbox_browser.subprocess, "Popen", _popen)
    try:
        yield state
    finally:
        for browser in state.browsers:
            browser.end()


def _start():
    return start_external_browser(ADDRESS)


def _wait_until(condition, timeout=10.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


def test_the_folder_stays_while_the_browser_runs_and_is_removed_when_it_ends(system):
    started = _start()

    assert started is not None
    [folder] = system.folders
    assert started.profile_folder == str(folder)
    time.sleep(0.1)
    assert folder.is_dir(), "the browser still runs"
    assert str(folder) in sandbox_browser._external_profiles_in_use

    system.browsers[0].end()

    assert _wait_until(lambda: not folder.exists()), "removed once the browser has ended"
    assert _wait_until(lambda: str(folder) not in sandbox_browser._external_profiles_in_use)


def test_a_folder_made_for_a_start_that_fails_is_removed_at_once(system):
    system.start_error = FileNotFoundError(CHROMIUM)

    assert _start() is None

    [folder] = system.folders
    assert not folder.exists()
    assert str(folder) not in sandbox_browser._external_profiles_in_use


def test_a_browser_that_still_runs_at_the_end_keeps_its_folder_and_the_log_names_it(system, caplog):
    _start()
    [folder] = system.folders

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        sandbox_browser.name_external_profiles_still_in_use()

    assert folder.is_dir()
    lines = [r.getMessage() for r in caplog.records if str(folder) in r.getMessage()]
    assert lines == [f"The external browser still runs; its profile folder is not removed: {folder}"]


def test_a_folder_that_cannot_be_removed_is_named_in_the_log(system, caplog, monkeypatch):
    monkeypatch.setattr(sandbox_browser.shutil, "rmtree", lambda *_a, **_k: None)
    _start()
    [folder] = system.folders

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        system.browsers[0].end()
        assert _wait_until(
            lambda: any("could not be removed" in r.getMessage() for r in caplog.records)
        )

    lines = [r.getMessage() for r in caplog.records if "could not be removed" in r.getMessage()]
    assert lines == [f"The profile folder of the external browser could not be removed: {folder}"]


def test_a_start_stands_when_its_end_cannot_be_awaited(system, caplog, monkeypatch):
    """The browser runs already: the start is returned (and so recorded), the folder stays."""
    def _no_thread(self):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(sandbox_browser.threading.Thread, "start", _no_thread)

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        started = _start()

    assert started is not None
    [folder] = system.folders
    assert folder.is_dir()
    assert str(folder) not in sandbox_browser._external_profiles_in_use
    lines = [r.getMessage() for r in caplog.records if str(folder) in r.getMessage()]
    assert lines == [
        "The end of the external browser cannot be awaited (can't start new thread); "
        f"its profile folder is kept: {folder}"
    ]
