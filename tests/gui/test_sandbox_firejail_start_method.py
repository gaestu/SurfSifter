"""Open with Firejail starts the browser inside Firejail or not at all, and
Open External names the method of its start (#188).

No program is started: every test replaces subprocess.Popen and the
lookups of the programs.
"""
from __future__ import annotations

import logging
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from app.common import sandbox_helpers
from app.common.dialogs import sandbox_browser
from app.common.dialogs.sandbox_browser import SandboxSettings

pytestmark = pytest.mark.gui_offscreen

FIREJAIL = "/opt/jail/bin/firejail"
CHROMIUM = "/usr/bin/chromium"
MY_BROWSER = "/opt/browser/my-browser"
ADDRESS = "https://example.com/page"


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


class Lookups:
    """find_executable of a system with the given programs.

    A program named in ``found_once`` is found at its first lookup only:
    it is gone after that.
    """

    def __init__(self, programs, found_once=()):
        self.programs = dict(programs)
        self.found_once = set(found_once)
        self.asked = []

    def __call__(self, name, path=None):
        self.asked.append(name)
        found = self.programs.get(name)
        if name in self.found_once:
            self.programs.pop(name, None)
        return found


class Starts:
    """Stands in for subprocess.Popen; records each command, starts nothing."""

    def __init__(self, error=None):
        self.commands = []
        self.error = error

    def __call__(self, command, **kwargs):
        self.commands.append(list(command))
        if self.error is not None:
            raise self.error
        return MagicMock()


@contextmanager
def _patched(lookups, starts, tmp_path, *, system="Linux", snap=False):
    with patch("platform.system", return_value=system), \
            patch("core.executable_lookup.find_executable", side_effect=lookups), \
            patch.object(sandbox_browser, "is_snap_browser", return_value=snap), \
            patch("subprocess.Popen", side_effect=starts), \
            patch("tempfile.mkdtemp", return_value=str(tmp_path / "profile")):
        yield


@pytest.fixture
def warnings(monkeypatch):
    shown = []
    monkeypatch.setattr(
        sandbox_helpers.QMessageBox, "warning", lambda parent, title, text: shown.append(title)
    )
    monkeypatch.setattr(
        sandbox_helpers.QMessageBox, "information", lambda parent, title, text: shown.append(title)
    )
    return shown


def _open_with_firejail(tmp_path, lookups, starts, **kwargs):
    with _patched(lookups, starts, tmp_path, **kwargs):
        return sandbox_helpers.open_with_firejail(ADDRESS, evidence_id=7)


class TestOpenWithFirejail:
    def test_the_command_begins_with_the_firejail_that_was_found(self, qtbot, tmp_path, warnings):
        starts = Starts()

        result = _open_with_firejail(tmp_path, Lookups({"firejail": FIREJAIL, "chromium": CHROMIUM}), starts)

        assert result is True
        assert warnings == []
        assert len(starts.commands) == 1
        assert starts.commands[0][0] == FIREJAIL
        assert CHROMIUM in starts.commands[0]

    def test_firejail_gone_after_it_was_found_starts_no_browser_without_it(self, qtbot, tmp_path, warnings):
        """Firejail is looked up once; the start does not decide again."""
        starts = Starts()
        lookups = Lookups({"firejail": FIREJAIL, "chromium": CHROMIUM}, found_once={"firejail"})

        _open_with_firejail(tmp_path, lookups, starts)

        assert lookups.asked.count("firejail") == 1
        assert starts.commands, "the browser is started inside the firejail that was found"
        assert all(command[0] == FIREJAIL for command in starts.commands)

    def test_firejail_that_cannot_be_started_leaves_nothing_started_and_a_message(
        self, qtbot, tmp_path, warnings
    ):
        """The program was removed between the lookup and the start."""
        starts = Starts(error=FileNotFoundError(FIREJAIL))
        lookups = Lookups({"firejail": FIREJAIL, "chromium": CHROMIUM}, found_once={"firejail"})

        result = _open_with_firejail(tmp_path, lookups, starts)

        assert result is False
        assert all(command[0] == FIREJAIL for command in starts.commands)
        assert warnings == ["Launch Failed"]

    @pytest.mark.parametrize(
        "case, programs, kwargs, message",
        [
            ("not Linux", {"firejail": FIREJAIL, "chromium": CHROMIUM}, {"system": "Windows"}, "Firejail Unavailable"),
            ("Firejail not found", {"chromium": CHROMIUM}, {}, "Firejail Unavailable"),
            ("only a snap browser", {"firejail": FIREJAIL, "firefox": "/usr/bin/firefox"}, {"snap": True},
             "No Compatible Browser"),
            ("no browser", {"firejail": FIREJAIL}, {}, "No Browser Found"),
        ],
    )
    def test_when_firejail_cannot_be_used_nothing_is_started_and_a_message_says_why(
        self, qtbot, tmp_path, warnings, case, programs, kwargs, message
    ):
        starts = Starts()

        result = _open_with_firejail(tmp_path, Lookups(programs), starts, **kwargs)

        assert result is False
        assert starts.commands == []
        assert warnings == [message]

    def test_a_browser_gone_at_the_start_starts_nothing_and_a_message_says_so(self, qtbot, tmp_path, warnings):
        starts = Starts()
        lookups = Lookups({"firejail": FIREJAIL, "chromium": CHROMIUM}, found_once={"chromium"})

        result = _open_with_firejail(tmp_path, lookups, starts)

        assert result is False
        assert starts.commands == []
        assert warnings == ["Launch Failed"]

    def test_the_audit_entry_holds_the_path_of_the_firejail_started(self, qtbot, tmp_path, warnings, caplog):
        caplog.set_level(logging.INFO, logger="surfsifter")
        starts = Starts()

        _open_with_firejail(tmp_path, Lookups({"firejail": FIREJAIL, "chromium": CHROMIUM}), starts)

        entries = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Sandbox URL open:")]
        assert len(entries) == 1
        assert "method=firejail" in entries[0]
        assert f", firejail={FIREJAIL}, url={ADDRESS}" in entries[0]
        assert starts.commands[0][0] == FIREJAIL


class _View:
    """Stands in for the web view: the page shown is the address given."""

    def __init__(self, address):
        self.address = address

    def url(self):
        from PySide6.QtCore import QUrl

        return QUrl(self.address)


class TestOpenExternal:
    def _dialog(self, qtbot, tmp_path, settings, lookups, starts):
        pytest.importorskip("PySide6.QtWebEngineWidgets")
        with _patched(lookups, starts, tmp_path):
            dialog = sandbox_browser.SandboxBrowserDialog("http://127.0.0.1:9/", settings=settings)
        qtbot.addWidget(dialog)
        return dialog

    def _click(self, dialog, tmp_path, lookups, starts, monkeypatch):
        shown = []
        monkeypatch.setattr(sandbox_browser.QMessageBox, "warning", lambda *a: shown.append(a))
        monkeypatch.setattr(sandbox_browser.QMessageBox, "information", lambda *a: shown.append(a))
        real_view = dialog.webview
        dialog.webview = _View(ADDRESS)
        try:
            with _patched(lookups, starts, tmp_path):
                dialog._open_external()
        finally:
            dialog.webview = real_view
        assert shown == []

    def test_with_an_external_browser_set_the_tooltip_and_the_status_do_not_name_firejail(
        self, qtbot, tmp_path, monkeypatch
    ):
        lookups = Lookups({"firejail": FIREJAIL, "my-browser": MY_BROWSER})
        starts = Starts()
        settings = SandboxSettings(external_browser="my-browser")
        dialog = self._dialog(qtbot, tmp_path, settings, lookups, starts)

        assert dialog.external_btn.isEnabled()
        assert "firejail" not in dialog.external_btn.toolTip().lower()
        assert "temporary profile" in dialog.external_btn.toolTip()

        self._click(dialog, tmp_path, lookups, starts, monkeypatch)

        assert len(starts.commands) == 1
        assert starts.commands[0][0] == MY_BROWSER
        assert FIREJAIL not in starts.commands[0]
        status = dialog.status_label.text()
        assert status.startswith("Opened in external browser")
        assert "firejail" not in status.lower()
        assert "temporary profile" in status
        assert "firejail" not in dialog.external_btn.toolTip().lower()

    def test_without_firejail_the_tooltip_and_the_status_do_not_name_firejail(
        self, qtbot, tmp_path, monkeypatch
    ):
        lookups = Lookups({"chromium": CHROMIUM})
        starts = Starts()
        dialog = self._dialog(qtbot, tmp_path, SandboxSettings(), lookups, starts)

        assert "firejail" not in dialog.external_btn.toolTip().lower()

        self._click(dialog, tmp_path, lookups, starts, monkeypatch)

        assert starts.commands[0][0] == CHROMIUM
        assert "firejail" not in dialog.status_label.text().lower()

    def test_with_firejail_the_tooltip_and_the_status_name_firejail(self, qtbot, tmp_path, monkeypatch):
        lookups = Lookups({"firejail": FIREJAIL, "chromium": CHROMIUM})
        starts = Starts()
        dialog = self._dialog(qtbot, tmp_path, SandboxSettings(), lookups, starts)

        assert "Firejail" in dialog.external_btn.toolTip()

        self._click(dialog, tmp_path, lookups, starts, monkeypatch)

        assert starts.commands[0][0] == FIREJAIL
        assert "Firejail" in dialog.status_label.text()

    def test_the_tooltip_is_set_again_after_a_start(self, qtbot, tmp_path, monkeypatch):
        """Firejail was found when the viewer opened and is gone at the start."""
        starts = Starts()
        dialog = self._dialog(
            qtbot, tmp_path, SandboxSettings(), Lookups({"firejail": FIREJAIL, "chromium": CHROMIUM}), starts
        )
        assert "Firejail" in dialog.external_btn.toolTip()

        self._click(dialog, tmp_path, Lookups({"chromium": CHROMIUM}), starts, monkeypatch)

        assert starts.commands[0][0] == CHROMIUM
        assert "firejail" not in dialog.status_label.text().lower()
        assert "firejail" not in dialog.external_btn.toolTip().lower()
