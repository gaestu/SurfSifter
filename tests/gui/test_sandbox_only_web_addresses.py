"""The sandbox opens only http and https addresses from the evidence."""
from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from app.common import sandbox_helpers
from app.common.dialogs import sandbox_browser
from app.common.dialogs.sandbox_browser import SandboxSettings, open_url_external_sandboxed
from app.common.web_links import NOT_A_WEB_ADDRESS


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


NOT_WEB = [
    "--renderer-cmd-prefix=/tmp/tool",
    "--gpu-launcher=/tmp/tool",
    "-new-instance",
    "file:///etc/passwd",
    "file://host/share/page.html",
    "\\\\host\\share\\page.html",
    "/etc/passwd",
    "javascript:alert(1)",
    "chrome://settings",
    "view-source:https://example.com",
    " https://example.com",
    "http:///page",
    "",
    None,
]

PROGRAMS = {
    "firejail": "/usr/bin/firejail",
    "google-chrome": "/usr/bin/google-chrome",
    "firefox": "/usr/bin/firefox",
}


def start(address, *, firejail: bool, browser: str):
    """Call the launcher with one browser installed; returns (result, the commands started)."""
    programs = {browser: PROGRAMS[browser]}
    if firejail:
        programs["firejail"] = PROGRAMS["firejail"]
    with patch("platform.system", return_value="Linux"), \
            patch("core.executable_lookup.find_executable", side_effect=programs.get), \
            patch.object(sandbox_browser, "is_snap_browser", return_value=False), \
            patch("subprocess.Popen") as popen, \
            patch("tempfile.mkdtemp", return_value="/tmp/forensic-sandbox-12345"):
        result = open_url_external_sandboxed(address, settings=SandboxSettings())
    return result, [call.args[0] for call in popen.call_args_list]


@pytest.mark.parametrize("firejail", [True, False])
@pytest.mark.parametrize("browser", ["google-chrome", "firefox"])
@pytest.mark.parametrize("address", NOT_WEB)
def test_a_text_that_is_not_a_web_address_starts_no_browser(address, firejail, browser):
    result, commands = start(address, firejail=firejail, browser=browser)

    assert result is False
    assert commands == []


@pytest.mark.parametrize("firejail", [True, False])
@pytest.mark.parametrize("browser", ["google-chrome", "firefox"])
@pytest.mark.parametrize(
    "address, argument",
    [
        ("https://example.com", "https://example.com"),
        ("HTTP://Example.com/a?b=1&c=2#d", "http://example.com/a?b=1&c=2#d"),
        ("https://example.com/a b --renderer-cmd-prefix=x", "https://example.com/a%20b%20--renderer-cmd-prefix=x"),
    ],
)
def test_a_web_address_is_the_last_argument_in_its_encoded_form(address, argument, firejail, browser):
    result, commands = start(address, firejail=firejail, browser=browser)

    assert result is True
    assert len(commands) == 1
    command = commands[0]
    assert command[-1] == argument
    # the evidence text is in no other argument
    assert [part for part in command if "example" in part.lower()] == [argument]


def test_the_audit_record_keeps_the_text_of_the_evidence(monkeypatch, tmp_path):
    """The browser gets the encoded form; the record keeps the text of the evidence."""
    recorded = []
    monkeypatch.setattr(sandbox_helpers, "audit_sandbox_open", lambda url, *a, **k: recorded.append(url))
    programs = {"firejail": PROGRAMS["firejail"], "google-chrome": PROGRAMS["google-chrome"]}
    with patch("platform.system", return_value="Linux"), \
            patch("core.executable_lookup.find_executable", side_effect=programs.get), \
            patch.object(sandbox_browser, "is_snap_browser", return_value=False), \
            patch("subprocess.Popen") as popen, \
            patch("tempfile.mkdtemp", return_value=str(tmp_path / "profile")):
        assert sandbox_helpers.open_with_firejail("https://example.com/a b") is True

    assert recorded == ["https://example.com/a b"]
    assert popen.call_args[0][0][-1] == "https://example.com/a%20b"


@pytest.mark.gui_offscreen
class TestTheMenuActions:
    """The two actions of the context menus say why a text is not opened."""

    @pytest.fixture
    def messages(self, monkeypatch):
        shown = []
        monkeypatch.setattr(
            sandbox_helpers.QMessageBox,
            "information",
            lambda parent, title, text: shown.append(text),
        )
        return shown

    @pytest.mark.parametrize("address", [a for a in NOT_WEB if a])
    def test_the_embedded_viewer_is_not_opened(self, qtbot, messages, monkeypatch, address):
        created = []
        monkeypatch.setattr(sandbox_browser, "SandboxBrowserDialog", lambda *a, **k: created.append(a))
        monkeypatch.setattr("app.common.dialogs.SandboxBrowserDialog", lambda *a, **k: created.append(a))

        assert sandbox_helpers.open_in_embedded_sandbox(address) is False
        assert created == []
        assert messages == [NOT_A_WEB_ADDRESS]

    @pytest.mark.parametrize("address", [a for a in NOT_WEB if a])
    def test_firejail_is_not_started(self, qtbot, messages, address):
        with patch("subprocess.Popen") as popen:
            assert sandbox_helpers.open_with_firejail(address) is False
        assert popen.call_count == 0
        assert messages == [NOT_A_WEB_ADDRESS]

    @pytest.mark.parametrize("address", [a for a in NOT_WEB if a])
    def test_the_dialog_itself_loads_no_other_address(self, qtbot, address):
        pytest.importorskip("PySide6.QtWebEngineWidgets")

        with pytest.raises(ValueError):
            sandbox_browser.SandboxBrowserDialog(address)


@pytest.mark.gui_offscreen
def test_a_link_of_another_scheme_in_the_viewer_is_not_handed_to_the_operating_system(qtbot):
    pytest.importorskip("PySide6.QtWebEngineWidgets")
    from PySide6.QtWebEngineCore import QWebEngineSettings

    dialog = sandbox_browser.SandboxBrowserDialog("http://127.0.0.1:9/")
    qtbot.addWidget(dialog)

    assert (
        dialog.page.settings().unknownUrlSchemePolicy()
        == QWebEngineSettings.UnknownUrlSchemePolicy.DisallowUnknownUrlSchemes
    )


@pytest.mark.gui_offscreen
def test_the_viewer_hands_only_a_web_address_to_the_external_browser(qtbot, monkeypatch):
    pytest.importorskip("PySide6.QtWebEngineWidgets")

    dialog = sandbox_browser.SandboxBrowserDialog("http://127.0.0.1:9/")
    qtbot.addWidget(dialog)
    shown, started = [], []
    monkeypatch.setattr(sandbox_browser.QMessageBox, "information", lambda parent, title, text: shown.append(text))
    monkeypatch.setattr(
        sandbox_browser,
        "start_external_browser",
        lambda *a, **k: started.append(a)
        or sandbox_browser.ExternalStart("disposable-profile", "firefox", "/usr/bin/firefox", None),
    )

    class View:
        def __init__(self, address):
            self.address = address

        def url(self):
            from PySide6.QtCore import QUrl

            return QUrl(self.address)

    real_view = dialog.webview
    try:
        dialog.webview = View("chrome-error://chromewebdata/")
        dialog._open_external()
        assert started == [] and shown == [NOT_A_WEB_ADDRESS]

        dialog.webview = View("https://example.com/page")
        dialog._open_external()
        assert [call[0] for call in started] == ["https://example.com/page"]
    finally:
        dialog.webview = real_view
