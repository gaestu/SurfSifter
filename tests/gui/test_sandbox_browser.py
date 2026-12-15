"""
Tests for sandbox browser functionality.

Initial implementation.
"""
from __future__ import annotations

import platform
import shutil
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


class TestSandboxAvailability:
    """Tests for sandbox method detection."""

    def test_detect_browser_finds_firefox(self):
        """Test browser detection with Firefox available."""
        from app.common.dialogs.sandbox_browser import detect_browser

        with patch("core.executable_lookup.find_executable") as mock_which:
            mock_which.side_effect = lambda x: "/usr/bin/firefox" if x == "firefox" else None
            result = detect_browser()
            assert result == "firefox"

    def test_detect_browser_finds_chrome(self):
        """Test browser detection with Chrome available."""
        from app.common.dialogs.sandbox_browser import detect_browser

        def which_side_effect(cmd):
            if cmd == "google-chrome":
                return "/usr/bin/google-chrome"
            return None

        with patch("core.executable_lookup.find_executable", side_effect=which_side_effect):
            result = detect_browser()
            assert result == "google-chrome"

    def test_detect_browser_returns_none_when_none_available(self):
        """Test browser detection returns None when no browser found."""
        from app.common.dialogs.sandbox_browser import detect_browser

        with patch("core.executable_lookup.find_executable", return_value=None):
            result = detect_browser()
            assert result is None

    def test_has_firejail_linux_with_firejail(self):
        """Test firejail detection on Linux with firejail installed."""
        from app.common.dialogs.sandbox_browser import has_firejail

        with patch("platform.system", return_value="Linux"):
            with patch("core.executable_lookup.find_executable", return_value="/usr/bin/firejail"):
                assert has_firejail() is True

    def test_has_firejail_linux_without_firejail(self):
        """Test firejail detection on Linux without firejail."""
        from app.common.dialogs.sandbox_browser import has_firejail

        with patch("platform.system", return_value="Linux"):
            with patch("core.executable_lookup.find_executable", return_value=None):
                assert has_firejail() is False

    def test_has_firejail_windows(self):
        """Test firejail detection on Windows (always False)."""
        from app.common.dialogs.sandbox_browser import has_firejail

        with patch("platform.system", return_value="Windows"):
            # Even if firejail is somehow in PATH, should be False on Windows
            with patch("core.executable_lookup.find_executable", return_value="/some/path/firejail"):
                assert has_firejail() is False

    def test_is_snap_wrapper_detects_snap_script(self, tmp_path):
        """Test snap wrapper detection with a fake snap wrapper script."""
        from app.common.dialogs.sandbox_browser import _is_snap_wrapper

        # Create a fake snap wrapper script
        snap_wrapper = tmp_path / "firefox"
        snap_wrapper.write_text(
            '#!/bin/sh\necho "Command requires the firefox snap to be installed"\n'
            'snap install firefox\n'
        )

        assert _is_snap_wrapper(str(snap_wrapper)) is True

    def test_is_snap_wrapper_returns_false_for_real_binary(self, tmp_path):
        """Test snap wrapper detection returns False for real binaries."""
        from app.common.dialogs.sandbox_browser import _is_snap_wrapper

        # Create a fake "real" binary (large file with no snap indicators)
        real_binary = tmp_path / "chrome"
        real_binary.write_bytes(b'\x7fELF' + b'\x00' * 20000)  # ELF header + padding

        assert _is_snap_wrapper(str(real_binary)) is False

    def test_is_snap_wrapper_returns_false_for_nonexistent(self):
        """Test snap wrapper detection returns False for nonexistent files."""
        from app.common.dialogs.sandbox_browser import _is_snap_wrapper

        assert _is_snap_wrapper("/nonexistent/path/browser") is False

    def test_detect_browser_skips_snap_for_firejail(self, tmp_path):
        """Test browser detection skips snap browsers when for_firejail=True."""
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import detect_browser

        # Mock: firefox is a snap, chromium is real
        def mock_which(cmd):
            if cmd == "firefox":
                return "/usr/bin/firefox"
            elif cmd == "chromium":
                return "/usr/bin/chromium"
            return None

        def mock_is_snap(path):
            return "firefox" in path

        with patch("core.executable_lookup.find_executable", side_effect=mock_which):
            with patch.object(sandbox_browser, "is_snap_browser", side_effect=mock_is_snap):
                # Without firejail flag, should return firefox (first in list)
                assert detect_browser(for_firejail=False) == "firefox"
                # With firejail flag, should skip firefox and return chromium
                assert detect_browser(for_firejail=True) == "chromium"

    def test_a_snap_reached_through_a_link_is_not_offered_for_firejail(self, tmp_path):
        """/snap/bin/firefox is a link to the program snap, which is large (issue #207)."""
        from app.common.dialogs.sandbox_browser import detect_browser

        folder = tmp_path / "bin"
        folder.mkdir()
        snap = folder / "snap"
        snap.write_bytes(b"\0" * 20000)  # too large for the test of the wrapper script
        firefox = folder / "firefox"
        firefox.symlink_to("snap")
        chromium = folder / "chromium"
        chromium.write_bytes(b"\0" * 20000)

        only_firefox = {"firefox": str(firefox)}
        with patch("core.executable_lookup.find_executable", side_effect=only_firefox.get):
            assert detect_browser(for_firejail=True) is None
            assert detect_browser(for_firejail=False) == "firefox"

        both = {"firefox": str(firefox), "chromium": str(chromium)}
        with patch("core.executable_lookup.find_executable", side_effect=both.get):
            assert detect_browser(for_firejail=True) == "chromium"

    def test_get_sandbox_availability_all_available(self):
        """Test availability check with all methods available."""
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import get_sandbox_availability

        with patch.object(sandbox_browser, "HAS_WEBENGINE", True):
            with patch("platform.system", return_value="Linux"):
                with patch("core.executable_lookup.find_executable") as mock_which:
                    mock_which.side_effect = lambda x: f"/usr/bin/{x}" if x in ("firejail", "firefox") else None
                    # Mock snap wrapper detection to return False (not a snap)
                    with patch.object(sandbox_browser, "is_snap_browser", return_value=False):
                        result = get_sandbox_availability()

                        assert result["webengine"] is True
                        assert result["firejail"] is True
                        assert result["firejail_compatible"] is True
                        assert result["external_browser"] == "firefox"
                        assert result["firejail_browser"] == "firefox"
                        assert result["recommended"] == "embedded"

    def test_get_sandbox_availability_only_firejail(self):
        """Test availability check with only firejail+browser."""
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import get_sandbox_availability

        with patch.object(sandbox_browser, "HAS_WEBENGINE", False):
            with patch("platform.system", return_value="Linux"):
                with patch("core.executable_lookup.find_executable") as mock_which:
                    mock_which.side_effect = lambda x: f"/usr/bin/{x}" if x in ("firejail", "firefox") else None
                    # Mock snap wrapper detection to return False (not a snap)
                    with patch.object(sandbox_browser, "is_snap_browser", return_value=False):
                        result = get_sandbox_availability()

                        assert result["webengine"] is False
                        assert result["firejail"] is True
                        assert result["firejail_compatible"] is True
                        assert result["recommended"] == "firejail"

    def test_get_sandbox_availability_only_browser(self):
        """Test availability check with only external browser."""
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import get_sandbox_availability

        with patch.object(sandbox_browser, "HAS_WEBENGINE", False):
            with patch("platform.system", return_value="Linux"):
                with patch("core.executable_lookup.find_executable") as mock_which:
                    mock_which.side_effect = lambda x: "/usr/bin/firefox" if x == "firefox" else None

                    result = get_sandbox_availability()

                    assert result["webengine"] is False
                    assert result["firejail"] is False
                    assert result["external_browser"] == "firefox"
                    assert result["recommended"] == "external"

    def test_get_sandbox_availability_none(self):
        """Test availability check with nothing available."""
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import get_sandbox_availability

        with patch.object(sandbox_browser, "HAS_WEBENGINE", False):
            with patch("core.executable_lookup.find_executable", return_value=None):
                result = get_sandbox_availability()

                assert result["webengine"] is False
                assert result["firejail"] is False
                assert result["external_browser"] is None
                assert result["recommended"] == "none"


class TestProgramsStartedByFullPath:
    """A program is started with the path it was found at, or not at all."""

    def _open(self, settings, programs):
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import open_url_external_sandboxed

        with patch("platform.system", return_value="Linux"), \
                patch("core.executable_lookup.find_executable", side_effect=programs.get), \
                patch.object(sandbox_browser, "is_snap_browser", return_value=False), \
                patch("subprocess.Popen") as mock_popen, \
                patch("tempfile.mkdtemp", return_value="/tmp/forensic-sandbox-12345"):
            result = open_url_external_sandboxed("https://example.com", settings=settings)
        return result, mock_popen

    def test_a_browser_name_from_the_settings_is_looked_up(self):
        from app.common.dialogs.sandbox_browser import SandboxSettings

        result, mock_popen = self._open(
            SandboxSettings(external_browser="my-browser"), {"my-browser": "/opt/browser/my-browser"}
        )

        assert result is True
        assert mock_popen.call_args[0][0][0] == "/opt/browser/my-browser"

    def test_a_browser_from_the_settings_that_is_not_found_is_not_started(self):
        from app.common.dialogs.sandbox_browser import SandboxSettings

        result, mock_popen = self._open(SandboxSettings(external_browser="my-browser"), {})

        assert result is False
        mock_popen.assert_not_called()

    def test_a_relative_browser_path_from_the_settings_is_not_started(self, tmp_path, monkeypatch):
        """It would be read below the folder the application was started from."""
        from app.common.dialogs.sandbox_browser import SandboxSettings, open_url_external_sandboxed

        planted = tmp_path / "browser"
        planted.write_text("#!/bin/sh\nexit 0\n")
        planted.chmod(0o755)
        monkeypatch.chdir(tmp_path)
        # The profile folder of the started browser is made below the test folder
        monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

        with patch("platform.system", return_value="Windows"), patch("subprocess.Popen") as mock_popen:
            relative = open_url_external_sandboxed(
                "https://example.com", settings=SandboxSettings(external_browser="./browser")
            )
            absolute = open_url_external_sandboxed(
                "https://example.com", settings=SandboxSettings(external_browser=str(planted))
            )

        assert relative is False
        assert absolute is True
        mock_popen.assert_called_once()
        assert mock_popen.call_args[0][0][0] == str(planted)


class TestSandboxSettings:
    """Tests for SandboxSettings dataclass."""

    def test_default_settings(self):
        """Test default sandbox settings."""
        from app.common.dialogs.sandbox_browser import SandboxSettings

        settings = SandboxSettings()

        assert settings.javascript_enabled is False
        assert settings.external_browser == ""
        assert settings.firejail_net_none is False

    def test_the_record_of_an_opened_address_cannot_be_switched_off(self):
        """Issue #207: there is no setting that turns the record off."""
        from dataclasses import fields

        from app.common.dialogs.sandbox_browser import SandboxSettings

        assert "log_opens" not in {f.name for f in fields(SandboxSettings)}

    def test_custom_settings(self):
        """Test custom sandbox settings."""
        from app.common.dialogs.sandbox_browser import SandboxSettings

        settings = SandboxSettings(
            javascript_enabled=True,
            external_browser="brave-browser",
        )

        assert settings.javascript_enabled is True
        assert settings.external_browser == "brave-browser"


class TestExternalSandboxLauncher:
    """Tests for external browser sandbox launching."""

    def test_open_url_external_with_firejail(self):
        """Test launching URL with firejail on Linux."""
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import open_url_external_sandboxed, SandboxSettings

        with patch("platform.system", return_value="Linux"):
            with patch("core.executable_lookup.find_executable") as mock_which:
                mock_which.side_effect = lambda x: f"/usr/bin/{x}" if x in ("firejail", "google-chrome") else None
                # Mock snap wrapper detection to return False (not a snap)
                with patch.object(sandbox_browser, "is_snap_browser", return_value=False):
                    with patch("subprocess.Popen") as mock_popen:
                        with patch("tempfile.mkdtemp", return_value="/tmp/forensic-sandbox-12345"):
                            settings = SandboxSettings()
                            result = open_url_external_sandboxed(
                                "https://example.com",
                                settings=settings,
                            )

                            assert result is True
                            mock_popen.assert_called_once()
                            cmd = mock_popen.call_args[0][0]
                            # Both programs are started with their full path
                            assert cmd[0] == "/usr/bin/firejail"
                            assert "--noprofile" in cmd  # Uses noprofile to avoid restrictive defaults
                            assert "/usr/bin/google-chrome" in cmd
                            assert "google-chrome" not in cmd and "firejail" not in cmd
                            assert "--incognito" in cmd  # Chrome uses incognito
                            assert "--user-data-dir=/tmp/forensic-sandbox-12345" in cmd
                            assert "https://example.com" in cmd

    def test_open_url_external_with_firejail_net_none(self):
        """Test launching URL with firejail --net=none option."""
        from app.common.dialogs import sandbox_browser
        from app.common.dialogs.sandbox_browser import open_url_external_sandboxed, SandboxSettings

        with patch("platform.system", return_value="Linux"):
            with patch("core.executable_lookup.find_executable") as mock_which:
                mock_which.side_effect = lambda x: f"/usr/bin/{x}" if x in ("firejail", "google-chrome") else None
                # Mock snap wrapper detection to return False (not a snap)
                with patch.object(sandbox_browser, "is_snap_browser", return_value=False):
                    with patch("subprocess.Popen") as mock_popen:
                        with patch("tempfile.mkdtemp", return_value="/tmp/forensic-sandbox-12345"):
                            settings = SandboxSettings(firejail_net_none=True)
                            result = open_url_external_sandboxed(
                                "https://example.com",
                                settings=settings,
                            )

                            assert result is True
                            cmd = mock_popen.call_args[0][0]
                            assert "--net=none" in cmd

    def test_open_url_external_disposable_profile_firefox(self):
        """Test launching Firefox with disposable profile (no firejail)."""
        from app.common.dialogs.sandbox_browser import open_url_external_sandboxed, SandboxSettings

        with patch("platform.system", return_value="Windows"):  # No firejail on Windows
            with patch("core.executable_lookup.find_executable") as mock_which:
                mock_which.side_effect = lambda x: "/usr/bin/firefox" if x == "firefox" else None

                with patch("subprocess.Popen") as mock_popen:
                    with patch("tempfile.mkdtemp", return_value="/tmp/forensic-sandbox-12345"):
                        result = open_url_external_sandboxed("https://example.com")

                        assert result is True
                        cmd = mock_popen.call_args[0][0]
                        assert "firefox" in cmd[0]
                        assert "--private-window" in cmd
                        assert "--profile" in cmd
                        assert "/tmp/forensic-sandbox-12345" in cmd

    def test_open_url_external_disposable_profile_chrome(self):
        """Test launching Chrome with disposable profile (no firejail)."""
        from app.common.dialogs.sandbox_browser import open_url_external_sandboxed, SandboxSettings

        with patch("platform.system", return_value="Windows"):
            with patch("core.executable_lookup.find_executable") as mock_which:
                mock_which.side_effect = lambda x: "/usr/bin/google-chrome" if x == "google-chrome" else None

                with patch("subprocess.Popen") as mock_popen:
                    with patch("tempfile.mkdtemp", return_value="/tmp/forensic-sandbox-12345"):
                        result = open_url_external_sandboxed("https://example.com")

                        assert result is True
                        cmd = mock_popen.call_args[0][0]
                        assert "google-chrome" in cmd[0]
                        assert "--incognito" in cmd
                        assert "--user-data-dir=/tmp/forensic-sandbox-12345" in cmd

    def test_open_url_external_no_browser_fails(self):
        """Test external launch fails gracefully when no browser available."""
        from app.common.dialogs.sandbox_browser import open_url_external_sandboxed

        with patch("core.executable_lookup.find_executable", return_value=None):
            result = open_url_external_sandboxed("https://example.com")
            assert result is False


class TestAppSettingsWithoutSandbox:
    """The sandbox settings of the config are gone (issue #207): they were never used."""

    def test_app_settings_have_no_sandbox_settings(self):
        from app.config import settings as config_settings
        from app.config.settings import AppSettings

        assert not hasattr(AppSettings(), "sandbox")
        assert not hasattr(config_settings, "SandboxSettings")

    def test_a_config_with_sandbox_settings_loads_and_is_saved_without_them(self, tmp_path):
        import json
        from app.config.settings import AppSettings

        old_config = {
            "general": {"thumbnail_size": 200},
            "sandbox": {
                "external_browser": "brave-browser",
                "javascript_enabled": True,
                "log_opens": False,
                "prefer_external": True,
            },
        }
        settings_file = tmp_path / "settings.json"
        settings_file.write_text(json.dumps(old_config))

        loaded = AppSettings.load(settings_file)
        assert loaded.general.thumbnail_size == 200

        saved_file = tmp_path / "saved.json"
        loaded.save(saved_file)
        assert "sandbox" not in json.loads(saved_file.read_text())

    def test_the_defaults_have_no_sandbox_settings(self):
        import json

        defaults = Path(__file__).resolve().parents[2] / "config" / "settings.defaults.json"
        assert "sandbox" not in json.loads(defaults.read_text(encoding="utf-8"))


class TestDialogsExports:
    """Tests for proper exports from dialogs package."""

    def test_sandbox_browser_exported(self):
        """Test sandbox browser components are exported."""
        from app.common.dialogs import (
            SandboxBrowserDialog,
            open_url_external_sandboxed,
            get_sandbox_availability,
            has_firejail,
            detect_browser,
        )

        # Just verify imports work
        assert callable(open_url_external_sandboxed)
        assert callable(get_sandbox_availability)
        assert callable(has_firejail)
        assert callable(detect_browser)


# GUI tests for SandboxBrowserDialog would require pytest-qt and QtWebEngine
# Marked as gui tests for separate test run
@pytest.mark.gui_offscreen
class TestSandboxBrowserDialogGUI:
    """GUI tests for SandboxBrowserDialog."""

    def test_dialog_creation(self, qtbot):
        """Test SandboxBrowserDialog can be created."""
        pytest.importorskip("PySide6.QtWebEngineWidgets")

        from app.common.dialogs import SandboxBrowserDialog

        dialog = SandboxBrowserDialog("https://example.com")
        qtbot.addWidget(dialog)

        assert dialog.windowTitle().startswith("🔒 Sandbox")
        assert dialog.url == "https://example.com"

    def test_dialog_security_settings(self, qtbot):
        """Test dialog applies security settings."""
        pytest.importorskip("PySide6.QtWebEngineWidgets")

        from app.common.dialogs import SandboxBrowserDialog
        from app.common.dialogs.sandbox_browser import SandboxSettings
        from PySide6.QtWebEngineCore import QWebEngineSettings

        settings = SandboxSettings(javascript_enabled=False)
        dialog = SandboxBrowserDialog("https://example.com", settings=settings)
        qtbot.addWidget(dialog)

        # Check JavaScript is disabled
        js_enabled = dialog.page.settings().testAttribute(
            QWebEngineSettings.WebAttribute.JavascriptEnabled
        )
        assert js_enabled is False

    def test_dialog_javascript_toggle(self, qtbot):
        """Test JavaScript can be toggled."""
        pytest.importorskip("PySide6.QtWebEngineWidgets")

        from app.common.dialogs import SandboxBrowserDialog
        from PySide6.QtWebEngineCore import QWebEngineSettings

        dialog = SandboxBrowserDialog("https://example.com")
        qtbot.addWidget(dialog)

        # Initially disabled
        assert dialog.js_checkbox.isChecked() is False

        # Toggle on
        dialog.js_checkbox.setChecked(True)
        js_enabled = dialog.page.settings().testAttribute(
            QWebEngineSettings.WebAttribute.JavascriptEnabled
        )
        assert js_enabled is True
