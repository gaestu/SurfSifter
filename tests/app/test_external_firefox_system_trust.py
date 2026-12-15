"""Firefox as external browser gets the CA store of the system (issue #184).

Firefox on Linux trusts only the CAs it brings along, and the profile made
for one window has no certificate added by hand. Before Firefox starts, the
profile gets an NSS database with the module ``p11-kit-trust`` registered in
it. A Firefox that runs as a snap sees neither of the two, so nothing is
prepared for it and one log line says so. A Chromium browser is started as
before, and no browser is ever started with an option that switches
certificate errors off.

No program is started: ``subprocess.run`` and ``subprocess.Popen`` are
replaced, and so are the lookups of the programs.
"""
from __future__ import annotations

import logging
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import List, Optional

import pytest

from app.common.dialogs import sandbox_browser
from app.common.dialogs.sandbox_browser import (
    P11_KIT_TRUST_PATHS,
    SandboxSettings,
    add_system_trust_to_firefox_profile,
    start_browser_in_firejail,
    start_external_browser,
)

LOGGER_NAME = "surfsifter.app.common.dialogs.sandbox_browser"
ADDRESS = "https://example.com/page"
FIREFOX = "/usr/bin/firefox"
CHROMIUM = "/usr/bin/chromium"
FIREJAIL = "/usr/bin/firejail"
CERTUTIL = "/usr/bin/certutil"
MODUTIL = "/usr/bin/modutil"
MODULE = "/usr/lib/x86_64-linux-gnu/pkcs11/p11-kit-trust.so"
ONLY_MOZILLA = "Firefox trusts only the Mozilla CAs in this window"


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


class System:
    """A system with the given programs and module; records every program that is run or started."""

    def __init__(
        self,
        monkeypatch,
        tmp_path: Path,
        *,
        programs: dict,
        module: Optional[str] = MODULE,
        system: str = "Linux",
        snap: bool = False,
        exit_codes: Optional[dict] = None,
        raises: Optional[dict] = None,
    ):
        self.profile = str(tmp_path / "profile")
        self.calls: List[List[str]] = []  # every command, in the order of the calls
        self.run_options: List[dict] = []
        exit_codes = exit_codes or {}
        raises = raises or {}

        def _run(command, **options):
            self.calls.append(list(command))
            self.run_options.append(options)
            if command[0] in raises:
                raise raises[command[0]]
            return SimpleNamespace(returncode=exit_codes.get(command[0], 0), stdout="", stderr="it failed")

        def _popen(command, **_options):
            self.calls.append(list(command))
            # A browser that has ended: its profile folder is removed
            return SimpleNamespace(wait=lambda: 0)

        monkeypatch.setattr(sandbox_browser.platform, "system", lambda: system)
        monkeypatch.setattr(sandbox_browser.executable_lookup, "find_executable", lambda name: programs.get(name))
        monkeypatch.setattr(sandbox_browser, "find_tool", lambda name: programs.get(name))
        monkeypatch.setattr(sandbox_browser, "find_p11_kit_trust", lambda: module)
        monkeypatch.setattr(sandbox_browser, "_is_snap_wrapper", lambda _path: False)
        # Whether Firefox is a snap is the word of the test, not of this machine
        monkeypatch.setattr(sandbox_browser, "is_snap_browser", lambda _path: snap)
        monkeypatch.setattr(sandbox_browser.subprocess, "run", _run)
        monkeypatch.setattr(sandbox_browser.subprocess, "Popen", _popen)
        monkeypatch.setattr(sandbox_browser.tempfile, "mkdtemp", lambda prefix="": self.profile)

    @property
    def programs_called(self) -> List[str]:
        return [command[0] for command in self.calls]


ALL = {"firefox": FIREFOX, "certutil": CERTUTIL, "modutil": MODUTIL, "firejail": FIREJAIL}


def _only_mozilla_lines(caplog) -> List[str]:
    return [r.getMessage() for r in caplog.records if ONLY_MOZILLA in r.getMessage()]


# ---------------------------------------------------------------- the profile gets the module
@pytest.mark.parametrize("with_firejail", [False, True], ids=["temporary profile only", "inside Firejail"])
def test_the_firefox_profile_gets_the_trust_module_before_firefox_starts(
    monkeypatch, tmp_path, caplog, with_firejail
):
    system = System(monkeypatch, tmp_path, programs=ALL)

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        if with_firejail:
            started = start_browser_in_firejail(ADDRESS, FIREJAIL, SandboxSettings(external_browser="firefox"))
        else:
            started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    database = f"sql:{system.profile}"
    assert system.calls[0] == [CERTUTIL, "-N", "-d", database, "--empty-password"]
    assert system.calls[1] == [
        MODUTIL, "-dbdir", database, "-add", "p11-kit-trust", "-libfile", MODULE, "-force",
    ]
    # Firefox is the third program, with the profile the two tools worked on
    assert len(system.calls) == 3
    browser_command = system.calls[2]
    assert browser_command[0] == (FIREJAIL if with_firejail else FIREFOX)
    assert FIREFOX in browser_command
    assert browser_command[browser_command.index("--profile") + 1] == system.profile
    assert browser_command[-1] == ADDRESS
    # Both tools run with a time limit, without input and with the cleaned environment
    for options in system.run_options:
        assert options["timeout"] == sandbox_browser.NSS_TOOL_TIMEOUT_SECONDS
        assert options["stdin"] is subprocess.DEVNULL
        assert options["env"] == sandbox_browser.clean_subprocess_env()
    assert _only_mozilla_lines(caplog) == []
    # One line says so, with the two command lines as they were run
    [line] = [r.getMessage() for r in caplog.records if "trusts the CA store of the system" in r.getMessage()]
    assert f"{CERTUTIL} -N -d {database} --empty-password" in line
    assert f"{MODUTIL} -dbdir {database} -add p11-kit-trust -libfile {MODULE} -force" in line


# ---------------------------------------------------------------- Firefox as a snap
def test_for_a_firefox_that_is_a_snap_nothing_is_prepared_and_one_log_line_says_so(monkeypatch, tmp_path, caplog):
    """A snap has its own /tmp and /usr: it sees neither the database nor the module."""
    system = System(monkeypatch, tmp_path, programs=ALL, snap=True)

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    assert system.programs_called == [FIREFOX], "neither certutil nor modutil is run for a snap"
    [line] = _only_mozilla_lines(caplog)
    assert f"{FIREFOX} is a snap" in line
    assert "not as a snap" in line
    assert "libnss3-tools" not in line, "the tools are not what is missing"
    assert not any("trusts the CA store of the system" in r.getMessage() for r in caplog.records)


def test_a_snap_is_known_by_the_wrapper_script_and_by_where_its_path_leads(tmp_path):
    wrapper = tmp_path / "firefox"
    wrapper.write_text("#!/bin/sh\nexec /snap/bin/firefox \"$@\"\n")
    # As on Ubuntu: /snap/bin/firefox -> /usr/bin/snap -> /usr/lib/snapd/snapd
    daemon = tmp_path / "program-of-snap"
    daemon.write_bytes(b"\x7fELF" + b"\0" * 20000)
    snap_program = tmp_path / "snap"
    snap_program.symlink_to(daemon)
    link = tmp_path / "firefox-link"
    link.symlink_to(snap_program)
    binary = tmp_path / "firefox-esr"
    binary.write_bytes(b"\x7fELF" + b"\0" * 20000)

    assert sandbox_browser.is_snap_browser(str(wrapper)) is True
    assert sandbox_browser.is_snap_browser(str(link)) is True, "as /snap/bin/firefox, a link to the program snap"
    assert sandbox_browser.is_snap_browser("/snap/bin/firefox") is True, "a path below /snap/, there or not"
    assert sandbox_browser.is_snap_browser(str(binary)) is False
    assert sandbox_browser.is_snap_browser(str(tmp_path / "not-there")) is False
    assert sandbox_browser.is_snap_browser("") is False


# ---------------------------------------------------------------- Firefox starts anyway
@pytest.mark.parametrize(
    "missing, named",
    [("certutil", "certutil not found"), ("modutil", "modutil not found")],
)
def test_a_missing_tool_starts_firefox_as_before_with_one_log_line(monkeypatch, tmp_path, caplog, missing, named):
    programs = {name: path for name, path in ALL.items() if name != missing}
    system = System(monkeypatch, tmp_path, programs=programs)

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    assert system.programs_called == [FIREFOX], "nothing but Firefox is run when a tool is missing"
    [line] = _only_mozilla_lines(caplog)
    assert named in line
    assert "libnss3-tools" in line and "nss-tools" in line and "p11-kit-modules" in line


def test_a_missing_module_starts_firefox_as_before_with_one_log_line(monkeypatch, tmp_path, caplog):
    system = System(monkeypatch, tmp_path, programs=ALL, module=None)

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    assert system.programs_called == [FIREFOX]
    [line] = _only_mozilla_lines(caplog)
    assert "p11-kit-trust.so not found" in line
    assert "p11-kit-modules" in line


def test_certutil_that_fails_runs_no_modutil_and_firefox_still_starts(monkeypatch, tmp_path, caplog):
    system = System(monkeypatch, tmp_path, programs=ALL, exit_codes={CERTUTIL: 255})

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    assert system.programs_called == [CERTUTIL, FIREFOX]
    [line] = _only_mozilla_lines(caplog)
    assert "certutil ended with exit code 255 (it failed)" in line


def test_modutil_that_fails_still_starts_firefox(monkeypatch, tmp_path, caplog):
    system = System(monkeypatch, tmp_path, programs=ALL, exit_codes={MODUTIL: 1})

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    assert system.programs_called == [CERTUTIL, MODUTIL, FIREFOX]
    [line] = _only_mozilla_lines(caplog)
    assert "modutil ended with exit code 1" in line


@pytest.mark.parametrize(
    "error, named",
    [
        (subprocess.TimeoutExpired(cmd="certutil", timeout=20), "certutil did not end within 20 seconds"),
        (PermissionError("not allowed"), "certutil could not be started (not allowed)"),
    ],
    ids=["takes too long", "cannot be started"],
)
def test_a_tool_that_does_not_run_still_starts_firefox(monkeypatch, tmp_path, caplog, error, named):
    system = System(monkeypatch, tmp_path, programs=ALL, raises={CERTUTIL: error})

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    assert system.programs_called == [CERTUTIL, FIREFOX]
    [line] = _only_mozilla_lines(caplog)
    assert named in line


def test_on_a_system_that_is_not_linux_nothing_is_run_and_nothing_is_logged(monkeypatch, tmp_path, caplog):
    """The module paths are Linux paths, and certutil on Windows is another program."""
    system = System(monkeypatch, tmp_path, programs=ALL, system="Windows")

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        assert add_system_trust_to_firefox_profile(system.profile) is False
        started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started is not None
    assert system.programs_called == [FIREFOX]
    assert _only_mozilla_lines(caplog) == []


# ---------------------------------------------------------------- Chromium
@pytest.mark.parametrize("with_firejail", [False, True], ids=["temporary profile only", "inside Firejail"])
def test_a_chromium_browser_is_started_without_the_two_tools(monkeypatch, tmp_path, caplog, with_firejail):
    programs = dict(ALL, chromium=CHROMIUM)
    system = System(monkeypatch, tmp_path, programs=programs)

    with caplog.at_level(logging.INFO, logger=LOGGER_NAME):
        if with_firejail:
            started = start_browser_in_firejail(ADDRESS, FIREJAIL, SandboxSettings(external_browser="chromium"))
        else:
            started = start_external_browser(ADDRESS, SandboxSettings(external_browser="chromium"))

    assert started is not None
    assert len(system.calls) == 1
    assert CERTUTIL not in system.programs_called and MODUTIL not in system.programs_called
    assert f"--user-data-dir={system.profile}" in system.calls[0]
    assert _only_mozilla_lines(caplog) == []


# ---------------------------------------------------------------- no override of certificate errors
# Options with which a browser accepts a certificate that is not trusted
FORBIDDEN_OPTIONS = (
    "ignore-certificate-errors",
    "ignore-certificate-errors-spki-list",
    "allow-insecure-localhost",
    "ignore-urlfetcher-cert-requests",
    "insecure",
)


@pytest.mark.parametrize("browser", ["firefox", "chromium"])
@pytest.mark.parametrize("with_firejail", [False, True], ids=["temporary profile only", "inside Firejail"])
def test_no_command_line_switches_certificate_errors_off(monkeypatch, tmp_path, browser, with_firejail):
    system = System(monkeypatch, tmp_path, programs=dict(ALL, chromium=CHROMIUM))
    settings = SandboxSettings(external_browser=browser)

    if with_firejail:
        assert start_browser_in_firejail(ADDRESS, FIREJAIL, settings) is not None
    else:
        assert start_external_browser(ADDRESS, settings) is not None

    for command in system.calls:
        for argument in command[:-1] if command[-1] == ADDRESS else command:
            name = argument.lstrip("-").split("=", 1)[0].lower()
            assert name not in FORBIDDEN_OPTIONS, f"{argument} in {command}"
            assert "certificate-error" not in argument.lower(), f"{argument} in {command}"


def test_no_source_file_names_an_option_that_ignores_certificate_errors():
    """Such an option would hide every error of the session, and nothing would be recorded."""
    source = Path(sandbox_browser.__file__).resolve().parents[3]
    assert (source / "app").is_dir() and (source / "core").is_dir()
    found = [
        str(path.relative_to(source))
        for path in sorted(source.rglob("*.py"))
        if "ignore-certificate-errors" in path.read_text(encoding="utf-8", errors="replace")
    ]
    assert found == []


# ---------------------------------------------------------------- the module file
def test_the_module_is_looked_for_in_the_usual_places_in_their_order(monkeypatch):
    assert P11_KIT_TRUST_PATHS == (
        "/usr/lib/x86_64-linux-gnu/pkcs11/p11-kit-trust.so",
        "/usr/lib/aarch64-linux-gnu/pkcs11/p11-kit-trust.so",
        "/usr/lib64/pkcs11/p11-kit-trust.so",
        "/usr/lib/pkcs11/p11-kit-trust.so",
    )
    there = {P11_KIT_TRUST_PATHS[2], P11_KIT_TRUST_PATHS[3]}
    monkeypatch.setattr(sandbox_browser.Path, "is_file", lambda self: str(self) in there)

    assert sandbox_browser.find_p11_kit_trust() == P11_KIT_TRUST_PATHS[2]

    there.clear()
    assert sandbox_browser.find_p11_kit_trust() is None


# ---------------------------------------------------------------- the outcome for the record of the start
def test_the_start_holds_what_the_trust_step_did_when_it_was_done(monkeypatch, tmp_path):
    """Issue #207: the record of the start says done, with the two command lines."""
    system = System(monkeypatch, tmp_path, programs=ALL)

    started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    database = f"sql:{system.profile}"
    assert started.firefox_system_trust == (
        f"done; run: {CERTUTIL} -N -d {database} --empty-password; "
        f"{MODUTIL} -dbdir {database} -add p11-kit-trust -libfile {MODULE} -force"
    )
    assert started.profile_folder == system.profile


@pytest.mark.parametrize(
    "kwargs, programs, expected",
    [
        ({}, {k: v for k, v in ALL.items() if k != "certutil"}, "not done: certutil not found"),
        ({"module": None}, ALL, "not done: p11-kit-trust.so not found"),
        ({"exit_codes": {MODUTIL: 1}}, ALL, "not done: modutil ended with exit code 1 (it failed)"),
        ({"system": "Windows"}, ALL, "not done: the system is not Linux"),
    ],
    ids=["tool missing", "module missing", "tool failed", "not Linux"],
)
def test_the_start_holds_why_the_trust_step_was_not_done(monkeypatch, tmp_path, kwargs, programs, expected):
    System(monkeypatch, tmp_path, programs=programs, **kwargs)

    started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started.firefox_system_trust == expected


def test_the_start_of_a_snap_firefox_holds_that_it_is_a_snap(monkeypatch, tmp_path):
    System(monkeypatch, tmp_path, programs=ALL, snap=True)

    started = start_external_browser(ADDRESS, SandboxSettings(external_browser="firefox"))

    assert started.firefox_system_trust.startswith(f"not done: {FIREFOX} is a snap")


def test_the_start_of_a_chromium_browser_holds_no_trust_step(monkeypatch, tmp_path):
    System(monkeypatch, tmp_path, programs=dict(ALL, chromium=CHROMIUM))

    started = start_external_browser(ADDRESS, SandboxSettings(external_browser="chromium"))

    assert started.firefox_system_trust is None
