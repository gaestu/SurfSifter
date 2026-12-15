"""
Sandbox browser dialog for safely viewing URLs from evidence.

This module provides a safe way to open URLs found in forensic evidence:
1. QtWebEngine-based in-app viewer with restricted settings (all platforms)
2. Firejail external browser launcher (Linux, enhanced isolation)

Usage:
    from app.common.dialogs import SandboxBrowserDialog

    # In-app viewer
    dialog = SandboxBrowserDialog(url, parent)
    dialog.exec()

An address of a case is opened through ``app.common.sandbox_helpers``,
which records each opened address.

Initial implementation.
"""
from __future__ import annotations

import atexit
import functools
import os
import platform
import shlex
import shutil
import subprocess
import tempfile
import threading
import time
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional, List

from app.common.certificate_mark import (
    CERTIFICATE_NOT_VERIFIED,
    CERTIFICATE_NOT_VERIFIED_SENTENCE,
)
from app.common.screen_fit import limit_to_screen
from app.common.web_links import NOT_A_WEB_ADDRESS, web_url
from core import executable_lookup
from core.audit_logging import open_case_logger
from core.subprocess_env import clean_subprocess_env
from core.tool_registry import find_tool
import shiboken6
from PySide6.QtCore import QCoreApplication, QCryptographicHash, QEvent, Qt, QTimer, QUrl, Signal
from PySide6.QtNetwork import QSslConfiguration
from PySide6.QtWidgets import (
    QDialog,
    QVBoxLayout,
    QHBoxLayout,
    QPushButton,
    QToolBar,
    QLineEdit,
    QMessageBox,
    QCheckBox,
    QWidget,
)
from app.common.gui_text import (
    PlainLabel,
    PlainMessageBox,
    RichLabel,
    markup,
    plain_text,
    shown_text,
)
from core.logging import get_logger

logger = get_logger(__name__)

# Check for QtWebEngine availability
try:
    from PySide6.QtWebEngineWidgets import QWebEngineView
    from PySide6.QtWebEngineCore import (
        QWebEngineProfile,
        QWebEngineProfileBuilder,
        QWebEnginePage,
        QWebEngineSettings,
        QWebEngineUrlRequestInfo,
        QWebEngineUrlRequestInterceptor,
    )
    HAS_WEBENGINE = True
except ImportError:
    HAS_WEBENGINE = False
    logger.warning("QtWebEngine not available - embedded sandbox browser disabled")


@dataclass
class SandboxSettings:
    """How a viewer or an external browser is started.

    Not a setting of the user (there is none for the sandbox): the code
    and the tests choose the values. Every opened address is recorded.
    """

    # JavaScript enabled when the viewer opens (its toggle changes it)
    javascript_enabled: bool = False

    # External browser command (auto-detected if empty)
    external_browser: str = ""

    # Firejail options
    firejail_net_none: bool = False  # Block network (for offline analysis of cached content)


def _is_snap_wrapper(browser_path: str) -> bool:
    """
    Check if a browser executable is a snap wrapper.

    On Ubuntu, /usr/bin/firefox may be a wrapper script that requires snap.
    Firejail doesn't work with snap applications.

    Args:
        browser_path: Path to browser executable

    Returns:
        True if the browser is a snap wrapper, False otherwise.
    """
    if not browser_path:
        return False

    try:
        path = Path(browser_path)
        if not path.exists():
            return False

        # Check if it's a small script (snap wrappers are tiny)
        if path.stat().st_size > 10000:
            return False  # Real binary, not a wrapper

        # Read the file and check for snap indicators
        try:
            content = path.read_text(encoding="utf-8", errors="ignore")
            snap_indicators = [
                "snap install",
                "requires the",
                "snap to be installed",
                "/snap/",
            ]
            return any(indicator in content for indicator in snap_indicators)
        except (PermissionError, IsADirectoryError):
            return False

    except Exception:
        return False


def detect_browser(for_firejail: bool = False) -> Optional[str]:
    """
    Detect available browser on the system.

    Args:
        for_firejail: If True, skip snap-wrapped browsers (incompatible with firejail)

    Returns:
        Browser executable name or None if not found.
    """
    # Preference order for firejail: non-snap browsers first
    # Chromium-based browsers are usually not snaps on Ubuntu
    if for_firejail:
        candidates = [
            "chromium",
            "chromium-browser",
            "google-chrome",
            "google-chrome-stable",
            "brave-browser",
            "firefox-esr",  # ESR is often a .deb, not snap
            "firefox",  # Check last, often a snap on Ubuntu
            "microsoft-edge",
        ]
    else:
        # General detection: Firefox first (better privacy)
        candidates = [
            "firefox",
            "firefox-esr",
            "chromium",
            "chromium-browser",
            "google-chrome",
            "google-chrome-stable",
            "brave-browser",
            "microsoft-edge",
        ]

    for browser in candidates:
        browser_path = executable_lookup.find_executable(browser)
        if browser_path:
            # For firejail, skip a snap: the wrapper script, or a link that
            # leads to the program snap (/snap/bin/firefox)
            if for_firejail and is_snap_browser(browser_path):
                logger.debug("Skipping snap-wrapped browser for firejail: %s", browser)
                continue
            return browser

    return None


def find_firejail() -> Optional[str]:
    """Return the full path of firejail, or None (always None if not Linux).

    firejail is found as the Tools tab of Preferences shows it: its custom
    path there if that is an absolute path that exists, else on PATH.
    """
    if platform.system() != "Linux":
        return None
    return find_tool("firejail")


def has_firejail() -> bool:
    """Check if firejail is available (Linux only), as ``find_firejail`` finds it."""
    return find_firejail() is not None


# The two methods of a start of the external browser, as the audit entry
# names them
FIREJAIL = "firejail"
DISPOSABLE_PROFILE = "disposable-profile"


@dataclass(frozen=True)
class ExternalStart:
    """What a start of the external browser started."""

    method: str  # FIREJAIL or DISPOSABLE_PROFILE
    browser: str  # the browser as named in the settings or detected
    browser_path: str
    firejail_path: Optional[str]  # the firejail program started, None without firejail
    # The temporary profile folder of the browser; removed when the browser ends
    profile_folder: str = ""
    # What the Firefox trust step did (FirefoxSystemTrust.text()); None for
    # a browser that is not Firefox
    firefox_system_trust: Optional[str] = None


def firejail_for_external_start(settings: Optional[SandboxSettings] = None) -> Optional[str]:
    """Return the firejail that ``start_external_browser`` starts with these settings, or None.

    None when an external browser is set in the settings, when the system
    is not Linux and when firejail is not found: the browser is then started
    with a temporary profile and without firejail. The decision of a start
    and the tooltip of Open External both come from here.
    """
    if settings is None:
        settings = SandboxSettings()
    if settings.external_browser:
        return None
    return find_firejail()


def external_method_text(firejail: bool) -> str:
    """The method of a start of the external browser, in the words of the GUI."""
    if firejail:
        return "inside Firejail with a temporary profile"
    return "with only a temporary profile"


def has_firejail_compatible_browser() -> bool:
    """Check if firejail is available AND a compatible (non-snap) browser exists."""
    if not has_firejail():
        return False
    return detect_browser(for_firejail=True) is not None


# Where the PKCS#11 module that holds the CA store of the system is looked
# for (Debian/Ubuntu: package p11-kit-modules; Fedora: p11-kit-trust)
P11_KIT_TRUST_PATHS = (
    "/usr/lib/x86_64-linux-gnu/pkcs11/p11-kit-trust.so",
    "/usr/lib/aarch64-linux-gnu/pkcs11/p11-kit-trust.so",
    "/usr/lib64/pkcs11/p11-kit-trust.so",
    "/usr/lib/pkcs11/p11-kit-trust.so",
)

# The name the module gets in the NSS database of the Firefox profile
P11_KIT_TRUST_MODULE_NAME = "p11-kit-trust"

# How long certutil and modutil may take on the new profile
NSS_TOOL_TIMEOUT_SECONDS = 20

_FIREFOX_SYSTEM_TRUST_NEEDS = (
    "Needed: certutil and modutil (Debian/Ubuntu: libnss3-tools, Fedora: nss-tools) "
    "and p11-kit-trust.so (Debian/Ubuntu: p11-kit-modules, Fedora: p11-kit-trust)."
)
# How many links are followed from the path of a browser to see whether it is a snap
_SNAP_LINKS_FOLLOWED = 10
_FIREFOX_NOT_AS_SNAP = (
    "Needed: a Firefox that is installed as a package of the distribution, not as a snap."
)


def is_snap_browser(browser_path: str) -> bool:
    """Whether the browser at this path runs as a snap.

    True for the wrapper script of Ubuntu (``_is_snap_wrapper``) and for a
    path that lies below ``/snap/`` or leads, link by link, there or to the
    program ``snap`` (``/snap/bin/firefox`` is a link to ``/usr/bin/snap``,
    which may itself be a link to ``snapd``). A snap has a ``/tmp`` and a
    ``/usr`` of its own: it sees neither a profile folder prepared for it
    in the temporary folder of the system nor a library of the system.
    """
    if not browser_path:
        return False
    if _is_snap_wrapper(browser_path):
        return True
    path = os.path.abspath(browser_path)
    for _ in range(_SNAP_LINKS_FOLLOWED):
        if path.startswith("/snap/") or os.path.basename(path) in ("snap", "snapd"):
            return True
        try:
            if not os.path.islink(path):
                return False
            target = os.readlink(path)
        except OSError:
            return False
        path = os.path.normpath(os.path.join(os.path.dirname(path), target))
    return False


def find_p11_kit_trust() -> Optional[str]:
    """Return the path of ``p11-kit-trust.so``, or None if it is in none of the usual places."""
    for path in P11_KIT_TRUST_PATHS:
        if Path(path).is_file():
            return path
    return None


def _run_nss_tool(command: List[str]) -> Optional[str]:
    """Run certutil or modutil. Returns None if it ended with 0, else what went wrong."""
    program = Path(command[0]).name
    try:
        result = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=NSS_TOOL_TIMEOUT_SECONDS,
            check=False,
            env=clean_subprocess_env(),
        )
    except subprocess.TimeoutExpired:
        return f"{program} did not end within {NSS_TOOL_TIMEOUT_SECONDS:d} seconds"
    except OSError as exc:
        return f"{program} could not be started ({exc})"
    if result.returncode != 0:
        output = (result.stderr or result.stdout or "").strip()
        return f"{program} ended with exit code {result.returncode:d} ({output})"
    return None


@dataclass(frozen=True)
class FirefoxSystemTrust:
    """What the trust step did for the profile of one Firefox start."""

    done: bool
    # The two command lines that were run, when done
    commands: tuple = ()
    # Why it was not done
    problem: str = ""

    def text(self) -> str:
        """For the record of the start: ``done; run: <line>; <line>`` or ``not done: <reason>``."""
        if self.done:
            return "done; run: " + "; ".join(self.commands)
        return f"not done: {self.problem}"


def add_system_trust_to_firefox_profile(
    profile_folder: str,
    firefox_path: Optional[str] = None,
) -> bool:
    """
    Make a new Firefox profile trust the CA store of the system (Linux).

    Firefox on Linux trusts only the CAs it brings along, and a profile made
    for one window has no certificate added by hand. The profile gets an NSS
    database (``certutil -N``) with the module ``p11-kit-trust`` registered in
    it (``modutil -add``), through which NSS reads the CAs of the system. So
    a CA installed in the system, as the one of a proxy with SSL inspection,
    is trusted in this window. No certificate error is switched off by it.

    ``firefox_path`` is the Firefox that will be started with the profile. A
    Firefox that runs as a snap sees neither the database written here nor
    the module of the system, so nothing is written for it.

    Returns True if the profile has the module. If Firefox is a snap, a tool
    or the module is not found or a call fails, one log line says so and
    what is needed, and False is returned: Firefox then starts with the
    profile as it is. On a system that is not Linux nothing is done and
    nothing is logged.
    """
    return _add_system_trust_to_firefox_profile(profile_folder, firefox_path).done


def _add_system_trust_to_firefox_profile(
    profile_folder: str,
    firefox_path: Optional[str] = None,
) -> FirefoxSystemTrust:
    """``add_system_trust_to_firefox_profile``, returning what was done."""
    if platform.system() != "Linux":
        return FirefoxSystemTrust(done=False, problem="the system is not Linux")

    needed = _FIREFOX_SYSTEM_TRUST_NEEDS
    commands: List[List[str]] = []
    if firefox_path and is_snap_browser(firefox_path):
        problem: Optional[str] = (
            f"{firefox_path} is a snap, which sees neither the profile folder "
            "prepared for it nor the trust module of the system"
        )
        needed = _FIREFOX_NOT_AS_SNAP
    else:
        certutil = find_tool("certutil")
        modutil = find_tool("modutil")
        module = find_p11_kit_trust()
        if certutil is None:
            problem = "certutil not found"
        elif modutil is None:
            problem = "modutil not found"
        elif module is None:
            problem = "p11-kit-trust.so not found"
        else:
            database = f"sql:{profile_folder}"
            commands = [
                [certutil, "-N", "-d", database, "--empty-password"],
                [
                    modutil, "-dbdir", database,
                    "-add", P11_KIT_TRUST_MODULE_NAME,
                    "-libfile", module,
                    "-force",
                ],
            ]
            problem = _run_nss_tool(commands[0])
            if problem is None:
                problem = _run_nss_tool(commands[1])

    if problem is not None:
        logger.warning(
            "Firefox trusts only the Mozilla CAs in this window, not the CA store of the system: %s. %s",
            problem,
            needed,
        )
        return FirefoxSystemTrust(done=False, problem=problem)

    # The two command lines are in the log as they were run
    lines = (shlex.join(commands[0]), shlex.join(commands[1]))
    logger.info(
        "Firefox profile %s trusts the CA store of the system; run: %s; %s",
        profile_folder, lines[0], lines[1],
    )
    return FirefoxSystemTrust(done=True, commands=lines)


def open_url_external_sandboxed(
    url: str,
    settings: Optional[SandboxSettings] = None,
) -> bool:
    """
    Open URL in external browser with sandbox isolation.

    As ``start_external_browser``: inside firejail when
    ``firejail_for_external_start`` returns a firejail, otherwise with
    only a temporary browser profile. Writes no record of the start: a
    caller that opens an address of a case records it from the
    ``ExternalStart`` that ``start_external_browser`` returns.

    Args:
        url: URL to open
        settings: Sandbox settings (uses defaults if None)

    Returns:
        True if browser was launched, False on error.
    """
    return start_external_browser(url, settings) is not None


def start_external_browser(
    url: str,
    settings: Optional[SandboxSettings] = None,
) -> Optional[ExternalStart]:
    """
    Start the external browser for a URL, with the method of
    ``firejail_for_external_start``.

    Args:
        url: URL to open
        settings: Sandbox settings (uses defaults if None)

    Returns:
        What was started, or None if nothing was started.
    """
    if settings is None:
        settings = SandboxSettings()
    return _start_browser(url, settings, firejail_for_external_start(settings))


def start_browser_in_firejail(
    url: str,
    firejail_path: str,
    settings: Optional[SandboxSettings] = None,
) -> Optional[ExternalStart]:
    """
    Start the external browser for a URL inside the firejail at ``firejail_path``.

    The command begins with ``firejail_path``; firejail is not looked up
    again. If the browser cannot be started so, nothing is started.

    Args:
        url: URL to open
        firejail_path: Full path of the firejail program to start
        settings: Sandbox settings (uses defaults if None)

    Returns:
        What was started, or None if nothing was started.
    """
    if not firejail_path:
        logger.error("Not opened with firejail, no firejail program given")
        return None
    if settings is None:
        settings = SandboxSettings()
    return _start_browser(url, settings, firejail_path)


def _start_browser(
    url: str,
    settings: SandboxSettings,
    firejail_path: Optional[str],
) -> Optional[ExternalStart]:
    """Start the browser inside the firejail at ``firejail_path``, or with
    only a temporary profile if it is None. Returns what was started, or None.

    The temporary profile folder is removed when the browser ends
    (``_remove_profile_when_the_browser_ends``), and at once when the start fails.
    """
    # The address is text from the evidence and becomes an argument of the
    # browser. Only an http or https address is passed on, in the encoded
    # form of the address that was checked: it starts with "http", so the
    # browser never reads it as an option.
    checked = web_url(url)
    if checked is None:
        logger.error("Not opened in the sandbox, not an http or https address: %r", str(url)[:100])
        return None
    address = checked.toEncoded().data().decode("ascii")

    use_firejail = firejail_path is not None

    # For firejail, use firejail-compatible browser detection (skip snap wrappers)
    if use_firejail:
        browser = settings.external_browser or detect_browser(for_firejail=True)
    else:
        browser = settings.external_browser or detect_browser(for_firejail=False)

    if not browser:
        if use_firejail:
            logger.error("No firejail-compatible browser found (snap browsers don't work with firejail)")
        else:
            logger.error("No browser found for external sandbox")
        return None

    # Programs are started with their full path. A bare name, or a relative
    # path from the settings, would also be looked up in the folder the
    # application was started from.
    browser_path = executable_lookup.find_executable(browser)
    if not browser_path:
        logger.error("Browser for external sandbox not found: %s", browser)
        return None

    temp_profile: Optional[str] = None
    try:
        if use_firejail:
            # Build firejail command with temporary profile for browser isolation
            # We use a temp directory for the browser profile to ensure:
            # 1. No contamination of investigator's main browser profile
            # 2. Network access works (unlike --private which can break it)
            # 3. Session data is isolated and removed when the browser ends
            temp_profile = tempfile.mkdtemp(prefix=EXTERNAL_PROFILE_PREFIX)

            # Use --noprofile to avoid system firejail profiles that may block networking
            # This still provides namespace isolation but without restrictive defaults
            cmd: List[str] = [firejail_path, "--noprofile"]

            if settings.firejail_net_none:
                cmd.append("--net=none")

            # Add browser with temporary profile
            if "firefox" in browser.lower():
                cmd.extend([
                    browser_path,
                    "--private-window",
                    "--profile", temp_profile,
                    "--no-remote",
                    address,
                ])
            else:
                # Chromium-based browsers
                cmd.extend([
                    browser_path,
                    "--incognito",
                    f"--user-data-dir={temp_profile}",
                    "--no-first-run",
                    "--no-default-browser-check",
                    address,
                ])
            method = FIREJAIL
        else:
            # Disposable profile fallback
            temp_profile = tempfile.mkdtemp(prefix=EXTERNAL_PROFILE_PREFIX)

            if "firefox" in browser.lower():
                cmd = [
                    browser_path,
                    "--private-window",
                    "--profile", temp_profile,
                    "--no-remote",
                    address,
                ]
            else:
                # Chromium-based browsers
                cmd = [
                    browser_path,
                    "--incognito",
                    f"--user-data-dir={temp_profile}",
                    "--no-first-run",
                    "--no-default-browser-check",
                    address,
                ]
            method = DISPOSABLE_PROFILE

        # A certificate error is never switched off for the external browser:
        # its own warning page is the way to open a site with a certificate
        # that is not trusted. Firefox only gets the CA store of the system.
        firefox_system_trust: Optional[str] = None
        if "firefox" in browser.lower():
            firefox_system_trust = _add_system_trust_to_firefox_profile(temp_profile, browser_path).text()

        logger.info("Opening URL in sandbox: %s (method=%s, browser=%s)", url, method, browser_path)
        process = subprocess.Popen(cmd, start_new_session=True, env=clean_subprocess_env())
        _remove_profile_when_the_browser_ends(process, temp_profile)

        return ExternalStart(
            method=method,
            browser=browser,
            browser_path=browser_path,
            firejail_path=firejail_path,
            profile_folder=temp_profile,
            firefox_system_trust=firefox_system_trust,
        )

    except Exception as e:
        logger.error("Failed to open URL in external sandbox: %s", e)
        if temp_profile is not None:
            _remove_external_profile_folder(temp_profile)
        return None


# The start of the name of the temporary profile folder of an external browser
EXTERNAL_PROFILE_PREFIX = "forensic-sandbox-"

# The profile folders of external browsers that may still run, for the log
# line when the program ends
_external_profiles_in_use: set = set()
_external_profiles_lock = threading.Lock()


def _remove_external_profile_folder(folder: str) -> None:
    """Remove the profile folder of an external browser; a log line names it if that fails."""
    shutil.rmtree(folder, ignore_errors=True)
    if os.path.lexists(folder):
        logger.warning("The profile folder of the external browser could not be removed: %s", folder)


def _remove_profile_when_the_browser_ends(process: Any, folder: str) -> None:
    """Remove ``folder`` once ``process`` has ended, waiting in a background thread.

    The browser is started detached, so its folder can only go once it has
    ended. With firejail the process is firejail, which ends with the
    browser. A browser that still runs when the program ends keeps its
    folder; ``name_external_profiles_still_in_use`` names it in the log.
    """
    def _wait_and_remove() -> None:
        try:
            process.wait()
        except Exception as error:
            logger.warning(
                "The end of the external browser could not be awaited (%s); its profile folder is kept: %s",
                error, folder,
            )
            with _external_profiles_lock:
                _external_profiles_in_use.discard(folder)
            return
        _remove_external_profile_folder(folder)
        with _external_profiles_lock:
            _external_profiles_in_use.discard(folder)

    with _external_profiles_lock:
        _external_profiles_in_use.add(folder)
    try:
        threading.Thread(target=_wait_and_remove, name="external-browser-profile", daemon=True).start()
    except Exception as error:
        # The browser runs already: the start stands, the folder stays
        with _external_profiles_lock:
            _external_profiles_in_use.discard(folder)
        logger.warning(
            "The end of the external browser cannot be awaited (%s); its profile folder is kept: %s",
            error, folder,
        )


def name_external_profiles_still_in_use() -> None:
    """When the program ends: name the profile folders of external browsers that still run.

    Registered with atexit, and called by ``app.main._end_process`` before a
    process that ends with ``os._exit`` (where atexit does not run). A
    second call names the folders again; nothing else happens.
    """
    with _external_profiles_lock:
        folders = sorted(_external_profiles_in_use)
    for folder in folders:
        logger.warning(
            "The external browser still runs; its profile folder is not removed: %s", folder
        )


atexit.register(name_external_profiles_still_in_use)


# The start of the name of the temporary folder of a viewer profile. A folder
# left over after a crash is recognised by it.
VIEWER_PROFILE_PREFIX = "surfsifter-viewer-"

# After these waits (milliseconds) a profile folder that could not be removed
# at once is tried again, for a file that is still held
_PROFILE_FOLDER_RETRY_MS = (500, 2000, 5000)
# When the program ends, it is tried this often, 50 milliseconds apart
_PROFILE_FOLDER_TRIES_AT_THE_END = 20


def system_ca_certificates() -> list:
    """Return the CA certificates of the trust store of the system, as Qt reads them.

    Qt decides where it looks. On Debian and Ubuntu these are the CA files
    below ``/etc/ssl`` (where ``update-ca-certificates`` puts the CA of a
    proxy with SSL inspection). QtWebEngine does not read them itself: it
    reads the NSS database of the user.
    """
    return list(QSslConfiguration.systemCaCertificates())


def _profile_folder_removed(folder: str) -> bool:
    shutil.rmtree(folder, ignore_errors=True)
    return not os.path.lexists(folder)


def remove_profile_folder(folder: str, *_destroyed: Any) -> None:
    """Remove the temporary folder of a viewer profile that was deleted.

    Connected to ``destroyed`` of the profile, so it runs after page and
    profile are gone. If something is left, it is tried again a few times;
    then one log line names the folder.
    """
    if not _profile_folder_removed(folder):
        _remove_profile_folder_later(folder, 0)


def _remove_profile_folder_later(folder: str, attempt: int) -> None:
    if _program_ends:
        # No timer runs any more: tried again here for a short time
        for _ in range(_PROFILE_FOLDER_TRIES_AT_THE_END):
            time.sleep(0.05)
            if _profile_folder_removed(folder):
                _folders_tried_again.discard(folder)
                return
        attempt = len(_PROFILE_FOLDER_RETRY_MS)
    if attempt >= len(_PROFILE_FOLDER_RETRY_MS):
        _folders_tried_again.discard(folder)
        logger.warning("The profile folder of the Sandbox Viewer could not be removed: %s", folder)
        return
    _folders_tried_again.add(folder)
    QTimer.singleShot(
        _PROFILE_FOLDER_RETRY_MS[attempt],
        functools.partial(_remove_profile_folder_again, folder, attempt),
    )


def _remove_profile_folder_again(folder: str, attempt: int) -> None:
    if folder not in _folders_tried_again:
        return  # removed, or given up with its log line, when the program ended
    if _profile_folder_removed(folder):
        _folders_tried_again.discard(folder)
    else:
        _remove_profile_folder_later(folder, attempt + 1)


# The viewers whose page and profile exist, and the pages and profiles whose
# deletion was asked for with deleteLater() and has not happened yet
_viewers: "weakref.WeakSet[SandboxBrowserDialog]" = weakref.WeakSet()
_being_deleted: list = []
_program_ends = False
# The profile folders that could not be removed at once and wait for a timer
# to be tried again
_folders_tried_again: set = set()


def _delete_viewer_objects_before_the_program_ends() -> None:
    """Delete the page and the profile of every viewer while QtWebEngine is still there.

    A profile that keeps files on disk must be gone before the application
    object is destroyed: Qt runs a deletion that is still waiting (a
    deleteLater() without an event loop after it) only after QtWebEngine
    was shut down, and the process then ends with a crash and the profile
    folder stays. This runs when the interpreter ends, before PySide
    destroys the application object: it closes the viewers that were never
    closed and runs the deletions that wait, page before profile. A profile
    folder that waits for a timer to be removed is tried again here, since
    no timer runs any more.
    """
    global _program_ends
    _program_ends = True
    if QCoreApplication.instance() is not None:
        for dialog in list(_viewers):
            try:
                dialog._release_web_objects()
            except RuntimeError:
                pass  # the dialog is gone already
        for waiting in list(_being_deleted):
            if shiboken6.isValid(waiting):
                QCoreApplication.sendPostedEvents(waiting, QEvent.Type.DeferredDelete)
        _being_deleted.clear()
    for folder in list(_folders_tried_again):
        if _profile_folder_removed(folder):
            _folders_tried_again.discard(folder)
        else:
            _remove_profile_folder_later(folder, 0)


atexit.register(_delete_viewer_objects_before_the_program_ends)


def certificate_fingerprint(certificate: Any) -> str:
    """The SHA-256 fingerprint of a ``QSslCertificate`` as 64 hex digits, "" without one."""
    if certificate is None or certificate.isNull():
        return ""
    digest = certificate.digest(QCryptographicHash.Algorithm.Sha256)
    return bytes(digest.toHex()).decode("ascii")


def ascii_host(url: QUrl) -> str:
    """The host of an address in its ASCII form.

    An international name is given as it is sent and as a certificate names
    it (``xn--...``), not in the letters Qt shows it with: a name with a
    letter of another script reads like another name (``xn--pple-43d.com``
    is shown as "аpple.com" with a Cyrillic first letter). This is the form
    a certificate is asked about and recorded under.
    """
    return url.host(QUrl.ComponentFormattingOption.EncodeUnicode)


def encoded_address(url: QUrl) -> str:
    """An address in its encoded ASCII form, as it is requested and recorded."""
    return url.toString(QUrl.ComponentFormattingOption.FullyEncoded)


def page_origin(url: QUrl) -> tuple[str, str]:
    """The scheme and the host a page counts under.

    These are the ones of its address. A page can move the view to content
    it made itself, with an address like ``blob:https://host/<id>``: such a
    page counts under the address inside, since it is content of that host.

    A page can also be made by a page that runs in a sandbox (the header
    ``Content-Security-Policy: sandbox``, or a frame with ``sandbox``): its
    address is ``blob:null/<id>`` and names no host, and the scheme returned
    is then not "http" or "https". Whose content such a page shows is not
    known from its address.
    """
    if url.scheme() in ("blob", "filesystem"):
        url = QUrl(url.path())
    return url.scheme(), url.host()


def certificate_failure_text(host: str, description: str) -> str:
    """The status of a page that was not loaded because of its certificate."""
    return f"Not loaded: the certificate of {host} is not trusted ({description})."


def certificate_question_texts(
    host: str,
    description: str,
    error_type: str,
    certificate: Any,
    shown_host: Optional[str] = None,
) -> tuple[str, str]:
    """The text and the details of the question about a certificate that is not trusted.

    ``host`` is the host in its ASCII form; ``shown_host`` is the form the
    address bar shows, named in the details if it differs. ``certificate``
    is the certificate the server sent (a ``QSslCertificate``) or None. The
    names in it are text from the server: each is put on one line, with a
    line break in it shown as a mark, so that a name cannot add a line that
    reads like one of the lines below it.
    """
    text = (
        f"The certificate of {host} is not trusted.\n\n"
        f"{description} ({error_type})"
    )
    if certificate is None or certificate.isNull():
        fields = "The server sent no certificate."
    else:
        fields = (
            f"Subject: {shown_text(certificate.subjectDisplayName())}\n"
            f"Issuer: {shown_text(certificate.issuerDisplayName())}\n"
            f"Valid from: {certificate.effectiveDate().toUTC().toString(Qt.DateFormat.ISODate)}\n"
            f"Valid to: {certificate.expiryDate().toUTC().toString(Qt.DateFormat.ISODate)}\n"
            f"SHA-256 fingerprint: {certificate_fingerprint(certificate)}"
        )
    if shown_host and shown_host != host:
        fields = (
            f"Host: {host}\n"
            f"Shown in the address bar as: {shown_text(shown_host)}\n"
            f"{fields}"
        )
    details = (
        f"{fields}\n\n"
        f"If the page is opened anyway, it may not come from {host}. "
        "The choice is recorded in the audit log of the case and holds "
        "until this viewer is closed."
    )
    return text, details


def blocked_resources_text(count: int) -> str:
    """The status for the resources of a page that were not loaded because of their certificate."""
    if count == 1:
        return "1 resource not loaded: certificate not trusted"
    return f"{count:d} resources not loaded: certificate not trusted"


if HAS_WEBENGINE:

    class AcceptedHostInterceptor(QWebEngineUrlRequestInterceptor):
        """
        Keeps the content of a host whose certificate was accepted out of the
        pages of other hosts.

        Once the certificate of a host is accepted for its page, QtWebEngine
        loads a picture, a script or a frame of that host into the page of
        another host without a certificate error. Such a page would be shown
        and stored as verified while a part of it comes from a server that
        was not. So a request to an accepted host is let through only as the
        page itself (the main frame) or from an https page of that host
        (``page_origin``), which carries the warning; every other one is
        blocked and counted like a resource whose certificate was rejected.
        That holds for an http page of the same host too: it carries no
        warning, so it gets no content over the connection that was not
        verified.

        Qt calls ``interceptRequest`` in the thread of the user interface for
        every request of the profile, also after a redirect.

        A blocked request is reported with the signal ``blocked``. The
        interceptor keeps no reference to the dialog: a dialog and an
        interceptor that hold each other would be freed by the cycle
        collector of Python, in whatever thread it runs, and a Qt object
        must not be destroyed outside the thread of the user interface.
        """

        # A request was blocked. The picture of a page (its favicon) is
        # blocked without it: it is no part of what the page shows.
        blocked = Signal()

        def __init__(self, accepted_hosts: Dict[str, str], parent=None):
            super().__init__(parent)
            # The dict of the dialog itself, not a copy: a host accepted
            # later is seen here
            self._accepted_hosts = accepted_hosts

        def interceptRequest(self, info) -> None:  # noqa: N802 (Qt name)
            if not self._accepted_hosts:
                return
            url = info.requestUrl()
            if url.scheme() not in ("https", "wss"):
                return
            host = url.host()
            if host not in self._accepted_hosts:
                return
            if info.resourceType() == QWebEngineUrlRequestInfo.ResourceType.ResourceTypeMainFrame:
                return
            if page_origin(info.firstPartyUrl()) == ("https", host):
                return
            info.block(True)
            if info.resourceType() != QWebEngineUrlRequestInfo.ResourceType.ResourceTypeFavicon:
                self.blocked.emit()


class SandboxBrowserDialog(QDialog):
    """
    In-app sandbox browser using QtWebEngine.

    Provides a restricted browsing environment for safely viewing
    URLs found in forensic evidence without contaminating the
    investigator's normal browser profile.

    Features:
    - Isolated profile (no cookies, history, etc.)
    - Optional JavaScript disable
    - No plugins, local storage disabled
    - Screenshot capability
    - Navigation controls
    - Trusts the CA store of the system; a page whose certificate is not
      trusted is opened only after a question, and the answer is recorded
    """

    def __init__(
        self,
        url: str,
        parent: Optional[QWidget] = None,
        settings: Optional[SandboxSettings] = None,
        forensic_context=None,  # Optional[ForensicContext] - avoid circular import
        evidence_id: Optional[int] = None,
    ):
        # Text from the evidence: only an http or https address is loaded.
        # Checked before the dialog exists, so a refused text leaves nothing.
        checked = web_url(url)
        if checked is None:
            raise ValueError(NOT_A_WEB_ADDRESS)

        super().__init__(parent)

        if not HAS_WEBENGINE:
            raise RuntimeError("QtWebEngine not available")

        self.url = url
        self.settings = settings or SandboxSettings()
        self.forensic_context = forensic_context
        # The evidence the address comes from, for the record of an accepted
        # certificate and of a start of Open External
        if evidence_id is None and forensic_context is not None:
            evidence_id = getattr(forensic_context, "evidence_id", None)
        self.evidence_id = evidence_id

        # The temporary folder of the profile; None with an off-the-record profile
        self._profile_folder: Optional[str] = None
        # Hosts whose certificate was accepted although it is not trusted,
        # with the SHA-256 fingerprint of the certificate. Kept until the
        # dialog closes, as the profile keeps the choice.
        self._accepted_hosts: Dict[str, str] = {}
        # Certificate errors of the main frame that wait for the answer
        self._pending_certificate_errors: list = []
        self._asking_about_certificate = False
        # Why the last load failed, if it failed because of the certificate
        self._certificate_failure: Optional[str] = None
        # Resources of the page shown that were rejected because of their certificate
        self._blocked_resources = 0
        self._loading = False
        self._load_failed = False
        self._page_title = ""

        self.setWindowTitle(f"🔒 Sandbox Browser")
        self.setMinimumSize(900, 450)

        self._setup_ui()
        self._setup_webview()
        limit_to_screen(self, 1200, 800)

        # Navigate to URL
        self.webview.setUrl(checked)

    def _setup_ui(self) -> None:
        """Set up the dialog UI."""
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(0)

        # Warning banner
        warning_widget = QWidget()
        warning_widget.setStyleSheet(
            "background-color: #fff3cd; border-bottom: 1px solid #ffc107;"
        )
        warning_layout = QHBoxLayout(warning_widget)
        warning_layout.setContentsMargins(10, 5, 10, 5)

        warning_label = RichLabel(markup(
            "⚠️ <b>Sandbox Mode</b> - Isolated browsing session. "
            "No data persists after closing."
        ))
        warning_layout.addWidget(warning_label)
        warning_layout.addStretch()

        self.js_checkbox = QCheckBox("JavaScript")
        self.js_checkbox.setChecked(self.settings.javascript_enabled)
        self.js_checkbox.setToolTip(
            "Enable JavaScript (may be needed for some sites, but increases risk)"
        )
        self.js_checkbox.toggled.connect(self._toggle_javascript)
        warning_layout.addWidget(self.js_checkbox)

        layout.addWidget(warning_widget)

        # Toolbar
        toolbar = QToolBar()
        toolbar.setMovable(False)

        self.back_btn = QPushButton("◀")
        self.back_btn.setToolTip("Go Back")
        self.back_btn.setFixedWidth(40)
        self.back_btn.clicked.connect(self._go_back)
        toolbar.addWidget(self.back_btn)

        self.forward_btn = QPushButton("▶")
        self.forward_btn.setToolTip("Go Forward")
        self.forward_btn.setFixedWidth(40)
        self.forward_btn.clicked.connect(self._go_forward)
        toolbar.addWidget(self.forward_btn)

        self.reload_btn = QPushButton("🔄")
        self.reload_btn.setToolTip("Reload")
        self.reload_btn.setFixedWidth(40)
        self.reload_btn.clicked.connect(self._reload)
        toolbar.addWidget(self.reload_btn)

        self.stop_btn = QPushButton("✕")
        self.stop_btn.setToolTip("Stop Loading")
        self.stop_btn.setFixedWidth(40)
        self.stop_btn.clicked.connect(self._stop)
        toolbar.addWidget(self.stop_btn)

        toolbar.addSeparator()

        self.url_bar = QLineEdit()
        self.url_bar.setReadOnly(True)
        self.url_bar.setText(shown_text(self.url))
        toolbar.addWidget(self.url_bar)

        toolbar.addSeparator()

        self.screenshot_btn = QPushButton("📷 Screenshot")
        self.screenshot_btn.setToolTip("Save screenshot to file")
        self.screenshot_btn.clicked.connect(self._take_screenshot)
        toolbar.addWidget(self.screenshot_btn)

        self.external_btn = QPushButton("🚀 Open External")
        self._show_external_method()
        self.external_btn.clicked.connect(self._open_external)
        if not (has_firejail() or detect_browser()):
            self.external_btn.setEnabled(False)
            self.external_btn.setToolTip("No external browser available")
        toolbar.addWidget(self.external_btn)

        layout.addWidget(toolbar)

        # WebView placeholder (created in _setup_webview)
        self.webview_container = QVBoxLayout()
        layout.addLayout(self.webview_container, stretch=1)

        # Shown for as long as the page comes from a host whose certificate
        # was accepted although it is not trusted
        self.certificate_label = PlainLabel(
            f"⚠ {CERTIFICATE_NOT_VERIFIED}. {CERTIFICATE_NOT_VERIFIED_SENTENCE}"
        )
        self.certificate_label.setWordWrap(True)
        self.certificate_label.setStyleSheet(
            "padding: 5px; background-color: #f8d7da; color: #721c24; "
            "font-weight: bold; border-top: 1px solid #f5c6cb;"
        )
        self.certificate_label.hide()
        layout.addWidget(self.certificate_label)

        # Status bar
        self.status_label = PlainLabel("Ready")
        self.status_label.setStyleSheet(
            "padding: 5px; background-color: #f8f9fa; border-top: 1px solid #dee2e6;"
        )
        layout.addWidget(self.status_label)

    def _setup_webview(self) -> None:
        """Set up the QWebEngineView with security restrictions."""
        # Create isolated profile (nothing of it is kept after the dialog)
        self.profile = self._build_profile()
        # Content of a host whose certificate was accepted stays on its own pages
        self._accepted_host_interceptor = AcceptedHostInterceptor(self._accepted_hosts, self.profile)
        self._accepted_host_interceptor.blocked.connect(self._on_resource_blocked)
        self.profile.setUrlRequestInterceptor(self._accepted_host_interceptor)

        # Create page with isolated profile
        self.page = QWebEnginePage(self.profile, self)
        # A certificate that is not trusted: asked about, never accepted silently
        self.page.certificateError.connect(self._on_certificate_error)

        # Apply security settings
        settings = self.page.settings()
        settings.setAttribute(
            QWebEngineSettings.WebAttribute.JavascriptEnabled,
            self.settings.javascript_enabled
        )
        settings.setAttribute(
            QWebEngineSettings.WebAttribute.PluginsEnabled,
            False
        )
        settings.setAttribute(
            QWebEngineSettings.WebAttribute.LocalStorageEnabled,
            False
        )
        settings.setAttribute(
            QWebEngineSettings.WebAttribute.LocalContentCanAccessRemoteUrls,
            False
        )
        settings.setAttribute(
            QWebEngineSettings.WebAttribute.AutoLoadImages,
            True  # Images are generally safe and useful
        )
        # A link of the page with another scheme (mailto:, search-ms:, ...)
        # is not handed to the operating system, which would start the
        # program registered for it on the workstation
        settings.setUnknownUrlSchemePolicy(
            QWebEngineSettings.UnknownUrlSchemePolicy.DisallowUnknownUrlSchemes
        )

        # Create webview
        self.webview = QWebEngineView()
        self.webview.setPage(self.page)

        # Connect signals
        self.webview.urlChanged.connect(self._on_url_changed)
        self.webview.loadStarted.connect(self._on_load_started)
        self.webview.loadProgress.connect(self._on_load_progress)
        self.webview.loadFinished.connect(self._on_load_finished)
        self.webview.titleChanged.connect(self._on_title_changed)

        self.webview_container.addWidget(self.webview)

        # A dialog that is destroyed without done() destroys its children in
        # the order of its list of children, and the profile was made first.
        # It is moved to the end of that list, so that page and view go
        # before it then too.
        self.profile.setParent(None)
        self.profile.setParent(self)
        _viewers.add(self)

    def _build_profile(self):
        """Make the profile of this dialog: isolated, and trusting the CAs of the system.

        QtWebEngine trusts the CAs of the NSS database of the user, not those
        of the system, so the CA of a proxy with SSL inspection installed in
        the system would not be trusted. The CAs of the system are handed to
        the profile as additional trusted certificates. Qt honours them only
        on a named profile, which keeps files on disk: the profile gets a
        name and a temporary folder of its own, removed after the dialog
        closes (see ``done``). Cache, cookies and permissions stay in memory.

        If the CAs of the system cannot be read or the profile cannot be
        made, one log line says so and the profile is off the record, as it
        was before: it then trusts only what QtWebEngine reads itself.
        """
        try:
            authorities = system_ca_certificates()
            problem = "none found" if not authorities else None
        except Exception as exc:
            authorities = []
            problem = str(exc)
        if problem is not None:
            logger.warning(
                "Sandbox Viewer: the CA certificates of the system are not used (%s); "
                "the viewer trusts only the CAs QtWebEngine reads itself",
                problem,
            )
            return self._off_the_record_profile()

        folder: Optional[str] = None
        profile = None
        try:
            folder = tempfile.mkdtemp(prefix=VIEWER_PROFILE_PREFIX)
            builder = QWebEngineProfileBuilder()
            builder.setAdditionalTrustedCertificates(authorities)
            builder.setHttpCacheType(QWebEngineProfile.HttpCacheType.MemoryHttpCache)
            builder.setPersistentCookiesPolicy(
                QWebEngineProfile.PersistentCookiesPolicy.NoPersistentCookies
            )
            builder.setPersistentPermissionsPolicy(
                QWebEngineProfile.PersistentPermissionsPolicy.StoreInMemory
            )
            # Both paths lie in the temporary folder, so nothing goes to the
            # default places of Qt below the home folder
            builder.setPersistentStoragePath(str(Path(folder) / "storage"))
            builder.setCachePath(str(Path(folder) / "cache"))
            # The folder name is unique, so the profile name is too
            profile = builder.createProfile(Path(folder).name, self)
            problem = None if profile is not None else "no profile was made"
        except Exception as exc:
            profile = None
            problem = str(exc)
        if profile is None:
            logger.warning(
                "Sandbox Viewer: no profile with the CA certificates of the system (%s); "
                "the viewer trusts only the CAs QtWebEngine reads itself",
                problem,
            )
            if folder is not None:
                remove_profile_folder(folder)
            return self._off_the_record_profile()

        self._profile_folder = folder
        # A module function, not a method: the dialog can be gone by then
        profile.destroyed.connect(functools.partial(remove_profile_folder, folder))
        return profile

    def _off_the_record_profile(self):
        """An anonymous profile that keeps nothing on disk."""
        profile = QWebEngineProfile(self)
        profile.setHttpCacheType(QWebEngineProfile.HttpCacheType.MemoryHttpCache)
        profile.setPersistentCookiesPolicy(
            QWebEngineProfile.PersistentCookiesPolicy.NoPersistentCookies
        )
        return profile

    def _on_certificate_error(self, error) -> None:
        """Decide about a certificate that could not be verified.

        A resource of a page is rejected and counted. An error of the main
        frame that cannot be overridden is rejected with its reason. One that
        can be overridden is put off and asked about from the event loop, so
        that no question runs inside the signal of the page.
        """
        if not error.isMainFrame():
            error.rejectCertificate()
            self._on_resource_blocked()
            return

        if not error.isOverridable():
            error.rejectCertificate()
            self._certificate_failure = certificate_failure_text(
                ascii_host(error.url()), error.description()
            )
            return

        error.defer()
        self._pending_certificate_errors.append(error)
        QTimer.singleShot(0, self._ask_about_pending_certificates)

    def _on_resource_blocked(self) -> None:
        """Count a resource of the page that was not loaded because of its certificate."""
        self._blocked_resources += 1
        if not self._loading:
            self._show_page_state()

    def _ask_about_pending_certificates(self) -> None:
        """Ask about each certificate error that was put off."""
        if self._asking_about_certificate:
            return  # the question that is open takes the next one after its answer
        self._asking_about_certificate = True
        try:
            while self._pending_certificate_errors:
                error = self._pending_certificate_errors.pop(0)
                try:
                    self._decide_certificate(error)
                except Exception:
                    # Without an answer the certificate is not accepted, and
                    # the load is not left waiting
                    logger.exception("Sandbox Viewer: the question about a certificate failed; not accepted")
                    error.rejectCertificate()
                    self._certificate_failure = certificate_failure_text(
                        ascii_host(error.url()), error.description()
                    )
        finally:
            self._asking_about_certificate = False

    def _decide_certificate(self, error) -> None:
        """Ask whether to open the page of a certificate error, and do as answered.

        The question and the record name the host and the address in their
        ASCII form (``ascii_host``, ``encoded_address``).
        """
        url = encoded_address(error.url())
        host = ascii_host(error.url())
        description = error.description()
        error_type = getattr(error.type(), "name", None) or str(error.type())
        chain = error.certificateChain()
        certificate = chain[0] if chain else None
        fingerprint = certificate_fingerprint(certificate)

        text, details = certificate_question_texts(
            host, description, error_type, certificate, shown_host=error.url().host()
        )
        if not self._confirm_certificate(text, details):
            error.rejectCertificate()
            self._certificate_failure = certificate_failure_text(host, description)
            return

        # Recorded before the page is let through
        self._record_accepted_certificate(url, host, error_type, fingerprint)
        # Kept under the host as QUrl.host() gives it: the form the page
        # shown and the interceptor compare with
        self._accepted_hosts[error.url().host()] = fingerprint
        error.acceptCertificate()
        self._show_page_state()

    def _confirm_certificate(self, text: str, details: str) -> bool:
        """Ask the question about a certificate that is not trusted. True for Open anyway."""
        box = PlainMessageBox(self)
        box.setIcon(QMessageBox.Icon.Warning)
        box.setWindowTitle("Certificate Not Trusted")
        box.setText(text)
        box.setInformativeText(details)
        open_button = box.addButton("Open anyway", QMessageBox.ButtonRole.AcceptRole)
        cancel_button = box.addButton(QMessageBox.StandardButton.Cancel)
        box.setDefaultButton(cancel_button)
        box.setEscapeButton(cancel_button)
        box.exec()
        return box.clickedButton() is open_button

    def _record_accepted_certificate(
        self,
        url: str,
        host: str,
        error_type: str,
        fingerprint: str,
    ) -> None:
        """Write the accepted certificate to processing.log and to the audit log of the case."""
        logger.warning(
            "Sandbox Viewer: certificate accepted although not trusted: "
            "evidence_id=%s, url=%s, host=%s, error=%s, sha256=%s",
            self.evidence_id, url, host, error_type, fingerprint,
        )
        case_logger = open_case_logger()
        if case_logger is None:
            logger.warning("No case is open: the accepted certificate is not in an audit log of a case")
            return
        case_logger.log_certificate_accepted(self.evidence_id, url, host, error_type, fingerprint)

    def _certificate_not_verified(self) -> bool:
        """Whether the page shown may come from a host whose certificate was accepted although not trusted.

        True for an https page of such a host. True also, once a certificate
        was accepted in this viewer, for a page whose address names no web
        host (``blob:null/<id>``, ``about:``, ``data:``): a page of the
        accepted host can make such a page and move the view to it, and the
        address does not say who made it. The warning on a page too many is
        the safe side. An http page came over no certificate at all.
        """
        scheme, host = page_origin(self.webview.url())
        if scheme == "https":
            return host in self._accepted_hosts
        if scheme == "http":
            return False
        return bool(self._accepted_hosts)

    def _page_tls_verified(self) -> Optional[bool]:
        """What a screenshot of the page shown records about its certificate.

        False for an https page of a host whose certificate was accepted
        although it is not trusted, and for a page that may come from one
        (``_certificate_not_verified``). True for another https page that
        was loaded. None where no certificate was verified or accepted: an
        http page, a page of another host that was not loaded (the view
        shows an error page), and a page without a web host in its address
        in a viewer in which no certificate was accepted.

        A page of an accepted host stays False when its last load failed:
        after a load that was stopped the view still shows the page of that
        host, and the viewer cannot tell that from an error page. A mark too
        many on an error page is the safe side.
        """
        if self._certificate_not_verified():
            return False
        scheme, _host = page_origin(self.webview.url())
        if scheme != "https" or self._load_failed:
            return None
        return True

    def _show_page_state(self) -> None:
        """Show in title, warning line and status what holds for the page shown."""
        not_verified = self._certificate_not_verified()

        title = f"🔒 Sandbox: {self._page_title[:50]}" if self._page_title else "🔒 Sandbox Browser"
        if not_verified:
            title = f"⚠ {CERTIFICATE_NOT_VERIFIED} - {title}"
        self.setWindowTitle(shown_text(title))
        self.certificate_label.setVisible(not_verified)

        if self._loading:
            return
        if self._load_failed:
            self.status_label.setText(self._certificate_failure or "Failed to load page")
        elif self._blocked_resources:
            self.status_label.setText(blocked_resources_text(self._blocked_resources))
        else:
            self.status_label.setText("Ready")

    def _toggle_javascript(self, enabled: bool) -> None:
        """Toggle JavaScript on/off."""
        self.page.settings().setAttribute(
            QWebEngineSettings.WebAttribute.JavascriptEnabled,
            enabled
        )
        self.webview.reload()
        self.status_label.setText(
            f"JavaScript {'enabled' if enabled else 'disabled'} - reloading..."
        )

    def _go_back(self) -> None:
        self.webview.back()

    def _go_forward(self) -> None:
        self.webview.forward()

    def _reload(self) -> None:
        self.webview.reload()

    def _stop(self) -> None:
        self.webview.stop()

    def _on_url_changed(self, url: QUrl) -> None:
        self.url_bar.setText(shown_text(url.toString()))
        self._show_page_state()

    def _on_load_started(self) -> None:
        self._loading = True
        self._load_failed = False
        self._certificate_failure = None
        self._blocked_resources = 0
        self.status_label.setText("Loading...")
        self.stop_btn.setEnabled(True)

    def _on_load_progress(self, progress: int) -> None:
        if self._loading:
            self.status_label.setText(f"Loading... {progress}%")

    def _on_load_finished(self, ok: bool) -> None:
        self._loading = False
        self._load_failed = not ok
        self.stop_btn.setEnabled(False)
        if self._blocked_resources:
            logger.info(
                "Sandbox Viewer: %d resources of %s not loaded: certificate not trusted",
                self._blocked_resources, encoded_address(self.webview.url()),
            )
        self._show_page_state()

    def _on_title_changed(self, title: str) -> None:
        if title:
            self._page_title = title
            self._show_page_state()

    def _take_screenshot(self) -> None:
        """Save screenshot of current page."""
        from PySide6.QtWidgets import QFileDialog

        # Grab the webview content
        pixmap = self.webview.grab()

        # If forensic context is available, use the screenshot dialog
        if self.forensic_context is not None:
            from .screenshot_dialog import ScreenshotCaptureDialog

            current_url = self.webview.url().toString()
            dialog = ScreenshotCaptureDialog(
                pixmap,
                current_url,
                self.forensic_context,
                parent=self,
                tls_verified=self._page_tls_verified(),
            )
            if dialog.exec() == ScreenshotCaptureDialog.DialogCode.Accepted:
                self.status_label.setText("Screenshot saved to evidence folder")
                logger.info("Sandbox screenshot saved via dialog")
            return

        # Fallback: No forensic context - use legacy file dialog
        path, _ = QFileDialog.getSaveFileName(
            self,
            "Save Screenshot",
            str(Path.home() / "sandbox_screenshot.png"),
            "PNG Images (*.png)",
        )
        if not path:
            return

        if pixmap.save(path):
            self.status_label.setText(f"Screenshot saved: {path}")
            logger.info("Sandbox screenshot saved: %s", path)
        else:
            self.status_label.setText("Failed to save screenshot")
            QMessageBox.warning(self, "Error", "Failed to save screenshot")

    def _open_external(self) -> None:
        """Open current URL in external sandboxed browser.

        A start is recorded as an address opened from the evidence of the
        viewer (``audit_sandbox_open``), with the address the viewer shows;
        a start that fails is not.
        """
        # Imported here: the helpers import this module when they open a viewer
        from app.common.sandbox_helpers import audit_sandbox_open

        current_url = self.webview.url().toString()
        if web_url(current_url) is None:
            # An error page or an empty view
            QMessageBox.information(self, "Not Opened", plain_text(NOT_A_WEB_ADDRESS))
            return
        started = start_external_browser(current_url, self.settings)
        if started is not None:
            audit_sandbox_open(
                current_url,
                started.method,
                started.browser,
                self.evidence_id,
                firejail_path=started.firejail_path,
                firefox_system_trust=started.firefox_system_trust,
            )
            self.status_label.setText(
                "Opened in external browser " + external_method_text(started.method == FIREJAIL)
            )
        else:
            QMessageBox.warning(
                self,
                "Error",
                "Failed to open external browser. Check if a browser is installed.",
            )
        self._show_external_method()

    def _show_external_method(self) -> None:
        """Name in the tooltip of Open External the method a start uses now.

        Set when the dialog is built and after each start of Open External.
        """
        firejail = firejail_for_external_start(self.settings) is not None
        self.external_btn.setToolTip(
            plain_text("Open in external browser " + external_method_text(firejail))
        )

    def done(self, result: int) -> None:
        """
        Override done() to ensure proper cleanup order for WebEngine objects.

        WebEngine requires the order webview -> page -> profile. We clean up
        explicitly to avoid the warning "Release of profile requested but
        WebEnginePage still not deleted".

        The profile is deleted here too, after the page: a dialog with a
        parent lives on after it closes, and the temporary folder of the
        profile is removed when the profile is gone (``remove_profile_folder``).
        """
        self._release_web_objects()
        super().done(result)

    def _release_web_objects(self) -> None:
        """Stop the view and ask for the deletion of page and profile, in this order.

        Called by ``done``, and when the program ends for a viewer that was
        never closed. A second call does nothing.
        """
        _viewers.discard(self)

        # A question about a certificate that was not answered: not accepted
        pending = getattr(self, "_pending_certificate_errors", [])
        while pending:
            try:
                pending.pop().rejectCertificate()
            except Exception:
                pass

        # Stop any pending loads
        if getattr(self, 'webview', None) is not None and getattr(self, 'page', None) is not None:
            self.webview.stop()
            # Disconnect signals to prevent callbacks during destruction
            try:
                self.webview.urlChanged.disconnect()
                self.webview.loadStarted.disconnect()
                self.webview.loadProgress.disconnect()
                self.webview.loadFinished.disconnect()
                self.webview.titleChanged.disconnect()
            except RuntimeError:
                pass  # Already disconnected

            # Clear the page from webview first
            self.webview.setPage(None)

        # The deletions that wait are run when the program ends before the
        # event loop did (_delete_viewer_objects_before_the_program_ends)
        _being_deleted[:] = [waiting for waiting in _being_deleted if shiboken6.isValid(waiting)]

        # Delete page before profile
        if getattr(self, 'page', None) is not None:
            try:
                self.page.certificateError.disconnect()
            except RuntimeError:
                pass  # Already disconnected
            self.page.deleteLater()
            _being_deleted.append(self.page)
            self.page = None

        # The profile after the page; its temporary folder goes with it
        if getattr(self, 'profile', None) is not None:
            self.profile.setUrlRequestInterceptor(None)
            self.profile.deleteLater()
            _being_deleted.append(self.profile)
            self.profile = None


def get_sandbox_availability() -> dict:
    """
    Get information about available sandbox methods.

    Returns:
        Dictionary with availability info:
        {
            "webengine": bool,
            "firejail": bool,
            "firejail_compatible": bool,  # firejail + non-snap browser
            "external_browser": str or None,
            "firejail_browser": str or None,  # non-snap browser for firejail
            "recommended": str,
        }
    """
    browser = detect_browser(for_firejail=False)
    firejail_browser = detect_browser(for_firejail=True)
    firejail = has_firejail()
    firejail_compatible = firejail and firejail_browser is not None

    if HAS_WEBENGINE:
        recommended = "embedded"
    elif firejail_compatible:
        recommended = "firejail"
    elif browser:
        recommended = "external"
    else:
        recommended = "none"

    return {
        "webengine": HAS_WEBENGINE,
        "firejail": firejail,
        "firejail_compatible": firejail_compatible,
        "external_browser": browser,
        "firejail_browser": firejail_browser,
        "recommended": recommended,
    }
