"""Every address opened from the case is recorded (issue #207).

Open in Sandbox Viewer, Open with Firejail and Open External of the viewer
each write one entry ``Sandbox URL open: method=..., browser=...,
evidence_id=..., url=...`` to ``processing.log`` and to the audit log of the case
(``case_audit.log`` and a row in ``case_audit_log``). Open External writes
the address the viewer shows, with the evidence id of the viewer, and
nothing when the start fails. The address goes to the log writers as it is.

No program is started: ``subprocess.Popen``, ``subprocess.run`` and the
lookups of the programs are replaced.
"""
from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.common import sandbox_helpers
from app.common.dialogs import sandbox_browser
from core import audit_logging
from core.audit_logging import AuditLogger
from core.logging import OneLineFormatter

pytestmark = pytest.mark.gui_offscreen

FIREJAIL = "/opt/jail/bin/firejail"
CHROMIUM = "/usr/bin/chromium"
FIREFOX = "/usr/bin/firefox"
CERTUTIL = "/usr/bin/certutil"
MODUTIL = "/usr/bin/modutil"
MODULE = "/usr/lib/x86_64-linux-gnu/pkcs11/p11-kit-trust.so"
# Port 9 refuses at once: the viewer loads nothing from the network
OPENED = "http://127.0.0.1:9/opened"
SHOWN = "http://127.0.0.1:9/followed-later?a=1"
ENTRY = "Sandbox URL open:"


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


@pytest.fixture(autouse=True)
def _no_case_open(monkeypatch):
    """No case of an earlier test of the process is open."""
    monkeypatch.setattr(audit_logging, "_open_case_logger", None)


@pytest.fixture
def open_case(case_context):
    """The case of ``case_context`` is the open case of the application."""
    audit_logger = AuditLogger()
    audit_logger.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    try:
        yield case_context
    finally:
        audit_logger.close()


@pytest.fixture
def messages(monkeypatch):
    shown = []
    for module in (sandbox_helpers, sandbox_browser):
        monkeypatch.setattr(module.QMessageBox, "warning", lambda *a: shown.append(a[1]))
        monkeypatch.setattr(module.QMessageBox, "information", lambda *a: shown.append(a[1]))
    return shown


@pytest.fixture
def system(monkeypatch, tmp_path):
    """A Linux system with the programs of ``system.programs``; records each start.

    A temporary folder (of the viewer or of a browser) is made below ``tmp_path``.
    """
    state = SimpleNamespace(programs={"firejail": FIREJAIL, "chromium": CHROMIUM}, starts=[], start_error=None)
    made = []

    def _mkdtemp(prefix="", **_kwargs):
        folder = tmp_path / f"{prefix}{len(made):d}"
        folder.mkdir()
        made.append(folder)
        return str(folder)

    def _popen(command, **_options):
        state.starts.append(list(command))
        if state.start_error is not None:
            raise state.start_error
        return MagicMock()

    monkeypatch.setattr(sandbox_browser.platform, "system", lambda: "Linux")
    monkeypatch.setattr(
        sandbox_browser.executable_lookup, "find_executable", lambda name, path=None: state.programs.get(name)
    )
    monkeypatch.setattr(sandbox_browser, "find_tool", lambda name: state.programs.get(name))
    monkeypatch.setattr(sandbox_browser, "find_p11_kit_trust", lambda: MODULE)
    monkeypatch.setattr(sandbox_browser, "is_snap_browser", lambda _path: False)
    monkeypatch.setattr(
        sandbox_browser.subprocess, "run", lambda command, **_o: SimpleNamespace(returncode=0, stdout="", stderr="")
    )
    monkeypatch.setattr(sandbox_browser.subprocess, "Popen", _popen)
    monkeypatch.setattr(sandbox_browser.tempfile, "mkdtemp", _mkdtemp)
    return state


class _View:
    """Stands in for the web view: the page shown is the address given."""

    def __init__(self, address):
        self.address = address

    def url(self):
        from PySide6.QtCore import QUrl

        return QUrl(self.address)


@contextmanager
def _showing(dialog, address):
    real_view = dialog.webview
    dialog.webview = _View(address)
    try:
        yield
    finally:
        dialog.webview = real_view


def _viewer(qtbot, evidence_id):
    pytest.importorskip("PySide6.QtWebEngineWidgets")
    dialog = sandbox_browser.SandboxBrowserDialog(OPENED, evidence_id=evidence_id)
    qtbot.addWidget(dialog)
    return dialog


def _processing_entries(caplog):
    return [r for r in caplog.records if r.getMessage().startswith(ENTRY)]


def _case_audit_entries(case):
    log = case.case_dir / "case_audit.log"
    return [line for line in log.read_text(encoding="utf-8").splitlines() if ENTRY in line]


def _case_audit_rows(case):
    conn = sqlite3.connect(case.case_db_path)
    try:
        rows = conn.execute(
            "SELECT level, category, target_type, target_id, details_json FROM case_audit_log "
            "WHERE action = 'url_opened' ORDER BY id"
        ).fetchall()
    finally:
        conn.close()
    return [(level, category, target_type, target_id, json.loads(details))
            for level, category, target_type, target_id, details in rows]


# ---------------------------------------------------------------- Open External
def test_open_external_records_the_address_shown_with_the_evidence_id(
    qtbot, system, open_case, messages, caplog
):
    caplog.set_level(logging.INFO, logger="surfsifter")
    evidence_id = open_case.evidence_id
    dialog = _viewer(qtbot, evidence_id)

    with _showing(dialog, SHOWN):
        dialog._open_external()

    assert messages == []
    assert system.starts and system.starts[0][0] == FIREJAIL
    expected = (
        f"{ENTRY} method=firejail, browser=chromium, "
        f"evidence_id={evidence_id:d}, firejail={FIREJAIL}, url={SHOWN}"
    )
    assert [r.getMessage() for r in _processing_entries(caplog)] == [expected]
    [line] = _case_audit_entries(open_case)
    assert line.endswith(expected)
    assert _case_audit_rows(open_case) == [(
        "INFO", "sandbox", "evidence", evidence_id,
        {"url": SHOWN, "method": "firejail", "browser": "chromium", "firejail": FIREJAIL},
    )]


def test_open_external_without_firejail_names_the_method_and_no_firejail(
    qtbot, system, open_case, messages, caplog
):
    caplog.set_level(logging.INFO, logger="surfsifter")
    system.programs.pop("firejail")
    dialog = _viewer(qtbot, open_case.evidence_id)

    with _showing(dialog, SHOWN):
        dialog._open_external()

    [record] = _processing_entries(caplog)
    assert record.getMessage().endswith(
        f"method=disposable-profile, browser=chromium, evidence_id={open_case.evidence_id:d}, url={SHOWN}"
    )
    [row] = _case_audit_rows(open_case)
    assert "firejail" not in row[4]


def test_open_external_records_nothing_when_the_start_fails(qtbot, system, open_case, messages, caplog):
    caplog.set_level(logging.INFO, logger="surfsifter")
    system.start_error = FileNotFoundError(FIREJAIL)
    dialog = _viewer(qtbot, open_case.evidence_id)

    with _showing(dialog, SHOWN):
        dialog._open_external()

    assert messages == ["Error"]
    assert system.starts, "a start was tried"
    assert _processing_entries(caplog) == []
    assert _case_audit_entries(open_case) == []
    assert _case_audit_rows(open_case) == []


def test_open_external_of_an_error_page_records_nothing(qtbot, system, open_case, messages, caplog):
    caplog.set_level(logging.INFO, logger="surfsifter")
    dialog = _viewer(qtbot, open_case.evidence_id)

    with _showing(dialog, "chrome-error://chromewebdata/"):
        dialog._open_external()

    assert system.starts == []
    assert _processing_entries(caplog) == []
    assert _case_audit_rows(open_case) == []


# ---------------------------------------------------------------- each of the three ways
def _open_in_viewer(qtbot, monkeypatch, evidence_id):
    pytest.importorskip("PySide6.QtWebEngineWidgets")
    shown = []
    monkeypatch.setattr(sandbox_browser.SandboxBrowserDialog, "exec", lambda self: shown.append(self) or 0)
    assert sandbox_helpers.open_in_embedded_sandbox(OPENED, None, evidence_id) is True
    for dialog in shown:
        qtbot.addWidget(dialog)
    return OPENED, "embedded-webengine", "QtWebEngine"


def _open_with_firejail(qtbot, monkeypatch, evidence_id):
    assert sandbox_helpers.open_with_firejail(OPENED, evidence_id=evidence_id) is True
    return OPENED, "firejail", "chromium"


def _open_external(qtbot, monkeypatch, evidence_id):
    dialog = _viewer(qtbot, evidence_id)
    with _showing(dialog, SHOWN):
        dialog._open_external()
    return SHOWN, "firejail", "chromium"


@pytest.mark.parametrize(
    "open_address", [_open_in_viewer, _open_with_firejail, _open_external],
    ids=["Open in Sandbox Viewer", "Open with Firejail", "Open External"],
)
def test_each_way_writes_its_entry_to_the_audit_log_of_the_case(
    qtbot, monkeypatch, system, open_case, messages, caplog, open_address
):
    caplog.set_level(logging.INFO, logger="surfsifter")
    evidence_id = open_case.evidence_id

    url, method, browser = open_address(qtbot, monkeypatch, evidence_id)

    assert messages == []
    [line] = _case_audit_entries(open_case)
    assert line.endswith(f"{ENTRY} method={method}, browser={browser}, evidence_id={evidence_id:d}, url={url}") or (
        f"{ENTRY} method={method}, browser={browser}, evidence_id={evidence_id:d}, firejail=" in line
        and line.endswith(f", url={url}")
    )
    [row] = _case_audit_rows(open_case)
    assert row[:4] == ("INFO", "sandbox", "evidence", evidence_id)
    assert (row[4]["url"], row[4]["method"], row[4]["browser"]) == (url, method, browser)
    # The same entry is in processing.log
    [record] = _processing_entries(caplog)
    assert line.endswith(record.getMessage())


def test_without_an_open_case_the_entry_is_in_processing_log_and_a_line_says_so(
    qtbot, system, messages, caplog
):
    caplog.set_level(logging.INFO, logger="surfsifter")

    assert sandbox_helpers.open_with_firejail(OPENED, evidence_id=3) is True

    [record] = _processing_entries(caplog)
    assert "evidence_id=3" in record.getMessage()
    assert any(
        r.getMessage() == "No case is open: the opened address is not in an audit log of a case"
        for r in caplog.records
    )


# ---------------------------------------------------------------- the values as they are
def test_an_address_with_a_line_break_is_one_line_in_each_log(qtbot, system, open_case, messages, caplog):
    """The text of the evidence goes to the log writers as it is; they write the break as an escape."""
    caplog.set_level(logging.INFO, logger="surfsifter")
    forged = "2026-01-01T00:00:00Z INFO  [case.CASE-1] Case closed"
    address = f"http://127.0.0.1:9/a\n{forged}"

    assert sandbox_helpers.open_with_firejail(address, evidence_id=open_case.evidence_id) is True

    # processing.log: the record holds the text as it is, its line has the escape
    [record] = _processing_entries(caplog)
    assert record.getMessage().endswith(f"url={address}")
    written = OneLineFormatter("%(message)s").format(record)
    assert "\n" not in written
    assert written.endswith(f"url=http://127.0.0.1:9/a\\n{forged}")

    # case_audit.log: one line, no line of its own for the text after the break
    lines = (open_case.case_dir / "case_audit.log").read_text(encoding="utf-8").splitlines()
    [line] = [line for line in lines if ENTRY in line]
    assert line.endswith(f"url=http://127.0.0.1:9/a\\n{forged}")
    assert not any(line.startswith("2026-01-01T00:00:00Z") for line in lines)

    # The table keeps the value unchanged
    [row] = _case_audit_rows(open_case)
    assert row[4]["url"] == address


# ---------------------------------------------------------------- the Firefox trust step
@pytest.mark.parametrize("trusted", [True, False], ids=["done", "not done"])
def test_the_entry_of_a_firefox_start_says_what_the_trust_step_did(
    qtbot, system, open_case, messages, caplog, trusted
):
    caplog.set_level(logging.INFO, logger="surfsifter")
    system.programs = {"firejail": FIREJAIL, "firefox": FIREFOX, "modutil": MODUTIL}
    if trusted:
        system.programs["certutil"] = CERTUTIL

    assert sandbox_helpers.open_with_firejail(OPENED, evidence_id=open_case.evidence_id) is True

    [record] = _processing_entries(caplog)
    [line] = _case_audit_entries(open_case)
    [row] = _case_audit_rows(open_case)
    trust = row[4]["firefox_system_trust"]
    if trusted:
        assert trust.startswith(f"done; run: {CERTUTIL} -N -d sql:")
        assert f"; {MODUTIL} -dbdir sql:" in trust
        assert trust.endswith(f"-add p11-kit-trust -libfile {MODULE} -force")
    else:
        assert trust == "not done: certutil not found"
    assert record.getMessage().endswith(f", firejail={FIREJAIL}, firefox_system_trust={trust}, url={OPENED}")
    assert line.endswith(record.getMessage())
