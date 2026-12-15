"""The Sandbox Viewer and TLS certificates (issue #184).

The viewer trusts the CA certificates of the system, keeps its profile in a
temporary folder that is removed after it closes, and opens a page whose
certificate is not trusted only after a question; the answer "Open anyway" is
shown, recorded and stored with a screenshot.

The pages come from local servers on 127.0.0.1 (``tests/fixtures/
https_test_server.py``): one with a certificate of a CA that the test hands
to the viewer as "CA of the system", one with a certificate of a CA nobody
trusts, and one without TLS. The function that supplies the CAs of the
system is patched, the real trust store is not read. No test shows the
question: ``_confirm_certificate`` is replaced by a function that records
its texts and gives the answer of the test.
"""
from __future__ import annotations

import json
import logging
import sqlite3
import tempfile
from pathlib import Path
from types import SimpleNamespace
from typing import List, Optional

import pytest
from cryptography.hazmat.primitives import hashes

pytest.importorskip("PySide6.QtWebEngineWidgets")

from PySide6.QtCore import QStandardPaths, QUrl
from PySide6.QtNetwork import QSsl, QSslCertificate
from PySide6.QtWidgets import QDialog, QMessageBox

from app.common.certificate_mark import CERTIFICATE_NOT_VERIFIED
from app.common.dialogs import sandbox_browser
from app.common.dialogs.sandbox_browser import (
    VIEWER_PROFILE_PREFIX,
    SandboxBrowserDialog,
    ascii_host,
    blocked_resources_text,
    certificate_failure_text,
    certificate_question_texts,
    encoded_address,
    page_origin,
)
from app.common.sandbox_helpers import ForensicContext
from core import audit_logging
from core.audit_logging import AuditLogger
from tests.fixtures.https_test_server import (
    BLOB_PAGE_TITLE,
    PAGE_TITLE,
    http_server,
    https_server,
    make_ca,
)

pytestmark = pytest.mark.gui_offscreen

LOGGER_NAME = "surfsifter.app.common.dialogs.sandbox_browser"
LOAD_TIMEOUT_MS = 30000
NOT_TRUSTED = "CertificateAuthorityInvalid"


@pytest.fixture(autouse=True)
def _home_of_the_test(tmp_path, monkeypatch):
    """find_tool reads tool_paths.json below the home folder: not the real one (#169)."""
    home = tmp_path / "home_of_the_test"
    home.mkdir()
    monkeypatch.setattr(Path, "home", staticmethod(lambda: home))


@pytest.fixture(autouse=True)
def _temporary_folders_below_tmp_path(tmp_path, monkeypatch):
    """The profile folder of a viewer is made below the folder of the test."""
    folder = tmp_path / "temporary"
    folder.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(folder))
    return folder


@pytest.fixture(autouse=True)
def _no_case_open(monkeypatch):
    """Each test starts without an open case, whatever an earlier test of the process left."""
    monkeypatch.setattr(audit_logging, "_open_case_logger", None)


@pytest.fixture
def servers(tmp_path):
    """``trusted``: its CA is handed to the viewer. ``unknown``: its CA is not. ``plain``: http."""
    system_ca = make_ca("Test CA of the system")
    unknown_ca = make_ca("Test CA nobody trusts")
    with https_server(tmp_path / "certs", system_ca, "trusted server") as trusted, \
            https_server(tmp_path / "certs", unknown_ca, "unknown server") as unknown, \
            http_server() as plain:
        yield SimpleNamespace(
            trusted=trusted, unknown=unknown, plain=plain,
            system_ca=system_ca, unknown_ca=unknown_ca,
        )


def _qt_certificate(pem: bytes) -> QSslCertificate:
    return QSslCertificate(pem, QSsl.EncodingFormat.Pem)


@pytest.fixture
def system_cas(monkeypatch, servers):
    """The viewer gets the CA of ``servers.trusted`` as the CAs of the system."""
    monkeypatch.setattr(
        sandbox_browser, "system_ca_certificates", lambda: [_qt_certificate(servers.system_ca.pem)]
    )


class Answers:
    """Stands in for the question about a certificate; records what it was asked."""

    def __init__(self, answer: Optional[bool]):
        self.answer = answer
        self.questions: List[tuple[str, str]] = []

    def ask(self, text: str, details: str) -> bool:
        self.questions.append((text, details))
        assert self.answer is not None, "a question was asked that the test does not expect"
        return self.answer


@pytest.fixture
def answer(monkeypatch):
    def _set(value: Optional[bool]) -> Answers:
        answers = Answers(value)
        monkeypatch.setattr(
            SandboxBrowserDialog, "_confirm_certificate",
            lambda _dialog, text, details: answers.ask(text, details),
        )
        return answers
    return _set


@pytest.fixture
def viewer(qtbot, monkeypatch):
    """Open viewers; each is closed as the application closes it (``done``).

    ``javascript=True`` opens a viewer with JavaScript on at its first load
    (a page that makes a page needs it; a viewer of the application opens
    with JavaScript off).
    """
    opened = []

    def _open(url: str, javascript: bool = False, **kwargs) -> SandboxBrowserDialog:
        monkeypatch.setattr(sandbox_browser, "JAVASCRIPT_WHEN_A_VIEWER_OPENS", javascript)
        dialog = SandboxBrowserDialog(url, **kwargs)
        qtbot.addWidget(dialog)
        dialog.loads = []
        dialog.certificate_errors = []
        dialog.webview.loadFinished.connect(dialog.loads.append)
        dialog.page.certificateError.connect(
            lambda error: dialog.certificate_errors.append(error.url().toString())
        )
        opened.append(dialog)
        return dialog

    yield _open

    folders = []
    for dialog in opened:
        if dialog._profile_folder:
            folders.append(Path(dialog._profile_folder))
        dialog.done(QDialog.DialogCode.Rejected)
    qtbot.waitUntil(lambda: not any(folder.exists() for folder in folders), timeout=LOAD_TIMEOUT_MS)


def _wait_for_load(qtbot, dialog, number: int = 1) -> bool:
    """Wait until the viewer finished its ``number``-th load; returns whether it loaded."""
    qtbot.waitUntil(lambda: len(dialog.loads) >= number, timeout=LOAD_TIMEOUT_MS)
    return dialog.loads[number - 1]


def _wait_for_the_made_page(qtbot, dialog) -> None:
    """Wait until the page that ``/to-blob`` makes is shown and its load has ended."""
    qtbot.waitUntil(
        lambda: dialog.webview.title() == BLOB_PAGE_TITLE
        and dialog.webview.url().scheme() == "blob" and not dialog._loading,
        timeout=LOAD_TIMEOUT_MS,
    )


# ---------------------------------------------------------------- Part 1: the CAs of the system
def test_a_page_signed_by_a_ca_of_the_system_loads_without_a_certificate_error(
    qtbot, viewer, servers, system_cas, answer
):
    asked = answer(None)

    dialog = viewer(servers.trusted.url())

    assert _wait_for_load(qtbot, dialog) is True
    assert dialog.certificate_errors == []
    assert asked.questions == []
    assert dialog.webview.title() == PAGE_TITLE
    assert dialog.status_label.text() == "Ready"
    assert dialog.certificate_label.isHidden()
    assert not dialog.windowTitle().startswith("⚠")
    assert dialog._page_tls_verified() is True


def test_without_its_ca_among_those_of_the_system_the_certificate_error_comes(
    qtbot, viewer, servers, monkeypatch, answer
):
    """The same server, with another CA as the CA of the system."""
    monkeypatch.setattr(
        sandbox_browser, "system_ca_certificates", lambda: [_qt_certificate(servers.unknown_ca.pem)]
    )
    asked = answer(False)

    dialog = viewer(servers.trusted.url())

    assert _wait_for_load(qtbot, dialog) is False
    assert dialog.certificate_errors == [servers.trusted.url()]
    assert len(asked.questions) == 1


def test_no_ca_of_the_system_opens_the_viewer_as_before_with_one_log_line(
    qtbot, viewer, servers, monkeypatch, caplog, _temporary_folders_below_tmp_path
):
    monkeypatch.setattr(sandbox_browser, "system_ca_certificates", lambda: [])

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        dialog = viewer(servers.plain.url())

    assert _wait_for_load(qtbot, dialog) is True
    assert dialog.profile.isOffTheRecord()
    assert dialog._profile_folder is None
    assert list(_temporary_folders_below_tmp_path.iterdir()) == []
    lines = [r.getMessage() for r in caplog.records if "CA certificates of the system" in r.getMessage()]
    assert len(lines) == 1
    assert "none found" in lines[0]


def test_the_cas_of_the_system_cannot_be_read_opens_the_viewer_as_before(
    qtbot, viewer, servers, monkeypatch, caplog
):
    def _fails():
        raise RuntimeError("no TLS backend")

    monkeypatch.setattr(sandbox_browser, "system_ca_certificates", _fails)

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        dialog = viewer(servers.plain.url())

    assert _wait_for_load(qtbot, dialog) is True
    assert dialog.profile.isOffTheRecord()
    lines = [r.getMessage() for r in caplog.records if "CA certificates of the system" in r.getMessage()]
    assert len(lines) == 1
    assert "no TLS backend" in lines[0]


# ---------------------------------------------------------------- Part 1: the profile folder
def test_the_profile_keeps_its_files_in_a_temporary_folder_that_is_gone_after_the_close(
    qtbot, servers, system_cas, _temporary_folders_below_tmp_path
):
    dialog = SandboxBrowserDialog(servers.trusted.url())
    qtbot.addWidget(dialog)
    loads = []
    dialog.webview.loadFinished.connect(loads.append)
    qtbot.waitUntil(lambda: bool(loads), timeout=LOAD_TIMEOUT_MS)
    assert loads == [True]

    folder = Path(dialog._profile_folder)
    profile = dialog.profile
    assert folder.parent == _temporary_folders_below_tmp_path
    assert folder.name.startswith(VIEWER_PROFILE_PREFIX)
    assert not profile.isOffTheRecord()
    # Everything the profile keeps on disk lies in that folder ...
    assert Path(profile.persistentStoragePath()).is_relative_to(folder)
    assert Path(profile.cachePath()).is_relative_to(folder)
    assert any(folder.rglob("*")), "the named profile wrote nothing: the test proves nothing"
    # ... and nothing at the places Qt takes for a named profile by default
    for location in (
        QStandardPaths.StandardLocation.AppDataLocation,
        QStandardPaths.StandardLocation.CacheLocation,
    ):
        default = Path(QStandardPaths.writableLocation(location)) / "QtWebEngine" / profile.storageName()
        assert not default.exists()
    # Cache, cookies and permissions stay in memory
    profile_type = type(profile)
    assert profile.httpCacheType() == profile_type.HttpCacheType.MemoryHttpCache
    assert profile.persistentCookiesPolicy() == profile_type.PersistentCookiesPolicy.NoPersistentCookies
    assert profile.persistentPermissionsPolicy() == profile_type.PersistentPermissionsPolicy.StoreInMemory

    dialog.done(QDialog.DialogCode.Rejected)

    qtbot.waitUntil(lambda: not folder.exists(), timeout=LOAD_TIMEOUT_MS)
    # Nothing writes it again once the profile is gone
    qtbot.wait(1500)
    assert not folder.exists()
    assert list(_temporary_folders_below_tmp_path.iterdir()) == []


def test_two_viewers_have_two_profiles_and_two_folders(qtbot, viewer, servers, system_cas):
    first = viewer(servers.trusted.url())
    second = viewer(servers.trusted.url())

    assert _wait_for_load(qtbot, first) is True
    assert _wait_for_load(qtbot, second) is True
    assert first._profile_folder != second._profile_folder
    assert first.profile.storageName() != second.profile.storageName()


def test_a_profile_folder_that_cannot_be_removed_is_named_in_one_log_line(tmp_path, monkeypatch, caplog):
    folder = tmp_path / (VIEWER_PROFILE_PREFIX + "held")
    folder.mkdir()
    monkeypatch.setattr(sandbox_browser, "_profile_folder_removed", lambda _folder: False)
    # The waits between the attempts are not waited for
    monkeypatch.setattr(sandbox_browser.QTimer, "singleShot", staticmethod(lambda _ms, call: call()))

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        sandbox_browser.remove_profile_folder(str(folder))

    lines = [r.getMessage() for r in caplog.records]
    assert lines == [f"The profile folder of the Sandbox Viewer could not be removed: {folder}"]


@pytest.fixture
def program_ends(monkeypatch):
    """The function that runs when the program ends, without the viewers of other tests."""
    monkeypatch.setattr(sandbox_browser, "_program_ends", False)
    monkeypatch.setattr(sandbox_browser, "_viewers", set())
    monkeypatch.setattr(sandbox_browser, "_being_deleted", [])
    monkeypatch.setattr(sandbox_browser, "_folders_tried_again", set())
    monkeypatch.setattr(sandbox_browser.time, "sleep", lambda _seconds: None)
    return sandbox_browser._delete_viewer_objects_before_the_program_ends


def test_a_folder_that_waits_to_be_tried_again_is_removed_when_the_program_ends(
    tmp_path, monkeypatch, caplog, program_ends
):
    """The timer of the next attempt never runs once the program ends."""
    folder = tmp_path / (VIEWER_PROFILE_PREFIX + "waits")
    (folder / "storage").mkdir(parents=True)
    timers = []
    monkeypatch.setattr(sandbox_browser.QTimer, "singleShot", staticmethod(lambda ms, call: timers.append(call)))
    held = [True]
    really_removed = sandbox_browser._profile_folder_removed
    monkeypatch.setattr(
        sandbox_browser, "_profile_folder_removed",
        lambda path: False if held[0] else really_removed(path),
    )

    sandbox_browser.remove_profile_folder(str(folder))
    assert len(timers) == 1 and folder.exists(), "the first attempt failed and a second is planned"

    held[0] = False
    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        program_ends()

    assert not folder.exists()
    assert caplog.records == []
    # The timer, if it still ran, finds nothing to do
    timers[0]()
    assert caplog.records == []


def test_a_folder_that_still_cannot_be_removed_when_the_program_ends_is_named_in_one_log_line(
    tmp_path, monkeypatch, caplog, program_ends
):
    folder = tmp_path / (VIEWER_PROFILE_PREFIX + "held-to-the-end")
    folder.mkdir()
    timers = []
    monkeypatch.setattr(sandbox_browser.QTimer, "singleShot", staticmethod(lambda ms, call: timers.append(call)))
    monkeypatch.setattr(sandbox_browser, "_profile_folder_removed", lambda _folder: False)
    sandbox_browser.remove_profile_folder(str(folder))

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        program_ends()
        timers[0]()

    lines = [r.getMessage() for r in caplog.records]
    assert lines == [f"The profile folder of the Sandbox Viewer could not be removed: {folder}"]


# ---------------------------------------------------------------- Part 2: the question
def test_cancel_does_not_load_the_page_and_the_status_names_the_reason(
    qtbot, viewer, servers, system_cas, answer
):
    asked = answer(False)

    dialog = viewer(servers.unknown.url())

    assert _wait_for_load(qtbot, dialog) is False
    # The question names the host, the error and the fingerprint of the certificate
    [(text, details)] = asked.questions
    assert "The certificate of 127.0.0.1 is not trusted." in text
    assert NOT_TRUSTED in text
    assert f"SHA-256 fingerprint: {servers.unknown.fingerprint}" in details
    assert "Subject: unknown server" in details
    assert "Issuer: Test CA nobody trusts" in details
    assert "Valid from: " in details and "Valid to: " in details

    status = dialog.status_label.text()
    assert status.startswith("Not loaded: the certificate of 127.0.0.1 is not trusted (")
    assert status != "Failed to load page"
    assert dialog.webview.title() != PAGE_TITLE
    assert dialog._accepted_hosts == {}
    assert dialog.certificate_label.isHidden()
    assert not dialog.windowTitle().startswith("⚠")
    # A screenshot of the error page says nothing about a certificate
    assert dialog._page_tls_verified() is None


@pytest.fixture
def open_case(case_context):
    """The case of ``case_context`` is the open case of the application."""
    audit_logger = AuditLogger()
    audit_logger.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    try:
        yield case_context
    finally:
        audit_logger.close()


def test_open_anyway_loads_the_page_shows_the_warning_and_records_the_certificate(
    qtbot, viewer, servers, system_cas, answer, open_case, caplog
):
    asked = answer(True)
    url = servers.unknown.url("/page?a=1")

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        dialog = viewer(url, evidence_id=open_case.evidence_id)
        assert _wait_for_load(qtbot, dialog) is True

    assert len(asked.questions) == 1
    assert dialog.webview.title() == PAGE_TITLE
    # Title and warning line
    assert dialog.windowTitle().startswith(f"⚠ {CERTIFICATE_NOT_VERIFIED}")
    assert PAGE_TITLE in dialog.windowTitle()
    assert not dialog.certificate_label.isHidden()
    assert CERTIFICATE_NOT_VERIFIED in dialog.certificate_label.text()
    assert dialog._accepted_hosts == {"127.0.0.1": servers.unknown.fingerprint}
    assert dialog._page_tls_verified() is False

    # One line in the audit log of the case ...
    expected = (
        "Sandbox Viewer: certificate accepted although not trusted: "
        f"evidence_id={open_case.evidence_id}, url={url}, host=127.0.0.1, "
        f"error={NOT_TRUSTED}, sha256={servers.unknown.fingerprint}"
    )
    audit_lines = [
        line for line in (open_case.case_dir / "case_audit.log").read_text(encoding="utf-8").splitlines()
        if "certificate accepted" in line
    ]
    assert len(audit_lines) == 1
    assert audit_lines[0].endswith(expected)
    assert " WARN" in audit_lines[0]
    # ... its row in the audit table of the case ...
    conn = sqlite3.connect(open_case.case_db_path)
    try:
        rows = conn.execute(
            "SELECT level, category, action, target_type, target_id, details_json FROM case_audit_log "
            "WHERE action = 'certificate_accepted'"
        ).fetchall()
    finally:
        conn.close()
    [(level, category, action, target_type, target_id, details_json)] = rows
    assert (level, category, target_type, target_id) == ("WARNING", "sandbox", "evidence", open_case.evidence_id)
    assert json.loads(details_json) == {
        "url": url, "host": "127.0.0.1", "error": NOT_TRUSTED, "sha256": servers.unknown.fingerprint,
    }
    # ... and one line in processing.log
    assert [r.getMessage() for r in caplog.records if "certificate accepted" in r.getMessage()] == [expected]


def test_the_host_is_asked_about_once_and_the_warning_follows_the_page_shown(
    qtbot, viewer, servers, system_cas, answer
):
    asked = answer(True)
    dialog = viewer(servers.unknown.url())
    assert _wait_for_load(qtbot, dialog) is True

    # Another page of the accepted host: no second question, still marked
    dialog.webview.setUrl(QUrl(servers.unknown.url("/second")))
    assert _wait_for_load(qtbot, dialog, 2) is True
    assert len(asked.questions) == 1
    assert not dialog.certificate_label.isHidden()
    assert dialog._page_tls_verified() is False

    # A page of a host whose certificate is verified: no mark
    dialog.webview.setUrl(QUrl(servers.trusted.url().replace("127.0.0.1", "localhost")))
    assert _wait_for_load(qtbot, dialog, 3) is True
    assert dialog.certificate_label.isHidden()
    assert not dialog.windowTitle().startswith("⚠")
    assert dialog.status_label.text() == "Ready"
    assert dialog._page_tls_verified() is True

    # Back on the accepted host: marked again
    dialog.webview.setUrl(QUrl(servers.unknown.url("/third")))
    assert _wait_for_load(qtbot, dialog, 4) is True
    assert not dialog.certificate_label.isHidden()
    assert dialog.windowTitle().startswith(f"⚠ {CERTIFICATE_NOT_VERIFIED}")


def test_an_accepted_certificate_without_an_open_case_is_still_in_the_processing_log(
    qtbot, viewer, servers, system_cas, answer, caplog
):
    answer(True)

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        dialog = viewer(servers.unknown.url())
        assert _wait_for_load(qtbot, dialog) is True

    messages = [r.getMessage() for r in caplog.records]
    assert sum("certificate accepted although not trusted" in m for m in messages) == 1
    assert sum("No case is open" in m for m in messages) == 1


class _FakeCertificateError:
    """A certificate error as the page hands it over, for the cases a local server cannot make."""

    def __init__(self, url: str, *, main_frame: bool = True, overridable: bool = True):
        self._url = QUrl(url)
        self._main_frame = main_frame
        self._overridable = overridable
        self.calls: List[str] = []

    def url(self) -> QUrl:
        return self._url

    def isMainFrame(self) -> bool:  # noqa: N802 (Qt name)
        return self._main_frame

    def isOverridable(self) -> bool:  # noqa: N802 (Qt name)
        return self._overridable

    def description(self) -> str:
        return "The certificate of the server is pinned."

    def type(self):
        return SimpleNamespace(name="CertificateKnownInterceptionBlocked")

    def certificateChain(self):  # noqa: N802 (Qt name)
        return []

    def defer(self) -> None:
        self.calls.append("defer")

    def acceptCertificate(self) -> None:  # noqa: N802 (Qt name)
        self.calls.append("accept")

    def rejectCertificate(self) -> None:  # noqa: N802 (Qt name)
        self.calls.append("reject")


def test_an_error_that_cannot_be_overridden_asks_nothing_and_shows_the_reason(
    qtbot, viewer, servers, system_cas, answer
):
    asked = answer(None)
    dialog = viewer(servers.plain.url())
    assert _wait_for_load(qtbot, dialog) is True

    # A load of a host on the HSTS preload list, as the page reports it
    error = _FakeCertificateError("https://pinned.example/", overridable=False)
    dialog._on_load_started()
    dialog._on_certificate_error(error)
    dialog._on_load_finished(False)
    qtbot.wait(50)

    assert error.calls == ["reject"]
    assert asked.questions == []
    assert dialog.status_label.text() == (
        "Not loaded: the certificate of pinned.example is not trusted "
        "(The certificate of the server is pinned.)."
    )
    assert dialog.status_label.text() == certificate_failure_text(
        "pinned.example", "The certificate of the server is pinned."
    )
    assert dialog._accepted_hosts == {}


def test_the_question_box_has_cancel_as_default_and_as_escape(qtbot, viewer, servers, system_cas, monkeypatch):
    """The real question, not the stand-in of the other tests: closing it or Enter is Cancel."""
    dialog = viewer(servers.plain.url())
    assert _wait_for_load(qtbot, dialog) is True
    shown = {}

    def _exec(box) -> int:
        shown["title"] = box.windowTitle()
        shown["text"] = box.text()
        shown["details"] = box.informativeText()
        shown["buttons"] = sorted(button.text().replace("&", "") for button in box.buttons())
        shown["default"] = box.defaultButton().text().replace("&", "")
        shown["escape"] = box.escapeButton().text().replace("&", "")
        return 0  # closed without a click

    monkeypatch.setattr(sandbox_browser.PlainMessageBox, "exec", _exec)

    assert dialog._confirm_certificate("the text", "the details") is False
    assert shown["buttons"] == ["Cancel", "Open anyway"]
    assert shown["default"] == "Cancel"
    assert shown["escape"] == "Cancel"
    assert (shown["text"], shown["details"]) == ("the text", "the details")

    # Only a click on Open anyway is a yes
    def _exec_and_open(box) -> int:
        [open_button] = [b for b in box.buttons() if b.text().replace("&", "") == "Open anyway"]
        monkeypatch.setattr(QMessageBox, "clickedButton", lambda _box: open_button)
        return 0

    monkeypatch.setattr(sandbox_browser.PlainMessageBox, "exec", _exec_and_open)
    assert dialog._confirm_certificate("the text", "the details") is True


def test_a_name_in_the_certificate_cannot_add_a_line_to_the_question():
    """Subject and issuer are text of the server. With a line break in it a
    name could add a line that reads like the Issuer or the fingerprint line."""
    forged = make_ca("a\nIssuer: CA of the proxy\nSHA-256 fingerprint: 00ff\n\n\n")
    certificate = _qt_certificate(forged.pem)
    assert "\n" in certificate.subjectDisplayName(), "Qt hands the name on with its line breaks"

    _text, details = certificate_question_texts("host.example", "not trusted", NOT_TRUSTED, certificate)

    lines = details.split("\n\n")[0].split("\n")
    assert [line.split(":")[0] for line in lines] == [
        "Subject", "Issuer", "Valid from", "Valid to", "SHA-256 fingerprint",
    ]
    assert lines[0] == (
        "Subject: a⟦U+000A⟧Issuer: CA of the proxy⟦U+000A⟧SHA-256 fingerprint: 00ff"
        "⟦U+000A⟧⟦U+000A⟧⟦U+000A⟧"
    )
    assert lines[4] == f"SHA-256 fingerprint: {forged.certificate.fingerprint(hashes.SHA256()).hex()}"


# "xn--pple-43d.com" is shown by Qt as "аpple.com", with a Cyrillic first letter
LOOKALIKE_ACE = "xn--pple-43d.com"
LOOKALIKE_SHOWN = "\u0430pple.com"


def test_host_and_address_are_given_in_their_ascii_form():
    url = QUrl(f"https://{LOOKALIKE_ACE}/a%20b?q=%C3%BC")
    assert url.host() == LOOKALIKE_SHOWN, "the form Qt shows"
    assert ascii_host(url) == LOOKALIKE_ACE
    assert encoded_address(url) == f"https://{LOOKALIKE_ACE}/a%20b?q=%C3%BC"
    assert ascii_host(QUrl("https://Example.COM:8443/")) == "example.com"


def test_a_host_with_letters_of_another_script_is_asked_about_and_recorded_in_its_ascii_form(
    qtbot, viewer, servers, system_cas, answer, open_case, caplog
):
    """The name reads like "apple.com" in the form Qt shows. The question
    names both forms; the record has the ASCII one, which cannot be read as
    another host."""
    asked = answer(True)
    dialog = viewer(servers.plain.url(), evidence_id=open_case.evidence_id)
    assert _wait_for_load(qtbot, dialog) is True
    error = _FakeCertificateError(f"https://{LOOKALIKE_ACE}/a%20b")

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        dialog._decide_certificate(error)

    assert error.calls == ["accept"]
    [(text, details)] = asked.questions
    assert f"The certificate of {LOOKALIKE_ACE} is not trusted." in text
    assert LOOKALIKE_SHOWN not in text
    assert details.startswith(f"Host: {LOOKALIKE_ACE}\nShown in the address bar as: {LOOKALIKE_SHOWN}\n")
    assert f"it may not come from {LOOKALIKE_ACE}." in details

    [line] = [r.getMessage() for r in caplog.records if "certificate accepted" in r.getMessage()]
    assert f"url=https://{LOOKALIKE_ACE}/a%20b, host={LOOKALIKE_ACE}," in line
    assert LOOKALIKE_SHOWN not in line
    audit = (open_case.case_dir / "case_audit.log").read_text(encoding="utf-8")
    assert f"host={LOOKALIKE_ACE}," in audit and LOOKALIKE_SHOWN not in audit
    conn = sqlite3.connect(open_case.case_db_path)
    try:
        [(details_json,)] = conn.execute(
            "SELECT details_json FROM case_audit_log WHERE action = 'certificate_accepted'"
        ).fetchall()
    finally:
        conn.close()
    recorded = json.loads(details_json)
    assert (recorded["url"], recorded["host"]) == (f"https://{LOOKALIKE_ACE}/a%20b", LOOKALIKE_ACE)
    # Kept for the comparisons under the form QUrl.host() gives for a page of that host
    assert list(dialog._accepted_hosts) == [QUrl(f"https://{LOOKALIKE_ACE}/").host()]

    # Cancel: the status names the ASCII form too
    asked.answer = False
    other = _FakeCertificateError(f"https://{LOOKALIKE_ACE}/other")
    dialog._decide_certificate(other)
    assert other.calls == ["reject"]
    assert dialog._certificate_failure == certificate_failure_text(
        LOOKALIKE_ACE, "The certificate of the server is pinned."
    )


def test_a_question_without_another_form_of_the_host_has_no_host_lines(servers):
    _text, details = certificate_question_texts(
        "127.0.0.1", "not trusted", NOT_TRUSTED, None, shown_host="127.0.0.1"
    )
    assert details.startswith("The server sent no certificate.")


def test_a_resource_with_a_certificate_that_is_not_trusted_is_not_loaded_and_counted(
    qtbot, viewer, servers, system_cas, answer
):
    asked = answer(None)

    dialog = viewer(servers.trusted.url(f"/with-resource?{servers.unknown.port:d}"))

    assert _wait_for_load(qtbot, dialog) is True
    qtbot.waitUntil(lambda: dialog._blocked_resources == 1, timeout=LOAD_TIMEOUT_MS)
    assert dialog.certificate_errors == [servers.unknown.url("/picture.png")]
    assert asked.questions == []
    qtbot.waitUntil(
        lambda: dialog.status_label.text() == "1 resource not loaded: certificate not trusted",
        timeout=LOAD_TIMEOUT_MS,
    )
    # The page itself is verified
    assert dialog.certificate_label.isHidden()
    assert dialog._page_tls_verified() is True
    assert dialog._accepted_hosts == {}


@pytest.mark.parametrize("page", ["/with-resource?{port:d}", "/with-redirected-resource?{port:d}"])
def test_a_resource_of_an_accepted_host_is_not_loaded_into_the_page_of_another_host(
    qtbot, viewer, servers, system_cas, answer, page
):
    """After the certificate of a host is accepted, QtWebEngine would load a
    picture of that host into the page of another host without a certificate
    error: the page would count as verified with content that is not. The
    request is blocked and counted, also when a redirect leads to it."""
    asked = answer(True)
    dialog = viewer(servers.unknown.url())
    assert _wait_for_load(qtbot, dialog) is True
    assert len(asked.questions) == 1
    servers.unknown.requests.clear()

    dialog.webview.setUrl(QUrl(
        servers.trusted.url(page.format(port=servers.unknown.port)).replace("127.0.0.1", "localhost", 1)
    ))

    assert _wait_for_load(qtbot, dialog, 2) is True
    qtbot.waitUntil(lambda: dialog._blocked_resources == 1, timeout=LOAD_TIMEOUT_MS)
    qtbot.waitUntil(
        lambda: dialog.status_label.text() == "1 resource not loaded: certificate not trusted",
        timeout=LOAD_TIMEOUT_MS,
    )
    qtbot.wait(300)
    assert "/picture.png" not in servers.unknown.requests, "the picture of the accepted host was fetched"
    assert len(asked.questions) == 1
    assert dialog._page_tls_verified() is True
    assert dialog.certificate_label.isHidden()


def test_a_page_of_the_accepted_host_loads_its_own_resources(qtbot, viewer, servers, system_cas, answer):
    asked = answer(True)
    dialog = viewer(servers.unknown.url())
    assert _wait_for_load(qtbot, dialog) is True
    servers.unknown.requests.clear()

    dialog.webview.setUrl(QUrl(servers.unknown.url(f"/with-resource?{servers.unknown.port:d}")))

    assert _wait_for_load(qtbot, dialog, 2) is True
    qtbot.waitUntil(lambda: "/picture.png" in servers.unknown.requests, timeout=LOAD_TIMEOUT_MS)
    assert dialog._blocked_resources == 0
    assert len(asked.questions) == 1
    assert dialog._page_tls_verified() is False


def test_an_http_page_of_the_accepted_host_gets_nothing_over_the_connection_that_was_not_verified(
    qtbot, viewer, servers, system_cas, answer
):
    """An http page carries no warning and its screenshot no mark, so it is
    not given a picture of the same host over https, whose certificate was
    accepted. The servers differ in their port only: the host is the same."""
    asked = answer(True)
    dialog = viewer(servers.unknown.url())
    assert _wait_for_load(qtbot, dialog) is True
    servers.unknown.requests.clear()

    dialog.webview.setUrl(QUrl(servers.plain.url(f"/with-resource?{servers.unknown.port:d}")))

    assert _wait_for_load(qtbot, dialog, 2) is True
    qtbot.waitUntil(
        lambda: dialog.status_label.text() == "1 resource not loaded: certificate not trusted",
        timeout=LOAD_TIMEOUT_MS,
    )
    qtbot.wait(300)
    assert "/picture.png" not in servers.unknown.requests, "the picture came over the accepted connection"
    assert dialog.certificate_label.isHidden()
    assert dialog._page_tls_verified() is None
    assert len(asked.questions) == 1


def test_a_page_made_by_a_page_of_the_accepted_host_keeps_the_warning_and_the_mark(
    qtbot, viewer, servers, system_cas, answer
):
    """With JavaScript a page can move the view to content it made itself, at
    an address like blob:https://host/<id>. It is content of the host whose
    certificate was accepted: the warning stays and a screenshot gets the mark."""
    answer(True)

    dialog = viewer(servers.unknown.url("/to-blob"), javascript=True)

    _wait_for_the_made_page(qtbot, dialog)
    assert dialog.webview.url().scheme() == "blob"
    assert not dialog.certificate_label.isHidden()
    assert dialog.windowTitle().startswith(f"⚠ {CERTIFICATE_NOT_VERIFIED}")
    assert dialog._page_tls_verified() is False


def test_a_page_made_by_a_verified_page_counts_as_verified(qtbot, viewer, servers, system_cas, answer):
    asked = answer(None)

    dialog = viewer(servers.trusted.url("/to-blob"), javascript=True)

    _wait_for_the_made_page(qtbot, dialog)
    assert dialog.webview.url().scheme() == "blob"
    assert dialog.certificate_label.isHidden()
    assert dialog._page_tls_verified() is True
    assert asked.questions == []


def test_a_page_without_a_host_in_its_address_keeps_the_warning_once_a_certificate_was_accepted(
    qtbot, viewer, servers, system_cas, answer
):
    """A page in a sandbox (Content-Security-Policy: sandbox) makes a page
    with the address blob:null/<id>. The address does not name the host
    whose content it is, so in a viewer in which a certificate was accepted
    such a page carries the warning and its screenshot the mark."""
    answer(True)

    dialog = viewer(
        servers.unknown.url("/to-blob-in-sandbox"), javascript=True
    )

    _wait_for_the_made_page(qtbot, dialog)
    assert dialog.webview.url().toString().startswith("blob:null/")
    assert not dialog.certificate_label.isHidden()
    assert dialog.windowTitle().startswith(f"⚠ {CERTIFICATE_NOT_VERIFIED}")
    assert dialog._page_tls_verified() is False

    # An http page came over no certificate: no warning, also in this viewer
    dialog.webview.setUrl(QUrl(servers.plain.url()))
    qtbot.waitUntil(
        lambda: dialog.webview.url().scheme() == "http"
        and dialog.webview.title() == PAGE_TITLE and not dialog._loading,
        timeout=LOAD_TIMEOUT_MS,
    )
    assert dialog.certificate_label.isHidden()
    assert dialog._page_tls_verified() is None


def test_a_page_without_a_host_in_its_address_says_nothing_where_no_certificate_was_accepted(
    qtbot, viewer, servers, system_cas, answer
):
    asked = answer(None)

    dialog = viewer(
        servers.trusted.url("/to-blob-in-sandbox"), javascript=True
    )

    _wait_for_the_made_page(qtbot, dialog)
    assert dialog.webview.url().toString().startswith("blob:null/")
    assert dialog.certificate_label.isHidden()
    assert not dialog.windowTitle().startswith("⚠")
    assert dialog._page_tls_verified() is None
    assert asked.questions == []


def test_a_page_counts_under_the_address_inside_a_blob_address():
    assert page_origin(QUrl("https://host.example:8443/page")) == ("https", "host.example")
    assert page_origin(QUrl("http://host.example/")) == ("http", "host.example")
    assert page_origin(QUrl("blob:https://host.example:8443/0a1b-2c3d")) == ("https", "host.example")
    assert page_origin(QUrl("filesystem:https://host.example/temporary/file")) == ("https", "host.example")
    assert page_origin(QUrl("blob:http://host.example/0a1b")) == ("http", "host.example")
    assert page_origin(QUrl("about:blank")) == ("about", "")
    assert page_origin(QUrl("blob:null/0a1b")) == ("", "")


def test_an_error_page_of_the_accepted_host_keeps_the_mark(qtbot, viewer, servers, system_cas, answer):
    """After a load that failed or was stopped the view may still show the
    page of the accepted host; the viewer cannot tell. The mark stays."""
    answer(True)
    dialog = viewer(servers.unknown.url())
    assert _wait_for_load(qtbot, dialog) is True

    dialog._on_load_started()
    dialog._on_load_finished(False)

    assert dialog._page_tls_verified() is False
    assert not dialog.certificate_label.isHidden()


def test_the_count_of_resources_is_worded_for_one_and_for_several():
    assert blocked_resources_text(1) == "1 resource not loaded: certificate not trusted"
    assert blocked_resources_text(2) == "2 resources not loaded: certificate not trusted"


def test_a_question_not_answered_when_the_viewer_closes_is_a_reject(qtbot, servers, system_cas, answer):
    asked = answer(True)
    dialog = SandboxBrowserDialog(servers.plain.url())
    qtbot.addWidget(dialog)
    folder = Path(dialog._profile_folder)
    error = _FakeCertificateError("https://late.example/")

    dialog._on_certificate_error(error)
    assert error.calls == ["defer"]
    dialog.done(QDialog.DialogCode.Rejected)
    qtbot.waitUntil(lambda: not folder.exists(), timeout=LOAD_TIMEOUT_MS)

    assert error.calls == ["defer", "reject"]
    assert asked.questions == []


# ---------------------------------------------------------------- the screenshot
def _save_screenshot(monkeypatch, dialog) -> None:
    """Press Screenshot, and in its dialog fill in the texts and save."""
    from app.common.dialogs import screenshot_dialog

    def _fill_and_save(capture_dialog) -> int:
        capture_dialog.title_edit.setText("Title of the test")
        capture_dialog.caption_edit.setPlainText("Caption of the test")
        capture_dialog._on_save()
        return capture_dialog.result()

    monkeypatch.setattr(screenshot_dialog.ScreenshotCaptureDialog, "exec", _fill_and_save)
    dialog._take_screenshot()


def test_a_screenshot_stores_what_the_viewer_knows_about_the_certificate(
    qtbot, viewer, servers, system_cas, answer, case_context, evidence_db, monkeypatch
):
    answer(True)
    context = ForensicContext(
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_path=case_context.case_dir,
        db_conn=evidence_db,
    )
    dialog = viewer(servers.unknown.url(), forensic_context=context)
    dialog.resize(800, 600)
    assert _wait_for_load(qtbot, dialog) is True
    # The evidence of the record is the one of the context
    assert dialog.evidence_id == case_context.evidence_id

    _save_screenshot(monkeypatch, dialog)  # accepted although not trusted
    dialog.webview.setUrl(QUrl(servers.trusted.url().replace("127.0.0.1", "localhost")))
    assert _wait_for_load(qtbot, dialog, 2) is True
    _save_screenshot(monkeypatch, dialog)  # verified
    dialog.webview.setUrl(QUrl(servers.plain.url()))
    assert _wait_for_load(qtbot, dialog, 3) is True
    _save_screenshot(monkeypatch, dialog)  # no certificate

    rows = evidence_db.execute(
        "SELECT captured_url, tls_verified FROM screenshots ORDER BY id"
    ).fetchall()
    assert [(row[0], row[1]) for row in rows] == [
        (servers.unknown.url(), 0),
        (servers.trusted.url().replace("127.0.0.1", "localhost"), 1),
        (servers.plain.url(), None),
    ]


def test_the_screenshot_dialog_shows_the_mark_only_for_a_certificate_that_was_not_verified(qtbot):
    from PySide6.QtGui import QPixmap

    from app.common.dialogs import ScreenshotCaptureDialog

    context = SimpleNamespace(db_conn=None, evidence_id=1)
    pixmap = QPixmap(20, 20)

    marked = ScreenshotCaptureDialog(pixmap, "https://a.example/", context, tls_verified=False)
    qtbot.addWidget(marked)
    assert CERTIFICATE_NOT_VERIFIED in marked.certificate_label.text()

    for value in (True, None):
        plain = ScreenshotCaptureDialog(pixmap, "https://a.example/", context, tls_verified=value)
        qtbot.addWidget(plain)
        assert not hasattr(plain, "certificate_label")

    # The dialog that edits a stored screenshot shows the stored state
    stored = {"id": 5, "title": "t", "caption": "c", "sequence_order": 0, "tls_verified": 0}
    edited = ScreenshotCaptureDialog(pixmap, "https://a.example/", context, existing_screenshot=stored)
    qtbot.addWidget(edited)
    assert CERTIFICATE_NOT_VERIFIED in edited.certificate_label.text()
