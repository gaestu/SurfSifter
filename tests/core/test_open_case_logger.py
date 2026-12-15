"""The audit logger of the open case, and the record of an accepted certificate (issue #184).

A dialog opened from a tab has no reference to the ``AuditLogger`` of the main
window. ``core.audit_logging.open_case_logger`` gives it the logger of the
case that is open; the Sandbox Viewer writes there that a certificate was
accepted although it is not trusted.
"""
from __future__ import annotations

import json
import sqlite3

import pytest

from core import audit_logging
from core.audit_logging import AuditLogger, open_case_logger


@pytest.fixture(autouse=True)
def _no_case_open(monkeypatch):
    """Each test starts without an open case, whatever an earlier test of the process left."""
    monkeypatch.setattr(audit_logging, "_open_case_logger", None)
    yield
    assert open_case_logger() is None, "the test left a case open"


def test_no_case_open_gives_none() -> None:
    assert open_case_logger() is None


def test_the_logger_of_the_case_that_was_opened_is_given_until_it_is_closed(case_context) -> None:
    audit_logger = AuditLogger()
    case_logger = audit_logger.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    try:
        assert open_case_logger() is case_logger
    finally:
        audit_logger.close()
    assert open_case_logger() is None


def test_opening_another_case_replaces_it(case_context, tmp_path) -> None:
    audit_logger = AuditLogger()
    first = audit_logger.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    other = tmp_path / "other_case"
    other.mkdir()
    try:
        second = audit_logger.set_case(other, "CASE-2", case_context.case_db_path)
        assert second is not first
        assert open_case_logger() is second
    finally:
        audit_logger.close()


def test_closing_a_logger_that_is_not_the_open_one_keeps_the_open_one(case_context, tmp_path) -> None:
    """A second AuditLogger (a test, a tool) does not take the open case away when it closes."""
    opened_first = AuditLogger()
    other = tmp_path / "other_case"
    other.mkdir()
    opened_first.set_case(other, "CASE-0", case_context.case_db_path)
    opened_last = AuditLogger()
    case_logger = opened_last.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    try:
        opened_first.close()
        assert open_case_logger() is case_logger
    finally:
        opened_last.close()
        opened_first.close()


def test_an_accepted_certificate_is_one_line_in_the_log_and_one_row_in_the_table(case_context) -> None:
    audit_logger = AuditLogger()
    case_logger = audit_logger.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    # Text from a server and from the evidence: a line break must not start a second record
    url = "https://bad.example/a\n2026-01-01T00:00:00Z INFO  [case.CASE-1] Case opened"
    fingerprint = "ab" * 32
    try:
        case_logger.log_certificate_accepted(7, url, "bad.example", "CertificateAuthorityInvalid", fingerprint)
    finally:
        audit_logger.close()

    lines = (case_context.case_dir / "case_audit.log").read_text(encoding="utf-8").splitlines()
    accepted = [line for line in lines if "certificate accepted" in line]
    assert len(accepted) == 1
    assert " WARN" in accepted[0]
    assert "evidence_id=7" in accepted[0]
    assert "host=bad.example" in accepted[0]
    assert "error=CertificateAuthorityInvalid" in accepted[0]
    assert f"sha256={fingerprint}" in accepted[0]
    # The line break of the URL started no line of its own: the text after it
    # is inside the record, and the log has its three records (opened,
    # accepted, closed) on three lines
    assert accepted[0].endswith(
        "error=CertificateAuthorityInvalid, sha256=" + fingerprint
    )
    assert "[case.CASE-1] Case opened, host=bad.example" in accepted[0]
    assert not any(line.startswith("2026-01-01T00:00:00Z") for line in lines)
    assert len(lines) == 3

    conn = sqlite3.connect(case_context.case_db_path)
    try:
        [row] = conn.execute(
            "SELECT level, category, action, target_type, target_id, details_json FROM case_audit_log "
            "WHERE action = 'certificate_accepted'"
        ).fetchall()
    finally:
        conn.close()
    assert row[:5] == ("WARNING", "sandbox", "certificate_accepted", "evidence", 7)
    # The table keeps the value as it is
    assert json.loads(row[5]) == {
        "url": url, "host": "bad.example", "error": "CertificateAuthorityInvalid", "sha256": fingerprint,
    }


def test_an_opened_address_is_one_line_in_the_log_and_one_row_in_the_table(case_context) -> None:
    """Issue #207: the record of an address opened from the case."""
    audit_logger = AuditLogger()
    case_logger = audit_logger.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    url = "https://example.com/a\n2026-01-01T00:00:00Z INFO  [case.CASE-1] Case opened"
    trust = "done; run: /usr/bin/certutil -N -d sql:/tmp/p --empty-password; /usr/bin/modutil -dbdir sql:/tmp/p"
    try:
        case_logger.log_sandbox_url_opened(
            5, url, "firejail", "firefox", firejail_path="/usr/bin/firejail", firefox_system_trust=trust
        )
        case_logger.log_sandbox_url_opened(None, "https://example.org/", "embedded-webengine", "QtWebEngine")
    finally:
        audit_logger.close()

    lines = (case_context.case_dir / "case_audit.log").read_text(encoding="utf-8").splitlines()
    opened = [line for line in lines if "Sandbox URL open:" in line]
    assert len(opened) == 2
    assert " INFO " in opened[0]
    assert opened[0].endswith(
        "Sandbox URL open: method=firejail, browser=firefox, evidence_id=5, firejail=/usr/bin/firejail, "
        f"firefox_system_trust={trust}, "
        "url=https://example.com/a\\n2026-01-01T00:00:00Z INFO  [case.CASE-1] Case opened"
    )
    assert opened[1].endswith(
        "Sandbox URL open: method=embedded-webengine, browser=QtWebEngine, evidence_id=None, url=https://example.org/"
    )
    assert not any(line.startswith("2026-01-01T00:00:00Z") for line in lines)
    assert len(lines) == 4  # opened, two entries, closed

    conn = sqlite3.connect(case_context.case_db_path)
    try:
        rows = conn.execute(
            "SELECT level, category, action, target_type, target_id, details_json FROM case_audit_log "
            "WHERE action = 'url_opened' ORDER BY id"
        ).fetchall()
    finally:
        conn.close()
    assert [row[:5] for row in rows] == [
        ("INFO", "sandbox", "url_opened", "evidence", 5),
        ("INFO", "sandbox", "url_opened", "evidence", None),
    ]
    assert json.loads(rows[0][5]) == {
        "url": url, "method": "firejail", "browser": "firefox",
        "firejail": "/usr/bin/firejail", "firefox_system_trust": trust,
    }
    assert json.loads(rows[1][5]) == {
        "url": "https://example.org/", "method": "embedded-webengine", "browser": "QtWebEngine",
    }
