"""
Shared sandbox URL opening helpers for forensic URL viewing.

Provides reusable functions for opening URLs in sandboxed environments
from any tab that displays URLs from evidence.

Initial implementation - shared helpers extracted from URLs tab.
Added ForensicContext for screenshot integration.
"""
from __future__ import annotations

import platform
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

from PySide6.QtWidgets import QMenu, QMessageBox, QWidget
from app.common.gui_text import plain_text

from app.common.web_links import NOT_A_WEB_ADDRESS, web_url
from core.audit_logging import open_case_logger, sandbox_url_opened_record
from core.logging import get_logger

logger = get_logger(__name__)


@dataclass
class ForensicContext:
    """
    Context for forensic operations in sandbox browser.

    Provides the necessary information to save screenshots and other
    investigator-captured data within the correct evidence folder.

    Attributes:
        evidence_id: Database evidence ID
        evidence_label: Evidence label (used for folder naming)
        workspace_path: Path to case workspace folder
        db_conn: SQLite connection to evidence database
    """

    evidence_id: int
    evidence_label: str
    workspace_path: Path
    db_conn: sqlite3.Connection


def audit_sandbox_open(
    url: str,
    method: str,
    browser: str,
    evidence_id: Optional[int] = None,
    firejail_path: Optional[str] = None,
    firefox_system_trust: Optional[str] = None,
) -> None:
    """
    Record an address opened from the case, in ``processing.log`` and in
    the audit log of the case (issue #207).

    Written for Open in Sandbox Viewer, Open with Firejail and Open External
    of the viewer, after the viewer or the browser was started. The values
    are passed to the log writers as they are.

    Args:
        url: The address as it is: the text of the evidence for the two
            menu entries, the address the viewer shows for Open External
        method: Method used (embedded-webengine, firejail, disposable-profile)
        browser: Browser name
        evidence_id: The evidence the address comes from, if known
        firejail_path: Path of the firejail program started; when given,
            the line has ``firejail=<path>``
        firefox_system_trust: What the Firefox trust step did
            (``done; run: ...`` or ``not done: ...``); when given, the line
            has ``firefox_system_trust=<it>``. The address comes last.
    """
    msg, args, _details = sandbox_url_opened_record(
        url, method, browser, evidence_id, firejail_path, firefox_system_trust
    )
    logger.info(msg, *args)

    case_logger = open_case_logger()
    if case_logger is None:
        logger.warning("No case is open: the opened address is not in an audit log of a case")
        return
    case_logger.log_sandbox_url_opened(
        evidence_id,
        url,
        method,
        browser,
        firejail_path=firejail_path,
        firefox_system_trust=firefox_system_trust,
    )


def open_in_embedded_sandbox(
    url: str,
    parent: Optional[QWidget] = None,
    evidence_id: Optional[int] = None,
    forensic_context: Optional[ForensicContext] = None,
) -> bool:
    """
    Open URL in embedded QtWebEngine sandbox viewer.

    Args:
        url: URL to open
        parent: Parent widget for dialog
        evidence_id: Optional evidence ID for audit logging
        forensic_context: Optional forensic context for screenshot saving

    Returns:
        True if opened successfully, False otherwise
    """
    if not url:
        return False
    if web_url(url) is None:
        QMessageBox.information(parent, "Not Opened", plain_text(NOT_A_WEB_ADDRESS))
        return False

    from app.common.dialogs import SandboxBrowserDialog, get_sandbox_availability

    availability = get_sandbox_availability()
    if not availability["webengine"]:
        QMessageBox.warning(
            parent,
            "Embedded Viewer Unavailable",
            "QtWebEngine is not available.\n\n"
            "It should be included with PySide6. Try reinstalling PySide6.",
        )
        return False

    try:
        dialog = SandboxBrowserDialog(
            url,
            parent=parent,
            forensic_context=forensic_context,
            evidence_id=evidence_id,
        )
        # Recorded once the viewer exists and loads the address
        audit_sandbox_open(url, "embedded-webengine", "QtWebEngine", evidence_id)
        dialog.exec()
        return True
    except Exception as e:
        logger.error("Failed to open embedded sandbox: %s", e)
        QMessageBox.critical(
            parent,
            "Error",
            plain_text(f"Failed to open sandbox viewer:\n{e}"),
        )
        return False


def open_with_firejail(
    url: str,
    parent: Optional[QWidget] = None,
    evidence_id: Optional[int] = None,
) -> bool:
    """
    Open URL in external browser with Firejail isolation (Linux only).

    firejail is looked up once; the browser is started inside that
    firejail or not at all. When it cannot be started so, a message says
    so and nothing is started.

    Args:
        url: URL to open
        parent: Parent widget for dialogs
        evidence_id: Optional evidence ID for audit logging

    Returns:
        True if launched successfully, False otherwise
    """
    if not url:
        return False
    if web_url(url) is None:
        QMessageBox.information(parent, "Not Opened", plain_text(NOT_A_WEB_ADDRESS))
        return False

    from app.common.dialogs import (
        start_browser_in_firejail,
        find_firejail,
        detect_browser,
    )

    if platform.system() != "Linux":
        QMessageBox.warning(
            parent,
            "Firejail Unavailable",
            "Firejail is available only on Linux.",
        )
        return False

    firejail_path = find_firejail()
    if firejail_path is None:
        QMessageBox.warning(
            parent,
            "Firejail Unavailable",
            "Firejail is not installed or not available.\n\n"
            "On Ubuntu/Debian: sudo apt install firejail\n"
            "On Fedora: sudo dnf install firejail\n"
            "On Arch: sudo pacman -S firejail",
        )
        return False

    # Check for firejail-compatible browser (not snap)
    browser = detect_browser(for_firejail=True)
    if not browser:
        # Check if there's a snap browser
        any_browser = detect_browser(for_firejail=False)
        if any_browser:
            QMessageBox.warning(
                parent,
                "No Compatible Browser",
                "Your browser appears to be a snap package, which doesn't "
                "work with Firejail.\n\n"
                "Options:\n"
                "• Install Chromium or Chrome as a .deb package\n"
                "• Use the embedded Sandbox Viewer instead\n\n"
                "To install Chromium (non-snap):\n"
                "  sudo apt install chromium-browser\n\n"
                "Or install Google Chrome from:\n"
                "  https://www.google.com/chrome/",
            )
        else:
            QMessageBox.warning(
                parent,
                "No Browser Found",
                "No supported browser found for Firejail.\n\n"
                "Install Firefox, Chrome, Chromium, or Brave.",
            )
        return False

    started = start_browser_in_firejail(url, firejail_path)
    success = started is not None
    if started is not None:
        audit_sandbox_open(
            url,
            started.method,
            started.browser,
            evidence_id,
            firejail_path=started.firejail_path,
            firefox_system_trust=started.firefox_system_trust,
        )

    if not success:
        QMessageBox.warning(
            parent,
            "Launch Failed",
            "Failed to launch browser with Firejail.\n\n"
            "Check the logs for details.",
        )

    return success


def add_sandbox_url_actions(
    menu: QMenu,
    url: str,
    parent: QWidget,
    evidence_id: Optional[int] = None,
    *,
    evidence_label: Optional[str] = None,
    workspace_path: Optional[Path] = None,
    db_conn = None,
    case_data = None,  # CaseDataAccess - can extract db_conn from this
    add_separator_before: bool = False,
    add_separator_after: bool = False,
) -> None:
    """
    Add sandbox URL opening actions to a context menu.

    Adds two actions:
    - "🔒 Open in Sandbox Viewer" (QtWebEngine embedded browser)
    - "🛡️ Open with Firejail" (Linux only, external browser)

    Actions are automatically enabled/disabled based on availability.

    Args:
        menu: QMenu to add actions to
        url: URL to open when actions are triggered
        parent: Parent widget for dialogs
        evidence_id: Optional evidence ID for audit logging
        evidence_label: Optional evidence label for forensic context
        workspace_path: Optional workspace path for forensic context
        db_conn: Optional database connection for forensic context
        case_data: Optional CaseDataAccess - can extract db_conn from this
        add_separator_before: Add separator before sandbox actions
        add_separator_after: Add separator after sandbox actions

    Example:
        menu = QMenu(self)
        add_sandbox_url_actions(menu, url, self, self.evidence_id,
                                evidence_label=self.evidence_label,
                                workspace_path=self.case_folder,
                                case_data=self.case_data)
        menu.addSeparator()
        # ... add more actions
    """
    from PySide6.QtGui import QAction
    from app.common.dialogs import get_sandbox_availability, has_firejail

    if add_separator_before:
        menu.addSeparator()

    availability = get_sandbox_availability()

    # Build ForensicContext if all required info is provided
    forensic_context = None

    # Try to get db_conn from case_data if not provided directly
    conn = db_conn
    if conn is None and case_data is not None and evidence_id is not None and evidence_label:
        try:
            if hasattr(case_data, 'db_manager') and case_data.db_manager:
                conn = case_data.db_manager.get_evidence_conn(evidence_id, evidence_label)
        except Exception:
            pass  # Graceful fallback - no forensic context

    if evidence_id is not None and evidence_label and workspace_path and conn:
        forensic_context = ForensicContext(
            evidence_id=evidence_id,
            evidence_label=evidence_label,
            workspace_path=workspace_path,
            db_conn=conn,
        )

    # Embedded Sandbox Viewer (QtWebEngine)
    embedded_action = QAction("🔒 Open in Sandbox Viewer", parent)
    embedded_action.setToolTip("Open URL in embedded QtWebEngine sandbox browser")
    embedded_action.triggered.connect(
        lambda _checked=False, ctx=forensic_context: open_in_embedded_sandbox(
            url, parent, evidence_id, ctx
        )
    )
    embedded_action.setEnabled(bool(url) and availability["webengine"])
    menu.addAction(embedded_action)

    # Firejail (Linux only)
    firejail_action = QAction("🛡️ Open with Firejail", parent)
    firejail_action.setToolTip("Open URL in external browser with Firejail isolation (Linux)")
    firejail_action.triggered.connect(
        lambda _checked=False: open_with_firejail(url, parent, evidence_id)
    )
    firejail_available = availability.get("firejail_compatible", False)
    firejail_action.setEnabled(bool(url) and firejail_available)
    if not firejail_available:
        if has_firejail():
            firejail_action.setToolTip("No firejail-compatible browser (snap browsers don't work)")
        else:
            firejail_action.setToolTip("Firejail not available (Linux only)")
    menu.addAction(firejail_action)

    if add_separator_after:
        menu.addSeparator()
