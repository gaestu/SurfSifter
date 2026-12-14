"""
Open an address from the evidence in the browser of the workstation.

An address stored in the evidence (a visited URL, a bookmark, an origin, the
homepage of an extension) is text that somebody else wrote. The operating
system starts whatever program is registered for the scheme of an address,
and for some schemes that is not a browser (a file, a network share, a
settings or search handler). So only ``http`` and ``https`` addresses with a
host are handed over; every other text is not opened.

Every "Open URL" button for evidence text goes through this module. A file or
a folder of the workstation is opened through ``app.common.local_files``.
"""
from __future__ import annotations

from typing import Any, Optional

from PySide6.QtCore import QUrl
from PySide6.QtGui import QDesktopServices
from PySide6.QtWidgets import QAbstractButton
from app.common.gui_text import plain_text

__all__ = ["NOT_A_WEB_ADDRESS", "connect_open_url_button", "open_web_url", "web_url"]

WEB_SCHEMES = ("http", "https")

NOT_A_WEB_ADDRESS = "Only http and https addresses are opened in the browser."


def web_url(text: Any) -> Optional[QUrl]:
    """
    The address as a ``QUrl`` if it may be opened in the browser, else None.

    It may be opened if Qt reads it as a valid address with the scheme
    ``http`` or ``https`` and a host. The check is made on the parsed
    address, and the same object is what gets opened.
    """
    if not isinstance(text, str) or not text:
        return None
    url = QUrl(text)
    if not url.isValid() or url.scheme().lower() not in WEB_SCHEMES or not url.host():
        return None
    return url


def open_web_url(text: Any) -> bool:
    """Open an ``http`` or ``https`` address in the browser; False if it is not one or the start failed."""
    url = web_url(text)
    if url is None:
        return False
    return bool(QDesktopServices.openUrl(url))


def connect_open_url_button(button: QAbstractButton, text: Any) -> None:
    """
    Make ``button`` open ``text`` in the browser.

    The button is enabled only for an ``http`` or ``https`` address. For any
    other text it is disabled, and the tool tip says why if there is a text.
    """
    allowed = web_url(text) is not None
    button.setEnabled(allowed)
    if not allowed and text:
        button.setToolTip(plain_text(NOT_A_WEB_ADDRESS))
    button.clicked.connect(lambda: open_web_url(text))
