"""The "Open URL" buttons and links for evidence text open only http and https addresses."""
from __future__ import annotations

import pytest
from PySide6.QtWidgets import QLabel, QPushButton

from app.common import web_links
from app.features.browser_inventory.bookmarks.dialog import BookmarkDetailsDialog
from app.features.browser_inventory.cache.dialog import CacheEntryDetailsDialog
from app.features.browser_inventory.extensions.dialog import ExtensionDetailsDialog
from app.features.browser_inventory.history.dialog import HistoryDetailsDialog
from app.features.browser_inventory.media.dialog import MediaDetailsDialog
from app.features.browser_inventory.search_terms.dialog import SearchTermsDetailsDialog
from app.features.browser_inventory.sessions.closed_tabs_dialog import ClosedTabDetailsDialog
from app.features.browser_inventory.sessions.dialog import SessionDetailsDialog
from app.features.browser_inventory.sessions.form_data_dialog import SessionFormDataDetailsDialog
from app.features.browser_inventory.site_engagement.dialog import SiteEngagementDetailsDialog
from app.features.browser_inventory.web_storage.stored_sites_dialog import StoredSiteDetailsDialog
from app.features.os_artifacts.dialogs import SoftwareDetailsDialog

pytestmark = pytest.mark.gui_offscreen

# dialog, the key of the address in its row, the text of its button
DIALOGS = [
    (BookmarkDetailsDialog, "url", "Open URL"),
    (CacheEntryDetailsDialog, "url", "Open URL"),
    (ExtensionDetailsDialog, "homepage_url", "Open Homepage"),
    (HistoryDetailsDialog, "url", "Open URL"),
    (MediaDetailsDialog, "url", "Open URL"),
    (SearchTermsDetailsDialog, "url", "Open URL"),
    (ClosedTabDetailsDialog, "url", "Open URL"),
    (SessionDetailsDialog, "url", "Open URL"),
    (SessionFormDataDetailsDialog, "url", "Open URL"),
    (SiteEngagementDetailsDialog, "origin", "Open Origin"),
    (StoredSiteDetailsDialog, "origin", "Open in Browser"),
]

NOT_WEB = [
    "file://\\\\host\\share\\tool.exe",
    "file:///C:/Windows/System32/calc.exe",
    "search-ms:query=x",
    "ms-msdt:/id PCWDiagnostic",
    "\\\\host\\share\\tool.exe",
]


@pytest.fixture
def opened(monkeypatch):
    urls = []

    def open_url(url):
        urls.append(url.toString())
        return True

    monkeypatch.setattr(web_links.QDesktopServices, "openUrl", open_url)
    return urls


def open_button(dialog, text) -> QPushButton:
    buttons = [button for button in dialog.findChildren(QPushButton) if text in button.text()]
    assert len(buttons) == 1, [button.text() for button in dialog.findChildren(QPushButton)]
    return buttons[0]


@pytest.mark.parametrize("dialog_class, key, text", DIALOGS, ids=lambda value: getattr(value, "__name__", None))
def test_a_web_address_is_opened(qtbot, opened, dialog_class, key, text):
    dialog = dialog_class({key: "https://example.com/page"})
    qtbot.addWidget(dialog)
    button = open_button(dialog, text)

    assert button.isEnabled()
    assert button.toolTip() == ""
    button.click()
    assert opened == ["https://example.com/page"]


@pytest.mark.parametrize("address", NOT_WEB)
@pytest.mark.parametrize("dialog_class, key, text", DIALOGS, ids=lambda value: getattr(value, "__name__", None))
def test_any_other_address_is_not_opened(qtbot, opened, dialog_class, key, text, address):
    dialog = dialog_class({key: address})
    qtbot.addWidget(dialog)
    button = open_button(dialog, text)

    assert not button.isEnabled()
    assert button.toolTip() == web_links.NOT_A_WEB_ADDRESS
    # Also if the button were enabled: the click itself checks the address
    button.setEnabled(True)
    button.click()
    assert opened == []


def website_label(dialog) -> QLabel:
    labels = [label for label in dialog.findChildren(QLabel) if "example" in label.text()]
    assert len(labels) == 1
    return labels[0]


def test_the_website_of_installed_software_is_a_link_that_goes_through_the_check(qtbot, opened):
    dialog = SoftwareDetailsDialog({"name": "Tool", "url": "https://example.com/?a=1&b=2"})
    qtbot.addWidget(dialog)
    label = website_label(dialog)

    assert not label.openExternalLinks()
    assert 'href="https://example.com/?a=1&amp;b=2"' in label.text()
    label.linkActivated.emit("https://example.com/?a=1&b=2")
    assert opened == ["https://example.com/?a=1&b=2"]

    label.linkActivated.emit("file:///C:/Windows/System32/calc.exe")
    assert opened == ["https://example.com/?a=1&b=2"]


@pytest.mark.parametrize(
    "address",
    [
        "file://\\\\example\\share\\tool.exe",
        'https://example.com/"><a href="file:///C:/x.exe">example</a>',
        '"><a href="search-ms:query=example">example</a>',
    ],
)
def test_a_website_that_is_not_a_plain_web_address_is_no_other_link(qtbot, opened, address):
    dialog = SoftwareDetailsDialog({"name": "Tool", "url": address})
    qtbot.addWidget(dialog)
    label = website_label(dialog)

    assert not label.openExternalLinks()
    if web_links.web_url(address) is None:
        # shown as it is, not read as rich text
        assert label.text() == address
        assert label.textFormat().name == "PlainText"
    else:
        # one link, to the address itself
        assert label.text().count("<a ") == 1
        assert "&quot;&gt;&lt;a href=" in label.text()


def test_a_website_that_is_not_a_link_can_be_selected_and_copied(qtbot, opened):
    from PySide6.QtCore import Qt

    dialog = SoftwareDetailsDialog({"name": "Tool", "url": "file://example/share/tool.exe"})
    qtbot.addWidget(dialog)

    assert website_label(dialog).textInteractionFlags() & Qt.TextSelectableByMouse


@pytest.mark.parametrize("address", ["https://example.com/extension", *NOT_WEB])
def test_the_homepage_of_an_extension_is_shown_as_text_that_can_be_selected(qtbot, opened, address):
    from PySide6.QtCore import Qt

    dialog = ExtensionDetailsDialog({"name": "Extension", "homepage_url": address})
    qtbot.addWidget(dialog)

    labels = [label for label in dialog.findChildren(QLabel) if label.text() == address]
    assert len(labels) == 1
    assert labels[0].textFormat() == Qt.PlainText
    assert labels[0].textInteractionFlags() & Qt.TextSelectableByMouse
