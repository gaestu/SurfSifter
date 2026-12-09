"""Evidence text in the feature tabs is shown as the text it is (work package S4).

Qt guesses the format of a text in a label, a message box, a tooltip and a
text box; a file name, URL or error text that looks like markup was rendered
as rich text (drawn bold, hidden, an ``<img>`` loaded). The rule is in
``extractors/_shared/gui_text.py``; these tests give a widget a hostile text
as the evidence value and check what it shows.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from PySide6.QtCore import QModelIndex, Qt
from PySide6.QtWidgets import QDialog, QLabel, QMessageBox, QTextEdit

from app.features.browser_inventory._base import SubtabContext
from app.features.browser_inventory.autofill.search_engines import SearchEnginesSubtab
from app.features.browser_inventory.cache.dialog import CacheEntryDetailsDialog
from app.features.browser_inventory.cookies.model import CookiesTableModel
from app.features.browser_inventory.extensions.dialog import ExtensionDetailsDialog
from app.features.browser_inventory.history.model import BrowserHistoryTableModel
from app.features.browser_inventory.web_storage.stored_sites_dialog import StoredSiteDetailsDialog
from app.features.downloads.subtab_available import AvailableDownloadsPanel
from app.features.downloads.subtab_files import DownloadedFilesPanel
from app.features.downloads.subtab_images import DownloadedImagesPanel
from app.features.dpapi.models.app_keys_model import ChromiumAppKeysModel
from app.features.dpapi.models.master_keys_model import MasterKeysModel
from app.features.dpapi.models.users_model import WindowsUsersModel
from app.features.dpapi.tab import DPAPITab
from app.features.os_artifacts.dialogs import (
    AppExecutionDetailsDialog,
    JumpListDetailsDialog,
    SoftwareDetailsDialog,
    UserActivityDetailsDialog,
)
from tests.fixtures.markup_text import MARKUP_TEXT, label_shows, shown_text

pytestmark = pytest.mark.gui_offscreen

# The cache dialog shortens a URL longer than 80 characters
SHORTENED = MARKUP_TEXT[:80] + "..."


@pytest.mark.parametrize(
    "dialog_class, key, shown",
    [
        pytest.param(SoftwareDetailsDialog, "name", MARKUP_TEXT, id="installed_software"),
        pytest.param(AppExecutionDetailsDialog, "decoded_path", MARKUP_TEXT, id="app_execution"),
        pytest.param(UserActivityDetailsDialog, "activity_type", MARKUP_TEXT, id="user_activity"),
        pytest.param(JumpListDetailsDialog, "url", MARKUP_TEXT, id="jump_list"),
        pytest.param(StoredSiteDetailsDialog, "origin", MARKUP_TEXT, id="stored_site_origin"),
        pytest.param(ExtensionDetailsDialog, "name", MARKUP_TEXT, id="extension_name"),
        pytest.param(ExtensionDetailsDialog, "author", MARKUP_TEXT, id="extension_author"),
        pytest.param(CacheEntryDetailsDialog, "url", SHORTENED, id="cache_entry_url"),
    ],
)
def test_a_details_dialog_shows_the_evidence_text_as_it_is(qtbot, dialog_class, key, shown):
    dialog = dialog_class({key: MARKUP_TEXT})
    qtbot.addWidget(dialog)

    labels = [label for label in dialog.findChildren(QLabel) if "nowhere" in label.text()]
    assert len(labels) == 1
    assert label_shows(labels[0]) == shown


@pytest.mark.parametrize(
    "panel_class",
    [AvailableDownloadsPanel, DownloadedFilesPanel, DownloadedImagesPanel],
    ids=["available", "files", "images"],
)
def test_the_load_error_of_a_download_panel_is_shown_as_it_is(qtbot, panel_class):
    panel = panel_class(1)
    qtbot.addWidget(panel)

    panel._on_load_error(MARKUP_TEXT, panel._worker_generation)

    assert label_shows(panel.status_label) == f"Error: {MARKUP_TEXT}"
    panel.shutdown()


def test_the_master_keys_label_of_the_dpapi_tab_shows_the_user_as_it_is(qtbot):
    tab = DPAPITab()
    qtbot.addWidget(tab)
    tab._all_master_keys = []
    sid = "S-1-5-21-<b>1</b>"
    tab._users_model.load([{"username": MARKUP_TEXT, "sid": sid, "partition_index": 0}])

    tab._users_table.selectRow(0)

    assert label_shows(tab._keys_label) == f"Master Keys for {MARKUP_TEXT} ({sid}) — 0"


def _dpapi_users_model():
    model = WindowsUsersModel()
    model.load([{"profile_path": MARKUP_TEXT}])
    return model, WindowsUsersModel.COL_PROFILE


def _dpapi_master_keys_model():
    model = MasterKeysModel()
    model.load([{"source_path": MARKUP_TEXT}])
    return model, MasterKeysModel.COL_SOURCE_PATH


def _dpapi_app_keys_model():
    model = ChromiumAppKeysModel()
    model.load([{"local_state_path": MARKUP_TEXT}])
    return model, ChromiumAppKeysModel.COL_LOCAL_STATE


def _history_model():
    model = BrowserHistoryTableModel(None, 1, "EV-001")
    model._rows = [{"id": 1, "url": MARKUP_TEXT}]
    return model, BrowserHistoryTableModel.COL_URL


def _cookies_model():
    model = CookiesTableModel(None, 1, "EV-001")
    model._rows = [{"id": 1, "value": MARKUP_TEXT}]
    return model, CookiesTableModel.COL_VALUE


@pytest.mark.parametrize(
    "make_model",
    [_dpapi_users_model, _dpapi_master_keys_model, _dpapi_app_keys_model, _history_model, _cookies_model],
    ids=["dpapi_users", "dpapi_master_keys", "dpapi_app_keys", "history", "cookies"],
)
def test_the_tooltip_of_a_table_model_shows_the_evidence_text_as_it_is(qtbot, make_model):
    model, column = make_model()

    tooltip = model.data(model.index(0, column), Qt.ToolTipRole)

    assert shown_text(tooltip) == MARKUP_TEXT


def test_an_autofill_details_box_shows_the_evidence_text_as_it_is(qtbot, monkeypatch):
    context = SubtabContext(Path("/nowhere"), 1, Path("/nowhere/case.sqlite"), None, None)
    subtab = SearchEnginesSubtab(context)
    qtbot.addWidget(subtab)
    row = {"short_name": MARKUP_TEXT, "url": "https://example.com/?q=<b>{searchTerms}</b>"}
    monkeypatch.setattr(subtab, "_model", type("Model", (), {"get_row_data": lambda self, index: row})())
    opened = []
    monkeypatch.setattr(QDialog, "exec", lambda dialog: opened.append(dialog) or 0)

    subtab._view_details(QModelIndex())

    assert len(opened) == 1
    (text_box,) = opened[0].findChildren(QTextEdit)
    lines = text_box.toPlainText().replace("\u2028", "\n").splitlines()
    assert lines == [f"short_name: {MARKUP_TEXT}", "url: https://example.com/?q=<b>{searchTerms}</b>"]


def test_a_message_box_shows_the_evidence_text_as_it_is(qtbot, monkeypatch):
    panel = DownloadedFilesPanel(1)
    qtbot.addWidget(panel)
    download = {
        "filename": MARKUP_TEXT,
        "url": "https://example.com/<img src='file:///nowhere/y.png'>",
        "domain": "example.com",
        "file_type": "html",
        "size_bytes": 0,
        "content_type": "text/html",
        "md5": "m",
        "sha256": "s",
        "completed_at_utc": "2026-12-06T00:00:00",
        "duration_seconds": 1.5,
        "dest_path": "<b>downloads</b>/x.html",
    }
    monkeypatch.setattr(panel, "_get_selected_downloads", lambda: [download])
    shown = []
    monkeypatch.setattr(
        QMessageBox, "information", staticmethod(lambda parent, title, text, *args: shown.append(text))
    )

    panel._on_properties_clicked()

    assert len(shown) == 1
    assert shown_text(shown[0]) == "\n".join([
        f"Filename: {MARKUP_TEXT}",
        "URL: https://example.com/<img src='file:///nowhere/y.png'>",
        "Domain: example.com",
        "Type: html",
        "Size: 0 B",
        "Content-Type: text/html",
        "MD5: m",
        "SHA256: s",
        "Downloaded: 2026-12-06T00:00:00",
        "Duration: 1.50s",
        "Path: <b>downloads</b>/x.html",
        "TLS: –",
    ])
    panel.shutdown()
