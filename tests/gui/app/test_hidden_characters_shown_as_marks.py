"""A name with a character that draws nothing or changes the reading order is shown with a mark (issue #167).

The table, the detail dialog, the tooltip, the drop-down entries and the
report show the mark at the place of the character; the CSV export and a
cell copied with Ctrl+C in the view that has the focus hold the stored value
(a value that is no text is copied as Qt copies it); a report made twice has
the same text. Names that need the direction marks, the joiners or a
variation selector are shown unchanged. ``shown_item()`` and
``stored_text()`` are tested for each item class.
"""
from __future__ import annotations

import csv
import sqlite3
import sys
from pathlib import Path

import pytest
import shiboken6
from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt
from PySide6.QtGui import QStandardItem, QStandardItemModel, QTextDocument
from PySide6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QLabel,
    QLineEdit,
    QListView,
    QListWidget,
    QListWidgetItem,
    QTableView,
    QTableWidget,
    QTableWidgetItem,
    QTextEdit,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
    QWidget,
)

from app.common.gui_text import (
    STORED_TEXT_ROLE,
    PlainLabel,
    PlainMessageBox,
    install_stored_text_copy,
    plain_text,
    plain_tooltips,
    shown_item,
    shown_text,
    stored_text,
)
from app.features.browser_inventory.history.dialog import HistoryDetailsDialog
from app.features.urls.models import UrlsTableModel
from core.database import insert_urls
from reports.appendix import AppendixJumpListsModule
from tests.fixtures.helpers import prepare_case_with_data

pytestmark = pytest.mark.gui_offscreen

# A name with a direction override in it
NAME = "https://example.com/name\u202e.txt"
SHOWN = "https://example.com/name⟦U+202E⟧.txt"

# Names shown unchanged: Arabic, Hebrew with a direction mark, an emoji
# sequence with joiners and a variation selector, Persian with a joiner
UNCHANGED = [
    "https://example.com/مرحبا",
    "https://example.com/\u05e9\u05dc\u05d5\u05dd\u200f",
    "https://example.com/\U0001F468\u200d\U0001F469\u200d\U0001F467\u2764\ufe0f",
    "https://example.com/\u0645\u06cc\u200c\u062e\u0648\u0627\u0647\u0645",
]


@pytest.fixture
def copy_filter():
    installed = install_stored_text_copy(QApplication.instance())
    yield installed
    # Deleting the filter takes it off its view and ends its connection
    shiboken6.delete(installed)


def _focus(qtbot, widget) -> None:
    """Give ``widget`` the focus in its shown, active window (the filter follows the focus)."""
    window = widget.window()
    window.show()
    window.activateWindow()
    qtbot.waitUntil(lambda: QApplication.activeWindow() is window)
    widget.setFocus()
    qtbot.waitUntil(widget.hasFocus)


def _copy(qtbot, widget) -> str:
    QApplication.clipboard().setText("before")
    qtbot.keyClick(widget, Qt.Key_C, Qt.ControlModifier)
    return QApplication.clipboard().text()


def _url_model(tmp_path: Path) -> UrlsTableModel:
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    conn = case_data.db_manager.get_evidence_conn(evidence_id, "EVID")
    with conn:
        conn.execute("DELETE FROM urls WHERE evidence_id = ?", (evidence_id,))
        insert_urls(
            conn,
            evidence_id,
            [
                {
                    "url": url,
                    "domain": "example.com",
                    "scheme": "https",
                    "discovered_by": "regex",
                    "first_seen_utc": f"2024-01-0{position + 1}T08:00:00",
                    "last_seen_utc": f"2024-01-0{position + 1}T09:00:00",
                    "source_path": "History",
                }
                for position, url in enumerate([NAME, *UNCHANGED])
            ],
        )
    conn.close()
    model = UrlsTableModel(case_data)
    model.set_evidence(evidence_id)
    return model


def _row_of(model: UrlsTableModel, url: str) -> int:
    for row in range(model.rowCount()):
        if model.data(model.index(row, 0), STORED_TEXT_ROLE) == url:
            return row
    raise AssertionError(f"{url!r} is not in the model")


def test_a_model_table_shows_the_mark_and_copies_and_exports_the_stored_value(qtbot, tmp_path, copy_filter):
    model = _url_model(tmp_path)
    view = QTableView()
    qtbot.addWidget(view)
    view.setModel(model)
    _focus(qtbot, view)
    row = _row_of(model, NAME)
    index = model.index(row, 0)

    assert index.data(Qt.DisplayRole) == SHOWN
    assert stored_text(index) == NAME
    for url in UNCHANGED:
        assert model.index(_row_of(model, url), 0).data(Qt.DisplayRole) == url

    # A copied cell holds the stored value
    view.setCurrentIndex(index)
    assert _copy(qtbot, view) == NAME

    # The CSV export of the same row holds the stored value
    out = tmp_path / "urls.csv"
    model.export_to_csv(out)
    with out.open(encoding="utf-8", newline="") as handle:
        exported = {line[0] for line in csv.reader(handle)}
    assert NAME in exported and SHOWN not in exported
    assert set(UNCHANGED) <= exported


def test_an_item_table_shows_the_mark_and_copies_the_stored_value(qtbot, copy_filter):
    table = QTableWidget(1, 1)
    qtbot.addWidget(table)
    table.setItem(0, 0, shown_item(QTableWidgetItem(), NAME))
    _focus(qtbot, table)

    assert table.item(0, 0).text() == SHOWN
    table.setCurrentCell(0, 0)
    assert _copy(qtbot, table) == NAME


class _ValueModel(QAbstractTableModel):
    """One cell whose shown value is ``value``, which need not be a text."""

    def __init__(self, value) -> None:
        super().__init__()
        self.value = value

    def rowCount(self, parent=QModelIndex()):  # noqa: N802 (Qt name)
        return 1

    def columnCount(self, parent=QModelIndex()):  # noqa: N802 (Qt name)
        return 1

    @plain_tooltips
    def data(self, index, role=Qt.DisplayRole):
        return self.value if role == Qt.DisplayRole else None


@pytest.mark.parametrize(("value", "copied"), [(True, "true"), (42, "42"), (2.5, "2.5")])
def test_ctrl_c_on_a_cell_whose_value_is_no_text_copies_it_as_qt_does(qtbot, copy_filter, value, copied):
    view = QTableView()
    qtbot.addWidget(view)
    view.setModel(_ValueModel(value))
    _focus(qtbot, view)
    view.setCurrentIndex(view.model().index(0, 0))

    # The stored value is no str: the filter leaves the copy to Qt
    assert view.model().index(0, 0).data(STORED_TEXT_ROLE) == value
    assert _copy(qtbot, view) == copied


def _view_and_field(qtbot):
    window = QWidget()
    qtbot.addWidget(window)
    layout = QVBoxLayout(window)
    table = QTableWidget(1, 1)
    table.setItem(0, 0, shown_item(QTableWidgetItem(), NAME))
    field = QLineEdit("typed")
    layout.addWidget(table)
    layout.addWidget(field)
    table.setCurrentCell(0, 0)
    return window, table, field


def test_a_view_that_loses_the_focus_keeps_no_filter(qtbot, copy_filter):
    _window, table, field = _view_and_field(qtbot)
    _focus(qtbot, table)
    assert _copy(qtbot, table) == NAME

    _focus(qtbot, field)

    # Ctrl+C sent to the view now finds no filter on it: Qt copies the text shown
    assert _copy(qtbot, table) == SHOWN
    field.selectAll()
    assert _copy(qtbot, field) == "typed"
    # Back on the view, the filter is on it again
    _focus(qtbot, table)
    assert _copy(qtbot, table) == NAME


def test_ctrl_c_in_an_editor_open_in_a_cell_copies_the_selected_text_of_the_editor(qtbot, copy_filter):
    _window, table, _field = _view_and_field(qtbot)
    table.setEditTriggers(QAbstractItemView.EditTrigger.AllEditTriggers)
    _focus(qtbot, table)
    table.editItem(table.item(0, 0))
    editor = table.findChild(QLineEdit)
    qtbot.waitUntil(lambda: editor is not None and editor.hasFocus())
    editor.setText("edited name")
    editor.setSelection(0, 6)

    assert _copy(qtbot, editor) == "edited"


def test_a_deleted_view_with_the_focus_does_not_break_the_filter(qtbot, copy_filter):
    window, table, field = _view_and_field(qtbot)
    _focus(qtbot, table)
    table.deleteLater()
    qtbot.waitUntil(lambda: not shiboken6.isValid(table))

    _focus(qtbot, field)
    other = QTableWidget(1, 1)
    window.layout().addWidget(other)
    other.setItem(0, 0, shown_item(QTableWidgetItem(), NAME))
    other.setCurrentCell(0, 0)
    _focus(qtbot, other)
    assert _copy(qtbot, other) == NAME


def test_main_installs_the_copy_of_the_stored_text(monkeypatch):
    import app.main as main_module

    calls = []

    class _App:
        def __init__(self, argv) -> None:
            calls.append("application")

        def exec(self) -> int:
            return 0

    class _Window:
        def __init__(self, base_dir) -> None:
            calls.append("window")

        def show(self) -> None:
            pass

        def finish_close(self) -> None:
            calls.append("finish_close")

    def end_process(code, when_pool_idle=None):
        # As _end_process: what the close of the window left undone (issue #203)
        when_pool_idle()
        return code

    monkeypatch.setattr(sys, "argv", ["surfsifter"])
    monkeypatch.setattr(main_module, "QApplication", _App)
    monkeypatch.setattr(main_module, "MainWindow", _Window)
    monkeypatch.setattr(main_module, "_end_process", end_process)
    monkeypatch.setattr(main_module, "install_stored_text_copy", lambda app: calls.append(("copy", type(app))))

    assert main_module.main() == 0
    assert calls == ["application", ("copy", _App), "window", "finish_close"]


def test_a_detail_dialog_shows_the_mark(qtbot):
    dialog = HistoryDetailsDialog({"url": NAME, "title": "Title\u202e.txt", "browser": "chrome"})
    qtbot.addWidget(dialog)

    texts = [box.toPlainText() for box in dialog.findChildren(QTextEdit)]
    labels = [label.text() for label in dialog.findChildren(QLabel)]
    assert SHOWN in texts
    assert "Title⟦U+202E⟧.txt" in labels
    assert not any("\u202e" in text for text in texts + labels)


def test_a_label_and_a_message_box_show_the_mark_and_keep_their_lines(qtbot):
    label = PlainLabel(f"{NAME}\nsecond line")
    qtbot.addWidget(label)
    box = PlainMessageBox(PlainMessageBox.Warning, f"Title {NAME}", f"Cannot open\n{NAME}")
    box.setInformativeText(NAME)
    box.setDetailedText(f"{NAME}\n\tdetail")

    assert label.text() == f"{SHOWN}\nsecond line"
    assert box.text() == f"Cannot open\n{SHOWN}"
    assert box.windowTitle() == f"Title {SHOWN}"
    assert box.informativeText() == SHOWN
    assert box.detailedText() == f"{SHOWN}\n\tdetail"


class _TooltipModel:
    """The tooltips of a model with @plain_tooltips, as the base model of the artifact tables answers them."""

    @plain_tooltips
    def data(self, index, role=Qt.DisplayRole):
        return f"{NAME}\n<b>Source</b>: History" if role == Qt.ToolTipRole else None


def test_a_tooltip_shows_the_mark_and_keeps_its_lines(qtbot):
    tooltip = _TooltipModel().data(object(), Qt.ToolTipRole)
    document = QTextDocument()
    document.setHtml(tooltip)
    assert document.toPlainText() == f"{SHOWN}\n<b>Source</b>: History"
    assert "\u202e" not in tooltip

    label = PlainLabel("x")
    qtbot.addWidget(label)
    label.setToolTip(plain_text(NAME))
    assert label.toolTip() == SHOWN


def _jump_list_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE jump_list_entries (
            id INTEGER PRIMARY KEY AUTOINCREMENT, evidence_id INTEGER NOT NULL,
            appid TEXT NOT NULL, browser TEXT, jumplist_path TEXT NOT NULL,
            entry_id TEXT, target_path TEXT, url TEXT, title TEXT,
            lnk_creation_time TEXT, lnk_access_time TEXT, access_count INTEGER, pin_status TEXT
        );
        CREATE TABLE tags (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL);
        CREATE TABLE tag_associations (
            id INTEGER PRIMARY KEY AUTOINCREMENT, evidence_id INTEGER NOT NULL,
            tag_id INTEGER NOT NULL, artifact_type TEXT NOT NULL, artifact_id INTEGER NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT INTO jump_list_entries (evidence_id, appid, browser, jumplist_path, entry_id, target_path, url,"
        " title, lnk_creation_time, lnk_access_time, access_count, pin_status)"
        " VALUES (1, 'appid', 'Chrome', '/jl/a.lnk', 'e1', ?, ?, ?, '2024-01-01T10:00:00', '2024-01-02T10:00:00', 1, '')",
        ("C:/Users/u/name\u202e.txt", NAME, UNCHANGED[1]),
    )
    conn.commit()
    return conn


def test_a_report_shows_the_mark_and_is_the_same_when_made_twice():
    conn = _jump_list_db()
    try:
        module = AppendixJumpListsModule()
        first = module.render(conn, evidence_id=1, config={})
        second = module.render(conn, evidence_id=1, config={})
    finally:
        conn.close()

    assert first == second
    assert "C:/Users/u/name⟦U+202E⟧.txt" in first
    assert "\u202e" not in first


# shown_item() and stored_text() for each item class


@pytest.mark.parametrize("item_class", [QTableWidgetItem, QListWidgetItem, QStandardItem])
def test_an_item_shows_the_mark_and_keeps_the_stored_text(item_class):
    item = shown_item(item_class(), f"{NAME}\nsecond")

    assert item.text() == f"{SHOWN}⟦U+000A⟧second"
    assert stored_text(item) == f"{NAME}\nsecond"
    assert shown_item(item_class(), None).text() == "" and stored_text(shown_item(item_class(), None)) == ""


@pytest.mark.parametrize("item_class", [QTableWidgetItem, QListWidgetItem, QStandardItem])
def test_an_item_without_a_stored_text_gives_the_text_it_shows(item_class):
    item = item_class()
    item.setText("plain")

    assert stored_text(item) == "plain"


def test_a_tree_item_takes_one_text_for_each_column():
    item = shown_item(QTreeWidgetItem(), NAME, "second", None)

    assert [item.text(column) for column in range(3)] == [SHOWN, "second", ""]
    assert [stored_text(item, column) for column in range(3)] == [NAME, "second", ""]
    # A column without a stored text gives the text it shows
    item.setText(3, "plain")
    assert stored_text(item, 3) == "plain"


@pytest.mark.parametrize("item_class", [QTableWidgetItem, QListWidgetItem, QStandardItem])
def test_an_item_that_is_no_tree_item_takes_one_text(item_class):
    with pytest.raises(TypeError, match="one text"):
        shown_item(item_class(), "a", "b")
    with pytest.raises(TypeError, match="one text"):
        shown_item(item_class())


def test_shown_item_refuses_an_object_that_is_no_item():
    with pytest.raises(TypeError, match="does not know an item of the type str"):
        shown_item("not an item", NAME)


def test_the_stored_text_of_a_model_index_and_of_items_in_their_views(qtbot):
    tree = QTreeWidget()
    qtbot.addWidget(tree)
    tree.setColumnCount(2)
    tree.addTopLevelItem(shown_item(QTreeWidgetItem(), NAME, "x\u202e"))
    index = tree.model().index(0, 1)
    assert index.data(Qt.DisplayRole) == "x⟦U+202E⟧"
    assert stored_text(index) == "x\u202e"

    names = QListWidget()
    qtbot.addWidget(names)
    names.addItem(shown_item(QListWidgetItem(), NAME))
    assert stored_text(names.model().index(0, 0)) == NAME

    model = QStandardItemModel()
    model.appendRow(shown_item(QStandardItem(), NAME))
    view = QListView()
    qtbot.addWidget(view)
    view.setModel(model)
    assert view.model().index(0, 0).data(Qt.DisplayRole) == SHOWN
    assert stored_text(model.index(0, 0)) == NAME


def test_the_tagging_dialog_finds_uses_and_removes_a_tag_under_its_stored_name(qtbot):
    from unittest.mock import MagicMock

    from app.common.dialogs.tagging import TagArtifactsDialog

    marked, added = "case\u202e.txt", "new\u2066tag"
    case_data = MagicMock()
    case_data.list_tags.return_value = [
        {"name": marked, "usage_count": 1},
        {"name": added, "usage_count": 0},
        {"name": "keep", "usage_count": 2},
    ]
    case_data.get_artifact_tags.return_value = [{"name": marked}, {"name": "keep"}]
    case_data.get_tag.side_effect = lambda evidence_id, name: {"name": name}
    dialog = TagArtifactsDialog(case_data, 1, "url", [7])
    qtbot.addWidget(dialog)

    shown = [dialog.selected_tags_list.item(row).text() for row in range(dialog.selected_tags_list.count())]
    assert shown == ["case⟦U+202E⟧.txt", "keep"]
    all_tags = [dialog.all_tags_list.item(row) for row in range(dialog.all_tags_list.count())]
    assert [item.text() for item in all_tags] == ["case⟦U+202E⟧.txt", "new⟦U+2066⟧tag", "keep"]

    # A tag picked in the list of all tags is found among the selected ones
    # by its stored name: picked twice, it is there once
    for _ in range(2):
        dialog.all_tags_list.itemDoubleClicked.emit(all_tags[1])
        dialog.all_tags_list.itemDoubleClicked.emit(all_tags[0])
    # A name typed with the character is found under the stored name too
    dialog.tag_input.setText(marked)
    dialog.add_button.click()
    assert dialog.get_selected_tags() == [marked, "keep", added]

    # The marked tag is removed, the picked one is applied, both by their stored names
    dialog.selected_tags_list.item(0).setSelected(True)
    dialog.remove_button.click()
    assert dialog.get_selected_tags() == ["keep", added]
    dialog.accept()

    case_data.untag_artifact.assert_called_once_with(1, marked, "url", 7)
    case_data.tag_artifact.assert_called_once_with(1, added, "url", 7)


def _section_editor_list(tmp_path):
    from reports.ui.section_editor import SectionEditorDialog

    dialog = SectionEditorDialog(text_blocks=[], edit_mode=False)
    dialog._modules = [{"module_id": "x\u202e", "config": {}}]
    dialog._refresh_modules_list()
    return dialog, dialog._modules_list, "❓ x\u202e\n    (unknown module)"


def _appendix_list(tmp_path):
    from reports.ui.report_tab_widget import ReportTabWidget

    widget = ReportTabWidget()
    widget._appendix_items = [{"module_id": "x\u202e", "config": {}, "title": "Title\u202e"}]
    widget._refresh_appendix_list()
    return widget, widget._appendix_list, "Title\u202e\n    ❓ x\u202e: (unknown module)"


def _text_block_list(tmp_path):
    from app.config.text_blocks import TextBlock
    from app.features.settings.text_blocks_tab import TextBlocksTab

    tab = TextBlocksTab(config_dir=tmp_path)
    tab._all_blocks = [TextBlock(id="1", title="Title\u202e", content="", tags=["tag\u202e"], created_at="", updated_at="")]
    tab._refresh_tag_filter()
    tab._refresh_list()
    return tab, tab._list_widget, "Title\u202e\n[tag\u202e]"


@pytest.mark.parametrize("make", [_section_editor_list, _appendix_list, _text_block_list])
def test_a_list_entry_of_two_lines_shows_the_marks_and_copies_the_stored_lines(qtbot, tmp_path, copy_filter, make):
    widget, entries, stored = make(tmp_path)
    qtbot.addWidget(widget)
    item = entries.item(0)

    assert "\u202e" not in item.text() and "⟦U+202E⟧" in item.text()
    assert item.text().count("\n") == 1
    assert stored_text(item) == stored
    entries.setCurrentRow(0)
    _focus(qtbot, entries)
    assert _copy(qtbot, entries) == stored


# Drop-down entries that hold a value from the evidence: shown with the mark,
# found and used by their stored value (the data of the entry)


def test_the_browser_filter_of_browser_inventory_shows_the_mark_and_keeps_the_stored_name(qtbot):
    from PySide6.QtWidgets import QComboBox

    from app.features.browser_inventory._base import BaseArtifactSubtab

    combo = QComboBox()
    qtbot.addWidget(combo)
    combo.addItem("All", "")

    BaseArtifactSubtab._add_browser_options(combo, ["chrome", "edge\u202e"])

    assert [combo.itemText(row) for row in range(combo.count())] == ["All", "Chrome", "Edge⟦U+202E⟧"]
    assert combo.itemData(2) == "edge\u202e"


def test_a_tag_selected_in_the_file_list_filter_is_inserted_with_the_mark(qtbot):
    from PySide6.QtWidgets import QComboBox

    from app.features.file_list.tab import FileListTab

    combo = QComboBox()
    qtbot.addWidget(combo)
    combo.addItem("All", "")

    FileListTab._select_combo_data(combo, "tag\u202e", None, 1)
    FileListTab._select_combo_data(combo, "tag\u202e", None, 1)

    assert combo.count() == 2
    assert combo.currentText() == "tag⟦U+202E⟧" and combo.currentData() == "tag\u202e"


def test_the_sequence_filter_of_screenshots_shows_the_mark_and_keeps_the_selection(qtbot, monkeypatch):
    from types import SimpleNamespace

    from PySide6.QtWidgets import QComboBox

    import app.features.screenshots.tab as screenshots_tab

    monkeypatch.setattr(screenshots_tab, "get_sequences", lambda conn, evidence_id: ["one", "two\u202e"])
    combo = QComboBox()
    qtbot.addWidget(combo)
    tab = SimpleNamespace(sequence_combo=combo, evidence_id=1)

    screenshots_tab.ScreenshotsTab._load_sequences(tab, None)
    combo.setCurrentIndex(combo.findData("two\u202e"))
    screenshots_tab.ScreenshotsTab._load_sequences(tab, None)

    assert [combo.itemText(row) for row in range(combo.count())] == ["All", "one", "two⟦U+202E⟧"]
    assert combo.currentData() == "two\u202e"


# The characters #218 added to the list: the fillers U+1160 and U+FFA0 and the
# characters without width. Each runs through the table, the copy, the
# export, the tooltip, the titles and the fields.

ADDED_BY_218 = [0x1160, 0xFFA0, 0x200B, 0x2060, 0xFEFF, 0x2061, 0x2062, 0x2063, 0x2064, 0x180E]

# What #218 keeps as it is: Arabic and Hebrew with direction marks, emoji with
# a joiner and U+FE0F, the flag of Scotland (tag characters), a soft hyphen
KEPT_BY_218 = [
    "https://example.com/\u200f\u0645\u0631\u062d\u0628\u0627\u200e",
    "https://example.com/\u200f\u05e9\u05dc\u05d5\u05dd\u200e",
    "https://example.com/\U0001F468\u200d\U0001F469\u200d\U0001F467\u2764\ufe0f",
    "https://example.com/\U0001F469\u200d\u2695\ufe0f",
    "https://example.com/\U0001F3F4\U000E0067\U000E0062\U000E0073\U000E0063\U000E0074\U000E007F",
    "https://example.com/Wiki\u00adpedia",
]


def _stored_218(code: int) -> str:
    return f"https://example.com/name{chr(code)}.txt"


def _shown_218(code: int) -> str:
    return f"https://example.com/name⟦U+{code:04X}⟧.txt"


def _url_model_of(tmp_path: Path, urls) -> UrlsTableModel:
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    conn = case_data.db_manager.get_evidence_conn(evidence_id, "EVID")
    with conn:
        conn.execute("DELETE FROM urls WHERE evidence_id = ?", (evidence_id,))
        insert_urls(
            conn,
            evidence_id,
            [
                {
                    "url": url,
                    "domain": "example.com",
                    "scheme": "https",
                    "discovered_by": "regex",
                    "first_seen_utc": f"2024-01-{position + 1:02d}T08:00:00",
                    "last_seen_utc": f"2024-01-{position + 1:02d}T09:00:00",
                    "source_path": "History",
                }
                for position, url in enumerate(urls)
            ],
        )
    conn.close()
    model = UrlsTableModel(case_data)
    model.set_evidence(evidence_id)
    return model


def test_a_model_table_shows_the_characters_of_218_as_marks_and_copies_and_exports_them_stored(
    qtbot, tmp_path, copy_filter
):
    at_start = "\ufeffhttps://example.com/start.txt"
    model = _url_model_of(tmp_path, [*(_stored_218(code) for code in ADDED_BY_218), at_start, *KEPT_BY_218])
    view = QTableView()
    qtbot.addWidget(view)
    view.setModel(model)
    _focus(qtbot, view)

    for code in ADDED_BY_218:
        index = model.index(_row_of(model, _stored_218(code)), 0)
        assert index.data(Qt.DisplayRole) == _shown_218(code), hex(code)
        assert stored_text(index) == _stored_218(code)
        view.setCurrentIndex(index)
        assert _copy(qtbot, view) == _stored_218(code), hex(code)
    # A byte order mark at the start of a value is a mark too
    assert model.index(_row_of(model, at_start), 0).data(Qt.DisplayRole) == (
        "⟦U+FEFF⟧https://example.com/start.txt"
    )
    for url in KEPT_BY_218:
        assert model.index(_row_of(model, url), 0).data(Qt.DisplayRole) == url

    out = tmp_path / "urls.csv"
    model.export_to_csv(out)
    with out.open(encoding="utf-8", newline="") as handle:
        exported = {line[0] for line in csv.reader(handle)}
    assert {_stored_218(code) for code in ADDED_BY_218} | {at_start} | set(KEPT_BY_218) <= exported
    assert not any("⟦" in value for value in exported)


def test_an_item_table_shows_the_characters_of_218_as_marks_and_copies_them_stored(qtbot, copy_filter):
    table = QTableWidget(len(ADDED_BY_218) + len(KEPT_BY_218), 1)
    qtbot.addWidget(table)
    for row, code in enumerate(ADDED_BY_218):
        table.setItem(row, 0, shown_item(QTableWidgetItem(), _stored_218(code)))
    for row, url in enumerate(KEPT_BY_218, start=len(ADDED_BY_218)):
        table.setItem(row, 0, shown_item(QTableWidgetItem(), url))
    _focus(qtbot, table)

    for row, code in enumerate(ADDED_BY_218):
        assert table.item(row, 0).text() == _shown_218(code)
        table.setCurrentCell(row, 0)
        assert _copy(qtbot, table) == _stored_218(code), hex(code)
    for row, url in enumerate(KEPT_BY_218, start=len(ADDED_BY_218)):
        assert table.item(row, 0).text() == url


@pytest.mark.parametrize("code", ADDED_BY_218)
def test_a_tooltip_a_title_and_the_fields_show_a_character_of_218_as_a_mark(qtbot, code):
    stored, shown = _stored_218(code), _shown_218(code)

    class _Model:
        @plain_tooltips
        def data(self, index, role=Qt.DisplayRole):
            return f"{stored}\n<b>Source</b>" if role == Qt.ToolTipRole else None

    document = QTextDocument()
    document.setHtml(_Model().data(object(), Qt.ToolTipRole))
    assert document.toPlainText() == f"{shown}\n<b>Source</b>"
    assert plain_text(stored) == shown

    window = QWidget()
    qtbot.addWidget(window)
    window.setWindowTitle(shown_text(stored))
    box = PlainMessageBox(PlainMessageBox.Warning, stored, f"Cannot open\n{stored}")
    assert window.windowTitle() == shown
    assert box.windowTitle() == shown and box.text() == f"Cannot open\n{shown}"

    # A field of one line and a field of several lines: the character is no line character
    line = QLineEdit(shown_text(f"{stored}\tx"))
    text_box = QTextEdit()
    text_box.setPlainText(shown_text(f"{stored}\nsecond line", several_lines=True))
    label = PlainLabel(f"{stored}\nsecond line")
    for widget in (line, text_box, label):
        qtbot.addWidget(widget)
    assert line.text() == f"{shown}⟦U+0009⟧x"
    assert text_box.toPlainText() == f"{shown}\nsecond line"
    assert label.text() == f"{shown}\nsecond line"


@pytest.mark.parametrize("url", KEPT_BY_218)
def test_a_tooltip_a_title_and_a_label_show_what_218_keeps_as_it_is(qtbot, url):
    window = QWidget()
    qtbot.addWidget(window)
    window.setWindowTitle(shown_text(url))
    label = PlainLabel(url)
    qtbot.addWidget(label)
    label.setToolTip(plain_text(url))

    assert window.windowTitle() == url
    assert label.text() == url and label.toolTip() == url
