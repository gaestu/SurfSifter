"""Images tab: the result of Find Similar is a dialog that scrolls (issue #85).

The result was a message box with one line per image. With many results the
box was higher than the screen and its button was below the screen edge.

Since #165 the dialog is in ``app.common.dialogs`` (the Download tab uses it
too) and names the reference picture above the list.
"""
from __future__ import annotations

import gc
from pathlib import Path
from typing import List, Tuple

import pytest
import shiboken6
from PySide6.QtCore import QCoreApplication, QEvent, QPoint, QRect, Qt
from PySide6 import QtGui
from PySide6.QtGui import QTextDocument
from PySide6.QtWidgets import QAbstractItemView, QApplication, QDialogButtonBox, QLabel, QMessageBox

from app.data import CaseDataAccess, discard_case_stats_cache
from app.common.dialogs import similar_images as similar_dialog
from app.common.dialogs.similar_images import SimilarImagesDialog, SimilarReference
from app.common.gui_text import install_stored_text_copy, stored_text
from app.features.images.tab import ImagesTab
from core.database import DatabaseManager, init_db

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000
EV = 1
SOURCE = "filesystem_images"
# Smallest supported screen in logical pixels (docs/wiki/general/install.md)
SMALL_SCREEN = (1280, 720)

# File name, perceptual hash, distance to the first hash in bits
TARGET_PHASH = "ffffffffffffffff"
IMAGES: List[Tuple[str, str, int]] = [
    ("selected.jpg", TARGET_PHASH, 0),
    ("same_picture.png", TARGET_PHASH, 0),
    ("resized.jpg", "fffffffffffffff0", 4),
    ("cropped.jpg", "ffffffffffffff00", 8),
    ("other.jpg", "ffffffffffff0000", 16),
    ("<b>bold</b>.jpg", "fffffffffffffffe", 1),
]


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


# The picture searched for, as the tests of the dialog name it
REFERENCE = SimilarReference("selected.jpg", (("Original Path", "Users/a/selected.jpg"),), TARGET_PHASH)
REFERENCE_LINES = [
    "Reference image:\tselected.jpg",
    "Original Path:\tUsers/a/selected.jpg",
    f"Perceptual hash:\t{TARGET_PHASH}",
]


def _dialog(rows, threshold: int = 10) -> SimilarImagesDialog:
    return SimilarImagesDialog(rows, threshold, reference=REFERENCE)


def _rows(count: int) -> List[Tuple[str, int, str]]:
    return [(f"image_{number:04d}.jpg", number % 11, "similar") for number in range(count)]


def _table_rows(dialog: SimilarImagesDialog) -> List[Tuple[str, str, str]]:
    table = dialog.table
    return [
        tuple(table.item(row, column).text() for column in range(table.columnCount()))
        for row in range(table.rowCount())
    ]


# ---------------------------------------------------------------------------
# The dialog
# ---------------------------------------------------------------------------


def test_500_results_fit_the_smallest_screen_with_close_visible(qtbot) -> None:
    rows = _rows(500)
    dialog = _dialog(rows)
    qtbot.addWidget(dialog)
    dialog.show()
    _settle()

    # The message box was 8,593 px high with 500 results
    assert dialog.frameGeometry().height() <= SMALL_SCREEN[1]
    assert QApplication.primaryScreen().availableGeometry().contains(dialog.frameGeometry())

    close = dialog.button_box.button(QDialogButtonBox.Close)
    assert close is not None and close.isVisible()
    assert dialog.rect().contains(QRect(close.mapTo(dialog, QPoint(0, 0)), close.size()))

    # Every result is there, in the order given, and the table scrolls to the last one
    assert dialog.header_label.text() == "Found 500 similar image(s) (threshold: 10 bits):"
    assert _table_rows(dialog) == [(name, str(distance), text) for name, distance, text in rows]
    table = dialog.table
    viewport = table.viewport().rect()
    assert table.verticalScrollBar().maximum() > 0
    assert not viewport.intersects(table.visualItemRect(table.item(499, 0)))
    table.scrollToBottom()
    _settle()
    assert viewport.contains(table.visualItemRect(table.item(499, 0)))


def test_dialog_can_be_made_as_low_as_a_small_window(qtbot) -> None:
    """The number of results does not set a minimum height."""
    few = _dialog(_rows(1))
    many = _dialog(_rows(500))
    for dialog in (few, many):
        qtbot.addWidget(dialog)
        dialog.show()
    _settle()
    assert many.height() == few.height()
    assert many.minimumSizeHint().height() == few.minimumSizeHint().height()
    assert many.minimumSizeHint().height() <= 600


def test_close_and_escape_end_the_dialog(qtbot) -> None:
    dialog = _dialog(_rows(3))
    qtbot.addWidget(dialog)
    dialog.show()
    _settle()
    with qtbot.waitSignal(dialog.rejected, timeout=TIMEOUT_MS):
        dialog.button_box.button(QDialogButtonBox.Close).click()
    assert not dialog.isVisible()

    dialog.show()
    _settle()
    with qtbot.waitSignal(dialog.rejected, timeout=TIMEOUT_MS):
        qtbot.keyClick(dialog, Qt.Key_Escape)
    assert not dialog.isVisible()


def test_table_is_read_only_and_keeps_the_order_of_the_search(qtbot) -> None:
    rows = [("far.jpg", 9, "similar"), ("near.jpg", 0, "identical"), ("middle.jpg", 4, "very similar")]
    dialog = _dialog(rows)
    qtbot.addWidget(dialog)
    table = dialog.table

    assert [table.horizontalHeaderItem(column).text() for column in range(3)] == [
        "File name", "Distance (bits)", "Similarity",
    ]
    assert table.editTriggers() == QAbstractItemView.NoEditTriggers
    assert not table.isSortingEnabled()
    # Not sorted by any column: the rows are as given
    assert _table_rows(dialog) == [("far.jpg", "9", "similar"), ("near.jpg", "0", "identical"),
                                   ("middle.jpg", "4", "very similar")]


def _shown_tooltip(tooltip: str) -> str:
    """The text a tooltip shows, read the way Qt reads it."""
    assert QtGui.Qt.mightBeRichText(tooltip)
    document = QTextDocument()
    document.setHtml(tooltip)
    # Zero-width spaces only give a long name places to break
    return document.toPlainText().replace("\u200b", "")


@pytest.mark.parametrize(
    "name",
    [
        "<img src='file:///etc/passwd'><b>x</b>.jpg",
        "a &amp; b <a href=\"https://example.com\">link</a>.png",
        "two  spaces & an ampersand.jpg",
        "plain_name.jpg",
    ],
)
def test_tooltip_shows_the_file_name_as_text(qtbot, name) -> None:
    """A file name comes from the evidence: markup in it is not interpreted.

    Qt shows a tooltip that looks like markup as rich text; the table cell
    itself is always plain text.
    """
    dialog = _dialog([(name, 3, "very similar")])
    qtbot.addWidget(dialog)
    item = dialog.table.item(0, 0)
    assert item.text() == name
    tooltip = item.toolTip()
    assert name == "plain_name.jpg" or tooltip != name
    assert _shown_tooltip(tooltip) == name
    assert "<img" not in tooltip and "<a " not in tooltip and "<b>" not in tooltip
    assert dialog.header_label.textFormat() == Qt.PlainText


def test_long_file_name_keeps_its_start_and_its_end(qtbot) -> None:
    """Two names with a long common start must not look the same."""
    dialog = _dialog([("a" * 300 + "_partition1.jpg", 0, "identical")])
    qtbot.addWidget(dialog)
    assert dialog.table.textElideMode() == Qt.ElideMiddle
    tooltip = dialog.table.item(0, 0).toolTip()
    assert _shown_tooltip(tooltip) == "a" * 300 + "_partition1.jpg"
    # The tooltip is wrapped: a name without spaces does not run off the screen
    label = QLabel(tooltip)
    label.setWordWrap(True)
    qtbot.addWidget(label)
    assert label.sizeHint().width() < 600
    assert label.sizeHint().height() > 3 * label.fontMetrics().height()


def test_control_characters_of_a_file_name_are_shown_as_marks(qtbot) -> None:
    """A tab or a line break in a name must not hide a part of it or add a row (#167: marks, not symbols)."""
    name = "holiday.jpg\nreally\t.exe\r\x1c\x7f\u2028\u2029end"
    shown = "holiday.jpg⟦U+000A⟧really⟦U+0009⟧.exe⟦U+000D⟧⟦U+001C⟧⟦U+007F⟧⟦U+2028⟧⟦U+2029⟧end"

    dialog = _dialog([(name, 2, "very similar"), ("a\tb.jpg", 3, "very similar"),
                      ("a b.jpg", 3, "very similar"), ("name\u202e.txt", 4, "very similar")])
    qtbot.addWidget(dialog)
    assert dialog.table.item(0, 0).text() == shown
    # The cell keeps the stored name for a copy
    assert stored_text(dialog.table.item(0, 0)) == name
    # Two names that differ only in a control character stay different
    assert dialog.table.item(1, 0).text() != dialog.table.item(2, 0).text()
    # A direction override is a mark, also in the tooltip, and acts nowhere
    assert dialog.table.item(3, 0).text() == "name⟦U+202E⟧.txt"
    assert _shown_tooltip(dialog.table.item(3, 0).toolTip()) == "name⟦U+202E⟧.txt"
    lines = dialog.list_text().splitlines()
    assert lines[len(REFERENCE_LINES) + 2:] == [
        f"{shown}\t2\tvery similar",
        "a⟦U+0009⟧b.jpg\t3\tvery similar",
        "a b.jpg\t3\tvery similar",
        "name⟦U+202E⟧.txt\t4\tvery similar",
    ]
    assert not any(character in dialog.list_text() for character in "\x1c\x7f\u202e\r\u2028\u2029")
    # The tooltip shows the separators as marks too: it would break its line there
    tooltip = _shown_tooltip(dialog.table.item(0, 0).toolTip())
    assert "⟦U+2028⟧⟦U+2029⟧end" in tooltip and "\u2028" not in tooltip


def test_the_places_to_break_a_tooltip_stay_and_a_zero_width_space_of_a_name_is_a_mark(qtbot) -> None:
    """The dialog's own zero width spaces are markup, not a value: no mark (#218).

    A zero width space in the name is shown as its mark, in the cell and in
    the tooltip; the cell keeps the stored name for a copy.
    """
    name = "a" * 100 + "\u200b" + "b" * 100 + ".jpg"
    dialog = _dialog([(name, 3, "very similar")])
    qtbot.addWidget(dialog)
    item = dialog.table.item(0, 0)
    tooltip = item.toolTip()

    assert item.text() == "a" * 100 + "⟦U+200B⟧" + "b" * 100 + ".jpg"
    assert stored_text(item) == name
    # The places to break are the entity of the dialog's markup, drawn as the character
    assert "\u200b" not in tooltip and tooltip.count("&#8203;") >= 4
    document = QTextDocument()
    document.setHtml(tooltip)
    assert document.toPlainText().count("\u200b") == tooltip.count("&#8203;")
    assert _shown_tooltip(tooltip) == "a" * 100 + "⟦U+200B⟧" + "b" * 100 + ".jpg"


def test_ctrl_c_on_a_cell_copies_the_stored_name(qtbot) -> None:
    name = "name\u202e.txt"
    dialog = _dialog([(name, 4, "very similar")])
    qtbot.addWidget(dialog)
    copy_filter = install_stored_text_copy(QApplication.instance())
    try:
        dialog.show()
        dialog.activateWindow()
        qtbot.waitUntil(lambda: QApplication.activeWindow() is dialog)
        dialog.table.setFocus()
        qtbot.waitUntil(dialog.table.hasFocus)
        dialog.table.setCurrentCell(0, 0)
        QApplication.clipboard().setText("before")

        qtbot.keyClick(dialog.table, Qt.Key_C, Qt.ControlModifier)

        assert QApplication.clipboard().text() == name
    finally:
        shiboken6.delete(copy_filter)


def test_a_cut_reference_value_shows_whole_marks(qtbot) -> None:
    """The stored value is cut before the marks are added: no mark is cut in two, no override acts."""
    url = _url(999) + "\u202e" + "x" * 100
    dialog = _reference_dialog(qtbot, url=url)

    field = dialog.reference_fields[1]
    assert field.text() == _url(999) + "⟦U+202E⟧ … (cut here: 1,100 characters in all; Copy List copies the whole text)"
    assert "\u202e" not in field.text()
    tooltip = field.toolTip()
    assert "\u202e" not in tooltip
    # The places to break a long tooltip are never inside a mark
    url = "\u202e" * 120
    dialog = _reference_dialog(qtbot, url=url)
    tooltip = dialog.reference_fields[1].toolTip()
    assert tooltip.count("⟦U+202E⟧") == 120
    assert _shown_tooltip(tooltip) == "⟦U+202E⟧" * 120


def _reference_dialog(qtbot, name: str = "selected.jpg", url: str = "https://example.com/x.jpg") -> SimilarImagesDialog:
    reference = SimilarReference(name, (("URL", url),), TARGET_PHASH)
    dialog = SimilarImagesDialog([("near.jpg", 0, "identical")], 10, reference=reference)
    qtbot.addWidget(dialog)
    return dialog


def _url(length: int) -> str:
    return "https://example.com/" + "u" * (length - len("https://example.com/"))


def test_a_reference_field_shows_1000_characters_whole(qtbot) -> None:
    url = _url(1_000)
    dialog = _reference_dialog(qtbot, url=url)
    assert dialog.reference_fields[1].text() == url


def test_a_reference_field_cuts_more_than_1000_characters_with_a_note(qtbot) -> None:
    """The field shows the first 1,000 characters and says so; Copy List keeps the whole value."""
    url = _url(1_001)
    dialog = _reference_dialog(qtbot, url=url)

    field = dialog.reference_fields[1]
    assert field.text() == url[:1_000] + " … (cut here: 1,001 characters in all; Copy List copies the whole text)"
    assert dialog.list_text().splitlines()[1] == f"URL:\t{url}"


def test_the_tooltip_of_a_reference_field_shows_300_characters_whole(qtbot) -> None:
    url = _url(300)
    dialog = _reference_dialog(qtbot, url=url)
    assert dialog.reference_fields[1].text() == url
    assert _shown_tooltip(dialog.reference_fields[1].toolTip()) == url


def test_the_tooltip_of_a_reference_field_cuts_more_than_300_characters_with_a_note(qtbot) -> None:
    """The field still shows the value whole; its tooltip shows the first 300 characters and says so."""
    url = _url(301)
    dialog = _reference_dialog(qtbot, url=url)

    field = dialog.reference_fields[1]
    assert field.text() == url
    assert _shown_tooltip(field.toolTip()) == (
        url[:300] + " … (cut here: 301 characters in all; Copy List copies the whole text)"
    )
    assert dialog.list_text().splitlines()[1] == f"URL:\t{url}"


def test_a_reference_field_counts_characters_not_utf16_units(qtbot) -> None:
    """QLineEdit counts UTF-16 units: an emoji is two of them."""
    name = "\U0001F600" * 1_000  # 2,000 UTF-16 units
    dialog = _reference_dialog(qtbot, name=name)
    assert dialog.reference_fields[0].text() == name

    name = "\U0001F600" * 2_000
    dialog = _reference_dialog(qtbot, name=name)
    assert dialog.reference_fields[0].text() == similar_dialog.reference_field_text(name)
    assert dialog.reference_fields[0].text() == (
        "\U0001F600" * 1_000 + " … (cut here: 2,000 characters in all; Copy List copies the whole text)"
    )
    assert _shown_tooltip(dialog.reference_fields[0].toolTip()) == (
        "\U0001F600" * 300 + " … (cut here: 2,000 characters in all; Copy List copies the whole text)"
    )
    assert dialog.list_text().splitlines()[0] == f"Reference image:\t{name}"


def test_a_reference_value_of_5000000_characters_is_cut_in_the_field(qtbot) -> None:
    url = _url(5_000_000)
    dialog = _reference_dialog(qtbot, url=url)
    dialog.show()
    _settle()

    note = " … (cut here: 5,000,000 characters in all; Copy List copies the whole text)"
    assert len(dialog.reference_fields[1].text()) == 1_000 + len(note)
    assert len(_shown_tooltip(dialog.reference_fields[1].toolTip())) == 300 + len(note)
    assert dialog.list_text().splitlines()[1] == f"URL:\t{url}"


def test_copy_list_puts_every_row_on_the_clipboard(qtbot) -> None:
    rows = [("near.jpg", 0, "identical"), ("tab\tand\nbreak.jpg", 4, "very similar"), ("<b>far</b>.jpg", 9, "similar")]
    dialog = _dialog(rows)
    qtbot.addWidget(dialog)
    dialog.show()
    _settle()
    QApplication.clipboard().setText("before")

    dialog.copy_button.click()

    assert QApplication.clipboard().text() == "\n".join(REFERENCE_LINES) + "\n" + (
        "Found 3 similar image(s) (threshold: 10 bits):\n"
        "File name\tDistance (bits)\tSimilarity\n"
        "near.jpg\t0\tidentical\n"
        "tab⟦U+0009⟧and⟦U+000A⟧break.jpg\t4\tvery similar\n"
        "<b>far</b>.jpg\t9\tsimilar\n"
    )
    # Copying does not close the dialog
    assert dialog.isVisible()


def test_enter_on_copy_list_copies_and_does_not_close(qtbot) -> None:
    dialog = _dialog([("near.jpg", 0, "identical")])
    qtbot.addWidget(dialog)
    dialog.show()
    qtbot.waitExposed(dialog)
    dialog.activateWindow()
    QApplication.clipboard().setText("before")
    dialog.copy_button.setFocus()
    qtbot.waitUntil(dialog.copy_button.hasFocus, timeout=TIMEOUT_MS)

    qtbot.keyClick(dialog.copy_button, Qt.Key_Return)

    assert QApplication.clipboard().text() == dialog.list_text()
    assert dialog.isVisible()


def test_copy_list_has_all_500_rows(qtbot) -> None:
    rows = _rows(500)
    dialog = _dialog(rows)
    qtbot.addWidget(dialog)
    lines = dialog.list_text().splitlines()
    assert len(lines) == len(REFERENCE_LINES) + 502
    assert lines[len(REFERENCE_LINES) + 2:] == [f"{name}\t{distance}\t{text}" for name, distance, text in rows]


# ---------------------------------------------------------------------------
# Find Similar in the Images tab
# ---------------------------------------------------------------------------


@pytest.fixture
def phash_case(tmp_path: Path):
    """A case whose images have perceptual hashes with known distances."""
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "SIMILAR_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_85", "Similar images", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, "EV-85", "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db_path)

    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    conn = manager.get_evidence_conn(EV, label="EV-85")
    with conn:
        for index, (filename, phash, _distance) in enumerate(IMAGES):
            # Newest first in the Grid: the first image gets the latest date
            image_id = conn.execute(
                "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, phash, phash_prefix, "
                "first_discovered_by, ts_utc, size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (EV, f"images/{index}.jpg", filename, f"{index:032x}", f"{index:064x}", phash,
                 int(phash[:4], 16), SOURCE, f"2025-01-{28 - index:02d}T00:00:00Z", 5000),
            ).lastrowid
            conn.execute(
                "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id) "
                "VALUES (?, ?, ?, 'run-1')",
                (EV, image_id, SOURCE),
            )
    manager.close_all()

    data = CaseDataAccess(case_dir, case_db_path)
    yield data, case_dir
    data.close()
    discard_case_stats_cache(case_db_path)


@pytest.fixture
def tab(qtbot, phash_case):
    data, case_dir = phash_case
    tab = ImagesTab(data, case_dir)
    tab.set_evidence(EV, defer_load=True)
    tab._perform_deferred_load()
    qtbot.waitUntil(lambda: tab.source_combo.isEnabled() and tab.hash_match_combo.isEnabled(), timeout=TIMEOUT_MS)
    assert tab._filter_worker is not None and tab._filter_worker.wait(TIMEOUT_MS)
    yield tab
    tab.shutdown()
    tab.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    gc.collect()


@pytest.fixture
def opened(monkeypatch):
    """The Similar Images dialogs that were opened, without blocking in exec()."""
    dialogs: List[SimilarImagesDialog] = []

    def record(dialog: SimilarImagesDialog) -> int:
        dialogs.append(dialog)
        return 0

    monkeypatch.setattr(similar_dialog.SimilarImagesDialog, "exec", record)

    def unexpected_box(*args, **kwargs):  # noqa: ANN002, ANN003
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))
    return dialogs


def _select(tab: ImagesTab, filename: str) -> None:
    model = tab.model
    row = next(row for row in range(model.rowCount()) if model.get_row(model.index(row, 0))["filename"] == filename)
    tab.list_view.setCurrentIndex(model.index(row, 0))
    _settle()


def test_find_similar_opens_the_dialog_with_the_results_nearest_first(tab, opened) -> None:
    assert tab.model.rowCount() == len(IMAGES)
    _select(tab, "selected.jpg")
    assert tab.similar_button.isEnabled()

    tab.similar_button.click()

    assert len(opened) == 1
    dialog = opened[0]
    assert dialog.parent() is tab
    assert dialog.windowTitle() == "Similar Images"
    assert dialog.header_label.text() == "Found 4 similar image(s) (threshold: 10 bits):"
    rows = _table_rows(dialog)
    # The same images, in the same order, as the search returns (nearest
    # first); the selected image is named above the list, not listed (#165)
    found = tab.case_data.find_similar_images(EV, TARGET_PHASH, threshold=10)
    assert [(name, int(distance)) for name, distance, _text in rows] == [
        (record["filename"], record["hamming_distance"]) for record in found if record["filename"] != "selected.jpg"
    ]
    assert [field.text() for field in dialog.reference_fields] == ["selected.jpg", "—", TARGET_PHASH]
    # Equal distances in the order the images were stored (#137)
    assert rows == [
        ("same_picture.png", "0", "identical"),
        ("<b>bold</b>.jpg", "1", "very similar"),
        ("resized.jpg", "4", "very similar"),
        ("cropped.jpg", "8", "similar"),
    ]
    # Above the threshold: not listed
    assert "other.jpg" not in {name for name, _distance, _text in rows}

    # Closed dialogs are not kept by the tab: each holds a row per result
    assert tab.findChildren(SimilarImagesDialog) == [dialog]
    del dialog
    opened.clear()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    assert tab.findChildren(SimilarImagesDialog) == []


def test_no_similar_image_is_still_a_message_box(tab, monkeypatch) -> None:
    """A short message: only the list of results needed a dialog."""
    boxes: List[Tuple[str, str]] = []
    monkeypatch.setattr(
        QMessageBox, "information", staticmethod(lambda parent, title, text, *args: boxes.append((title, text)))
    )
    monkeypatch.setattr(
        similar_dialog.SimilarImagesDialog, "exec", lambda dialog: pytest.fail("no dialog without results")
    )
    _select(tab, "selected.jpg")

    # Threshold -1: no image is within it, not even same_picture.png (distance 0);
    # the message still names threshold 10
    search = tab.case_data.find_similar_to_image
    monkeypatch.setattr(
        tab.case_data, "find_similar_to_image",
        lambda evidence_id, image_id, threshold=10: search(evidence_id, image_id, threshold=-1),
    )

    tab.similar_button.click()

    # The message gives the numbers of the search (#165)
    assert boxes == [(
        "Find Similar",
        "No similar images found (threshold: 10 bits).\n\n"
        "Compared with 5 other images of this evidence. Not compared: 0 without a perceptual hash.",
    )]
