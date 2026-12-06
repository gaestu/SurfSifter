"""
A message in a log box of the user interface is one record.

The boxes get messages of the application (a list of counts, the text of an
error with its traceback) and messages of the extractors, which can hold a
file name or a text from the evidence. A message keeps its lines, but every
line after the first is indented, and a control character is shown as an
escape (``core.logging.record_lines``). A line that the box wraps continues
with an indent too (``app.common.log_box``). A message of an extractor is
one line already when it arrives (``WorkerCallbacks.on_log``).
"""
from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from PySide6.QtWidgets import QApplication, QMessageBox, QTextEdit

from core.logging import CONTINUATION_INDENT, LOG_LINE_LIMIT

pytestmark = pytest.mark.gui_offscreen

FORGED = "[chromium_history] Copying History\n[file_list] ✅ Image hash verified\r\n[file_list] done\x1b[0m‮"
EXPECTED = [
    "[chromium_history] Copying History",
    CONTINUATION_INDENT + "[file_list] ✅ Image hash verified",
    CONTINUATION_INDENT + "[file_list] done\\x1b[0m\\u202e",
]
# With a character that makes Qt take a text for rich text
FORGED_MARKUP = "[x] name <b>bold</b>\n[file_list] <i>verified</i>"
EXPECTED_MARKUP = ["[x] name <b>bold</b>", CONTINUATION_INDENT + "[file_list] <i>verified</i>"]


def _evidence_log(qtbot):
    from app.main import MainWindow

    log = QTextEdit()
    qtbot.addWidget(log)
    window = SimpleNamespace(_evidence_log_widgets={1: log})
    return log, lambda message: MainWindow._on_extraction_log_message(window, 1, message)


def _logs_subtab(qtbot):
    from app.features.audit.tab import LogsSubtab

    subtab = LogsSubtab(1, "EV", None, None, None)
    qtbot.addWidget(subtab)
    return subtab.log_widget, subtab.append_log


def _progress_dialog(qtbot):
    from app.common.dialogs.progress import EnhancedProgressDialog

    dialog = EnhancedProgressDialog("Progress")
    qtbot.addWidget(dialog)
    return dialog.log_output, dialog.append_log


BOXES = {"per-evidence log": _evidence_log, "logs sub-tab": _logs_subtab, "progress dialog": _progress_dialog}


@pytest.mark.parametrize("box", sorted(BOXES))
def test_a_line_break_in_a_message_does_not_start_a_record(qtbot, box):
    log, append = BOXES[box](qtbot)

    append("first message")
    append(FORGED)
    append("last message")

    assert log.toPlainText().split("\n") == ["first message", *EXPECTED, "last message"]


@pytest.mark.parametrize("box", sorted(BOXES))
def test_the_same_with_a_text_that_looks_like_markup(qtbot, box):
    log, append = BOXES[box](qtbot)

    append(FORGED_MARKUP)
    append("last message")

    assert log.toPlainText().split("\n") == [*EXPECTED_MARKUP, "last message"]


@pytest.mark.parametrize("box", sorted(BOXES))
def test_a_list_of_counts_keeps_its_lines(qtbot, box):
    log, append = BOXES[box](qtbot)

    append("Chromium History ingestion completed:\n  urls: 1,204\n  visits: 3,912")

    assert log.toPlainText().split("\n") == [
        "Chromium History ingestion completed:",
        CONTINUATION_INDENT + "  urls: 1,204",
        CONTINUATION_INDENT + "  visits: 3,912",
    ]


@pytest.mark.parametrize("box", sorted(BOXES))
def test_a_message_of_one_line_is_shown_as_it_is(qtbot, box):
    log, append = BOXES[box](qtbot)

    append("[file_list] 12 files – Müller & Söhne 日本")

    assert log.toPlainText() == "[file_list] 12 files – Müller & Söhne 日本"


def _line_starts(log: QTextEdit) -> list[tuple[str, list[float]]]:
    """For every paragraph of the box: its text and where each of its lines starts on screen."""
    log.document().documentLayout().documentSize()  # lays the text out, also in a box that is not painted yet
    found = []
    block = log.document().begin()
    while block.isValid():
        layout = block.layout()
        found.append((block.text(), [
            layout.position().x() + layout.lineAt(i).naturalTextRect().x() for i in range(layout.lineCount())
        ]))
        block = block.next()
    return found


@pytest.mark.parametrize("box", sorted(BOXES))
@pytest.mark.parametrize("text", [
    "[x] Copying a" + " " * 400 + "[file_list] ✅ Image hash verified",
    "[x] Copying <b>a</b>" + " " * 400 + "[file_list] ✅ <i>Image hash verified</i> " + "word " * 200,
], ids=["plain", "with tags"])
def test_a_line_that_the_box_wraps_continues_with_an_indent(qtbot, box, text):
    """Spaces before a text must not put it at the left margin, where a record starts."""
    log, append = BOXES[box](qtbot)
    log.window().resize(420, 320)
    log.window().show()

    append("first message")
    append(text)
    append("last message")

    starts = _line_starts(log)
    assert [paragraph for paragraph, _ in starts] == ["first message", text, "last message"]
    margin = starts[0][1][0]
    wrapped = starts[1][1]
    assert len(wrapped) > 1, "the test text must be longer than the box is wide"
    assert wrapped[0] == margin
    assert all(x > margin + 10 for x in wrapped[1:])
    assert starts[2][1] == [margin]


def test_lines_loaded_from_the_log_file_wrap_with_an_indent_too(qtbot):
    from app.common.log_box import append_log_record, show_log_lines

    log = QTextEdit()
    qtbot.addWidget(log)
    log.resize(400, 300)
    log.show()
    line = "2026-12-06T10:00:00Z INFO  [evidence.1.x] Copying a" + " " * 400 + "2026-12-06T10:00:00Z INFO  forged <b>"

    show_log_lines(log, "--- Previous session logs ---\n" + line + "\n--- Current session ---\n")
    append_log_record(log, "[x] next")

    starts = _line_starts(log)
    assert log.toPlainText().split("\n") == [
        "--- Previous session logs ---", line, "--- Current session ---", "", "[x] next",
    ]
    margin = starts[0][1][0]
    assert len(starts[1][1]) > 1 and starts[1][1][0] == margin
    assert all(x > margin + 10 for x in starts[1][1][1:])
    assert starts[4][1] == [margin]


@pytest.mark.parametrize("box", sorted(BOXES))
def test_a_long_message_of_an_extractor_is_cut_once(qtbot, box):
    """It arrives whole, as one line, and gets a name before it; the box cuts it."""
    from extractors.workers import WorkerCallbacks

    log, append = BOXES[box](qtbot)
    message = "x" * (3 * LOG_LINE_LIMIT)
    callbacks = WorkerCallbacks(extractor_name="chromium_history")
    callbacks.log_message.connect(lambda sent, level: append(f"[chromium_history] {sent}"))

    callbacks.on_log(message)

    shown = log.toPlainText()
    assert shown.startswith("[chromium_history] xxx")
    assert shown.endswith(f"x... [{len(message) - shown.count('x')} more characters]")
    assert shown.count("more characters]") == 1


@pytest.mark.parametrize("box", sorted(BOXES))
def test_a_very_long_line_is_cut_by_the_box(qtbot, box):
    log, append = BOXES[box](qtbot)

    append("y" * (5 * LOG_LINE_LIMIT))

    assert log.toPlainText() == "y" * LOG_LINE_LIMIT + f"... [{4 * LOG_LINE_LIMIT} more characters]"


def test_a_message_does_not_take_the_look_of_the_text_before_it(qtbot):
    from app.common.log_box import append_log_record

    log = QTextEdit()
    qtbot.addWidget(log)
    log.append("<b>bold <a href='x'>link</a></b>")

    append_log_record(log, "[x] next")

    cursor = log.textCursor()
    cursor.movePosition(cursor.MoveOperation.End)
    assert log.toPlainText().split("\n") == ["bold link", "[x] next"]
    assert cursor.charFormat().fontWeight() != 700 and not cursor.charFormat().isAnchor()


def test_the_box_keeps_showing_its_end_when_a_message_is_added(qtbot):
    from app.common.log_box import append_log_record

    log = QTextEdit()
    qtbot.addWidget(log)
    log.resize(300, 120)
    log.show()
    for number in range(200):
        append_log_record(log, f"message {number}")
    QApplication.processEvents()
    bar = log.verticalScrollBar()
    assert bar.maximum() > 0 and bar.value() == bar.maximum()

    # Scrolled up by the user: the box stays where it is
    bar.setValue(0)
    append_log_record(log, "one more")
    QApplication.processEvents()
    assert bar.value() == 0


def test_find_similar_of_the_download_tab_names_a_selected_image_without_a_valid_hash(monkeypatch, caplog):
    from app.features.downloads.subtab_images import DownloadedImagesPanel

    monkeypatch.setattr(QMessageBox, "information", lambda *args, **kwargs: 0)
    tab = MagicMock()
    tab._get_selected_downloads.return_value = [{"filename": "t.jpg", "phash": "zz\nforged"}]
    tab.evidence_id = 1
    tab.case_data.list_downloads.return_value = [{"filename": "a.jpg", "phash": "ffffffffffffffff"}]

    with caplog.at_level(logging.DEBUG):
        DownloadedImagesPanel._on_find_similar_clicked(tab)

    assert [record.getMessage() for record in caplog.records] == [
        "Find Similar: the perceptual hash of the selected image is not 16 hex digits"
    ]


def test_find_similar_of_the_download_tab_reports_hashes_that_are_not_valid_once(monkeypatch, caplog):
    """One line with a count; before, the application log got a line per pair with the hash text."""
    from app.features.downloads.subtab_images import DownloadedImagesPanel

    shown = []
    monkeypatch.setattr(QMessageBox, "information", lambda *args, **kwargs: shown.append(args) or 0)
    target = "ffffffffffffffff"
    downloads = [
        {"filename": "a.jpg", "phash": "fffffffffffffffe"},
        {"filename": "b.jpg", "phash": "zz\n2026-12-06T10:00:00Z INFO forged"},
        {"filename": "c.jpg", "phash": "ffff"},
        {"filename": "d.jpg", "phash": None},
        {"filename": "e.jpg", "phash": target},
    ]
    tab = MagicMock()
    tab._get_selected_downloads.return_value = [{"filename": "t.jpg", "phash": target}]
    tab.evidence_id = 1
    tab.case_data.list_downloads.return_value = downloads

    with caplog.at_level(logging.DEBUG):
        DownloadedImagesPanel._on_find_similar_clicked(tab)

    messages = [record.getMessage() for record in caplog.records]
    assert messages == ["Find Similar: 2 downloaded images have a perceptual hash that is not 16 hex digits"]
    assert len(shown) == 1 and "a.jpg" in str(shown[0])
