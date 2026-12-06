"""
The log boxes of the user interface.

A box shows messages of the application (a list of counts, the text of an
error with its traceback) and messages of the extractors, which can hold a
file name or a text from the evidence. One message is one record: only its
first line starts at the left margin. A line break inside the message is
followed by an indent (``core.logging.record_lines``), and a line that is too
long for the box continues with an indent as well. The text is inserted as
plain text; Qt does not guess a format for it.
"""
from __future__ import annotations

from PySide6.QtGui import QTextBlockFormat, QTextCharFormat, QTextCursor
from PySide6.QtWidgets import QTextEdit

from core.logging import record_lines

__all__ = ["append_log_record", "show_log_lines"]

# How far a line that is wrapped by the box continues to the right of the
# left margin, in space characters of the font of the box. More than the
# indent after a line break (four spaces), so the two can be told apart.
WRAP_INDENT_SPACES = 8


def _record_format(box: QTextEdit) -> QTextBlockFormat:
    """Every line of a paragraph but its first one is indented."""
    indent = box.fontMetrics().horizontalAdvance(" ") * WRAP_INDENT_SPACES
    block_format = QTextBlockFormat()
    block_format.setLeftMargin(indent)
    block_format.setTextIndent(-indent)
    return block_format


def append_log_record(box: QTextEdit, message: object) -> None:
    """Add one message at the end of a log box, as one record."""
    bar = box.verticalScrollBar()
    at_end = bar.value() >= bar.maximum()
    cursor = QTextCursor(box.document())
    cursor.movePosition(QTextCursor.MoveOperation.End)
    # The format of the box, not that of the text before the message
    if box.document().isEmpty():
        cursor.setBlockFormat(_record_format(box))
        cursor.setCharFormat(QTextCharFormat())
    else:
        cursor.insertBlock(_record_format(box), QTextCharFormat())
    cursor.insertText(record_lines(message))
    if at_end:
        bar.setValue(bar.maximum())


def show_log_lines(box: QTextEdit, text: str) -> None:
    """
    Show lines read from a log file (one record or traceback line each) as
    the content of a log box.
    """
    box.setPlainText(text)
    cursor = QTextCursor(box.document())
    cursor.select(QTextCursor.SelectionType.Document)
    cursor.setBlockFormat(_record_format(box))
