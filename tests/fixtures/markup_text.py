"""
Text from an evidence that looks like markup, for tests of the user interface.

The rule under test is in ``extractors/_shared/gui_text.py``: a widget shows
such a text as the text it is.
"""
from __future__ import annotations

from PySide6 import QtGui
from PySide6.QtCore import Qt
from PySide6.QtGui import QTextDocument
from PySide6.QtWidgets import QLabel

__all__ = ["MARKUP_TEXT", "MARKUP_TEXTS", "label_shows", "shown_text", "text_format_guess"]

# A name that would be drawn bold, load a picture and hide its second half
MARKUP_TEXT = 'a<b>b</b><img src="file:///nowhere/x.png"><span style="color:white">c</span> &amp; d'

MARKUP_TEXTS = [
    MARKUP_TEXT,
    "<b>bold</b>",
    '<img src="file:///nowhere/x.png">',
    "<a href='file:///nowhere'>link</a>",
    "x &lt; y",
    "<!DOCTYPE html><html><body>page</body></html>",
    "first line\n<i>second line</i>",
]


def text_format_guess(text: str) -> bool:
    """Would Qt take the text for rich text where it guesses the format?"""
    return QtGui.Qt.mightBeRichText(text)


def shown_text(text: str) -> str:
    """What a widget that guesses the format shows for the text."""
    if not text_format_guess(text):
        return text
    document = QTextDocument()
    document.setHtml(text)
    return document.toPlainText()


def label_shows(label: QLabel) -> str:
    """The text a label shows: its text for a plain label, the rendered text for a rich one."""
    text_format = label.textFormat()
    if text_format == Qt.PlainText:
        return label.text()
    if text_format == Qt.RichText or text_format_guess(label.text()):
        document = QTextDocument()
        document.setHtml(label.text())
        return document.toPlainText()
    return label.text()
