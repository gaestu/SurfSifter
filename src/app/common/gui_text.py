"""
Text in the user interface is plain text, and characters that draw nothing
or change the reading order are shown as marks: the labels and helpers for it.

The rule and the code are in ``extractors._shared.gui_text`` (the extractors'
configuration widgets use them too, and an extractor does not import the
application). Application and report code imports them from here.
"""
from __future__ import annotations

from extractors._shared.gui_text import (
    MARKED_CHARACTERS,
    STORED_TEXT_ROLE,
    Markup,
    PlainLabel,
    PlainMessageBox,
    RichLabel,
    install_stored_text_copy,
    markup,
    plain_text,
    plain_tooltips,
    shown_item,
    shown_text,
    stored_text,
)

__all__ = [
    "MARKED_CHARACTERS",
    "Markup",
    "PlainLabel",
    "PlainMessageBox",
    "RichLabel",
    "STORED_TEXT_ROLE",
    "install_stored_text_copy",
    "markup",
    "plain_text",
    "plain_tooltips",
    "shown_item",
    "shown_text",
    "stored_text",
]
