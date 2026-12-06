"""
Text in the user interface is plain text: the labels and helpers for it.

The rule and the code are in ``extractors._shared.gui_text`` (the extractors'
configuration widgets use them too, and an extractor does not import the
application). Application and report code imports them from here.
"""
from __future__ import annotations

from extractors._shared.gui_text import (
    Markup,
    PlainLabel,
    PlainMessageBox,
    RichLabel,
    markup,
    plain_text,
    plain_tooltips,
)

__all__ = [
    "Markup",
    "PlainLabel",
    "PlainMessageBox",
    "RichLabel",
    "markup",
    "plain_text",
    "plain_tooltips",
]
