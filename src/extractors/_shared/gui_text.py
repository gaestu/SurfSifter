"""
Text in the user interface is plain text.

Qt guesses the format of a text in a label, a message box, a tooltip, a
progress dialog and in ``QTextEdit.append`` / ``setText``: a text that looks
like markup is rendered as rich text. A file name, a URL, the name of an
extension, an error text or the output of a tool comes from the evidence, and
somebody else wrote it. Rendered as markup it can hide or change what the
window shows, and an ``<img>`` in it makes Qt load the file it names.

The rule, for every text and not only for evidence text, so that nobody has
to judge where a text comes from:

- A label is a ``PlainLabel``. It never renders markup.
- A label with markup on purpose is a ``RichLabel``. It takes only text made
  by ``markup()``, which escapes every value put into the template.
- A message box made as an object is a ``PlainMessageBox``.
- Where Qt offers no format setting (the static ``QMessageBox`` functions,
  tooltips, the label of a progress or input dialog, ``QTextEdit.append``),
  a text that is not written in the code goes through ``plain_text()``,
  also one made by ``markup()``.
- A model that answers ``Qt.ToolTipRole`` has ``@plain_tooltips`` on its
  ``data`` method.
- ``setHtml`` takes only text made by ``markup()``.

``tests/app/test_gui_text_is_plain.py`` reads the source code and fails on a
place that does not follow the rule.

The module is at the level of the extractors because their configuration
widgets use it too; the application imports it as ``app.common.gui_text``.
"""
from __future__ import annotations

import functools
import html
from typing import Any, Callable, Iterable

from PySide6.QtCore import Qt
from PySide6.QtWidgets import QLabel, QMessageBox

__all__ = [
    "Markup",
    "PlainLabel",
    "PlainMessageBox",
    "RichLabel",
    "markup",
    "plain_text",
    "plain_tooltips",
]


class Markup(str):
    """Rich text written on purpose. Only ``markup()`` and ``join`` make one."""

    __slots__ = ()

    def join(self, parts: Iterable[Any]) -> "Markup":
        """Join the parts with this separator; a part that is no ``Markup`` is escaped."""
        return Markup(str.join(self, (_escaped(part) for part in parts)))


def _escaped(value: Any) -> str:
    if isinstance(value, Markup):
        return str(value)
    return html.escape(str(value), quote=True)


def markup(template: str, *values: Any, **named: Any) -> Markup:
    """
    Rich text from a template written in the code and values that are escaped.

    ``template`` is a ``str.format`` template and holds all the markup:
    ``markup("<b>{}</b> ({} sites)", origin, count)``. Every value is shown as
    the text it is, also inside an attribute (``<a href="{}">``); a value
    that is itself a ``Markup`` is put in unchanged. The template must be a
    string written in the code, never a text that was built from data.
    """
    return Markup(
        template.format(
            *(_escaped(value) for value in values),
            **{name: _escaped(value) for name, value in named.items()},
        )
    )


def plain_text(text: Any) -> str:
    """
    A text for a place where Qt guesses the format, shown as what it is.

    For the static ``QMessageBox`` functions, tooltips, the label of a
    progress or input dialog and ``QTextEdit.append``. Qt takes a text for
    rich text only if it holds ``<`` or ``&lt;``; every other text is
    returned unchanged. A text with one of them is returned as markup that
    shows exactly this text, with its line breaks and spaces.

    A ``Markup`` is rich text on purpose and is returned so that Qt reads it
    as rich text whatever it holds (without a tag Qt would take it for plain
    text and show ``&amp;`` as five characters).
    """
    if isinstance(text, Markup):
        return text if text.startswith("<qt>") else Markup(f"<qt>{text}</qt>")
    text = "" if text is None else str(text)
    if "<" not in text and "&lt;" not in text:
        return text
    return f"<qt><p style='white-space: pre-wrap;'>{html.escape(text, quote=False)}</p></qt>"


def plain_tooltips(data: Callable[..., Any]) -> Callable[..., Any]:
    """
    For the ``data`` and ``headerData`` method of a model: its tooltips are plain text.

    A view hands the text of ``Qt.ToolTipRole`` to a tooltip, which guesses
    the format. With this decorator every tooltip text of the model goes
    through ``plain_text()``, so a ``Markup`` is shown as the rich text it
    is and every other text as the text it is. The texts of the other roles
    are not changed (a view draws them as they are).
    """

    @functools.wraps(data)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        value = data(self, *args, **kwargs)
        role = kwargs["role"] if "role" in kwargs else (args[-1] if args else None)
        # A model index compares with nothing; a role is an int or an enum
        if isinstance(value, str) and _is_tooltip_role(role):
            return plain_text(value)
        return value

    return wrapper


def _is_tooltip_role(role: Any) -> bool:
    try:
        return role == Qt.ToolTipRole
    except Exception:  # noqa: BLE001 - an argument that compares with nothing is no role
        return False


class PlainLabel(QLabel):
    """A label that shows its text as it is. Takes the arguments of ``QLabel``."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        text = kwargs.pop("text", None)
        if args and isinstance(args[0], str):
            text, args = args[0], args[1:]
        super().__init__(*args, **kwargs)
        # The format first: a text set before it would be read as markup once
        QLabel.setTextFormat(self, Qt.PlainText)
        if text is not None:
            self.setText(text)

    def setTextFormat(self, text_format: Qt.TextFormat) -> None:  # noqa: N802 (Qt name)
        if text_format != Qt.PlainText:
            raise ValueError("A PlainLabel shows plain text only; use RichLabel with markup()")


class RichLabel(QLabel):
    """A label with markup on purpose. Its text is made by ``markup()``."""

    def __init__(self, text: Markup | None = None, parent: Any = None) -> None:
        super().__init__(parent)
        QLabel.setTextFormat(self, Qt.RichText)
        if text is not None:
            self.setText(text)

    def setText(self, text: Markup) -> None:  # noqa: N802 (Qt name)
        if not isinstance(text, Markup):
            raise TypeError("A RichLabel takes text made by markup(); a PlainLabel takes any text")
        super().setText(str(text))

    def setTextFormat(self, text_format: Qt.TextFormat) -> None:  # noqa: N802 (Qt name)
        if text_format != Qt.RichText:
            raise ValueError("A RichLabel shows rich text only; use PlainLabel")


class PlainMessageBox(QMessageBox):
    """A message box that shows its text and its informative text as they are."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        QMessageBox.setTextFormat(self, Qt.PlainText)

    def setTextFormat(self, text_format: Qt.TextFormat) -> None:  # noqa: N802 (Qt name)
        if text_format != Qt.PlainText:
            raise ValueError("A PlainMessageBox shows plain text only")
