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
- Every model has ``@plain_tooltips`` on its ``data`` method (its tooltips
  are plain text, its shown texts get the marks).
- ``setHtml`` takes only text made by ``markup()``.

``tests/app/test_gui_text_is_plain.py`` reads the source code and fails on a
place that does not follow the rule.

Characters that show nothing or change the reading order
--------------------------------------------------------

A name from an evidence can hold characters that draw nothing or that change
the order in which the characters around them are drawn: a direction
override, a control character, a line or paragraph separator, a filler, a
character without width (a zero width space, a word joiner, a byte order
mark). Shown as they are, such a name
reads differently from what is stored. ``shown_text()`` shows each of them
as a visible mark of the form ``⟦U+202E⟧`` (the list is ``MARKED_CHARACTERS``);
every other character, also the direction marks, the joiners and the
variation selectors that Arabic, Hebrew, Persian or Indic names and emoji
need, the tag characters of flag emoji and the soft hyphen, is left as it
is. A field that shows several lines (a tooltip, a text
box, a label, a message box) keeps a line feed, a carriage return and a tab;
a table cell and a single-line field show one line, and there these are
marks too. The line and paragraph separators are marks everywhere.

The rule is part of the places above: ``plain_text()``, every value that
``markup()`` puts into its template, ``PlainLabel``, ``PlainMessageBox`` and
``@plain_tooltips``, which also shows the text of ``Qt.DisplayRole`` with
the marks and keeps the stored text under ``STORED_TEXT_ROLE``. An item of a
table, list or tree widget gets its text with ``shown_item()``. A copy and
an export take the stored value (``stored_text()``, the row of the model);
``install_stored_text_copy()`` makes Ctrl+C in the view that has the focus
copy it. The databases, ``manifest.json``, the exports, the copy actions and
Ctrl+C in a view keep the stored value; text selected in a field and copied,
and **Copy List** of the Similar Images dialog, are the text shown. Only
what is shown changes.

The module is at the level of the extractors because their configuration
widgets use it too; the application imports it as ``app.common.gui_text``.
"""
from __future__ import annotations

import functools
import html
import re
from typing import Any, Callable, Iterable, TypeVar

from PySide6.QtCore import QEvent, QModelIndex, QObject, QPersistentModelIndex, Qt
from PySide6.QtGui import QKeySequence, QStandardItem
from PySide6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QLabel,
    QListWidgetItem,
    QMessageBox,
    QTableWidgetItem,
    QTreeWidgetItem,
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


# The characters shown as a mark (issues #167 and #218). The list is closed:
# a character is added only by a decision, not because it looks alike. Kept
# as they are on purpose: the direction marks U+200E and U+200F, the zero
# width non-joiner U+200C and joiner U+200D, the variation selectors, the
# soft hyphen U+00AD and the tag characters U+E0020 to U+E007F (#218).
MARKED_CHARACTERS: tuple[int, ...] = (
    # C0 and C1 control characters
    *range(0x0000, 0x0020),
    0x007F,
    *range(0x0080, 0x00A0),
    # Direction embeddings and overrides, direction isolates
    *range(0x202A, 0x202F),
    *range(0x2066, 0x206A),
    # Fillers that show nothing
    0x115F,
    0x1160,
    0x3164,
    0xFFA0,
    0x2800,
    0x034F,
    # Characters without width: zero width space, word joiner, zero width
    # no-break space (also the byte order mark, wherever it stands), the
    # invisible operators U+2061 to U+2064, Mongolian vowel separator
    0x200B,
    *range(0x2060, 0x2065),
    0xFEFF,
    0x180E,
    # Line and paragraph separator: a mark also where a field shows several
    # lines. They break a line like a line feed, so a cell would cut a name
    # at them and a copied list of tab-separated lines would get a row more;
    # the Similar Images dialog showed them as a symbol before #167
    0x2028,
    0x2029,
)

# Kept as they are where a field shows several lines
_LINE_CHARACTERS = frozenset({0x0009, 0x000A, 0x000D})

_ONE_LINE = {code: f"⟦U+{code:04X}⟧" for code in MARKED_CHARACTERS}
_SEVERAL_LINES = {code: mark for code, mark in _ONE_LINE.items() if code not in _LINE_CHARACTERS}


def _character_class(codes: Iterable[int]) -> re.Pattern[str]:
    return re.compile("[" + "".join(re.escape(chr(code)) for code in sorted(codes)) + "]")


# A text without any of these characters is returned without translate()
# (almost every text): a search is cheaper than building a copy
_ANY_ONE_LINE = _character_class(_ONE_LINE)
_ANY_SEVERAL_LINES = _character_class(_SEVERAL_LINES)

# The role under which a model with @plain_tooltips, and an item made with
# shown_item(), give the stored text of a cell (Qt.DisplayRole gives it with
# the marks). The number is far from the UserRole + n that the models use.
STORED_TEXT_ROLE = int(Qt.ItemDataRole.UserRole) + 167

# The roles as numbers: looking up Qt.DisplayRole costs microseconds in
# PySide, and @plain_tooltips runs for every cell a view draws
_DISPLAY_ROLE = int(Qt.ItemDataRole.DisplayRole)
_TOOLTIP_ROLE = int(Qt.ItemDataRole.ToolTipRole)
_DISPLAY_ROLE_ENUM = Qt.ItemDataRole.DisplayRole

_Item = TypeVar("_Item")


class Markup(str):
    """Rich text written on purpose. Only ``markup()`` and ``join`` make one."""

    __slots__ = ()

    def join(self, parts: Iterable[Any]) -> "Markup":
        """Join the parts with this separator; a part that is no ``Markup`` is escaped and shown with the marks."""
        return Markup(str.join(self, (_escaped(part) for part in parts)))


def shown_text(value: Any, *, several_lines: bool = False) -> Any:
    """
    A text as it is shown: every character of ``MARKED_CHARACTERS`` as a mark.

    The mark is ``⟦U+`` and the code point in upper-case hex with at least
    four digits and ``⟧``: ``"a\\u202eb"`` is shown as ``"a⟦U+202E⟧b"``.
    With ``several_lines`` a line feed, a carriage return and a tab stay as
    they are (for a tooltip, a text box, a label, a message box); without
    it they are marks too (for a table cell and a single-line field, which
    would cut a name at its line break). The same text always gives the same
    result, and a text that holds the characters of a mark is shown as it is.
    A text without a character of the list is returned as it is, the same
    object.

    A ``Markup`` is returned unchanged (``markup()`` applied the rule to its
    values), and so is a value that is no text (``None``, a number).
    """
    if not isinstance(value, str) or isinstance(value, Markup):
        return value
    if several_lines:
        return value.translate(_SEVERAL_LINES) if _ANY_SEVERAL_LINES.search(value) else value
    return value.translate(_ONE_LINE) if _ANY_ONE_LINE.search(value) else value


def _escaped(value: Any) -> str:
    if isinstance(value, Markup):
        return str(value)
    return html.escape(shown_text(str(value), several_lines=True), quote=True)


def markup(template: str, *values: Any, **named: Any) -> Markup:
    """
    Rich text from a template written in the code and values that are escaped.

    ``template`` is a ``str.format`` template and holds all the markup:
    ``markup("<b>{}</b> ({} sites)", origin, count)``. Every value is escaped
    and shows the characters of ``MARKED_CHARACTERS`` as marks
    (``shown_text`` with ``several_lines``), also inside an attribute: an
    ``href`` then holds the marks, so code that opens a link opens the
    stored value, not the link text. A value that is itself a ``Markup`` is
    put in unchanged. The template must be a string written in the code,
    never a text that was built from data.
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
    progress or input dialog and ``QTextEdit.append``. The characters of
    ``MARKED_CHARACTERS`` are shown as marks, apart from a line feed, a
    carriage return and a tab (``shown_text`` with ``several_lines``). Qt takes a text for rich
    text only if it holds ``<`` or ``&lt;``; every other text is returned
    as that. A text with one of them is returned as markup that shows
    exactly this text, with its line breaks and spaces.

    A ``Markup`` is rich text on purpose and is returned so that Qt reads it
    as rich text whatever it holds (without a tag Qt would take it for plain
    text and show ``&amp;`` as five characters).
    """
    if isinstance(text, Markup):
        return text if text.startswith("<qt>") else Markup(f"<qt>{text}</qt>")
    text = shown_text("" if text is None else str(text), several_lines=True)
    if "<" not in text and "&lt;" not in text:
        return text
    return f"<qt><p style='white-space: pre-wrap;'>{html.escape(text, quote=False)}</p></qt>"


def plain_tooltips(data: Callable[..., Any]) -> Callable[..., Any]:
    """
    For the ``data`` and ``headerData`` method of a model: its tooltips are
    plain text, and its shown texts show the characters that draw nothing or
    change the reading order as marks.

    A view hands the text of ``Qt.ToolTipRole`` to a tooltip, which guesses
    the format. With this decorator every tooltip text of the model goes
    through ``plain_text()``, so a ``Markup`` is shown as the rich text it
    is and every other text as the text it is, with its lines. The text
    asked for with an explicit ``Qt.DisplayRole`` (a view always names the
    role) goes through ``shown_text()`` (one line: a cell would cut a name
    at its line break); a call that leaves the role to its default is not
    changed. ``STORED_TEXT_ROLE`` gives the text of ``Qt.DisplayRole`` as
    the model has it, for a copy. The texts of the other roles are not
    changed. Every model has the decorator on its ``data`` method; a view
    calls it for every cell it draws, so it costs little: the role is
    compared as a number and a text without a character of the list is
    returned without a copy.
    """

    @functools.wraps(data)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        number = _role_number(kwargs["role"] if "role" in kwargs else (args[-1] if args else None))
        if number == STORED_TEXT_ROLE:
            # The text that DisplayRole gives before the marks
            if "role" in kwargs:
                kwargs = {**kwargs, "role": _DISPLAY_ROLE_ENUM}
            else:
                args = (*args[:-1], _DISPLAY_ROLE_ENUM)
            return data(self, *args, **kwargs)
        value = data(self, *args, **kwargs)
        if number == _DISPLAY_ROLE and isinstance(value, str):
            return shown_text(value)
        if number == _TOOLTIP_ROLE and isinstance(value, str):
            return plain_text(value)
        return value

    return wrapper


def _role_number(role: Any) -> int | None:
    # A role is an int or an IntEnum; a model index, an orientation (a Flag)
    # or a missing role is none
    return role if isinstance(role, int) else None


def shown_item(item: _Item, *texts: Any) -> _Item:
    """
    Give an item of a table, list or tree widget the text it shows.

    ``table.setItem(row, 0, shown_item(QTableWidgetItem(), name))``. The
    item shows the text with ``shown_text()`` (one line, as a cell) and
    keeps the text as it is under ``STORED_TEXT_ROLE``, where a copy finds
    it (``stored_text()``). A ``QTreeWidgetItem`` takes one text for each
    column, the other items one text. ``None`` is an empty text. Returns
    the item.
    """
    values = ["" if text is None else str(text) for text in texts]
    if isinstance(item, QTreeWidgetItem):
        for column, value in enumerate(values):
            item.setText(column, shown_text(value))
            item.setData(column, STORED_TEXT_ROLE, value)
        return item
    if len(values) != 1:
        raise TypeError("shown_item() takes one text for an item that is not a QTreeWidgetItem")
    (value,) = values
    if isinstance(item, QStandardItem):
        item.setText(shown_text(value))
        item.setData(value, STORED_TEXT_ROLE)
    elif isinstance(item, (QTableWidgetItem, QListWidgetItem)):
        item.setText(shown_text(value))
        item.setData(STORED_TEXT_ROLE, value)
    else:
        raise TypeError(f"shown_item() does not know an item of the type {type(item).__name__}")
    return item


def stored_text(source: Any, column: int = 0) -> str:
    """
    The stored text of a cell, for a copy or a comparison: not the text shown.

    ``source`` is a model index (of a model with ``@plain_tooltips``) or an
    item made with ``shown_item()``; ``column`` is the column of a
    ``QTreeWidgetItem``. A cell without a stored text gives the text it
    shows, a cell without a text an empty text.
    """
    if isinstance(source, (QModelIndex, QPersistentModelIndex)):
        value = source.data(STORED_TEXT_ROLE)
        if value is None:
            value = source.data(Qt.DisplayRole)
    elif isinstance(source, QTreeWidgetItem):
        value = source.data(column, STORED_TEXT_ROLE)
        if value is None:
            value = source.text(column)
    else:
        # QTableWidgetItem, QListWidgetItem, QStandardItem
        value = source.data(STORED_TEXT_ROLE)
        if value is None:
            value = source.text()
    return "" if value is None else str(value)


_KEY_PRESS = QEvent.Type.KeyPress


class _StoredTextCopy(QObject):
    """
    Ctrl+C in the view that has the focus copies the stored text of its current cell.

    The filter sits only on that view: a filter on the application would make
    Qt call into Python, and wait for the interpreter while a worker thread
    runs Python, for every event of the user interface.
    """

    def __init__(self, app: QApplication) -> None:
        super().__init__(app)
        self._view: QAbstractItemView | None = None
        app.focusChanged.connect(self._follow_focus)
        self._follow_focus(None, app.focusWidget())

    def _follow_focus(self, _old: Any, new: Any) -> None:
        # A view has the focus itself; an editor open in a cell is a field of
        # its own, where Ctrl+C copies the selected text as Qt does
        view = new if isinstance(new, QAbstractItemView) else None
        if view is self._view:
            return
        if self._view is not None:
            try:
                self._view.removeEventFilter(self)
            except RuntimeError:  # the view was deleted, and its filters with it
                pass
        self._view = view
        if view is not None:
            view.installEventFilter(self)

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 (Qt name)
        if event.type() != _KEY_PRESS or not event.matches(QKeySequence.StandardKey.Copy):
            return False
        if not isinstance(watched, QAbstractItemView):
            return False
        index = watched.currentIndex()
        if not index.isValid():
            return False
        value = index.data(STORED_TEXT_ROLE)
        if not isinstance(value, str):
            # No stored text, or a value that is no text (a date, a number):
            # Qt copies the cell as it does without the filter
            return False
        QApplication.clipboard().setText(value)
        return True


def install_stored_text_copy(app: QApplication) -> QObject:
    """
    Make Ctrl+C in every view of ``app`` copy the stored text of the cell.

    A view copies the text of ``Qt.DisplayRole`` of its current cell, which
    shows the marks. With this filter the view that has the focus copies the
    text of ``STORED_TEXT_ROLE`` where the cell has one that is a ``str``.
    The filter follows the focus (``QApplication.focusChanged``) and sits
    only on the focused view, so no other event goes through Python. Called
    once, in ``main()``. Returns the filter (the application keeps it as its
    child).
    """
    return _StoredTextCopy(app)


class PlainLabel(QLabel):
    """
    A label that shows its text as it is. Takes the arguments of ``QLabel``.

    The characters that draw nothing or change the reading order are shown
    as marks; a line feed, a carriage return and a tab stay (``shown_text``
    with ``several_lines``).
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        text = kwargs.pop("text", None)
        if args and isinstance(args[0], str):
            text, args = args[0], args[1:]
        super().__init__(*args, **kwargs)
        # The format first: a text set before it would be read as markup once
        QLabel.setTextFormat(self, Qt.PlainText)
        if text is not None:
            self.setText(text)

    def setText(self, text: str) -> None:  # noqa: N802 (Qt name)
        super().setText(shown_text(text, several_lines=True))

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
    """
    A message box that shows its text and its informative text as they are.

    Its texts and its title show the characters that draw nothing or change
    the reading order as marks; the texts keep a line feed, a carriage
    return and a tab.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        QMessageBox.setTextFormat(self, Qt.PlainText)
        # A text and a title given to the constructor did not pass setText
        if self.text():
            self.setText(self.text())
        if self.windowTitle():
            self.setWindowTitle(self.windowTitle())

    def setText(self, text: str) -> None:  # noqa: N802 (Qt name)
        super().setText(shown_text(text, several_lines=True))

    def setInformativeText(self, text: str) -> None:  # noqa: N802 (Qt name)
        super().setInformativeText(shown_text(text, several_lines=True))

    def setDetailedText(self, text: str) -> None:  # noqa: N802 (Qt name)
        super().setDetailedText(shown_text(text, several_lines=True))

    def setWindowTitle(self, title: str) -> None:  # noqa: N802 (Qt name)
        super().setWindowTitle(shown_text(title))

    def setTextFormat(self, text_format: Qt.TextFormat) -> None:  # noqa: N802 (Qt name)
        if text_format != Qt.PlainText:
            raise ValueError("A PlainMessageBox shows plain text only")
