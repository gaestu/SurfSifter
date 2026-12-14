"""Result of **Find Similar** in the Images tab and in the Download tab.

The result used to be a message box with one line per image. A message box
does not scroll, so with many results it was higher than the screen and its
button was out of reach. The table scrolls, and the buttons stay visible.

The dialog names the picture that was searched for (#165): its name, where
it is from and its perceptual hash, with the threshold and a line that says
how many pictures were compared and how many have no perceptual hash. It is
used by two tabs, so it is here and not in a feature (features do not import
each other).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional, Sequence, Tuple

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QDialog,
    QDialogButtonBox,
    QGridLayout,
    QHeaderView,
    QLineEdit,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)
from app.common.gui_text import Markup, PlainLabel, markup, plain_text, shown_item, shown_text

from app.common.screen_fit import limit_to_screen

# File name, distance in bits, similarity text
SimilarImageRow = Tuple[str, object, str]


# A tooltip breaks its lines at spaces only; a long name without spaces gets
# a place to break after every so many characters.
_TOOLTIP_BREAK_EVERY = 40
_ZERO_WIDTH_SPACE = markup("&#8203;")

def describe_similarity(distance: object) -> str:
    """The similarity of a distance in bits, as the result table names it."""
    if not isinstance(distance, int):
        return "unknown"
    if distance == 0:
        return "identical"
    if distance <= 5:
        return "very similar"
    if distance <= 10:
        return "similar"
    return "different"


def _count(number: int, singular: str, plural: str) -> str:
    return f"{number:,} {singular if number == 1 else plural}"


def similar_count_line(
    compared: int,
    without_phash: int,
    not_valid: int,
    *,
    singular: str = "image",
    plural: str = "images",
) -> str:
    """The line of the dialog that says what was compared and what was not.

    ``Compared with 4 other images of this evidence. Not compared: 1 without
    a perceptual hash.`` The number of hashes that are not valid is added
    only when there are some.
    """
    text = (
        f"Compared with {_count(compared, 'other ' + singular, 'other ' + plural)} of this evidence. "
        f"Not compared: {without_phash:,} without a perceptual hash"
    )
    if not_valid:
        text += f", {not_valid:,} with a perceptual hash that is not valid"
    return text + "."


@dataclass(frozen=True)
class SimilarReference:
    """The picture that was searched for, as the dialog names it.

    Attributes:
        name: The name the tab shows for it
        details: Further lines as (label, value), for example
            ``("Original Path", "Users/a/x.jpg (+1 more)")``
        phash: Its perceptual hash as stored
    """

    name: str
    details: Sequence[Tuple[str, str]] = field(default_factory=tuple)
    phash: str = ""


# What a field of the reference picture shows at most, and what its tooltip
# shows at most. The text is from the evidence. QLineEdit cuts a text silently
# at 32,767 UTF-16 units, and Qt draws colour emoji slowly: a field of 1,000
# of them takes about 0.2 s per repaint, a tooltip of 300 about 1.3 s once
# (measured offscreen). Ordinary text of these lengths takes milliseconds
REFERENCE_FIELD_LIMIT = 1_000
REFERENCE_TOOLTIP_LIMIT = 300


def _cut_with_note(value: str, limit: int) -> str:
    """``value`` up to ``limit`` characters; of a longer one the start and a note with its length.

    The stored value is cut, before its characters are shown as marks
    (``shown_text``): a mark is never cut in two.
    """
    if len(value) <= limit:
        return value
    return f"{value[:limit]} … (cut here: {len(value):,} characters in all; Copy List copies the whole text)"


def reference_field_text(value: str) -> str:
    """The text a field of the reference picture shows.

    The value itself up to ``REFERENCE_FIELD_LIMIT`` characters; of a longer
    one the first ``REFERENCE_FIELD_LIMIT`` characters and a note with its
    length. The field shows it with marks (``shown_text``, one line), added
    after the cut. **Copy List** copies the whole value.
    """
    return _cut_with_note(value, REFERENCE_FIELD_LIMIT)


def reference_tooltip_text(value: str) -> str:
    """The text the tooltip of a field of the reference picture shows.

    As ``reference_field_text``, with ``REFERENCE_TOOLTIP_LIMIT`` characters;
    the tooltip adds the marks (``_plain_tooltip``).
    """
    return _cut_with_note(value, REFERENCE_TOOLTIP_LIMIT)


def _plain_tooltip(text: str) -> Markup:
    """Tooltip that shows ``text`` as it is.

    Qt shows a tooltip that looks like markup as rich text. A file name comes
    from the evidence, so it is escaped; the wrapper makes Qt always read the
    tooltip as rich text. Rich text is wrapped, so a long name stays on the
    screen: a long name without spaces gets a place to break after about
    every ``_TOOLTIP_BREAK_EVERY`` characters shown, never inside the mark
    of a character (``shown_text``).
    """
    pieces: List[str] = []
    piece = ""
    for character in text:
        shown = shown_text(character, several_lines=True)
        if piece and len(piece) + len(shown) > _TOOLTIP_BREAK_EVERY:
            pieces.append(piece)
            piece = ""
        piece += shown
    if piece:
        pieces.append(piece)
    return markup("<qt><p style='white-space: pre-wrap;'>{}</p></qt>", _ZERO_WIDTH_SPACE.join(pieces))


class SimilarImagesDialog(QDialog):
    """Read-only list of the images similar to a reference picture, nearest first."""

    COLUMNS = ("File name", "Distance (bits)", "Similarity")

    def __init__(
        self,
        rows: Sequence[SimilarImageRow],
        threshold: int,
        parent: Optional[QWidget] = None,
        *,
        reference: SimilarReference,
        count_line: str = "",
    ) -> None:
        super().__init__(parent)
        self.setWindowTitle("Similar Images")
        # The file name as stored; the table, its tooltip and the copied list
        # show it with marks (shown_text)
        self._rows: List[Tuple[str, str, str]] = [
            (str(filename), str(distance), str(similarity)) for filename, distance, similarity in rows
        ]
        # The lines that name the reference picture: (label, stored value)
        self._reference_lines: List[Tuple[str, str]] = [
            ("Reference image", str(reference.name)),
            *((str(label), str(value or "—")) for label, value in reference.details),
            ("Perceptual hash", str(reference.phash)),
        ]

        layout = QVBoxLayout(self)

        # Read-only fields: a long name or path does not widen the dialog, it
        # scrolls in its field and can be selected and copied; more than
        # REFERENCE_FIELD_LIMIT characters are cut with a note (reference_field_text),
        # in the tooltip more than REFERENCE_TOOLTIP_LIMIT (reference_tooltip_text)
        reference_grid = QGridLayout()
        self.reference_fields: List[QLineEdit] = []
        for line, (label, value) in enumerate(self._reference_lines):
            reference_grid.addWidget(PlainLabel(f"{label}:"), line, 0)
            value_field = QLineEdit()
            value_field.setText(shown_text(reference_field_text(value)))
            value_field.setReadOnly(True)
            value_field.setCursorPosition(0)
            value_field.setToolTip(plain_text(_plain_tooltip(reference_tooltip_text(value))))
            reference_grid.addWidget(value_field, line, 1)
            self.reference_fields.append(value_field)
        reference_grid.setColumnStretch(1, 1)
        layout.addLayout(reference_grid)

        self.count_label = PlainLabel(count_line)
        self.count_label.setWordWrap(True)
        self.count_label.setVisible(bool(count_line))
        layout.addWidget(self.count_label)

        self.header_label = PlainLabel(f"Found {len(self._rows)} similar image(s) (threshold: {threshold} bits):")
        layout.addWidget(self.header_label)

        self.table = QTableWidget(len(self._rows), len(self.COLUMNS))
        self.table.setHorizontalHeaderLabels(list(self.COLUMNS))
        self.table.setEditTriggers(QAbstractItemView.NoEditTriggers)
        self.table.setSelectionBehavior(QAbstractItemView.SelectRows)
        self.table.setAlternatingRowColors(True)
        self.table.verticalHeader().setVisible(False)
        # A name that is too long for its column keeps its start and its end
        # (the extension, a number); the tooltip has the whole name.
        self.table.setTextElideMode(Qt.ElideMiddle)
        # The rows keep the order of the search: nearest first
        self.table.setSortingEnabled(False)
        for row, (filename, distance, similarity) in enumerate(self._rows):
            # The file name with its marks; Ctrl+C copies the stored name
            name_item = shown_item(QTableWidgetItem(), filename)
            name_item.setToolTip(plain_text(_plain_tooltip(filename)))
            self.table.setItem(row, 0, name_item)
            distance_item = shown_item(QTableWidgetItem(), distance)
            distance_item.setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
            self.table.setItem(row, 1, distance_item)
            self.table.setItem(row, 2, shown_item(QTableWidgetItem(), similarity))
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.Stretch)
        header.setSectionResizeMode(1, QHeaderView.ResizeToContents)
        header.setSectionResizeMode(2, QHeaderView.ResizeToContents)
        layout.addWidget(self.table, 1)

        self.button_box = QDialogButtonBox(QDialogButtonBox.Close)
        # The message box let the list be marked and copied
        self.copy_button = self.button_box.addButton("Copy List", QDialogButtonBox.ActionRole)
        self.copy_button.setToolTip(
            "Copy the lines that name the reference image, the count line and all rows to the clipboard, "
            "with tabs between the columns"
        )
        self.copy_button.clicked.connect(self._copy_list)
        self.button_box.rejected.connect(self.reject)
        layout.addWidget(self.button_box)

        limit_to_screen(self, 600, 450)

    def list_text(self) -> str:
        """The reference lines, the count line, the header line, the column names and every row.

        Tab-separated. The values are as in the table, with the marks of
        ``shown_text`` (one line), so a name cannot add a column or a row; the
        value of a field is not cut here.
        """
        lines = [f"{label}:\t{shown_text(value)}" for label, value in self._reference_lines]
        if self.count_label.text():
            lines.append(self.count_label.text())
        lines.extend([self.header_label.text(), "\t".join(self.COLUMNS)])
        lines.extend("\t".join(shown_text(cell) for cell in row) for row in self._rows)
        return "\n".join(lines) + "\n"

    def _copy_list(self) -> None:
        QApplication.clipboard().setText(self.list_text())
