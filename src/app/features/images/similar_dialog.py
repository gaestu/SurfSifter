"""Result of **Find Similar** in the Images tab.

The result used to be a message box with one line per image. A message box
does not scroll, so with many results it was higher than the screen and its
button was out of reach. The table scrolls, and the buttons stay visible.
"""
from __future__ import annotations

import html
from typing import List, Optional, Sequence, Tuple

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QDialog,
    QDialogButtonBox,
    QHeaderView,
    QLabel,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from app.common.screen_fit import limit_to_screen

# File name, distance in bits, similarity text
SimilarImageRow = Tuple[str, object, str]


# A tooltip breaks its lines at spaces only; a long name without spaces gets
# a place to break after every so many characters.
_TOOLTIP_BREAK_EVERY = 40
_ZERO_WIDTH_SPACE = "&#8203;"

# Control characters of a file name, shown as the symbols Unicode has for them
# (tab as U+2409, line feed as U+240A, ...). Other line breaks as U+2424.
_CONTROL_SYMBOLS = {code: chr(0x2400 + code) for code in range(0x20)}
_CONTROL_SYMBOLS[0x7F] = "\u2421"
_CONTROL_SYMBOLS.update({0x85: "\u2424", 0x2028: "\u2424", 0x2029: "\u2424"})


def visible_name(name: str) -> str:
    """A file name with its control characters shown as symbols.

    A name from a Linux or macOS file system can hold tabs and line breaks. A
    table cell shows only the first line of such a name, and in the copied
    list they would look like the next column or the next row.
    """
    return name.translate(_CONTROL_SYMBOLS)


def _plain_tooltip(text: str) -> str:
    """Tooltip that shows ``text`` as it is.

    Qt shows a tooltip that looks like markup as rich text. A file name comes
    from the evidence, so it is escaped; the wrapper makes Qt always read the
    tooltip as rich text. Rich text is wrapped, so a long name stays on the
    screen.
    """
    pieces = [
        html.escape(text[start:start + _TOOLTIP_BREAK_EVERY])
        for start in range(0, len(text), _TOOLTIP_BREAK_EVERY)
    ]
    return f"<qt><p style='white-space: pre-wrap;'>{_ZERO_WIDTH_SPACE.join(pieces)}</p></qt>"


class SimilarImagesDialog(QDialog):
    """Read-only list of the images similar to the selected one, nearest first."""

    COLUMNS = ("File name", "Distance (bits)", "Similarity")

    def __init__(
        self,
        rows: Sequence[SimilarImageRow],
        threshold: int,
        parent: Optional[QWidget] = None,
    ) -> None:
        super().__init__(parent)
        self.setWindowTitle("Similar Images")
        # The file name as it is shown: in the table, its tooltip and the copied list
        self._rows: List[Tuple[str, str, str]] = [
            (visible_name(str(filename)), str(distance), str(similarity)) for filename, distance, similarity in rows
        ]

        layout = QVBoxLayout(self)
        self.header_label = QLabel(f"Found {len(self._rows)} similar image(s) (threshold: {threshold} bits):")
        # No file name in it; plain text all the same
        self.header_label.setTextFormat(Qt.PlainText)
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
            # Item text is shown as plain text (the file name is evidence text)
            name_item = QTableWidgetItem(filename)
            name_item.setToolTip(_plain_tooltip(filename))
            self.table.setItem(row, 0, name_item)
            distance_item = QTableWidgetItem(distance)
            distance_item.setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
            self.table.setItem(row, 1, distance_item)
            self.table.setItem(row, 2, QTableWidgetItem(similarity))
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.Stretch)
        header.setSectionResizeMode(1, QHeaderView.ResizeToContents)
        header.setSectionResizeMode(2, QHeaderView.ResizeToContents)
        layout.addWidget(self.table, 1)

        self.button_box = QDialogButtonBox(QDialogButtonBox.Close)
        # The message box let the list be marked and copied
        self.copy_button = self.button_box.addButton("Copy List", QDialogButtonBox.ActionRole)
        self.copy_button.setToolTip("Copy all rows to the clipboard, with tabs between the columns")
        self.copy_button.clicked.connect(self._copy_list)
        self.button_box.rejected.connect(self.reject)
        layout.addWidget(self.button_box)

        limit_to_screen(self, 600, 450)

    def list_text(self) -> str:
        """The header line, the column names and every row, tab-separated.

        The file names are as in the table (see visible_name), so a name
        cannot add a column or a row.
        """
        lines = [self.header_label.text(), "\t".join(self.COLUMNS)]
        lines.extend("\t".join(row) for row in self._rows)
        return "\n".join(lines) + "\n"

    def _copy_list(self) -> None:
        QApplication.clipboard().setText(self.list_text())
