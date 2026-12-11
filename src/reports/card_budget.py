"""The budget of a card of a report grid (issue #212).

WeasyPrint does not split a card of the image and download grids over two
pages (``page-break-inside: avoid``): a card taller than a page is left out
of the PDF, with nothing in the PDF to say so. A card therefore shows its
texts of variable length (sources, paths, URLs, cache keys) only up to a
budget of entries and characters, and the module lists what is left off the
card after the grid.

A character is counted by its width as the report prints it, so that a text
of wide letters cannot make a card taller than a page where a text of the
same number of narrow letters fits:

- the text is counted with the marks of ``shown_text()`` (a direction
  override is printed as ``⟦U+202E⟧``);
- a character of ASCII counts the larger of its widths in Arial (the font of
  the reports; Liberation Sans has the same widths) and DejaVu Sans (what a
  system without Arial and Liberation Sans prints instead); every other
  character counts 1.3 em, which is more than a CJK character, an emoji or a
  Cyrillic letter takes in the fonts the reports fall back on;
- the unit is the width of a digit (0.636 em): a budget of 600 characters
  holds 600 digits, 386 letters ``W``, 1,372 letters ``i``, 293 CJK
  characters, or about 680 characters of an ordinary path or URL.

A text of a few glyphs that are much wider than 1.3 em (the ligature U+FDFD
is 7 em wide) can still take more room than counted.
"""

from __future__ import annotations

from typing import Callable, List, Sequence, Tuple

from .jinja_environment import printed_value

__all__ = ["CHAR_WIDTH", "card_text", "cut_to_width", "printed_width", "take_in_order"]

# Widths in thousandths of an em of the printable ASCII characters: the larger
# of Arial and DejaVu Sans
_ASCII_WIDTHS = dict(zip(
    " !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~",
    (
        318, 401, 460, 838, 636, 950, 780, 275, 390, 390, 500, 838, 318, 361, 318, 337,
        636, 636, 636, 636, 636, 636, 636, 636, 636, 636, 337, 337, 838, 838, 838, 556,
        1015, 684, 686, 722, 770, 667, 611, 778, 752, 295, 500, 667, 557, 863, 748, 787,
        667, 787, 722, 667, 611, 732, 684, 989, 685, 667, 685, 390, 337, 390, 838, 556,
        500, 613, 635, 550, 635, 615, 352, 635, 634, 278, 278, 579, 278, 974, 634, 612,
        635, 635, 411, 521, 392, 634, 592, 818, 592, 592, 525, 636, 337, 636, 838,
    ),
))

# Width of a character that is not printable ASCII, in thousandths of an em
_OTHER_WIDTH = 1300

# The unit of a budget: the width of a digit, in thousandths of an em
CHAR_WIDTH = 636


def _width(printed: str) -> int:
    return sum(_ASCII_WIDTHS.get(char, _OTHER_WIDTH) for char in printed)


def printed_width(text: str) -> int:
    """The width of ``text`` as a report prints it, in thousandths of an em."""
    return _width(printed_value(text))


def cut_to_width(text: str, width: int) -> str:
    """The start of ``text`` whose printed width is at most ``width``; a mark is not cut in two."""
    used = 0
    for index, char in enumerate(text):
        used += printed_width(char)
        if used > width:
            return text[:index]
    return text


def card_text(text: str, chars: int) -> Tuple[str, bool]:
    """``text`` whole when it is at most ``chars`` characters wide, else its start, and whether it is cut."""
    if printed_width(text) <= chars * CHAR_WIDTH:
        return text, False
    return cut_to_width(text, chars * CHAR_WIDTH), True


def take_in_order(
    values: Sequence[str], fits: Callable[[int], bool], prefix: str = ""
) -> Tuple[List[str], int]:
    """
    The first ``values`` in their order for as long as ``fits(width)`` says
    the next one fits, and the number of those left out.

    ``fits`` is called with the printed width of the next value, with the
    ``prefix`` the card prints before it, and takes it into its count when it
    returns True. The first value that does not fit ends the list, so a card
    never shows a later value without an earlier one.
    """
    shown: List[str] = []
    for value in values:
        if not fits(printed_width(prefix + value)):
            break
        shown.append(value)
    return shown, len(values) - len(shown)
