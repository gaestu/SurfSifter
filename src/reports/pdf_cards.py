"""Cards of a report grid that a PDF made with WeasyPrint does not hold whole (issue #212).

WeasyPrint does not split a card of the image and download grids over two
pages (``page-break-inside: avoid``) and leaves out a card taller than a
page, with nothing in the PDF to say so. The budget of a card
(``reports.card_budget``) keeps a card lower than a page for the texts and
fonts it was measured with; a text of glyphs wider than it counts, or a font
it does not know, can still make a card too tall. So the report checks the
pages WeasyPrint laid out before it writes the PDF: every element with a
``data-card-name`` must have exactly one box, inside the page area. A card
that has none, more than one, or one outside the page area is named, with
its MD5, in a notice at the end of the PDF.

The check reads the boxes WeasyPrint lays out (``page._page_box``,
``position_x``); ``tests/reports/test_report_card_grid_pages.py`` and
``tests/reports/test_report_pdf_cards.py`` fail when an update of WeasyPrint
changes them.
"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

from .jinja_environment import escaped_text

__all__ = ["CARD_MD5", "CARD_NAME", "cards_not_printed", "language_of", "with_notice"]

# The attributes of a card element: the name and the MD5 of its picture
CARD_NAME = "data-card-name"
CARD_MD5 = "data-card-md5"

# Space a box may lie beyond the page area, for rounding
_TOLERANCE = 0.5


def cards_not_printed(source: Any, document: Any) -> List[Tuple[str, str]]:
    """
    The cards of ``source`` that the pages of ``document`` do not hold whole.

    ``source`` is the ``weasyprint.HTML`` and ``document`` what its
    ``render()`` laid out. Returns (name, MD5) of each such card, in the
    order of the HTML.
    """
    cards = [element for element in source.etree_element.iter() if element.get(CARD_NAME) is not None]
    if not cards:
        return []
    placed: Dict[int, List[Tuple[Any, Tuple[float, float, float, float]]]] = {id(card): [] for card in cards}
    for page in document.pages:
        page_box = page._page_box
        left, top = page_box.content_box_x(), page_box.content_box_y()
        area = (left, top, left + page_box.width, top + page_box.height)
        stack = [page_box]
        while stack:
            box = stack.pop()
            element = getattr(box, "element", None)
            if element is not None and id(element) in placed:
                # The box of the card; the boxes inside it have the same element
                placed[id(element)].append((box, area))
                continue
            stack.extend(getattr(box, "children", None) or [])
    missing = []
    for card in cards:
        boxes = placed[id(card)]
        if len(boxes) != 1 or not _inside(*boxes[0]):
            missing.append((card.get(CARD_NAME) or "", card.get(CARD_MD5) or ""))
    return missing


def _inside(box: Any, area: Tuple[float, float, float, float]) -> bool:
    left, top, right, bottom = area
    x, y = box.position_x, box.position_y
    return (
        x >= left - _TOLERANCE
        and y >= top - _TOLERANCE
        and x + box.margin_width() <= right + _TOLERANCE
        and y + box.margin_height() <= bottom + _TOLERANCE
    )


def with_notice(html_content: str, missing: List[Tuple[str, str]], t: Dict[str, str]) -> str:
    """``html_content`` with a notice at its end that names the cards ``missing``."""
    items = "".join(
        f"<li>{escaped_text(name)}"
        + (f" ({escaped_text(t.get('md5', 'MD5'))}: {escaped_text(md5)})" if md5 else "")
        + "</li>"
        for name, md5 in missing
    )
    title = t.get("cards_not_printed_title", "Pictures not printed in full")
    text = t.get(
        "cards_not_printed_text",
        "The cards of these pictures did not fit on a page: this PDF leaves them out or prints only a part of them.",
    )
    notice = (
        '<section class="cards-not-printed" style="page-break-before: always">'
        f"<h2>{escaped_text(title)}</h2><p>{escaped_text(text)}</p><ul>{items}</ul></section>"
    )
    end = html_content.lower().rfind("</body>")
    if end == -1:
        return html_content + notice
    return html_content[:end] + notice + html_content[end:]


def language_of(source: Any) -> str:
    """The language of the document, from the ``lang`` of its root element."""
    return source.etree_element.get("lang") or "en"
